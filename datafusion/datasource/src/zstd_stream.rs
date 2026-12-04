// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Zstandard streams for [`FileCompressionType`], on the pure-Rust `mzstd`
//! crate.
//!
//! Every adapter here drives one kept `mzstd` session and works in buffers it
//! keeps: the codec reads the caller's bytes where they are and writes
//! straight into the buffer that is handed on.
//!
//! [`FileCompressionType`]: crate::file_compression_type::FileCompressionType

use std::io::{self, Read};
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use bytes::{Buf, Bytes, BytesMut};
use datafusion_common::{DataFusionError, Result};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use mzstd::{
    Compressor, DecodeOperation, DecoderSessionOwned, DecoderStatus, Decompressor,
    EncoderConfig, EncoderSessionOwned, EncoderStatus, Level, Operation, Progress,
    StreamConfig,
};
use tokio::io::AsyncWrite;

/// The room offered to the codec for one step: one Zstandard block.
const CHUNK: usize = 128 * 1024;

/// A session that compresses one frame at `level`, or at the default level.
///
/// A level is read as the C library reads it: 0 is the default, and other
/// values are clamped to the supported range.
fn encoder_session(level: Option<u32>) -> Result<EncoderSessionOwned> {
    let level = match level {
        None | Some(0) => Level::DEFAULT,
        Some(level) => {
            let level = i32::try_from(level).unwrap_or(i32::MAX);
            Level::try_from(level.clamp(Level::MIN.get(), Level::MAX.get()))
                .map_err(|e| DataFusionError::External(Box::new(e)))?
        }
    };
    let compressor = Compressor::new(EncoderConfig::new().with_level(level))
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(compressor.into_session(StreamConfig::default()))
}

/// One step of a codec: what it consumed, what it produced, and whether the
/// stream is complete.
struct Step {
    consumed: usize,
    produced: usize,
    finished: bool,
}

/// A codec that moves bytes from an input slice to uninitialized output.
trait Transform: Send {
    /// Processes `input` into `output`. `end` says that no input follows.
    ///
    /// Exactly the first `produced` bytes of `output` are initialized.
    fn step(
        &mut self,
        input: &[u8],
        output: &mut [MaybeUninit<u8>],
        end: bool,
    ) -> io::Result<Step>;
}

impl Transform for EncoderSessionOwned {
    fn step(
        &mut self,
        input: &[u8],
        output: &mut [MaybeUninit<u8>],
        end: bool,
    ) -> io::Result<Step> {
        let operation = if end {
            Operation::End
        } else {
            Operation::Continue
        };
        let progress = self
            .process_uninit(input, output, operation)
            .map_err(io::Error::other)?;
        Ok(Step {
            consumed: progress.consumed,
            produced: progress.produced,
            finished: progress.status == EncoderStatus::Finished,
        })
    }
}

/// Decodes every frame of the input, as the C library's stream decoder does.
struct DecodeFrames {
    session: DecoderSessionOwned,
}

impl DecodeFrames {
    fn new() -> Self {
        Self {
            session: Decompressor::default().into_session(),
        }
    }
}

impl Transform for DecodeFrames {
    fn step(
        &mut self,
        input: &[u8],
        output: &mut [MaybeUninit<u8>],
        end: bool,
    ) -> io::Result<Step> {
        if end && input.is_empty() && self.session.total_in() == 0 {
            // No input at all decodes to no output.
            return Ok(Step {
                consumed: 0,
                produced: 0,
                finished: true,
            });
        }
        let operation = if end {
            DecodeOperation::Finish
        } else {
            DecodeOperation::Process
        };
        let progress = self
            .session
            .process_uninit(input, output, operation)
            .map_err(|failure| io::Error::from(failure.into_error()))?;
        Ok(Step {
            consumed: progress.consumed,
            produced: progress.produced,
            finished: progress.status == DecoderStatus::Finished,
        })
    }
}

/// The state of [`transform_stream`].
struct StreamState<'a, T> {
    input: BoxStream<'a, Result<Bytes>>,
    transform: T,
    /// The part of the current input chunk not yet consumed.
    pending: Bytes,
    /// Output is produced in the spare capacity and split off, so a chunk is
    /// handed on without a copy.
    output: BytesMut,
    /// The input stream has ended.
    ended: bool,
    done: bool,
}

impl<T: Transform> StreamState<'_, T> {
    async fn next(&mut self) -> Option<Result<Bytes>> {
        while !self.done {
            if self.pending.is_empty() && !self.ended {
                match self.input.next().await {
                    Some(Ok(chunk)) => self.pending = chunk,
                    Some(Err(e)) => {
                        self.done = true;
                        return Some(Err(e));
                    }
                    None => self.ended = true,
                }
                continue;
            }

            self.output.reserve(CHUNK);
            let step = match self.transform.step(
                &self.pending,
                self.output.spare_capacity_mut(),
                self.ended,
            ) {
                Ok(step) => step,
                Err(e) => {
                    self.done = true;
                    return Some(Err(e.into()));
                }
            };
            self.pending.advance(step.consumed);
            // SAFETY: `step` initialized the first `produced` bytes of the
            // spare capacity.
            unsafe { self.output.set_len(self.output.len() + step.produced) };

            if self.ended && step.finished {
                self.done = true;
            } else if step.consumed == 0 && step.produced == 0 {
                self.done = true;
                return Some(
                    Err(io::Error::other("zstd stream made no progress").into()),
                );
            }
            if !self.output.is_empty() {
                return Some(Ok(self.output.split().freeze()));
            }
        }
        None
    }
}

/// Runs every chunk of `input` through `transform`.
fn transform_stream<'a, T: Transform + 'a>(
    input: BoxStream<'a, Result<Bytes>>,
    transform: T,
) -> BoxStream<'a, Result<Bytes>> {
    let state = StreamState {
        input,
        transform,
        pending: Bytes::new(),
        output: BytesMut::new(),
        ended: false,
        done: false,
    };
    stream::unfold(state, |mut state| async move {
        state.next().await.map(|item| (item, state))
    })
    .boxed()
}

/// Compresses a stream of bytes into one Zstandard frame at the default
/// level.
pub(crate) fn compress_stream(
    input: BoxStream<'_, Result<Bytes>>,
) -> Result<BoxStream<'_, Result<Bytes>>> {
    Ok(transform_stream(input, encoder_session(None)?))
}

/// Decompresses a stream of bytes that holds one or more Zstandard frames.
pub(crate) fn decompress_stream(
    input: BoxStream<'_, Result<Bytes>>,
) -> BoxStream<'_, Result<Bytes>> {
    transform_stream(input, DecodeFrames::new())
}

/// An [`AsyncWrite`] that compresses what is written to it into one Zstandard
/// frame and writes the frame to the inner writer.
///
/// The frame is complete once the writer has been shut down.
pub(crate) struct ZstdWriter<W> {
    inner: W,
    session: EncoderSessionOwned,
    /// Compressed bytes on their way to `inner`.
    buffer: Vec<u8>,
    /// How much of `buffer` `inner` has taken.
    written: usize,
    /// Nothing is left to flush out of the session.
    flushed: bool,
    /// The frame has been ended.
    finished: bool,
}

impl<W: AsyncWrite + Unpin> ZstdWriter<W> {
    /// Creates a writer that compresses at `level`, or at the default level.
    pub(crate) fn try_new(inner: W, level: Option<u32>) -> Result<Self> {
        Ok(Self {
            inner,
            session: encoder_session(level)?,
            buffer: Vec::new(),
            written: 0,
            flushed: true,
            finished: false,
        })
    }

    /// Writes all of `buffer` to the inner writer.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.written < self.buffer.len() {
            let n = ready!(
                Pin::new(&mut self.inner).poll_write(cx, &self.buffer[self.written..])
            )?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.written += n;
        }
        self.buffer.clear();
        self.written = 0;
        Poll::Ready(Ok(()))
    }

    /// Runs one step of the session into the (drained) buffer.
    fn encode(&mut self, input: &[u8], operation: Operation) -> io::Result<Progress> {
        self.buffer
            .try_reserve(CHUNK)
            .map_err(|e| io::Error::new(io::ErrorKind::OutOfMemory, e))?;
        let progress = self
            .session
            .process_uninit(input, self.buffer.spare_capacity_mut(), operation)
            .map_err(io::Error::other)?;
        // SAFETY: `process_uninit` initialized the first `produced` bytes of
        // the spare capacity.
        unsafe { self.buffer.set_len(self.buffer.len() + progress.produced) };
        Ok(progress)
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for ZstdWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        loop {
            ready!(this.poll_drain(cx))?;
            let progress = this.encode(buf, Operation::Continue)?;
            this.flushed = false;
            if progress.consumed > 0 {
                return Poll::Ready(Ok(progress.consumed));
            }
            if progress.produced == 0 {
                return Poll::Ready(Err(io::Error::other(
                    "zstd stream made no progress",
                )));
            }
        }
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        loop {
            ready!(this.poll_drain(cx))?;
            if this.flushed || this.finished {
                break;
            }
            let progress = this.encode(&[], Operation::Flush)?;
            this.flushed = progress.status != EncoderStatus::NeedsOutput;
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        loop {
            ready!(this.poll_drain(cx))?;
            if this.finished {
                break;
            }
            let progress = this.encode(&[], Operation::End)?;
            this.finished = progress.status == EncoderStatus::Finished;
        }
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

/// A [`Read`] of the decompressed bytes of a reader that holds one or more
/// Zstandard frames.
pub(crate) struct ZstdReader<R> {
    reader: R,
    session: DecoderSessionOwned,
    /// Compressed bytes read ahead: `input[start..end]` is not yet decoded.
    input: Box<[u8]>,
    start: usize,
    end: usize,
    /// `reader` has reported its end.
    ended: bool,
    finished: bool,
}

impl<R: Read> ZstdReader<R> {
    pub(crate) fn new(reader: R) -> Self {
        Self {
            reader,
            session: Decompressor::default().into_session(),
            input: vec![0; CHUNK].into_boxed_slice(),
            start: 0,
            end: 0,
            ended: false,
            finished: false,
        }
    }
}

impl<R: Read> Read for ZstdReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            if self.finished || buf.is_empty() {
                return Ok(0);
            }
            if self.start == self.end && !self.ended {
                match self.reader.read(&mut self.input) {
                    Ok(0) => self.ended = true,
                    Ok(n) => {
                        self.start = 0;
                        self.end = n;
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
            if self.ended && self.session.total_in() == 0 {
                // No input at all decodes to no output.
                self.finished = true;
                return Ok(0);
            }
            let operation = if self.ended {
                DecodeOperation::Finish
            } else {
                DecodeOperation::Process
            };
            let progress = self
                .session
                .process(&self.input[self.start..self.end], buf, operation)
                .map_err(|failure| io::Error::from(failure.into_error()))?;
            self.start += progress.consumed;
            self.finished = progress.status == DecoderStatus::Finished;
            if progress.produced > 0 {
                return Ok(progress.produced);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;
    use tokio::io::AsyncWriteExt;

    /// Bytes that compress, long enough for several blocks.
    fn sample(len: usize) -> Vec<u8> {
        (0..len as u32)
            .flat_map(|i| (i % 1000).to_le_bytes())
            .take(len)
            .collect()
    }

    fn chunks(data: &[u8], size: usize) -> BoxStream<'static, Result<Bytes>> {
        let chunks: Vec<Result<Bytes>> = data
            .chunks(size)
            .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
            .collect();
        stream::iter(chunks).boxed()
    }

    async fn collect(stream: BoxStream<'_, Result<Bytes>>) -> Result<Vec<u8>> {
        let chunks: Vec<Bytes> = stream.try_collect().await?;
        Ok(chunks.concat())
    }

    #[tokio::test]
    async fn stream_round_trip() -> Result<()> {
        for len in [0, 1, 1000, 1_000_000] {
            let data = sample(len);
            for size in [1, 7, 4096, 300_000] {
                if len > 1000 && size < 4096 {
                    continue;
                }
                let frame = collect(compress_stream(chunks(&data, size))?).await?;
                assert_eq!(Decompressor::default().decompress(&frame).unwrap(), data);
                let decoded = collect(decompress_stream(chunks(&frame, size))).await?;
                assert_eq!(decoded, data, "len {len}, chunks of {size}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn stream_decodes_every_frame() -> Result<()> {
        let (first, second) = (sample(70_000), sample(300_000));
        let mut frames = Compressor::new(Default::default())
            .unwrap()
            .compress(&first)
            .unwrap();
        frames.extend(collect(compress_stream(chunks(&second, 1000))?).await?);

        let decoded = collect(decompress_stream(chunks(&frames, 333))).await?;
        assert_eq!(decoded, [first.clone(), second.clone()].concat());

        let mut decoded = Vec::new();
        ZstdReader::new(frames.as_slice()).read_to_end(&mut decoded)?;
        assert_eq!(decoded, [first, second].concat());
        Ok(())
    }

    #[tokio::test]
    async fn empty_input_decodes_to_nothing() -> Result<()> {
        assert!(collect(decompress_stream(chunks(&[], 1))).await?.is_empty());
        let mut decoded = Vec::new();
        ZstdReader::new(io::empty()).read_to_end(&mut decoded)?;
        assert!(decoded.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn truncated_input_is_an_error() -> Result<()> {
        let frame = collect(compress_stream(chunks(&sample(100_000), 4096))?).await?;
        let cut = &frame[..frame.len() - 3];
        assert!(collect(decompress_stream(chunks(cut, 512))).await.is_err());
        assert!(ZstdReader::new(cut).read_to_end(&mut Vec::new()).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn writer_round_trip() -> Result<()> {
        let data = sample(1_000_000);
        for level in [None, Some(0), Some(1), Some(9), Some(19), Some(1000)] {
            let mut writer = ZstdWriter::try_new(Vec::new(), level)?;
            for (i, chunk) in data.chunks(10_000).enumerate() {
                writer.write_all(chunk).await?;
                if i % 10 == 0 {
                    writer.flush().await?;
                }
            }
            writer.shutdown().await?;
            let frame = std::mem::take(&mut writer.inner);
            assert!(frame.len() < data.len() / 2);

            let mut decoded = Vec::new();
            ZstdReader::new(frame.as_slice()).read_to_end(&mut decoded)?;
            assert_eq!(decoded, data, "level {level:?}");
        }
        Ok(())
    }
}
