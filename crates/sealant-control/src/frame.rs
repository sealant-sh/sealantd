//! Length-prefixed frame I/O.
//!
//! Each frame is a big-endian `u32` length prefix followed by exactly that many bytes of JSON. The
//! declared length is checked against the configured maximum *before* the body buffer is allocated,
//! so a hostile peer cannot force a large allocation.

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Errors reading or writing a frame.
#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    /// The declared (or actual) frame length exceeded the configured maximum.
    #[error("frame length {len} exceeds maximum {max}")]
    TooLarge {
        /// Declared frame length.
        len: u32,
        /// Configured maximum.
        max: u32,
    },
    /// An underlying I/O error.
    #[error(transparent)]
    Io(std::io::Error),
}

/// Read one frame body. Returns `Ok(None)` on a clean end-of-stream at a frame boundary.
///
/// # Errors
/// Returns [`FrameError::TooLarge`] if the declared length exceeds `max_frame_bytes` (before any
/// body allocation), or [`FrameError::Io`] on a transport error or a truncated frame.
pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_bytes: u32,
) -> Result<Option<Vec<u8>>, FrameError> {
    let mut len_buf = [0u8; 4];
    let mut have = 0;
    while have < len_buf.len() {
        match reader.read(&mut len_buf[have..]).await {
            // The stream ended at a frame boundary; one that ends inside a length is truncated.
            Ok(0) if have == 0 => return Ok(None),
            Ok(0) => return Err(FrameError::Io(std::io::ErrorKind::UnexpectedEof.into())),
            Ok(n) => have += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(FrameError::Io(e)),
        }
    }
    let len = u32::from_be_bytes(len_buf);
    if len > max_frame_bytes {
        return Err(FrameError::TooLarge {
            len,
            max: max_frame_bytes,
        });
    }
    let mut body = vec![0u8; len as usize];
    reader.read_exact(&mut body).await.map_err(FrameError::Io)?;
    Ok(Some(body))
}

/// Reads frames from one stream, keeping the bytes of a partly read frame between calls.
///
/// [`read_frame`] holds a partly read header or body in its own future, so dropping that future
/// mid-frame (a `tokio::select!` whose other branch won) loses those bytes and the next call reads
/// the middle of a frame as a length. [`FrameReader::read_frame`] is cancel-safe: the bytes it has
/// read stay in the reader, and the next call carries on from them.
#[derive(Debug)]
pub struct FrameReader<R> {
    reader: R,
    buf: Vec<u8>,
    max_frame_bytes: u32,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    /// A reader of frames no longer than `max_frame_bytes`.
    #[must_use]
    pub fn new(reader: R, max_frame_bytes: u32) -> Self {
        Self {
            reader,
            buf: Vec::new(),
            max_frame_bytes,
        }
    }

    /// Read one frame body. Returns `Ok(None)` on end-of-stream before a whole length prefix.
    ///
    /// Cancel-safe: when the future is dropped before it completes, no byte is lost.
    ///
    /// # Errors
    /// Returns [`FrameError::TooLarge`] if the declared length exceeds the maximum (before the body
    /// is buffered), or [`FrameError::Io`] on a transport error or a truncated body.
    pub async fn read_frame(&mut self) -> Result<Option<Vec<u8>>, FrameError> {
        loop {
            let wanted = match self.buf.first_chunk::<4>() {
                None => 4,
                Some(len_buf) => {
                    let len = u32::from_be_bytes(*len_buf);
                    if len > self.max_frame_bytes {
                        return Err(FrameError::TooLarge {
                            len,
                            max: self.max_frame_bytes,
                        });
                    }
                    let end = 4 + len as usize;
                    if self.buf.len() >= end {
                        let body = self.buf[4..end].to_vec();
                        self.buf.drain(..end);
                        return Ok(Some(body));
                    }
                    end
                }
            };
            self.buf.reserve(wanted - self.buf.len());
            // `read_buf` is cancel-safe: bytes are in `buf` once it returns, and none are read
            // when it is dropped first.
            let read = self
                .reader
                .read_buf(&mut self.buf)
                .await
                .map_err(FrameError::Io)?;
            if read == 0 {
                return if self.buf.is_empty() {
                    Ok(None)
                } else {
                    Err(FrameError::Io(std::io::ErrorKind::UnexpectedEof.into()))
                };
            }
        }
    }
}

/// Write one frame body, prefixed with its big-endian `u32` length, then flush.
///
/// # Errors
/// Returns [`FrameError::TooLarge`] if `body` exceeds `max_frame_bytes`, or [`FrameError::Io`] on a
/// transport error.
pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    body: &[u8],
    max_frame_bytes: u32,
) -> Result<(), FrameError> {
    let len = u32::try_from(body.len()).map_err(|_| FrameError::TooLarge {
        len: u32::MAX,
        max: max_frame_bytes,
    })?;
    if len > max_frame_bytes {
        return Err(FrameError::TooLarge {
            len,
            max: max_frame_bytes,
        });
    }
    writer
        .write_all(&len.to_be_bytes())
        .await
        .map_err(FrameError::Io)?;
    writer.write_all(body).await.map_err(FrameError::Io)?;
    writer.flush().await.map_err(FrameError::Io)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn round_trips_a_frame() {
        let (mut a, mut b) = tokio::io::duplex(1024);
        let payload = b"hello frame";
        write_frame(&mut a, payload, 1024).await.expect("write");
        let body = read_frame(&mut b, 1024).await.expect("read").expect("some");
        assert_eq!(body, payload);
    }

    #[tokio::test]
    async fn clean_eof_returns_none() {
        let (a, mut b) = tokio::io::duplex(64);
        drop(a);
        let got = read_frame(&mut b, 64).await.expect("read");
        assert!(got.is_none());
    }

    #[tokio::test]
    async fn oversized_declared_length_is_rejected_before_alloc() {
        let (mut a, mut b) = tokio::io::duplex(64);
        // Declare a 4 GiB body without sending it.
        a.write_all(&u32::MAX.to_be_bytes()).await.expect("len");
        a.flush().await.expect("flush");
        let err = read_frame(&mut b, 1024).await.unwrap_err();
        assert!(matches!(err, FrameError::TooLarge { max: 1024, .. }));
    }

    /// A `select!` that drops the read after part of a header, and again after part of a body,
    /// loses no byte: the frame arrives whole, and so does the one after it.
    #[tokio::test]
    async fn a_read_dropped_mid_frame_resumes_where_it_stopped() {
        let (mut a, b) = tokio::io::duplex(1024);
        let mut reader = FrameReader::new(b, 1024);
        let first = b"{\"first\":true}";
        let mut wire = (first.len() as u32).to_be_bytes().to_vec();
        wire.extend_from_slice(first);
        wire.extend_from_slice(&5u32.to_be_bytes());
        wire.extend_from_slice(b"after");

        // Two bytes of the length, then the read is dropped.
        a.write_all(&wire[..2]).await.expect("write");
        let dropped = tokio::time::timeout(Duration::from_millis(50), reader.read_frame()).await;
        assert!(dropped.is_err(), "no whole frame yet");
        // The rest of the length and part of the body, then the read is dropped again.
        a.write_all(&wire[2..9]).await.expect("write");
        let dropped = tokio::time::timeout(Duration::from_millis(50), reader.read_frame()).await;
        assert!(dropped.is_err(), "no whole frame yet");
        a.write_all(&wire[9..]).await.expect("write");

        let got = reader.read_frame().await.expect("read").expect("frame");
        assert_eq!(got, first);
        let next = reader.read_frame().await.expect("read").expect("frame");
        assert_eq!(next, b"after");
        drop(a);
        assert!(reader.read_frame().await.expect("eof").is_none());
    }

    #[tokio::test]
    async fn a_truncated_body_is_an_error_not_a_clean_end() {
        let (mut a, b) = tokio::io::duplex(64);
        let mut reader = FrameReader::new(b, 64);
        a.write_all(&10u32.to_be_bytes()).await.expect("len");
        a.write_all(b"abc").await.expect("part");
        drop(a);
        let err = reader.read_frame().await.unwrap_err();
        assert!(matches!(err, FrameError::Io(e) if e.kind() == std::io::ErrorKind::UnexpectedEof));
    }

    /// A stream that ends after one to three bytes of a length was cut off mid-frame, which a
    /// peer must not mistake for a clean close.
    #[tokio::test]
    async fn a_truncated_length_is_an_error_not_a_clean_end() {
        for kept in 1..4 {
            let (mut a, b) = tokio::io::duplex(64);
            a.write_all(&7u32.to_be_bytes()[..kept])
                .await
                .expect("part");
            drop(a);
            let err = FrameReader::new(b, 64).read_frame().await.unwrap_err();
            assert!(
                matches!(&err, FrameError::Io(e) if e.kind() == std::io::ErrorKind::UnexpectedEof),
                "FrameReader, {kept} bytes: {err:?}"
            );

            let (mut a, mut b) = tokio::io::duplex(64);
            a.write_all(&7u32.to_be_bytes()[..kept])
                .await
                .expect("part");
            drop(a);
            let err = read_frame(&mut b, 64).await.unwrap_err();
            assert!(
                matches!(&err, FrameError::Io(e) if e.kind() == std::io::ErrorKind::UnexpectedEof),
                "read_frame, {kept} bytes: {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn the_reader_rejects_an_oversized_length_before_its_body() {
        let (mut a, b) = tokio::io::duplex(64);
        let mut reader = FrameReader::new(b, 1024);
        a.write_all(&u32::MAX.to_be_bytes()).await.expect("len");
        let err = reader.read_frame().await.unwrap_err();
        assert!(matches!(err, FrameError::TooLarge { max: 1024, .. }));
    }

    #[tokio::test]
    async fn writing_oversized_body_is_rejected() {
        let (mut a, _b) = tokio::io::duplex(64);
        let big = vec![0u8; 2048];
        let err = write_frame(&mut a, &big, 1024).await.unwrap_err();
        assert!(matches!(
            err,
            FrameError::TooLarge {
                len: 2048,
                max: 1024
            }
        ));
    }
}
