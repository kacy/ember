//! Stream wrappers that bound blocked reads and writes.
//!
//! [`WriteTimeout`] fails a blocked client write with `TimedOut` once it
//! makes no progress for the configured duration, preventing slow-reading
//! clients from holding tasks and pending replies forever.
//!
//! [`IdleTimeout`] applies the same deadline mechanism independently to
//! both reads and writes, used for long-lived replication TCP connections.

use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep};

/// Minimum bytes that must be written while a write deadline is armed before
/// the deadline is disarmed and restarted. Prevents a slow-reading client from
/// holding a connection open indefinitely by reading 1 byte per timeout window
/// while still permitting legitimate low-bandwidth readers.
const MIN_WRITE_PROGRESS_BYTES: usize = 256;

/// Single-direction operation deadline backed by one lazily-allocated,
/// reused [`Sleep`] timer.
struct Deadline {
    timeout: Duration,
    sleep: Option<Pin<Box<Sleep>>>,
    /// Set while an operation is pending, cleared once it completes or makes
    /// meaningful write progress.
    armed: bool,
    /// Bytes written since `armed` transitioned to `true`.
    bytes_since_arm: usize,
    message: &'static str,
}

impl Deadline {
    fn new(timeout: Duration, message: &'static str) -> Self {
        Self {
            timeout,
            sleep: None,
            armed: false,
            bytes_since_arm: 0,
            message,
        }
    }

    fn arm_and_poll<T>(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<T>> {
        let sleep = match self.sleep.as_mut() {
            Some(sleep) => {
                if !self.armed {
                    sleep.as_mut().reset(Instant::now() + self.timeout);
                    self.armed = true;
                    self.bytes_since_arm = 0;
                }
                sleep
            }
            None => {
                self.armed = true;
                self.bytes_since_arm = 0;
                self.sleep.insert(Box::pin(tokio::time::sleep_until(
                    Instant::now() + self.timeout,
                )))
            }
        };
        match sleep.as_mut().poll(cx) {
            Poll::Ready(()) => {
                self.armed = false;
                self.bytes_since_arm = 0;
                Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, self.message)))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    /// Passes through an I/O poll result, or fails it with `TimedOut` once it
    /// has stayed `Pending` for `self.timeout`.
    fn check<T>(&mut self, cx: &mut Context<'_>, poll: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if poll.is_ready() {
            self.armed = false;
            self.bytes_since_arm = 0;
            return poll;
        }
        self.arm_and_poll(cx)
    }

    /// Like [`check`](Self::check) for write polls, but only disarms an active
    /// deadline once the entire requested buffer is written or at least
    /// [`MIN_WRITE_PROGRESS_BYTES`] bytes have been written in this window.
    fn check_write(
        &mut self,
        cx: &mut Context<'_>,
        poll: Poll<io::Result<usize>>,
        requested: usize,
    ) -> Poll<io::Result<usize>> {
        match poll {
            Poll::Ready(Ok(n)) => {
                if self.armed {
                    self.bytes_since_arm = self.bytes_since_arm.saturating_add(n);
                    if n >= requested || self.bytes_since_arm >= MIN_WRITE_PROGRESS_BYTES {
                        self.armed = false;
                        self.bytes_since_arm = 0;
                    } else if let Some(sleep) = self.sleep.as_mut() {
                        if sleep.as_mut().poll(cx).is_ready() {
                            self.armed = false;
                            self.bytes_since_arm = 0;
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                self.message,
                            )));
                        }
                    }
                }
                Poll::Ready(Ok(n))
            }
            Poll::Ready(Err(e)) => {
                self.armed = false;
                self.bytes_since_arm = 0;
                Poll::Ready(Err(e))
            }
            Poll::Pending => self.arm_and_poll(cx),
        }
    }
}

/// A stream wrapper that fails writes with `TimedOut` when the peer stops
/// reading replies.
pub struct WriteTimeout<S> {
    inner: S,
    write: Deadline,
}

impl<S> WriteTimeout<S> {
    pub fn new(inner: S, timeout: Duration) -> Self {
        Self {
            inner,
            write: Deadline::new(timeout, "client stopped reading replies"),
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for WriteTimeout<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for WriteTimeout<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        let poll = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.write.check_write(cx, poll, buf.len())
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        let requested: usize = bufs.iter().map(|b| b.len()).sum();
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.write.check_write(cx, poll, requested)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        let poll = Pin::new(&mut this.inner).poll_flush(cx);
        this.write.check(cx, poll)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        let poll = Pin::new(&mut this.inner).poll_shutdown(cx);
        this.write.check(cx, poll)
    }
}

/// A stream wrapper whose reads and writes independently fail with `TimedOut`
/// after waiting longer than the configured timeout without progress.
pub struct IdleTimeout<S> {
    inner: S,
    read: Deadline,
    write: Deadline,
}

impl<S> IdleTimeout<S> {
    pub fn new(inner: S, timeout: Duration) -> Self {
        const MSG: &str = "replication peer stopped responding";
        Self {
            inner,
            read: Deadline::new(timeout, MSG),
            write: Deadline::new(timeout, MSG),
        }
    }

    /// Consumes the wrapper and returns the underlying stream.
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for IdleTimeout<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_read(cx, buf);
        this.read.check(cx, poll)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for IdleTimeout<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.write.check_write(cx, poll, buf.len())
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let requested: usize = bufs.iter().map(|b| b.len()).sum();
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.write.check_write(cx, poll, requested)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_flush(cx);
        this.write.check(cx, poll)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_shutdown(cx);
        this.write.check(cx, poll)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test(start_paused = true)]
    async fn write_fails_when_peer_stops_reading() {
        // the peer never reads, so the 64-byte pipe fills up
        let (client, _peer) = tokio::io::duplex(64);
        let mut stream = WriteTimeout::new(client, Duration::from_secs(5));

        let err = stream.write_all(&[0; 1024]).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_reader_that_keeps_up_is_fine() {
        let (client, mut peer) = tokio::io::duplex(64);
        let mut stream = WriteTimeout::new(client, Duration::from_secs(5));

        let reader = tokio::spawn(async move {
            let mut buf = [0; 64];
            let mut total = 0;
            while total < 1024 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                total += peer.read(&mut buf).await.unwrap();
            }
        });

        // takes 16 seconds in total, but no single write waits 5
        stream.write_all(&[0; 1024]).await.unwrap();
        reader.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn idle_timeout_fails_on_silent_read() {
        let (client, _peer) = tokio::io::duplex(64);
        let mut stream = IdleTimeout::new(client, Duration::from_secs(3));
        let mut buf = [0u8; 8];
        let err = stream.read(&mut buf).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn write_vectored_forwards_through_deadline() {
        let (client, _peer) = tokio::io::duplex(16);
        let mut stream = WriteTimeout::new(client, Duration::from_secs(2));
        // fill the 16-byte buffer first
        stream.write_all(&[1u8; 16]).await.unwrap();

        let slices = [IoSlice::new(b"hello"), IoSlice::new(b"world")];
        let err = stream.write_vectored(&slices).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_one_byte_trickle_times_out() {
        let (client, mut peer) = tokio::io::duplex(64);
        let mut stream = WriteTimeout::new(client, Duration::from_secs(5));

        // Peer reads 1 byte every second — never enough to disarm the deadline.
        let reader = tokio::spawn(async move {
            let mut byte = [0u8; 1];
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if peer.read(&mut byte).await.unwrap_or(0) == 0 {
                    break;
                }
            }
        });

        let err = stream.write_all(&[0u8; 1024]).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        drop(stream);
        reader.await.unwrap();
    }
}
