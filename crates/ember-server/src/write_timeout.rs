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

/// Single-direction operation deadline backed by one lazily-allocated,
/// reused [`Sleep`] timer.
struct Deadline {
    timeout: Duration,
    sleep: Option<Pin<Box<Sleep>>>,
    /// Set while an operation is pending, cleared as soon as one makes progress.
    armed: bool,
    message: &'static str,
}

impl Deadline {
    fn new(timeout: Duration, message: &'static str) -> Self {
        Self {
            timeout,
            sleep: None,
            armed: false,
            message,
        }
    }

    /// Passes through an I/O poll result, or fails it with `TimedOut` once it
    /// has stayed `Pending` for `self.timeout`.
    fn check<T>(&mut self, cx: &mut Context<'_>, poll: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if poll.is_ready() {
            self.armed = false;
            return poll;
        }
        let sleep = match self.sleep.as_mut() {
            Some(sleep) => {
                if !self.armed {
                    sleep.as_mut().reset(Instant::now() + self.timeout);
                    self.armed = true;
                }
                sleep
            }
            None => {
                self.armed = true;
                self.sleep.insert(Box::pin(tokio::time::sleep_until(
                    Instant::now() + self.timeout,
                )))
            }
        };
        match sleep.as_mut().poll(cx) {
            Poll::Ready(()) => {
                self.armed = false;
                Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, self.message)))
            }
            Poll::Pending => Poll::Pending,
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
        this.write.check(cx, poll)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.write.check(cx, poll)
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
        this.write.check(cx, poll)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.write.check(cx, poll)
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
}
