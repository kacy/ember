//! The gRPC listener: accepts connections within `maxclients`, updates
//! connection counters/metrics, runs the TLS handshake when configured,
//! and exits cleanly on shutdown.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::server::TlsStream;
use tokio_rustls::TlsAcceptor;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::{Connected, TcpConnectInfo};
use tracing::warn;

use crate::server::{ServerContext, ACCEPT_ERROR_BACKOFF};

/// Stream of accepted gRPC connections passed to `Server::serve_with_incoming`.
pub(crate) type GrpcIncoming = ReceiverStream<io::Result<Conn>>;

/// An accepted gRPC connection. It holds one of the `maxclients` places
/// while open, tracks active connection metrics via [`Drop`], and reports
/// its TCP addresses so protected mode can check the peer.
pub(crate) struct Conn {
    io: Io,
    info: TcpConnectInfo,
    _permit: OwnedSemaphorePermit,
    ctx: Arc<ServerContext>,
}

impl Conn {
    fn new(
        io: Io,
        info: TcpConnectInfo,
        permit: OwnedSemaphorePermit,
        ctx: Arc<ServerContext>,
    ) -> Self {
        ctx.record_connection_accepted();
        Self {
            io,
            info,
            _permit: permit,
            ctx,
        }
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.ctx.record_connection_closed();
    }
}

enum Io {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl Connected for Conn {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> TcpConnectInfo {
        self.info.clone()
    }
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.get_mut().io {
            Io::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Io::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut self.get_mut().io {
            Io::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Io::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().io {
            Io::Plain(s) => Pin::new(s).poll_flush(cx),
            Io::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().io {
            Io::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Io::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// Accepts connections on `addr` for `Server::serve_with_incoming`.
///
/// Each connection takes a place from `clients`, the semaphore RESP
/// connections share, and is closed when none is left. With `tls`, each
/// handshake runs in its own task, so a slow client doesn't hold up the
/// others. Stops accepting cleanly when `shutdown` signals `true`.
pub(crate) async fn incoming(
    addr: SocketAddr,
    tls: Option<TlsAcceptor>,
    clients: Arc<Semaphore>,
    ctx: Arc<ServerContext>,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<GrpcIncoming> {
    let listener = TcpListener::bind(addr).await?;
    let (tx, rx) = mpsc::channel(64);
    tokio::spawn(async move {
        while !tx.is_closed() && !*shutdown.borrow() {
            let accepted = tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                res = listener.accept() => res,
            };
            let (stream, peer) = match accepted {
                Ok(conn) => conn,
                Err(e) => {
                    warn!("gRPC accept error: {e}");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                    continue;
                }
            };
            if crate::server::is_protected_mode_violation(&ctx, Some(peer.ip())) {
                continue;
            }
            let Some(permit) = ctx.try_acquire_connection(&clients, peer, "gRPC connection") else {
                continue;
            };
            let _ = stream.set_nodelay(true);
            let keepalive = socket2::TcpKeepalive::new().with_time(Duration::from_secs(60));
            let _ = socket2::SockRef::from(&stream).set_tcp_keepalive(&keepalive);
            let info = stream.connect_info();
            let Some(acceptor) = tls.clone() else {
                let conn = Conn::new(Io::Plain(stream), info, permit, Arc::clone(&ctx));
                if tx.send(Ok(conn)).await.is_err() {
                    break;
                }
                continue;
            };
            let tx = tx.clone();
            let ctx = Arc::clone(&ctx);
            tokio::spawn(async move {
                if let Some(stream) = crate::server::tls_handshake(acceptor, stream, peer).await {
                    let conn = Conn::new(Io::Tls(Box::new(stream)), info, permit, ctx);
                    let _ = tx.send(Ok(conn)).await;
                }
            });
        }
    });
    Ok(ReceiverStream::new(rx))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;

    #[tokio::test]
    async fn conn_drop_notifies_connections_drained_on_last_close() {
        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));
        let ctx = ServerContext::test_default(acl);
        let sem = Arc::new(Semaphore::new(2));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let (c1, s1) = tokio::join!(TcpStream::connect(addr), listener.accept());
        let (_client1, (stream1, peer1)) = (c1.unwrap(), s1.unwrap());
        let (c2, s2) = tokio::join!(TcpStream::connect(addr), listener.accept());
        let (_client2, (stream2, peer2)) = (c2.unwrap(), s2.unwrap());

        let p1 = ctx
            .try_acquire_connection(&sem, peer1, "gRPC connection")
            .unwrap();
        let p2 = ctx
            .try_acquire_connection(&sem, peer2, "gRPC connection")
            .unwrap();
        // A 3rd acquisition fails and increments connections_rejected.
        assert!(ctx
            .try_acquire_connection(&sem, peer1, "gRPC connection")
            .is_none());
        assert_eq!(ctx.connections_rejected.load(Ordering::Relaxed), 1);

        let info1 = stream1.connect_info();
        let info2 = stream2.connect_info();
        let conn1 = Conn::new(Io::Plain(stream1), info1, p1, Arc::clone(&ctx));
        let conn2 = Conn::new(Io::Plain(stream2), info2, p2, Arc::clone(&ctx));
        assert_eq!(ctx.connections_active.load(Ordering::Acquire), 2);

        let notified = ctx.connections_drained.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        // Dropping the first of two connections does not drain yet.
        drop(conn1);
        assert_eq!(ctx.connections_active.load(Ordering::Acquire), 1);

        // Dropping the last connection wakes the shutdown drain waiter immediately.
        drop(conn2);
        assert_eq!(ctx.connections_active.load(Ordering::Acquire), 0);
        tokio::time::timeout(Duration::from_millis(100), notified)
            .await
            .expect("dropping the last gRPC Conn must notify connections_drained");
    }
}
