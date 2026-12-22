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
        let handshake_shutdown_rx = shutdown.clone();
        let stop = crate::server::wait_shutdown(&mut shutdown);
        tokio::pin!(stop);
        while !tx.is_closed() {
            let accepted = tokio::select! {
                biased;
                _ = &mut stop => break,
                res = listener.accept() => res,
            };
            let (stream, peer) = match accepted {
                Ok(conn) => conn,
                Err(e) => {
                    warn!("gRPC accept error: {e}");
                    tokio::select! {
                        biased;
                        _ = &mut stop => break,
                        _ = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => continue,
                    }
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
                let sent = tokio::select! {
                    biased;
                    _ = &mut stop => false,
                    res = tx.send(Ok(conn)) => res.is_ok(),
                };
                if !sent {
                    break;
                }
                continue;
            };
            let tx = tx.clone();
            let ctx = Arc::clone(&ctx);
            let mut handshake_shutdown = handshake_shutdown_rx.clone();
            tokio::spawn(async move {
                let handshake_stop = crate::server::wait_shutdown(&mut handshake_shutdown);
                tokio::pin!(handshake_stop);
                let tls_stream = tokio::select! {
                    biased;
                    _ = &mut handshake_stop => None,
                    res = crate::server::tls_handshake(acceptor, stream, peer) => res,
                };
                if let Some(stream) = tls_stream {
                    let conn = Conn::new(Io::Tls(Box::new(stream)), info, permit, ctx);
                    tokio::select! {
                        biased;
                        _ = &mut handshake_stop => {}
                        _ = tx.send(Ok(conn)) => {}
                    }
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

    #[tokio::test]
    async fn wedged_tls_handshake_cancels_on_phase1_shutdown_and_releases_permit() {
        use tokio_stream::StreamExt;

        #[derive(Debug)]
        struct NoopResolver;

        impl rustls::server::ResolvesServerCert for NoopResolver {
            fn resolve(
                &self,
                _client_hello: rustls::server::ClientHello<'_>,
            ) -> Option<Arc<rustls::sign::CertifiedKey>> {
                None
            }
        }

        let tls_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(NoopResolver));
        let acceptor = TlsAcceptor::from(Arc::new(tls_cfg));

        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx = ServerContext::test_with_shutdown(acl, shutdown_rx.clone(), shard_shutdown_rx);
        let sem = Arc::new(Semaphore::new(1));

        // Reserve an ephemeral port and bind the gRPC listener to it.
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);

        let mut incoming_stream = incoming(
            addr,
            Some(acceptor),
            Arc::clone(&sem),
            Arc::clone(&ctx),
            shutdown_rx,
        )
        .await
        .unwrap();

        // Connect a raw TCP socket that never sends a TLS ClientHello so the
        // spawned handshake task wedges holding the sole maxclients permit.
        let _wedged_client = TcpStream::connect(addr).await.unwrap();
        let wait_permit = async {
            while sem.available_permits() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(1), wait_permit)
            .await
            .expect("wedged TLS client never acquired a maxclients permit");

        // Firing phase-1 shutdown must cancel the handshake immediately,
        // releasing the semaphore permit and closing the incoming stream well
        // below the 10-second handshake timeout.
        shutdown_tx.send(true).unwrap();

        let wait_release = async {
            while sem.available_permits() != 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(1), wait_release)
            .await
            .expect("wedged TLS handshake did not release maxclients permit on shutdown");

        let end = tokio::time::timeout(Duration::from_secs(1), incoming_stream.next())
            .await
            .expect("gRPC incoming stream stalled after phase-1 shutdown");
        assert!(end.is_none());
    }
}
