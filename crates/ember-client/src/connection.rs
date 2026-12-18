//! Async client connection to an ember server.
//!
//! Handles connecting, sending commands as RESP3 arrays, and reading back
//! parsed frames. Works transparently over plain TCP or TLS.

use std::fmt;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::BytesMut;
use ember_protocol::parse::parse_frame;
use ember_protocol::types::Frame;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::Instant;

use crate::frame_builder;
#[cfg(feature = "tls")]
use crate::tls::TlsClientConfig;

/// Largest reply the client buffers (1 GiB), above the server's 512 MiB
/// limit on a value. Stops unbounded memory growth if the server sends a
/// reply that never completes.
const MAX_READ_BUF: usize = 1024 * 1024 * 1024;

/// Default timeout for establishing the TCP connection (and TLS handshake).
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default timeout for reading a response frame from the server.
const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Default initial buffer capacity for reads and writes (4 KiB).
const DEFAULT_BUF_CAPACITY: usize = 4096;

/// Errors that can occur during client operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    #[error("connection failed: {0}")]
    Io(#[from] io::Error),

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("server error: {0}")]
    Server(String),

    #[error("server disconnected")]
    Disconnected,

    #[error("authentication failed: {0}")]
    AuthFailed(String),

    #[error("connection timed out")]
    Timeout,

    #[error("response too large (exceeded {MAX_READ_BUF} bytes)")]
    ResponseTooLarge,

    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}

/// Configuration for establishing a [`Client`] connection.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ClientConfig {
    /// Timeout for establishing the TCP connection (and TLS handshake, if enabled).
    ///
    /// Defaults to 5 seconds.
    pub connect_timeout: Duration,

    /// Overall timeout for reading a single response frame from the server.
    ///
    /// `None` disables the read timeout (useful for blocking commands or
    /// long-running operations). Defaults to `Some(10s)`.
    pub read_timeout: Option<Duration>,

    /// Initial capacity of the internal read buffer in bytes.
    ///
    /// Larger buffers (for example 256 KiB) reduce read syscalls under heavy
    /// pipelining. Defaults to 4 KiB.
    pub read_buf_capacity: usize,

    /// Optional TLS configuration. When `None`, plain TCP is used.
    #[cfg(feature = "tls")]
    pub tls: Option<TlsClientConfig>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            read_timeout: Some(DEFAULT_READ_TIMEOUT),
            read_buf_capacity: DEFAULT_BUF_CAPACITY,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

impl ClientConfig {
    /// Creates a configuration with default timeouts and buffer sizes.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the TCP (and TLS handshake) connect timeout.
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets the per-frame read timeout (`None` disables read timeouts).
    pub fn with_read_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.read_timeout = timeout;
        self
    }

    /// Sets the initial capacity of the internal read buffer in bytes.
    pub fn with_read_buf_capacity(mut self, capacity: usize) -> Self {
        self.read_buf_capacity = capacity;
        self
    }

    /// Enables TLS using the provided configuration.
    #[cfg(feature = "tls")]
    pub fn with_tls(mut self, tls: TlsClientConfig) -> Self {
        self.tls = Some(tls);
        self
    }
}

/// Underlying transport — plain TCP or (optionally) TLS.
///
/// Centralising the dispatch here keeps the `Client` logic clean regardless
/// of which features are compiled in.
pub(crate) enum Transport {
    Tcp(TcpStream),
    #[cfg(feature = "tls")]
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for Transport {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Transport::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Transport::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Transport {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Transport::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Transport::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Transport::Tcp(s) => Pin::new(s).poll_flush(cx),
            #[cfg(feature = "tls")]
            Transport::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Transport::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            #[cfg(feature = "tls")]
            Transport::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// An async client connected to a single ember server.
///
/// Buffers reads and writes internally. Not thread-safe — use one `Client`
/// per task, or wrap in an `Arc<Mutex<_>>` if sharing is needed.
pub struct Client {
    transport: Transport,
    read_buf: BytesMut,
    write_buf: BytesMut,
    read_timeout: Option<Duration>,
    /// A read, write, or explicit disconnect left this stream unusable.
    /// Every subsequent call fails with `Disconnected` instead of returning
    /// leftover bytes for the wrong command.
    broken: bool,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let transport = match &self.transport {
            Transport::Tcp(_) => "Tcp",
            #[cfg(feature = "tls")]
            Transport::Tls(_) => "Tls",
        };
        f.debug_struct("Client")
            .field("transport", &transport)
            .field("read_buffered", &self.read_buf.len())
            .field("write_buffered", &self.write_buf.len())
            .field("read_timeout", &self.read_timeout)
            .field("broken", &self.broken)
            .finish()
    }
}

impl Client {
    /// Connects to an ember server over plain TCP using default timeouts.
    pub async fn connect(host: &str, port: u16) -> Result<Self, ClientError> {
        Self::connect_with_config(host, port, &ClientConfig::default()).await
    }

    /// Connects to an ember server with TLS using default timeouts.
    #[cfg(feature = "tls")]
    pub async fn connect_tls(
        host: &str,
        port: u16,
        tls: &TlsClientConfig,
    ) -> Result<Self, ClientError> {
        let config = ClientConfig::default().with_tls(tls.clone());
        Self::connect_with_config(host, port, &config).await
    }

    /// Connects to an ember server using the provided [`ClientConfig`].
    pub async fn connect_with_config(
        host: &str,
        port: u16,
        config: &ClientConfig,
    ) -> Result<Self, ClientError> {
        #[cfg(feature = "tls")]
        let transport = if let Some(ref tls) = config.tls {
            tokio::time::timeout(config.connect_timeout, crate::tls::connect(host, port, tls))
                .await
                .map_err(|_| ClientError::Timeout)?
                .map_err(ClientError::Io)?
        } else {
            connect_tcp(host, port, config.connect_timeout).await?
        };

        #[cfg(not(feature = "tls"))]
        let transport = connect_tcp(host, port, config.connect_timeout).await?;

        tracing::debug!(host, port, "connected to ember server");
        Ok(Self {
            transport,
            read_buf: BytesMut::with_capacity(config.read_buf_capacity),
            write_buf: BytesMut::with_capacity(DEFAULT_BUF_CAPACITY),
            read_timeout: config.read_timeout,
            broken: false,
        })
    }

    /// Updates the per-frame read timeout for subsequent commands.
    ///
    /// Pass `None` to disable read timeouts (for example before a blocking
    /// command).
    pub fn set_read_timeout(&mut self, timeout: Option<Duration>) {
        self.read_timeout = timeout;
    }

    /// Sends a command and returns the server's RESP3 response.
    ///
    /// Accepts any slice of byte-convertible arguments (`&[&str]`, `&[String]`,
    /// `&[&[u8]]`, `&[Bytes]`).
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ember_client::Client;
    /// # async fn example() -> Result<(), ember_client::ClientError> {
    /// let mut client = Client::connect("127.0.0.1", 6379).await?;
    /// let pong = client.send(&["PING"]).await?;
    /// let value = client.send(&["GET", "mykey"]).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn send<S: AsRef<[u8]>>(&mut self, args: &[S]) -> Result<Frame, ClientError> {
        self.send_frame(frame_builder::cmd_raw(args)).await
    }

    /// Writes pre-serialized RESP3 command buffers in a single coalesced write
    /// and returns one parsed [`Frame`] per command.
    ///
    /// Returns an empty `Vec` without performing I/O when `commands` is empty.
    pub async fn send_raw_batch<B: AsRef<[u8]>>(
        &mut self,
        commands: &[B],
    ) -> Result<Vec<Frame>, ClientError> {
        if commands.is_empty() {
            return Ok(Vec::new());
        }
        self.write_raw_batch(commands).await?;

        let mut results = Vec::with_capacity(commands.len());
        for _ in 0..commands.len() {
            results.push(self.read_response().await?);
        }
        Ok(results)
    }

    /// Writes pre-serialized RESP3 command buffers in a single coalesced write,
    /// then reads and discards one response frame per command.
    ///
    /// Returns the number of responses read. Propagates I/O, timeout, and
    /// protocol framing errors while avoiding the allocation of a `Vec<Frame>`
    /// (server-level `Frame::Error` replies are parsed and discarded just like
    /// other frames).
    pub async fn send_raw_batch_discard<B: AsRef<[u8]>>(
        &mut self,
        commands: &[B],
    ) -> Result<usize, ClientError> {
        if commands.is_empty() {
            return Ok(0);
        }
        self.write_raw_batch(commands).await?;

        for _ in 0..commands.len() {
            let _ = self.read_response().await?;
        }
        Ok(commands.len())
    }

    /// Sends a single pre-built frame and returns the response.
    pub(crate) async fn send_frame(&mut self, frame: Frame) -> Result<Frame, ClientError> {
        self.write_frame(frame).await?;
        self.read_response().await
    }

    /// Writes all frames in a single flush, then reads one response per frame.
    pub(crate) async fn send_batch(&mut self, frames: &[Frame]) -> Result<Vec<Frame>, ClientError> {
        self.write_buf.clear();
        for frame in frames {
            frame.serialize(&mut self.write_buf);
        }
        self.write_out().await?;

        let mut results = Vec::with_capacity(frames.len());
        for _ in 0..frames.len() {
            results.push(self.read_response().await?);
        }
        Ok(results)
    }

    /// Authenticates with the server using `AUTH password`.
    ///
    /// Returns `Ok(())` on success, or [`ClientError::AuthFailed`] if the
    /// server rejects the password.
    pub async fn auth(&mut self, password: &str) -> Result<(), ClientError> {
        let frame = frame_builder::cmd2(b"AUTH", password);
        decode_auth(self.send_frame(frame).await?)
    }

    /// Authenticates with the server using ACL credentials (`AUTH username password`).
    ///
    /// Returns `Ok(())` on success, or [`ClientError::AuthFailed`] if the
    /// server rejects the credentials.
    pub async fn auth_user(&mut self, username: &str, password: &str) -> Result<(), ClientError> {
        let frame = frame_builder::cmd3(b"AUTH", username, password);
        decode_auth(self.send_frame(frame).await?)
    }

    /// Gracefully disconnects from the server and marks the client closed.
    ///
    /// Sends `QUIT` so the server can clean up, then shuts down the transport.
    /// Errors are ignored — this is best-effort cleanup. Subsequent commands
    /// on this client fail with [`ClientError::Disconnected`].
    pub async fn disconnect(&mut self) {
        let was_broken = self.broken;
        self.broken = true;
        if !was_broken {
            let quit = frame_builder::cmd1(b"QUIT");
            self.write_buf.clear();
            quit.serialize(&mut self.write_buf);
            let _ = self.transport.write_all(&self.write_buf).await;
            let _ = self.transport.flush().await;
        }
        let _ = self.transport.shutdown().await;
        tracing::debug!("disconnected from ember server");
    }

    /// Serializes and writes a single frame without waiting for a response.
    ///
    /// Used by [`Subscriber`](crate::Subscriber) to send subscribe/unsubscribe
    /// frames before draining confirmation replies separately.
    pub(crate) async fn write_frame(&mut self, frame: Frame) -> Result<(), ClientError> {
        self.write_buf.clear();
        frame.serialize(&mut self.write_buf);
        self.write_out().await
    }

    /// Coalesces pre-serialized command slices into `write_buf` and flushes once.
    async fn write_raw_batch<B: AsRef<[u8]>>(&mut self, commands: &[B]) -> Result<(), ClientError> {
        let total_len: usize = commands.iter().map(|c| c.as_ref().len()).sum();
        self.write_buf.clear();
        self.write_buf.reserve(total_len);
        for cmd in commands {
            self.write_buf.extend_from_slice(cmd.as_ref());
        }
        self.write_out().await
    }

    /// Writes and flushes `write_buf`. A failure marks the connection broken.
    async fn write_out(&mut self) -> Result<(), ClientError> {
        if self.broken {
            return Err(ClientError::Disconnected);
        }
        let result = async {
            self.transport.write_all(&self.write_buf).await?;
            self.transport.flush().await
        }
        .await;
        if result.is_err() {
            self.broken = true;
        }
        Ok(result?)
    }

    /// Whether an earlier failure or [`disconnect`](Self::disconnect) left
    /// this connection unusable. Reconnect to keep going.
    pub fn is_broken(&self) -> bool {
        self.broken
    }

    /// Reads a complete RESP3 frame using the configured read timeout.
    pub(crate) async fn read_response(&mut self) -> Result<Frame, ClientError> {
        self.read_frame(self.read_timeout).await
    }

    /// Reads the next frame with no time limit, for a subscriber waiting for
    /// messages on a quiet channel.
    pub(crate) async fn read_message(&mut self) -> Result<Frame, ClientError> {
        self.read_frame(None).await
    }

    /// Reads one complete frame. Any failure marks the connection broken,
    /// since part of the reply may still be on its way.
    async fn read_frame(&mut self, timeout: Option<Duration>) -> Result<Frame, ClientError> {
        if self.broken {
            return Err(ClientError::Disconnected);
        }
        let result = self.try_read_frame(timeout).await;
        if result.is_err() {
            self.broken = true;
        }
        result
    }

    async fn try_read_frame(&mut self, timeout: Option<Duration>) -> Result<Frame, ClientError> {
        let mut deadline = None;
        loop {
            if !self.read_buf.is_empty() {
                match parse_frame(&self.read_buf) {
                    Ok(Some((frame, consumed))) => {
                        let _ = self.read_buf.split_to(consumed);
                        return Ok(frame);
                    }
                    Ok(None) => {
                        // incomplete frame — need more data
                    }
                    Err(e) => {
                        return Err(ClientError::Protocol(e.to_string()));
                    }
                }
            }

            if self.read_buf.len() >= MAX_READ_BUF {
                return Err(ClientError::ResponseTooLarge);
            }

            let read = self.transport.read_buf(&mut self.read_buf);
            let read_result = match timeout {
                Some(limit) => {
                    // Enforce one overall deadline for the entire frame rather
                    // than restarting the timer on each partial chunk.
                    let deadline = *deadline.get_or_insert_with(|| Instant::now() + limit);
                    tokio::time::timeout_at(deadline, read)
                        .await
                        .map_err(|_| ClientError::Timeout)?
                }
                None => read.await,
            };

            match read_result {
                Ok(0) => return Err(ClientError::Disconnected),
                Ok(_) => {}
                Err(e) => return Err(ClientError::Io(e)),
            }
        }
    }
}

async fn connect_tcp(host: &str, port: u16, timeout: Duration) -> Result<Transport, ClientError> {
    let tcp = tokio::time::timeout(timeout, TcpStream::connect((host, port)))
        .await
        .map_err(|_| ClientError::Timeout)?
        .map_err(ClientError::Io)?;
    tcp.set_nodelay(true).map_err(ClientError::Io)?;
    Ok(Transport::Tcp(tcp))
}

fn decode_auth(frame: Frame) -> Result<(), ClientError> {
    match frame {
        Frame::Simple(s) if s == "OK" => Ok(()),
        Frame::Error(e) => Err(ClientError::AuthFailed(e)),
        _ => Err(ClientError::AuthFailed(
            "unexpected response to AUTH".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use ember_protocol::types::Frame;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{Client, ClientConfig, ClientError};

    #[tokio::test]
    async fn trickle_reply_enforces_single_overall_read_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            let _ = sock.read(&mut buf).await;
            // Send 1 byte every 25 ms so per-read timeout would keep resetting,
            // while an overall 80 ms frame deadline must expire.
            for &b in b"$10\r\n0123456789\r\n" {
                if sock.write_all(&[b]).await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        });

        let cfg = ClientConfig::new().with_read_timeout(Some(Duration::from_millis(80)));
        let mut client = Client::connect_with_config("127.0.0.1", port, &cfg)
            .await
            .unwrap();

        let err = client.send(&["PING"]).await.unwrap_err();
        assert!(
            matches!(err, ClientError::Timeout),
            "expected Timeout, got {err:?}"
        );
        assert!(client.is_broken());
    }

    #[tokio::test]
    async fn disconnect_marks_client_broken_and_prevents_reuse() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            let _ = sock.read(&mut buf).await;
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        assert!(!client.is_broken());
        assert!(format!("{client:?}").contains("broken: false"));

        client.disconnect().await;
        assert!(client.is_broken());
        assert!(matches!(
            client.send(&["PING"]).await,
            Err(ClientError::Disconnected)
        ));
    }

    #[tokio::test]
    async fn send_raw_batch_and_discard_roundtrip() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            // Batch 1: 2 commands
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n");
            sock.write_all(b"+PONG\r\n+PONG\r\n").await.unwrap();
            // Batch 2: 2 commands discarded
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n");
            sock.write_all(b"+PONG\r\n-ERR ignored\r\n").await.unwrap();
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        let ping: &[u8] = b"*1\r\n$4\r\nPING\r\n";

        let frames = client.send_raw_batch(&[ping, ping]).await.unwrap();
        assert_eq!(
            frames,
            vec![Frame::Simple("PONG".into()), Frame::Simple("PONG".into())]
        );

        let count = client.send_raw_batch_discard(&[ping, ping]).await.unwrap();
        assert_eq!(count, 2);

        // Empty slices do not touch the network.
        let empty: &[&[u8]] = &[];
        assert!(client.send_raw_batch(empty).await.unwrap().is_empty());
        assert_eq!(client.send_raw_batch_discard(empty).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn send_accepts_bytes_and_auth_user_sends_username_and_password() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(
                &buf[..n],
                b"*3\r\n$4\r\nAUTH\r\n$5\r\nalice\r\n$6\r\nsecret\r\n"
            );
            sock.write_all(b"+OK\r\n").await.unwrap();

            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"*2\r\n$4\r\nECHO\r\n$2\r\n\x00\xff\r\n");
            sock.write_all(b"$2\r\n\x00\xff\r\n").await.unwrap();
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        client.auth_user("alice", "secret").await.unwrap();

        let reply = client.send(&[b"ECHO" as &[u8], b"\x00\xff"]).await.unwrap();
        assert_eq!(reply, Frame::Bulk(Bytes::from_static(b"\x00\xff")));
    }
}
