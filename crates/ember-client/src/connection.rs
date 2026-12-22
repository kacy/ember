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

/// Default maximum number of bytes buffered while reading a single response
/// frame (64 MiB), matching the server's default `max_buf_size`. Stops
/// unbounded memory growth if the server sends a reply that never completes.
const DEFAULT_MAX_READ_BUF: usize = 64 * 1024 * 1024;

/// Maximum buffer capacity retained across requests (1 MiB). Once an oversized
/// read or write buffer drains back down, it is replaced with a fresh default
/// buffer so a single large payload does not permanently pin memory.
const RETAINED_BUF_MAX: usize = 1024 * 1024;

/// Default timeout for establishing the TCP connection (and TLS handshake).
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default timeout for reading a response frame from the server.
const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Default timeout for writing and flushing a request to the server.
const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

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

    #[error("response too large (exceeded max read buffer limit)")]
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

    /// Overall timeout for writing and flushing a request (or batch) to the server.
    ///
    /// `None` disables the write timeout. Defaults to `Some(30s)`.
    pub write_timeout: Option<Duration>,

    /// Initial capacity of the internal read buffer in bytes.
    ///
    /// Larger buffers (for example 256 KiB) reduce read syscalls under heavy
    /// pipelining. Defaults to 4 KiB.
    pub read_buf_capacity: usize,

    /// Maximum number of bytes buffered while reading a single response frame.
    ///
    /// Replies larger than this cap fail with [`ClientError::ResponseTooLarge`]
    /// and mark the connection broken. Defaults to 64 MiB.
    pub max_read_buf: usize,

    /// Optional TLS configuration. When `None`, plain TCP is used.
    #[cfg(feature = "tls")]
    pub tls: Option<TlsClientConfig>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            read_timeout: Some(DEFAULT_READ_TIMEOUT),
            write_timeout: Some(DEFAULT_WRITE_TIMEOUT),
            read_buf_capacity: DEFAULT_BUF_CAPACITY,
            max_read_buf: DEFAULT_MAX_READ_BUF,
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

    /// Sets the per-request write timeout (`None` disables write timeouts).
    pub fn with_write_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.write_timeout = timeout;
        self
    }

    /// Sets the initial capacity of the internal read buffer in bytes.
    pub fn with_read_buf_capacity(mut self, capacity: usize) -> Self {
        self.read_buf_capacity = capacity;
        self
    }

    /// Sets the maximum read buffer size in bytes.
    ///
    /// Replies exceeding this limit fail with [`ClientError::ResponseTooLarge`].
    pub fn with_max_read_buf(mut self, max_bytes: usize) -> Self {
        self.max_read_buf = max_bytes;
        self
    }

    /// Enables TLS using the provided configuration.
    #[cfg(feature = "tls")]
    pub fn with_tls(mut self, tls: TlsClientConfig) -> Self {
        self.tls = Some(tls);
        self
    }
}

/// Underlying transport: plain TCP or (optionally) TLS.
///
/// Centralizing the dispatch here keeps the `Client` logic clean regardless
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
/// Buffers reads and writes internally. Not thread-safe: use one `Client`
/// per task, or wrap in an `Arc<Mutex<_>>` if sharing is needed.
pub struct Client {
    transport: Transport,
    read_buf: BytesMut,
    write_buf: BytesMut,
    read_buf_capacity: usize,
    /// Set once `read_buf` grows past the retention limit. `BytesMut::split_to`
    /// reduces `.capacity()` on the remaining slice while pinning the oversized
    /// backing allocation until `read_buf` is replaced with a fresh buffer.
    read_buf_oversized: bool,
    max_read_buf: usize,
    read_timeout: Option<Duration>,
    write_timeout: Option<Duration>,
    /// A read, write, cancelled exchange, or explicit disconnect left this
    /// stream unusable. Every subsequent call fails with `Disconnected`
    /// instead of returning leftover bytes for the wrong command.
    broken: bool,
    /// Set when the server rejects a command with a `-NOAUTH` error (for
    /// example after `ACL LOAD` or credential rotation). A standalone client
    /// may re-authenticate with [`auth`](Self::auth) / [`auth_user`](Self::auth_user),
    /// while [`Pool`](crate::Pool) discards auth-revoked connections and
    /// retires stale idle sockets immediately.
    auth_revoked: bool,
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
            .field("write_timeout", &self.write_timeout)
            .field("max_read_buf", &self.max_read_buf)
            .field("broken", &self.broken)
            .field("auth_revoked", &self.auth_revoked)
            .finish()
    }
}

/// Poisons `client.broken` for the entire duration of an I/O exchange.
///
/// Created via [`Client::begin_exchange`], which rejects already-broken
/// connections and sets `broken = true` before any `.await`. If the future is
/// dropped mid-`.await` (e.g., via `tokio::select!` or `tokio::time::timeout`)
/// or returns an error before [`commit`](Self::commit) is called, the
/// connection stays permanently broken rather than returning desynced bytes to
/// later callers.
pub(crate) struct ExchangeGuard<'a> {
    client: &'a mut Client,
}

impl<'a> ExchangeGuard<'a> {
    fn start(client: &'a mut Client) -> Result<Self, ClientError> {
        if client.broken {
            return Err(ClientError::Disconnected);
        }
        client.broken = true;
        Ok(Self { client })
    }

    /// Marks the exchange cleanly completed and restores `broken = false`.
    pub(crate) fn commit(self) {
        self.client.broken = false;
    }

    /// Serializes and writes a single frame into the transport.
    pub(crate) async fn write_frame(&mut self, frame: Frame) -> Result<(), ClientError> {
        self.client.write_buf.clear();
        frame.serialize(&mut self.client.write_buf);
        self.write_out().await
    }

    /// Serializes and writes a slice of frames in a single coalesced flush.
    async fn write_frames(&mut self, frames: &[Frame]) -> Result<(), ClientError> {
        self.client.write_buf.clear();
        for frame in frames {
            frame.serialize(&mut self.client.write_buf);
        }
        self.write_out().await
    }

    /// Coalesces pre-serialized command slices into `write_buf` and flushes once.
    async fn write_raw_batch<B: AsRef<[u8]>>(&mut self, commands: &[B]) -> Result<(), ClientError> {
        let total_len: usize = commands.iter().map(|c| c.as_ref().len()).sum();
        self.client.write_buf.clear();
        self.client.write_buf.reserve(total_len);
        for cmd in commands {
            self.client.write_buf.extend_from_slice(cmd.as_ref());
        }
        self.write_out().await
    }

    /// Writes and flushes `write_buf` under `write_timeout`, then shrinks any
    /// oversized write buffer.
    async fn write_out(&mut self) -> Result<(), ClientError> {
        let write_op = async {
            self.client
                .transport
                .write_all(&self.client.write_buf)
                .await?;
            self.client.transport.flush().await
        };
        let result = match self.client.write_timeout {
            Some(limit) => tokio::time::timeout(limit, write_op)
                .await
                .map_err(|_| ClientError::Timeout)
                .and_then(|r| r.map_err(ClientError::Io)),
            None => write_op.await.map_err(ClientError::Io),
        };
        self.client.write_buf.clear();
        self.client.shrink_write_buf();
        result
    }

    /// Reads one complete RESP3 frame using the configured read timeout.
    pub(crate) async fn read_response(&mut self) -> Result<Frame, ClientError> {
        self.read_frame(self.client.read_timeout).await
    }

    /// Reads `count` sequential RESP3 response frames using the configured read timeout.
    async fn read_responses(&mut self, count: usize) -> Result<Vec<Frame>, ClientError> {
        let mut results = Vec::with_capacity(count);
        for _ in 0..count {
            results.push(self.read_response().await?);
        }
        Ok(results)
    }

    /// Reads the next frame with no time limit, for a subscriber waiting for
    /// messages on a quiet channel.
    pub(crate) async fn read_message(&mut self) -> Result<Frame, ClientError> {
        self.read_frame(None).await
    }

    async fn read_frame(&mut self, timeout: Option<Duration>) -> Result<Frame, ClientError> {
        let mut deadline = None;
        loop {
            if !self.client.read_buf.is_empty() {
                match parse_frame(&self.client.read_buf) {
                    Ok(Some((frame, consumed))) => {
                        if consumed > self.client.max_read_buf {
                            return Err(ClientError::ResponseTooLarge);
                        }
                        self.client.note_read_buf_capacity();
                        let _ = self.client.read_buf.split_to(consumed);
                        self.client.shrink_read_buf();
                        if frame_has_noauth(&frame) {
                            self.client.auth_revoked = true;
                        }
                        return Ok(frame);
                    }
                    Ok(None) => {
                        // Incomplete frame; need more data.
                    }
                    Err(e) => {
                        return Err(ClientError::Protocol(e.to_string()));
                    }
                }
            }

            if self.client.read_buf.len() >= self.client.max_read_buf {
                return Err(ClientError::ResponseTooLarge);
            }

            let read = self.client.transport.read_buf(&mut self.client.read_buf);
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

        let initial_read_cap = config.read_buf_capacity.min(config.max_read_buf);
        tracing::debug!(host, port, "connected to ember server");
        Ok(Self {
            transport,
            read_buf: BytesMut::with_capacity(initial_read_cap),
            write_buf: BytesMut::with_capacity(DEFAULT_BUF_CAPACITY),
            read_buf_capacity: initial_read_cap,
            read_buf_oversized: false,
            max_read_buf: config.max_read_buf,
            read_timeout: config.read_timeout,
            write_timeout: config.write_timeout,
            broken: false,
            auth_revoked: false,
        })
    }

    /// Updates the per-frame read timeout for subsequent commands.
    ///
    /// Pass `None` to disable read timeouts (for example before a blocking
    /// command).
    pub fn set_read_timeout(&mut self, timeout: Option<Duration>) {
        self.read_timeout = timeout;
    }

    /// Updates the per-request write timeout for subsequent commands.
    ///
    /// Pass `None` to disable write timeouts.
    pub fn set_write_timeout(&mut self, timeout: Option<Duration>) {
        self.write_timeout = timeout;
    }

    /// Begins a cancellation-safe I/O exchange on this connection.
    pub(crate) fn begin_exchange(&mut self) -> Result<ExchangeGuard<'_>, ClientError> {
        ExchangeGuard::start(self)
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
        let mut tx = self.begin_exchange()?;
        tx.write_raw_batch(commands).await?;
        let results = tx.read_responses(commands.len()).await?;
        tx.commit();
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
        let mut tx = self.begin_exchange()?;
        tx.write_raw_batch(commands).await?;

        for _ in 0..commands.len() {
            let _ = tx.read_response().await?;
        }
        tx.commit();
        Ok(commands.len())
    }

    /// Sends a single pre-built frame and returns the response.
    pub(crate) async fn send_frame(&mut self, frame: Frame) -> Result<Frame, ClientError> {
        let mut tx = self.begin_exchange()?;
        tx.write_frame(frame).await?;
        let response = tx.read_response().await?;
        tx.commit();
        Ok(response)
    }

    /// Writes all frames in a single flush, then reads one response per frame.
    pub(crate) async fn send_batch(&mut self, frames: &[Frame]) -> Result<Vec<Frame>, ClientError> {
        if frames.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = self.begin_exchange()?;
        tx.write_frames(frames).await?;
        let results = tx.read_responses(frames.len()).await?;
        tx.commit();
        Ok(results)
    }

    /// Authenticates with the server using `AUTH password`.
    ///
    /// Returns `Ok(())` on success, or [`ClientError::AuthFailed`] if the
    /// server rejects the password.
    pub async fn auth(&mut self, password: &str) -> Result<(), ClientError> {
        let frame = frame_builder::cmd2(b"AUTH", password);
        let res = decode_auth(self.send_frame(frame).await?);
        if res.is_ok() {
            self.auth_revoked = false;
        }
        res
    }

    /// Authenticates with the server using ACL credentials (`AUTH username password`).
    ///
    /// Returns `Ok(())` on success, or [`ClientError::AuthFailed`] if the
    /// server rejects the credentials.
    pub async fn auth_user(&mut self, username: &str, password: &str) -> Result<(), ClientError> {
        let frame = frame_builder::cmd3(b"AUTH", username, password);
        let res = decode_auth(self.send_frame(frame).await?);
        if res.is_ok() {
            self.auth_revoked = false;
        }
        res
    }

    /// Gracefully disconnects from the server and marks the client closed.
    ///
    /// Sends `QUIT` so the server can clean up, then shuts down the transport.
    /// Bounded by `write_timeout` so a blackholed server cannot hang cleanup.
    /// Errors are ignored because this is best-effort cleanup. Subsequent commands
    /// on this client fail with [`ClientError::Disconnected`].
    pub async fn disconnect(&mut self) {
        let was_broken = self.broken;
        self.broken = true;
        let cleanup = async {
            if !was_broken {
                let quit = frame_builder::cmd1(b"QUIT");
                self.write_buf.clear();
                quit.serialize(&mut self.write_buf);
                if self.transport.write_all(&self.write_buf).await.is_ok() {
                    let _ = self.transport.flush().await;
                }
            }
            let _ = self.transport.shutdown().await;
        };
        match self.write_timeout {
            Some(limit) => {
                let _ = tokio::time::timeout(limit, cleanup).await;
            }
            None => cleanup.await,
        }
        self.write_buf = BytesMut::new();
        self.read_buf = BytesMut::new();
        self.read_buf_oversized = false;
        tracing::debug!("disconnected from ember server");
    }

    /// Whether an earlier failure, cancelled I/O exchange, or
    /// [`disconnect`](Self::disconnect) left this connection unusable.
    /// Reconnect to keep going.
    pub fn is_broken(&self) -> bool {
        self.broken
    }

    /// Whether the server rejected a command on this connection with `-NOAUTH`
    /// (for example after `ACL LOAD` or credential rotation).
    ///
    /// Cleared automatically if [`auth`](Self::auth) or
    /// [`auth_user`](Self::auth_user) subsequently succeeds.
    pub fn is_auth_revoked(&self) -> bool {
        self.auth_revoked
    }

    fn note_read_buf_capacity(&mut self) {
        if self.read_buf.capacity() > RETAINED_BUF_MAX.max(self.read_buf_capacity) {
            self.read_buf_oversized = true;
        }
    }

    fn shrink_read_buf(&mut self) {
        if self.read_buf_oversized && self.read_buf.len() <= self.read_buf_capacity {
            let mut fresh = BytesMut::with_capacity(self.read_buf_capacity);
            fresh.extend_from_slice(&self.read_buf);
            self.read_buf = fresh;
            self.read_buf_oversized = false;
        }
    }

    fn shrink_write_buf(&mut self) {
        if self.write_buf.is_empty() && self.write_buf.capacity() > RETAINED_BUF_MAX {
            self.write_buf = BytesMut::with_capacity(DEFAULT_BUF_CAPACITY);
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

/// Returns `true` if `msg` is a RESP `NOAUTH` error message (exact `"NOAUTH"`
/// or `"NOAUTH ..."`).
fn is_noauth_error(msg: &str) -> bool {
    msg == "NOAUTH"
        || msg
            .strip_prefix("NOAUTH")
            .is_some_and(|rest| rest.starts_with(char::is_whitespace))
}

/// Returns `true` if `frame` is a `NOAUTH` error or an array (such as a
/// `MULTI`/`EXEC` reply) containing one.
fn frame_has_noauth(frame: &Frame) -> bool {
    match frame {
        Frame::Error(msg) => is_noauth_error(msg),
        Frame::Array(items) => items.iter().any(frame_has_noauth),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use ember_protocol::types::Frame;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{
        Client, ClientConfig, ClientError, DEFAULT_BUF_CAPACITY, DEFAULT_MAX_READ_BUF,
        DEFAULT_WRITE_TIMEOUT, RETAINED_BUF_MAX,
    };
    use crate::Pipeline;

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

    #[test]
    fn client_config_defaults_and_builders() {
        let defaults = ClientConfig::default();
        assert_eq!(defaults.write_timeout, Some(DEFAULT_WRITE_TIMEOUT));
        assert_eq!(defaults.write_timeout, Some(Duration::from_secs(30)));
        assert_eq!(defaults.max_read_buf, DEFAULT_MAX_READ_BUF);
        assert_eq!(defaults.max_read_buf, 64 * 1024 * 1024);

        let custom = ClientConfig::new()
            .with_write_timeout(Some(Duration::from_secs(2)))
            .with_max_read_buf(8192);
        assert_eq!(custom.write_timeout, Some(Duration::from_secs(2)));
        assert_eq!(custom.max_read_buf, 8192);
    }

    #[tokio::test]
    async fn cancelling_send_mid_read_marks_client_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            let _ = sock.read(&mut buf).await;
            // Reply arrives after the caller cancels its future.
            tokio::time::sleep(Duration::from_millis(80)).await;
            let _ = sock.write_all(b"+PONG\r\n").await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        assert!(!client.is_broken());

        let cancelled =
            tokio::time::timeout(Duration::from_millis(25), client.send(&["PING"])).await;
        assert!(cancelled.is_err(), "expected caller timeout to drop future");
        assert!(client.is_broken());

        // Even after the late reply lands on the socket, the connection stays broken.
        tokio::time::sleep(Duration::from_millis(90)).await;
        assert!(matches!(
            client.send(&["PING"]).await,
            Err(ClientError::Disconnected)
        ));
        server.abort();
    }

    #[tokio::test]
    async fn cancelling_pipeline_mid_batch_marks_client_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 128];
            let _ = sock.read(&mut buf).await;
            // Only send 1 of 2 expected replies, then stall.
            sock.write_all(b"+PONG\r\n").await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        let cancelled = tokio::time::timeout(
            Duration::from_millis(30),
            client.execute_pipeline(Pipeline::new().ping().ping()),
        )
        .await;
        assert!(cancelled.is_err());
        assert!(client.is_broken());
        assert!(matches!(
            client.send(&["PING"]).await,
            Err(ClientError::Disconnected)
        ));
        server.abort();
    }

    #[tokio::test]
    async fn cancelling_raw_batch_and_discard_mid_batch_marks_client_broken() {
        for discard in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();

            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 128];
                let _ = sock.read(&mut buf).await;
                sock.write_all(b"+PONG\r\n").await.unwrap();
                tokio::time::sleep(Duration::from_secs(5)).await;
            });

            let mut client = Client::connect("127.0.0.1", port).await.unwrap();
            let ping: &[u8] = b"*1\r\n$4\r\nPING\r\n";

            let cancelled = if discard {
                tokio::time::timeout(
                    Duration::from_millis(30),
                    client.send_raw_batch_discard(&[ping, ping]),
                )
                .await
                .is_err()
            } else {
                tokio::time::timeout(
                    Duration::from_millis(30),
                    client.send_raw_batch(&[ping, ping]),
                )
                .await
                .is_err()
            };
            assert!(cancelled);
            assert!(client.is_broken());
            assert!(matches!(
                client.send(&["PING"]).await,
                Err(ClientError::Disconnected)
            ));
            server.abort();
        }
    }

    #[tokio::test]
    async fn cancelling_auth_mid_read_marks_client_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 128];
            let _ = sock.read(&mut buf).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        let cancelled =
            tokio::time::timeout(Duration::from_millis(25), client.auth("secret")).await;
        assert!(cancelled.is_err());
        assert!(client.is_broken());
        assert!(matches!(
            client.auth("secret").await,
            Err(ClientError::Disconnected)
        ));
        server.abort();
    }

    #[tokio::test]
    async fn cancelling_mid_write_marks_client_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        // Accept and never read so loopback TCP buffers fill and write_all suspends.
        let server = tokio::spawn(async move {
            let (_sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let cfg = ClientConfig::new().with_write_timeout(None);
        let mut client = Client::connect_with_config("127.0.0.1", port, &cfg)
            .await
            .unwrap();
        let big = vec![b'x'; 32 * 1024 * 1024];

        let cancelled = tokio::time::timeout(
            Duration::from_millis(40),
            client.send(&[b"SET" as &[u8], b"k", &big]),
        )
        .await;
        assert!(
            cancelled.is_err(),
            "expected write to block until cancelled"
        );
        assert!(client.is_broken());
        assert!(matches!(
            client.send(&["PING"]).await,
            Err(ClientError::Disconnected)
        ));
        server.abort();
    }

    #[tokio::test]
    async fn write_timeout_aborts_stalled_write_and_marks_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        // Accept and never read so the client's write blocks until write_timeout fires.
        let server = tokio::spawn(async move {
            let (_sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let cfg = ClientConfig::new().with_write_timeout(Some(Duration::from_millis(50)));
        let mut client = Client::connect_with_config("127.0.0.1", port, &cfg)
            .await
            .unwrap();
        let big = vec![b'y'; 32 * 1024 * 1024];

        let err = client
            .send(&[b"SET" as &[u8], b"k", &big])
            .await
            .unwrap_err();
        assert!(
            matches!(err, ClientError::Timeout),
            "expected Timeout, got {err:?}"
        );
        assert!(client.is_broken());
        server.abort();
    }

    #[tokio::test]
    async fn disconnect_enforces_write_timeout_when_peer_stalls() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (_sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        client.set_write_timeout(Some(Duration::from_millis(50)));

        // Fill the loopback socket buffers so QUIT's write_all blocks until write_timeout fires.
        let chunk = vec![0u8; 64 * 1024];
        match &client.transport {
            super::Transport::Tcp(tcp) => loop {
                match tcp.try_write(&chunk) {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("unexpected try_write error: {e}"),
                }
            },
            #[cfg(feature = "tls")]
            super::Transport::Tls(_) => unreachable!("expected plain TCP transport"),
        }

        let started = tokio::time::Instant::now();
        client.disconnect().await;
        assert!(client.is_broken());
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "disconnect took {:?}, write_timeout did not fire",
            started.elapsed()
        );
        server.abort();
    }

    #[tokio::test]
    async fn max_read_buf_rejects_oversized_response_and_allows_exact_fit() {
        // 1. Oversized incomplete/complete frame fails with ResponseTooLarge.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            let _ = sock.read(&mut buf).await;
            let payload = vec![b'a'; 128];
            let mut resp = format!("${}\r\n", payload.len()).into_bytes();
            resp.extend_from_slice(&payload);
            resp.extend_from_slice(b"\r\n");
            let _ = sock.write_all(&resp).await;
        });

        let cfg = ClientConfig::new().with_max_read_buf(64);
        let mut client = Client::connect_with_config("127.0.0.1", port, &cfg)
            .await
            .unwrap();
        let err = client.send(&["GET", "big"]).await.unwrap_err();
        assert!(
            matches!(err, ClientError::ResponseTooLarge),
            "expected ResponseTooLarge, got {err:?}"
        );
        assert!(client.is_broken());
        server.abort();

        // 2. Frame of exact size == max_read_buf succeeds.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // "$57\r\n" (5) + 57 bytes + "\r\n" (2) = 64 bytes exact.
        let exact_body = vec![b'z'; 57];
        let exact_body_clone = exact_body.clone();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            let _ = sock.read(&mut buf).await;
            let mut resp = b"$57\r\n".to_vec();
            resp.extend_from_slice(&exact_body_clone);
            resp.extend_from_slice(b"\r\n");
            assert_eq!(resp.len(), 64);
            sock.write_all(&resp).await.unwrap();
        });

        let cfg = ClientConfig::new().with_max_read_buf(64);
        let mut client = Client::connect_with_config("127.0.0.1", port, &cfg)
            .await
            .unwrap();
        let reply = client.send(&["GET", "exact"]).await.unwrap();
        assert_eq!(reply, Frame::Bulk(Bytes::from(exact_body)));
        assert!(!client.is_broken());
    }

    #[tokio::test]
    async fn large_request_and_reply_shrink_internal_buffers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let payload_len = RETAINED_BUF_MAX + 256 * 1024; // 1.25 MiB (> 1 MiB threshold)
        let server_reply_len = payload_len;

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            // Drain the complete SET RESP frame before replying so trailing
            // bytes of request 1 cannot trigger reply 2 early on smaller TCP
            // loopback windows (macOS).
            let mut received = Vec::new();
            let mut chunk = vec![0u8; 64 * 1024];
            loop {
                if let Ok(Some((_, consumed))) = ember_protocol::parse_frame(&received) {
                    received.drain(..consumed);
                    break;
                }
                let n = sock.read(&mut chunk).await.unwrap();
                assert!(n > 0, "unexpected EOF while reading SET request");
                received.extend_from_slice(&chunk[..n]);
            }
            // Reply with a 1.25 MiB bulk string.
            let mut resp = format!("${server_reply_len}\r\n").into_bytes();
            resp.resize(resp.len() + server_reply_len, b'r');
            resp.extend_from_slice(b"\r\n");
            sock.write_all(&resp).await.unwrap();

            // Second pipelined test: wait for both PINGs before replying with a
            // large reply + trailing small reply in one burst.
            let mut pings_seen = 0;
            while pings_seen < 2 {
                while let Ok(Some((_, consumed))) = ember_protocol::parse_frame(&received) {
                    received.drain(..consumed);
                    pings_seen += 1;
                }
                if pings_seen >= 2 {
                    break;
                }
                let n = sock.read(&mut chunk).await.unwrap();
                assert!(n > 0, "unexpected EOF while reading pipelined PINGs");
                received.extend_from_slice(&chunk[..n]);
            }
            resp.extend_from_slice(b"+PONG\r\n");
            sock.write_all(&resp).await.unwrap();
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        let big_val = vec![b'w'; payload_len];
        let reply = client
            .send(&[b"SET" as &[u8], b"k", &big_val])
            .await
            .unwrap();
        match reply {
            Frame::Bulk(b) => assert_eq!(b.len(), payload_len),
            other => panic!("expected Bulk, got {other:?}"),
        }

        // Both buffers should have shrunk back down to default capacity.
        assert!(
            client.write_buf.capacity() <= DEFAULT_BUF_CAPACITY,
            "write_buf capacity not shrunk: {}",
            client.write_buf.capacity()
        );
        assert!(
            client.read_buf.capacity() <= DEFAULT_BUF_CAPACITY,
            "read_buf capacity not shrunk: {}",
            client.read_buf.capacity()
        );

        // Now verify pipelined large frame + trailing small frame also shrinks read_buf.
        let frames = client
            .execute_pipeline(Pipeline::new().ping().ping())
            .await
            .unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[1], Frame::Simple("PONG".into()));
        assert!(
            client.read_buf.capacity() <= DEFAULT_BUF_CAPACITY,
            "read_buf capacity not shrunk after pipelined large frame: {}",
            client.read_buf.capacity()
        );
    }

    #[tokio::test]
    async fn noauth_server_error_marks_auth_revoked_and_successful_auth_clears_it() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            // 1. Non-NOAUTH server error does not set auth_revoked.
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b"-WRONGTYPE Operation against wrong kind\r\n")
                .await
                .unwrap();
            // 2. NOAUTH marks auth_revoked without breaking the transport stream.
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b"-NOAUTH Authentication required.\r\n")
                .await
                .unwrap();
            // 3. Successful AUTH clears auth_revoked.
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b"+OK\r\n").await.unwrap();
            // 4. Pipeline containing a NOAUTH reply also sets auth_revoked.
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b"+PONG\r\n-NOAUTH Authentication required.\r\n")
                .await
                .unwrap();
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        assert!(!client.is_auth_revoked());
        assert!(!client.is_broken());

        assert!(matches!(
            client.get("k").await,
            Err(ClientError::Server(ref msg)) if msg.starts_with("WRONGTYPE")
        ));
        assert!(!client.is_auth_revoked());

        assert!(matches!(
            client.get("k").await,
            Err(ClientError::Server(ref msg)) if msg.starts_with("NOAUTH")
        ));
        assert!(client.is_auth_revoked());
        assert!(!client.is_broken());

        client.auth("secret").await.unwrap();
        assert!(!client.is_auth_revoked());

        let frames = client
            .execute_pipeline(Pipeline::new().ping().get("k"))
            .await
            .unwrap();
        assert_eq!(frames.len(), 2);
        assert!(client.is_auth_revoked());
    }
}
