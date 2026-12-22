//! Async connection pool for [`Client`].
//!
//! Manages a bounded set of reusable connections to an ember server using
//! [`tokio::sync::Semaphore`] for concurrency bounding and a
//! [`std::sync::Mutex`]-guarded idle queue.
//!
//! # Example
//!
//! ```no_run
//! use std::time::Duration;
//! use ember_client::{Pool, PoolConfig};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), ember_client::ClientError> {
//!     let config = PoolConfig::new("127.0.0.1", 6379)
//!         .with_max_size(16)
//!         .with_acquire_timeout(Duration::from_secs(5));
//!     let pool = Pool::new(config);
//!
//!     let mut conn = pool.get().await?;
//!     conn.set("greeting", "hello").await?;
//!     let val = conn.get("greeting").await?;
//!     println!("{val:?}");
//!     // Connection returns to the pool automatically on drop.
//!     Ok(())
//! }
//! ```

use std::collections::VecDeque;
use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio::time::Instant;

use crate::connection::{Client, ClientConfig, ClientError};
#[cfg(feature = "tls")]
use crate::tls::TlsClientConfig;

/// Default maximum number of concurrent connections managed by a [`Pool`].
const DEFAULT_MAX_SIZE: usize = 16;

/// Default maximum time to wait for a connection permit when the pool is full.
const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

/// Default maximum time an idle connection may remain in the pool before being
/// discarded.
const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Configuration for an async [`Pool`].
#[derive(Clone)]
#[non_exhaustive]
pub struct PoolConfig {
    /// Server hostname or IP address.
    pub host: String,

    /// Server TCP port.
    pub port: u16,

    /// Optional ACL username for `AUTH username password`.
    ///
    /// Requires [`password`](Self::password) to also be set.
    pub username: Option<String>,

    /// Optional password for `AUTH`.
    pub password: Option<String>,

    /// Optional TLS configuration. When set, takes precedence over
    /// `client.tls`.
    #[cfg(feature = "tls")]
    pub tls: Option<TlsClientConfig>,

    /// Per-connection client configuration (connect/read/write timeouts and
    /// buffer sizing).
    pub client: ClientConfig,

    /// Maximum number of concurrent connections allowed by the pool.
    ///
    /// Values of `0` are clamped to `1`. Defaults to `16`.
    pub max_size: usize,

    /// Maximum time [`Pool::get`] waits for a connection slot when all
    /// `max_size` connections are checked out.
    ///
    /// Defaults to 5 seconds.
    pub acquire_timeout: Duration,

    /// Maximum time an idle connection may remain in the pool before being
    /// closed instead of reused. `None` disables idle expiry.
    ///
    /// Defaults to `Some(60s)`.
    pub idle_timeout: Option<Duration>,

    /// When `true`, sends a `PING` health check on idle connections before
    /// returning them from [`Pool::get`], discarding dead sockets and opening
    /// a fresh connection if needed.
    ///
    /// Defaults to `false`.
    pub test_on_checkout: bool,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 6379,
            username: None,
            password: None,
            #[cfg(feature = "tls")]
            tls: None,
            client: ClientConfig::default(),
            max_size: DEFAULT_MAX_SIZE,
            acquire_timeout: DEFAULT_ACQUIRE_TIMEOUT,
            idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            test_on_checkout: false,
        }
    }
}

impl fmt::Debug for PoolConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("PoolConfig");
        s.field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"));
        #[cfg(feature = "tls")]
        s.field("tls", &self.tls);
        s.field("client", &self.client)
            .field("max_size", &self.max_size)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("idle_timeout", &self.idle_timeout)
            .field("test_on_checkout", &self.test_on_checkout)
            .finish()
    }
}

impl PoolConfig {
    /// Creates a pool configuration targeting `host:port` with default limits
    /// and timeouts.
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            ..Self::default()
        }
    }

    /// Sets the password used for `AUTH` on newly established connections.
    pub fn with_password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(password.into());
        self
    }

    /// Sets the ACL username used together with [`with_password`](Self::with_password).
    pub fn with_username(mut self, username: impl Into<String>) -> Self {
        self.username = Some(username.into());
        self
    }

    /// Sets both ACL username and password for `AUTH username password`.
    pub fn with_credentials(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.username = Some(username.into());
        self.password = Some(password.into());
        self
    }

    /// Enables TLS for pooled connections using the provided configuration.
    #[cfg(feature = "tls")]
    pub fn with_tls(mut self, tls: TlsClientConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Sets the underlying [`ClientConfig`] applied to every pooled connection.
    pub fn with_client_config(mut self, config: ClientConfig) -> Self {
        self.client = config;
        self
    }

    /// Sets the maximum number of concurrent connections allowed by the pool.
    pub fn with_max_size(mut self, max_size: usize) -> Self {
        self.max_size = max_size;
        self
    }

    /// Sets the maximum time [`Pool::get`] waits when all connections are busy.
    pub fn with_acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = timeout;
        self
    }

    /// Sets the maximum idle duration before unused connections are closed.
    ///
    /// Accepts either a [`Duration`] or `Option<Duration>` (`None` disables
    /// idle expiration).
    pub fn with_idle_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.idle_timeout = timeout.into();
        self
    }

    /// Enables or disables `PING` health checks when checking out idle
    /// connections.
    pub fn with_test_on_checkout(mut self, enabled: bool) -> Self {
        self.test_on_checkout = enabled;
        self
    }
}

/// Point-in-time snapshot of a [`Pool`]'s capacity and utilization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PoolStatus {
    /// Total live connections currently managed by the pool (in-use + idle).
    pub size: usize,
    /// Number of idle connections ready for immediate reuse.
    pub available: usize,
    /// Maximum number of concurrent connections permitted by the pool.
    pub max_size: usize,
}

struct IdleConnection {
    client: Client,
    idle_since: Instant,
    auth_epoch: u64,
}

impl IdleConnection {
    fn is_expired(&self, timeout: Option<Duration>) -> bool {
        timeout.is_some_and(|limit| self.idle_since.elapsed() >= limit)
    }
}

struct PoolState {
    idle: VecDeque<IdleConnection>,
    open: usize,
    /// Monotonic authentication epoch incremented whenever a pooled connection
    /// receives `-NOAUTH` (e.g. after `ACL LOAD` or credential rotation).
    /// Idle connections stamped with an older epoch are evicted immediately.
    auth_epoch: u64,
}

/// Removes every idle connection stamped with an older `auth_epoch` than
/// `state.auth_epoch`, decrementing `state.open` and appending the sockets to
/// `evicted` so the caller can drop them after releasing the mutex.
fn evict_stale_idle(state: &mut PoolState, evicted: &mut Vec<Client>) {
    let current = state.auth_epoch;
    let mut kept = VecDeque::with_capacity(state.idle.len());
    while let Some(conn) = state.idle.pop_front() {
        if conn.auth_epoch < current {
            state.open -= 1;
            evicted.push(conn.client);
        } else {
            kept.push_back(conn);
        }
    }
    state.idle = kept;
}

struct PoolInner {
    config: PoolConfig,
    effective_client_config: ClientConfig,
    semaphore: Arc<Semaphore>,
    state: Mutex<PoolState>,
}

impl PoolInner {
    fn lock_state(&self) -> MutexGuard<'_, PoolState> {
        // Recover from poisoning rather than panicking inside Drop.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Advances `auth_epoch` past `failed_epoch` and retires all idle sockets
    /// authenticated in earlier epochs, dropping them outside the mutex.
    fn invalidate_auth_epoch(&self, failed_epoch: u64) {
        let mut evicted = Vec::new();
        {
            let mut state = self.lock_state();
            let next_epoch = failed_epoch.saturating_add(1);
            if state.auth_epoch < next_epoch {
                state.auth_epoch = next_epoch;
            }
            evict_stale_idle(&mut state, &mut evicted);
        }
        drop(evicted);
    }
}

/// Async connection pool for ember servers.
///
/// Cheap to clone: clones share the same underlying pool state and limits so
/// a `Pool` can be distributed across concurrent Tokio tasks.
#[derive(Clone)]
pub struct Pool {
    inner: Arc<PoolInner>,
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("config", &self.inner.config)
            .field("status", &self.status())
            .finish()
    }
}

impl Pool {
    /// Creates a new connection pool from `config`.
    ///
    /// Connections are established lazily on [`get`](Self::get). If `max_size`
    /// is `0`, it is clamped to `1`.
    pub fn new(mut config: PoolConfig) -> Self {
        config.max_size = config.max_size.max(1);

        #[cfg(feature = "tls")]
        let effective_client_config = {
            let mut cfg = config.client.clone();
            let tls_opt = config.tls.clone().or_else(|| cfg.tls.clone());
            if let Some(tls) = tls_opt {
                // Pre-build and cache the rustls config when possible so pooled
                // connects share one Arc<rustls::ClientConfig>. Errors surface
                // on `get()` if the original config was invalid.
                let prepared = tls.clone().prepare().unwrap_or(tls);
                cfg.tls = Some(prepared);
            }
            cfg
        };
        #[cfg(not(feature = "tls"))]
        let effective_client_config = config.client.clone();

        let max_size = config.max_size;
        Self {
            inner: Arc::new(PoolInner {
                config,
                effective_client_config,
                semaphore: Arc::new(Semaphore::new(max_size)),
                state: Mutex::new(PoolState {
                    idle: VecDeque::with_capacity(max_size),
                    open: 0,
                    auth_epoch: 0,
                }),
            }),
        }
    }

    /// Returns the pool's configuration.
    pub fn config(&self) -> &PoolConfig {
        &self.inner.config
    }

    /// Returns a point-in-time snapshot of the pool's utilization.
    pub fn status(&self) -> PoolStatus {
        let state = self.inner.lock_state();
        PoolStatus {
            size: state.open,
            available: state.idle.len(),
            max_size: self.inner.config.max_size,
        }
    }

    /// Acquires a healthy connection from the pool.
    ///
    /// Reuses an idle connection if one is available and unexpired (optionally
    /// verified with `PING` when [`PoolConfig::test_on_checkout`] is enabled),
    /// otherwise opens a fresh connection.
    ///
    /// Returns [`ClientError::Timeout`] if all `max_size` connections remain
    /// checked out for longer than [`PoolConfig::acquire_timeout`].
    pub async fn get(&self) -> Result<PooledClient, ClientError> {
        let permit = match Arc::clone(&self.inner.semaphore).try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => tokio::time::timeout(
                self.inner.config.acquire_timeout,
                Arc::clone(&self.inner.semaphore).acquire_owned(),
            )
            .await
            .map_err(|_| ClientError::Timeout)?
            .map_err(|_| ClientError::Disconnected)?,
            Err(TryAcquireError::Closed) => return Err(ClientError::Disconnected),
        };

        let idle_timeout = self.inner.config.idle_timeout;

        loop {
            let candidate = {
                let mut expired = Vec::new();
                let popped =
                    {
                        let mut state = self.inner.lock_state();
                        let current_epoch = state.auth_epoch;
                        while state.idle.front().is_some_and(|c| {
                            c.is_expired(idle_timeout) || c.auth_epoch < current_epoch
                        }) {
                            if let Some(conn) = state.idle.pop_front() {
                                state.open -= 1;
                                expired.push(conn);
                            }
                        }
                        // LIFO reuse keeps hot connections warm while letting excess
                        // connections age out naturally at the front of the queue.
                        state.idle.pop_back().map(|conn| (conn, current_epoch))
                    };
                // Drop expired sockets outside the mutex.
                drop(expired);
                popped
            };

            let Some((idle_conn, current_epoch)) = candidate else {
                break;
            };

            // Guard `open` before any `.await` so future cancellation during
            // `PING` cannot leak the connection count.
            let expired = idle_conn.is_expired(idle_timeout);
            let conn_epoch = idle_conn.auth_epoch;
            let stale_epoch = conn_epoch < current_epoch;
            let mut guard = OpenConnectionGuard {
                client: Some(idle_conn.client),
                inner: &self.inner,
            };

            if let Some(client) = guard.client.as_mut() {
                if client.is_broken() || client.is_auth_revoked() || expired || stale_epoch {
                    continue;
                }
                if self.inner.config.test_on_checkout {
                    if let Err(err) = client.ping().await {
                        tracing::debug!(error = %err, "discarding unhealthy idle pooled connection");
                        if client.is_auth_revoked() {
                            self.inner.invalidate_auth_epoch(conn_epoch);
                        }
                        continue;
                    }
                    if self.inner.lock_state().auth_epoch > conn_epoch {
                        continue;
                    }
                }
            }

            if let Some(client) = guard.client.take() {
                return Ok(PooledClient::new(
                    client,
                    permit,
                    Arc::clone(&self.inner),
                    conn_epoch,
                ));
            }
        }

        // Capture the pool's auth epoch before authenticating so a concurrent
        // revocation while `connect_fresh` is in flight cannot recycle a
        // pre-reload connection into the newer epoch.
        let connect_epoch = self.inner.lock_state().auth_epoch;
        let client = connect_fresh(&self.inner).await?;
        self.inner.lock_state().open += 1;
        Ok(PooledClient::new(
            client,
            permit,
            Arc::clone(&self.inner),
            connect_epoch,
        ))
    }
}

/// A connection checked out from a [`Pool`].
///
/// Implements [`Deref`] and [`DerefMut`] to [`Client`], so every typed command
/// method can be called directly. When dropped, healthy connections are
/// returned to the pool's idle queue; broken, auth-revoked, or explicitly
/// discarded connections are closed instead so dead or revoked sockets are
/// never recycled.
pub struct PooledClient {
    client: Option<Client>,
    permit: Option<OwnedSemaphorePermit>,
    inner: Arc<PoolInner>,
    auth_epoch: u64,
    discard: bool,
}

impl PooledClient {
    fn new(
        client: Client,
        permit: OwnedSemaphorePermit,
        inner: Arc<PoolInner>,
        auth_epoch: u64,
    ) -> Self {
        Self {
            client: Some(client),
            permit: Some(permit),
            inner,
            auth_epoch,
            discard: false,
        }
    }

    /// Returns `true` if the underlying connection has been poisoned by an
    /// I/O, framing, cancellation, or authentication-revocation (`NOAUTH`)
    /// error, or explicitly marked broken via [`mark_broken`](Self::mark_broken).
    pub fn is_broken(&self) -> bool {
        self.discard
            || self
                .client
                .as_ref()
                .is_none_or(|c| c.is_broken() || c.is_auth_revoked())
    }

    /// Marks this connection for disposal on drop instead of returning it to
    /// the pool.
    ///
    /// Useful when the caller leaves connection-scoped state (such as an
    /// aborted transaction) that should not be inherited by the next borrower.
    pub fn mark_broken(&mut self) {
        self.discard = true;
    }

    /// Permanently removes this [`Client`] from the pool, releasing its pool
    /// slot immediately and returning ownership to the caller.
    ///
    /// Useful before consuming the connection with [`Client::subscribe`] or
    /// [`Client::psubscribe`].
    pub fn detach(mut self) -> Client {
        let client = self
            .client
            .take()
            .expect("pooled client already detached or dropped");
        let mut evicted = Vec::new();
        {
            let mut state = self.inner.lock_state();
            if client.is_auth_revoked() {
                let next_epoch = self.auth_epoch.saturating_add(1);
                if state.auth_epoch < next_epoch {
                    state.auth_epoch = next_epoch;
                }
                evict_stale_idle(&mut state, &mut evicted);
            }
            state.open -= 1;
        }
        drop(evicted);
        drop(self.permit.take());
        client
    }
}

impl Deref for PooledClient {
    type Target = Client;

    fn deref(&self) -> &Self::Target {
        self.client
            .as_ref()
            .expect("pooled client already detached or dropped")
    }
}

impl DerefMut for PooledClient {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.client
            .as_mut()
            .expect("pooled client already detached or dropped")
    }
}

impl fmt::Debug for PooledClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PooledClient")
            .field("client", &self.client)
            .field("auth_epoch", &self.auth_epoch)
            .field("discard", &self.discard)
            .finish()
    }
}

impl Drop for PooledClient {
    fn drop(&mut self) {
        let Some(client) = self.client.take() else {
            return;
        };
        let permit = self.permit.take();

        let auth_revoked = client.is_auth_revoked();
        let discard = self.discard || client.is_broken() || auth_revoked;
        let mut evicted = Vec::new();
        {
            let mut state = self.inner.lock_state();
            if auth_revoked {
                let next_epoch = self.auth_epoch.saturating_add(1);
                if state.auth_epoch < next_epoch {
                    state.auth_epoch = next_epoch;
                }
                evict_stale_idle(&mut state, &mut evicted);
            }
            if discard || self.auth_epoch < state.auth_epoch {
                state.open -= 1;
                evicted.push(client);
            } else {
                // Stamp `idle_since` under the lock so `idle` stays ordered from
                // oldest (front) to newest (back).
                state.idle.push_back(IdleConnection {
                    client,
                    idle_since: Instant::now(),
                    auth_epoch: self.auth_epoch,
                });
            }
        }
        // Drop discarded and auth-evicted sockets outside the mutex.
        drop(evicted);
        drop(permit);
    }
}

/// Decrements `open` if a popped idle connection is discarded or cancelled
/// before being handed out as a [`PooledClient`].
struct OpenConnectionGuard<'a> {
    client: Option<Client>,
    inner: &'a PoolInner,
}

impl Drop for OpenConnectionGuard<'_> {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            self.inner.lock_state().open -= 1;
            drop(client);
        }
    }
}

async fn connect_fresh(inner: &PoolInner) -> Result<Client, ClientError> {
    if inner.config.username.is_some() && inner.config.password.is_none() {
        return Err(ClientError::InvalidArgument(
            "pool username requires a password".into(),
        ));
    }

    let mut client = Client::connect_with_config(
        &inner.config.host,
        inner.config.port,
        &inner.effective_client_config,
    )
    .await?;

    if let Some(ref password) = inner.config.password {
        let auth_res = match inner.config.username.as_deref() {
            Some(username) => client.auth_user(username, password).await,
            None => client.auth(password).await,
        };
        if let Err(err) = auth_res {
            client.disconnect().await;
            return Err(err);
        }
    }

    Ok(client)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{Pool, PoolConfig, PoolStatus};
    use crate::connection::{ClientConfig, ClientError};

    /// Spawns a tiny RESP mock server that replies `+PONG\r\n` to every read
    /// until the client disconnects, counting accepted TCP connections.
    async fn spawn_pong_server() -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_clone = Arc::clone(&accepts);

        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                accepts_clone.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    loop {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {
                                if sock.write_all(b"+PONG\r\n").await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });

        (port, accepts, handle)
    }

    #[test]
    fn config_debug_redacts_password_and_clamps_zero_max_size() {
        let cfg = PoolConfig::new("127.0.0.1", 6379)
            .with_credentials("alice", "top-secret-pw")
            .with_max_size(0)
            .with_idle_timeout(Duration::from_secs(30))
            .with_test_on_checkout(true);

        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("top-secret-pw"), "password leaked: {dbg}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(dbg.contains("alice"));

        let pool = Pool::new(cfg);
        assert_eq!(pool.status().max_size, 1);
        assert_eq!(pool.status().size, 0);
        assert_eq!(pool.status().available, 0);
    }

    #[tokio::test]
    async fn reuses_idle_connections_and_updates_status() {
        let (port, accepts, server) = spawn_pong_server().await;
        let pool = Pool::new(PoolConfig::new("127.0.0.1", port).with_max_size(4));

        assert_eq!(
            pool.status(),
            PoolStatus {
                size: 0,
                available: 0,
                max_size: 4,
            }
        );

        {
            let mut conn = pool.get().await.unwrap();
            assert_eq!(
                pool.status(),
                PoolStatus {
                    size: 1,
                    available: 0,
                    max_size: 4,
                }
            );
            conn.ping().await.unwrap();
        }

        assert_eq!(
            pool.status(),
            PoolStatus {
                size: 1,
                available: 1,
                max_size: 4,
            }
        );

        // Second checkout reuses the same TCP connection.
        {
            let mut conn = pool.get().await.unwrap();
            conn.ping().await.unwrap();
        }
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
        assert_eq!(pool.status().size, 1);
        assert_eq!(pool.status().available, 1);

        server.abort();
    }

    #[tokio::test]
    async fn acquire_timeout_fires_when_pool_exhausted() {
        let (port, _accepts, server) = spawn_pong_server().await;
        let pool = Pool::new(
            PoolConfig::new("127.0.0.1", port)
                .with_max_size(2)
                .with_acquire_timeout(Duration::from_millis(60)),
        );

        let c1 = pool.get().await.unwrap();
        let c2 = pool.get().await.unwrap();
        assert_eq!(pool.status().size, 2);
        assert_eq!(pool.status().available, 0);

        let err = pool.get().await.unwrap_err();
        assert!(
            matches!(err, ClientError::Timeout),
            "expected Timeout, got {err:?}"
        );

        // Releasing one connection unblocks subsequent checkouts.
        drop(c1);
        let mut c3 = pool.get().await.unwrap();
        c3.ping().await.unwrap();
        drop(c2);
        drop(c3);

        assert_eq!(pool.status().size, 2);
        assert_eq!(pool.status().available, 2);
        server.abort();
    }

    #[tokio::test]
    async fn broken_and_marked_connections_are_discarded_not_recycled() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_clone = Arc::clone(&accepts);

        let server = tokio::spawn(async move {
            // Connection 1: returns malformed RESP frame -> poisons client.
            let (mut s1, _) = listener.accept().await.unwrap();
            accepts_clone.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 64];
            let _ = s1.read(&mut buf).await;
            let _ = s1.write_all(b"?corrupt\r\n").await;

            // Connections 2 and 3: healthy PONG responders.
            for _ in 0..2 {
                let (mut s, _) = listener.accept().await.unwrap();
                accepts_clone.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    while s.read(&mut buf).await.unwrap_or(0) > 0 {
                        if s.write_all(b"+PONG\r\n").await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let pool = Pool::new(PoolConfig::new("127.0.0.1", port).with_max_size(1));

        // 1. Malformed reply poisons connection -> discarded on drop.
        {
            let mut c = pool.get().await.unwrap();
            assert!(matches!(c.ping().await, Err(ClientError::Protocol(_))));
            assert!(c.is_broken());
        }
        assert_eq!(pool.status().size, 0);
        assert_eq!(pool.status().available, 0);

        // 2. Next checkout opens a fresh connection; mark_broken discards it.
        {
            let mut c = pool.get().await.unwrap();
            c.ping().await.unwrap();
            assert!(!c.is_broken());
            c.mark_broken();
            assert!(c.is_broken());
        }
        assert_eq!(pool.status().size, 0);
        assert_eq!(pool.status().available, 0);

        // 3. Third checkout opens a fresh healthy connection and recycles it.
        {
            let mut c = pool.get().await.unwrap();
            c.ping().await.unwrap();
        }
        assert_eq!(accepts.load(Ordering::SeqCst), 3);
        assert_eq!(pool.status().size, 1);
        assert_eq!(pool.status().available, 1);

        server.abort();
    }

    #[tokio::test]
    async fn idle_timeout_and_test_on_checkout_replace_stale_connections() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_clone = Arc::clone(&accepts);

        let server = tokio::spawn(async move {
            // Connection 1: responds once, then closes socket silently while idle.
            let (mut s1, _) = listener.accept().await.unwrap();
            accepts_clone.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 64];
            let _ = s1.read(&mut buf).await;
            let _ = s1.write_all(b"+PONG\r\n").await;
            drop(s1);

            // Connection 2+: stay open and respond to PING.
            loop {
                let Ok((mut s, _)) = listener.accept().await else {
                    break;
                };
                accepts_clone.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    while s.read(&mut buf).await.unwrap_or(0) > 0 {
                        if s.write_all(b"+PONG\r\n").await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        // test_on_checkout detects connection 1 died while idle and transparently opens connection 2.
        let pool = Pool::new(
            PoolConfig::new("127.0.0.1", port)
                .with_max_size(2)
                .with_idle_timeout(Duration::from_millis(80))
                .with_test_on_checkout(true),
        );

        {
            let mut c = pool.get().await.unwrap();
            c.ping().await.unwrap();
        }
        // Let the server FIN arrive before checking out again.
        tokio::time::sleep(Duration::from_millis(20)).await;
        {
            let mut c = pool.get().await.unwrap();
            c.ping().await.unwrap();
        }
        assert_eq!(accepts.load(Ordering::SeqCst), 2);

        // Wait past idle_timeout -> connection 2 expires and connection 3 is opened.
        tokio::time::sleep(Duration::from_millis(100)).await;
        {
            let mut c = pool.get().await.unwrap();
            c.ping().await.unwrap();
        }
        assert_eq!(accepts.load(Ordering::SeqCst), 3);
        assert_eq!(pool.status().size, 1);
        assert_eq!(pool.status().available, 1);

        server.abort();
    }

    #[tokio::test]
    async fn detach_releases_slot_and_returns_owned_client() {
        let (port, accepts, server) = spawn_pong_server().await;
        let pool = Pool::new(PoolConfig::new("127.0.0.1", port).with_max_size(1));

        let pooled = pool.get().await.unwrap();
        assert_eq!(pool.status().size, 1);

        let mut owned = pooled.detach();
        assert_eq!(pool.status().size, 0);
        assert_eq!(pool.status().available, 0);

        // Detached client still works and pool slot is immediately available.
        owned.ping().await.unwrap();
        let mut fresh = pool.get().await.unwrap();
        fresh.ping().await.unwrap();
        assert_eq!(accepts.load(Ordering::SeqCst), 2);

        server.abort();
    }

    #[tokio::test]
    async fn pool_authenticates_new_connections_and_validates_credentials() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(
                &buf[..n],
                b"*3\r\n$4\r\nAUTH\r\n$5\r\nalice\r\n$6\r\nsecret\r\n"
            );
            sock.write_all(b"+OK\r\n").await.unwrap();
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b"+PONG\r\n").await.unwrap();
        });

        let pool = Pool::new(
            PoolConfig::new("127.0.0.1", port)
                .with_credentials("alice", "secret")
                .with_client_config(
                    ClientConfig::new().with_read_timeout(Some(Duration::from_secs(2))),
                ),
        );

        let mut conn = pool.get().await.unwrap();
        conn.ping().await.unwrap();
        drop(conn);
        server.await.unwrap();

        // Username without password fails fast with InvalidArgument.
        let bad_pool = Pool::new(PoolConfig::new("127.0.0.1", port).with_username("alice"));
        assert!(matches!(
            bad_pool.get().await,
            Err(ClientError::InvalidArgument(_))
        ));
        assert_eq!(bad_pool.status().size, 0);
    }

    #[tokio::test]
    async fn test_on_checkout_disposes_on_server_error_and_cancellation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            // Connection 1: first PING succeeds, second PING (checkout check) returns server error.
            let (mut s1, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            let _ = s1.read(&mut buf).await;
            let _ = s1.write_all(b"+PONG\r\n").await;
            let _ = s1.read(&mut buf).await;
            let _ = s1.write_all(b"-ERR unhealthy\r\n").await;

            // Connection 2: first PING succeeds, second PING (checkout check) stalls until cancelled.
            let (mut s2, _) = listener.accept().await.unwrap();
            let _ = s2.read(&mut buf).await;
            let _ = s2.write_all(b"+PONG\r\n").await;
            let _ = s2.read(&mut buf).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let pool = Pool::new(
            PoolConfig::new("127.0.0.1", port)
                .with_max_size(1)
                .with_test_on_checkout(true),
        );

        // Put connection 1 into idle pool.
        {
            let mut c = pool.get().await.unwrap();
            c.ping().await.unwrap();
        }
        assert_eq!(pool.status().size, 1);

        // Next checkout gets -ERR on PING -> discards conn 1 and opens conn 2 without leaking open count.
        {
            let mut c = pool.get().await.unwrap();
            c.ping().await.unwrap();
        }
        assert_eq!(pool.status().size, 1);
        assert_eq!(pool.status().available, 1);

        // Cancelling get() during stalled checkout PING drops OpenConnectionGuard -> size drops to 0.
        let timed_out = tokio::time::timeout(Duration::from_millis(40), pool.get()).await;
        assert!(timed_out.is_err());
        assert_eq!(pool.status().size, 0);
        assert_eq!(pool.status().available, 0);

        server.abort();
    }

    /// Spawns a mock RESP server simulating `ACL LOAD` epoch revocation:
    /// `PING` ALWAYS replies `+PONG` (matching Redis/Ember pre-auth semantics),
    /// `AUTH` stamps the connection with the server's current `server_epoch`,
    /// and `GET` returns `-NOAUTH Authentication required.` whenever a
    /// connection's stamped epoch lags `server_epoch`.
    async fn spawn_reloadable_auth_server() -> (
        u16,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server_epoch = Arc::new(AtomicUsize::new(1));
        let accepts = Arc::new(AtomicUsize::new(0));
        let epoch_clone = Arc::clone(&server_epoch);
        let accepts_clone = Arc::clone(&accepts);

        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                accepts_clone.fetch_add(1, Ordering::SeqCst);
                let server_epoch = Arc::clone(&epoch_clone);
                tokio::spawn(async move {
                    let mut conn_epoch: usize = 0;
                    let mut buf = bytes::BytesMut::with_capacity(512);
                    loop {
                        match ember_protocol::parse::parse_frame(&buf) {
                            Ok(Some((frame, consumed))) => {
                                let _ = buf.split_to(consumed);
                                let cmd = match frame {
                                    ember_protocol::types::Frame::Array(parts) => {
                                        match parts.first() {
                                            Some(ember_protocol::types::Frame::Bulk(b)) => {
                                                String::from_utf8_lossy(b).to_ascii_uppercase()
                                            }
                                            _ => String::new(),
                                        }
                                    }
                                    _ => String::new(),
                                };
                                let reply: &[u8] = match cmd.as_str() {
                                    "PING" => b"+PONG\r\n",
                                    "AUTH" => {
                                        conn_epoch = server_epoch.load(Ordering::SeqCst);
                                        b"+OK\r\n"
                                    }
                                    "QUIT" => {
                                        let _ = sock.write_all(b"+OK\r\n").await;
                                        break;
                                    }
                                    _ => {
                                        if conn_epoch == server_epoch.load(Ordering::SeqCst) {
                                            b"$2\r\nok\r\n"
                                        } else {
                                            b"-NOAUTH Authentication required.\r\n"
                                        }
                                    }
                                };
                                if sock.write_all(reply).await.is_err() {
                                    break;
                                }
                            }
                            Ok(None) => {
                                if sock.read_buf(&mut buf).await.unwrap_or(0) == 0 {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
        });

        (port, server_epoch, accepts, handle)
    }

    #[tokio::test]
    async fn noauth_discards_revoked_socket_evicts_stale_idle_and_recovers_with_fresh_auth() {
        let (port, server_epoch, accepts, server) = spawn_reloadable_auth_server().await;
        let pool = Pool::new(
            PoolConfig::new("127.0.0.1", port)
                .with_credentials("svc", "secret")
                .with_max_size(3)
                .with_test_on_checkout(true),
        );

        // Warm 3 idle connections in the pool.
        let mut c1 = pool.get().await.unwrap();
        let mut c2 = pool.get().await.unwrap();
        let mut c3 = pool.get().await.unwrap();
        assert_eq!(c1.get("k").await.unwrap().as_deref(), Some(b"ok" as &[u8]));
        assert_eq!(c2.get("k").await.unwrap().as_deref(), Some(b"ok" as &[u8]));
        assert_eq!(c3.get("k").await.unwrap().as_deref(), Some(b"ok" as &[u8]));
        drop((c1, c2, c3));
        assert_eq!(accepts.load(Ordering::SeqCst), 3);
        assert_eq!(pool.status().size, 3);
        assert_eq!(pool.status().available, 3);

        // Simulate ACL LOAD bumping server credential epoch. PING still returns PONG!
        server_epoch.store(2, Ordering::SeqCst);

        // Checkout runs test_on_checkout (PING -> PONG), then GET gets -NOAUTH.
        {
            let mut conn = pool.get().await.unwrap();
            let err = conn.get("k").await.unwrap_err();
            assert!(
                matches!(err, ClientError::Server(ref msg) if msg.starts_with("NOAUTH")),
                "expected NOAUTH, got {err:?}"
            );
            assert!(conn.is_broken());
            assert!(conn.is_auth_revoked());
        }

        // Dropping the revoked connection must discard it AND evict the other 2 stale idle sockets.
        assert_eq!(pool.status().size, 0);
        assert_eq!(pool.status().available, 0);

        // The very next checkout opens a fresh authenticated connection and succeeds immediately.
        {
            let mut conn = pool.get().await.unwrap();
            assert_eq!(
                conn.get("k").await.unwrap().as_deref(),
                Some(b"ok" as &[u8])
            );
            assert!(!conn.is_broken());
        }
        assert_eq!(accepts.load(Ordering::SeqCst), 4);
        assert_eq!(pool.status().size, 1);
        assert_eq!(pool.status().available, 1);

        server.abort();
    }

    #[tokio::test]
    async fn stale_concurrent_checkout_drop_retires_itself_without_evicting_fresh_epoch() {
        let (port, server_epoch, accepts, server) = spawn_reloadable_auth_server().await;
        let pool = Pool::new(
            PoolConfig::new("127.0.0.1", port)
                .with_credentials("svc", "secret")
                .with_max_size(3)
                .with_test_on_checkout(true),
        );

        // Check out 3 connections simultaneously before reload.
        let mut c1 = pool.get().await.unwrap();
        let mut c2 = pool.get().await.unwrap();
        let mut c3 = pool.get().await.unwrap();
        assert_eq!(accepts.load(Ordering::SeqCst), 3);

        // Simulate ACL LOAD while all 3 are checked out.
        server_epoch.store(2, Ordering::SeqCst);

        // c1 hits NOAUTH and drops -> advances pool auth_epoch to 1.
        assert!(matches!(
            c1.get("k").await,
            Err(ClientError::Server(ref msg)) if msg.starts_with("NOAUTH")
        ));
        drop(c1);
        assert_eq!(pool.status().size, 2);

        // A fresh checkout connects at epoch 1 and returns to idle.
        {
            let mut fresh = pool.get().await.unwrap();
            assert_eq!(
                fresh.get("k").await.unwrap().as_deref(),
                Some(b"ok" as &[u8])
            );
        }
        assert_eq!(accepts.load(Ordering::SeqCst), 4);
        assert_eq!(pool.status().available, 1);

        // c2 (epoch 0) also hits NOAUTH and drops: must NOT evict the healthy epoch-1 idle socket.
        assert!(matches!(
            c2.get("k").await,
            Err(ClientError::Server(ref msg)) if msg.starts_with("NOAUTH")
        ));
        drop(c2);
        assert_eq!(pool.status().available, 1);

        // c3 (epoch 0) only runs PING (never sees NOAUTH) and drops: must STILL be
        // retired because its auth_epoch < pool's current auth_epoch, leaving the
        // healthy epoch-1 socket intact.
        c3.ping().await.unwrap();
        drop(c3);
        assert_eq!(pool.status().size, 1);
        assert_eq!(pool.status().available, 1);

        // Next checkout reuses the healthy epoch-1 socket (no 5th TCP connection!).
        {
            let mut reused = pool.get().await.unwrap();
            assert_eq!(
                reused.get("k").await.unwrap().as_deref(),
                Some(b"ok" as &[u8])
            );
        }
        assert_eq!(accepts.load(Ordering::SeqCst), 4);

        server.abort();
    }
}
