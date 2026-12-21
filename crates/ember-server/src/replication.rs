//! Replication stream: primary → replica data sync.
//!
//! The primary side (`ReplicationServer`) accepts TCP connections from
//! replicas and streams all mutations as `AofRecord` frames after an
//! initial full-sync snapshot. The replica side (`ReplicationClient`)
//! connects, loads the snapshot, and applies incremental records.
//!
//! # Wire protocol
//!
//! All integers are little-endian.
//!
//! ```text
//! // Replica → primary (handshake request):
//! [version: 1B][num_shards: 2B][replica_nonce: 16B]
//!
//! // Primary → replica (handshake response):
//! [version: 1B][num_shards: 2B][primary_id_len: 1B][primary_id: N bytes]
//! [status: 1B]   (0 = ok, 1 = shard count mismatch)
//!
//! // Authentication (if status = 0). a tag is the HMAC of the role's
//! // label and the other side's nonce with the cluster secret, or zeros
//! // without one:
//! // primary → replica: [primary_nonce: 16B][primary tag: 32B]
//! // replica → primary: [replica tag: 32B]  (sent once the primary's tag checks out)
//! // primary → replica: [status: 1B] (0 = ok, 2 = authentication failed)
//!
//! // For each shard (if status = 0):
//! [MSG_SHARD_SYNC: 1B][shard_id: 2B][snapshot_len: 4B][snapshot_bytes]
//! [MSG_SHARD_OFFSET: 1B][shard_id: 2B][offset: 8B]
//!
//! // Incremental records (unbounded stream):
//! [MSG_RECORD: 1B][shard_id: 2B][offset: 8B][record_len: 4B][record_bytes]
//!
//! // Replica → primary, after loading the snapshots and after applying
//! // records. offset is the newest one applied on that shard:
//! [MSG_ACK: 1B][shard_id: 2B][offset: 8B]
//!
//! // When the replica falls too far behind (see REPLICA_QUEUE_LIMIT):
//! [MSG_RESYNC: 1B]    primary closes the connection; replica reconnects
//!
//! // Primary → replica after HEARTBEAT_INTERVAL with nothing to send, and
//! // the replica's answer:
//! [MSG_PING: 1B]
//! ```
//!
//! Either side drops a connection on which a read or write waits longer
//! than REPL_TIMEOUT, and the primary drops a replica that hasn't finished
//! the handshake within HANDSHAKE_TIMEOUT.
//!
//! Offsets count replication records per shard. A snapshot's offset is the
//! last record it contains, so the replica skips records at or below it.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use ember_cluster::{ClusterSecret, NodeId};
use ember_core::{Engine, ShardRequest, ShardResponse};
use ember_persistence::aof::AofRecord;
use ember_persistence::snapshot;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, watch, Notify, Semaphore};
use tracing::{debug, error, info, warn};

use crate::server::ACCEPT_ERROR_BACKOFF;
use crate::write_timeout::IdleTimeout;

// -- protocol constants --

/// Version 3 authenticates both sides and adds heartbeats. Version 4 sends
/// the protobuf schemas at the start of a full sync.
const REPL_VERSION: u8 = 4;
const STATUS_OK: u8 = 0;
const STATUS_SHARD_MISMATCH: u8 = 1;
const STATUS_AUTH_FAILED: u8 = 2;
const NONCE_LEN: usize = 16;

const MSG_SHARD_SYNC: u8 = 2;
const MSG_SHARD_OFFSET: u8 = 3;
const MSG_RECORD: u8 = 4;
const MSG_RESYNC: u8 = 5;
const MSG_ACK: u8 = 6;
const MSG_PING: u8 = 7;
/// A protobuf schema, sent before the snapshots of a full sync:
/// `[name_len: u32][name][descriptor_len: u32][descriptor]`.
const MSG_SCHEMA: u8 = 8;

/// Each side signs the other's nonce after a label for its own role, so
/// the answer one side gives can't be passed off as the other's.
const PRIMARY_ROLE: &[u8] = b"ember replication primary";
const REPLICA_ROLE: &[u8] = b"ember replication replica";

/// How long the primary gives a connecting replica to finish the
/// handshake. Until then the peer is unauthenticated. Unit tests use
/// shorter times here and below.
const HANDSHAKE_TIMEOUT: Duration = test_or(Duration::from_secs(10), Duration::from_millis(200));

/// The most handshakes the primary runs at once. Connections beyond it
/// are closed.
const MAX_HANDSHAKES: usize = 16;

/// The most active replicas the primary serves concurrently (including
/// handshakes, full syncs, and incremental streams). Connections beyond it
/// are closed.
const MAX_ACTIVE_REPLICAS: usize = 64;

/// Largest frame body accepted over the replication stream (513 MiB,
/// accommodating a 512 MiB value plus framing overhead).
const MAX_REPL_BODY_BYTES: u32 = 513 * 1024 * 1024;

/// Maximum number of protobuf schemas accepted during a single full sync.
const MAX_REPL_SCHEMAS: usize = 1024;

/// How long either side waits on a read or write that makes no progress
/// before it drops the connection, as Redis's `repl-timeout`.
const REPL_TIMEOUT: Duration = test_or(Duration::from_secs(60), Duration::from_millis(600));

/// How long the primary goes without sending before it sends MSG_PING.
/// The replica answers with MSG_PING, so both directions carry data well
/// within [`REPL_TIMEOUT`].
const HEARTBEAT_INTERVAL: Duration = test_or(Duration::from_secs(10), Duration::from_millis(100));

const fn test_or(normal: Duration, in_tests: Duration) -> Duration {
    if cfg!(test) {
        in_tests
    } else {
        normal
    }
}

/// The most record bytes the primary queues for one replica. Writes made
/// while the replica loads its full sync wait in this queue. A replica
/// that falls further behind is sent MSG_RESYNC.
const REPLICA_QUEUE_LIMIT: usize = 256 * 1024 * 1024;

/// The most requests a replica collects before sending them to its shards.
const MAX_BATCH: usize = 4096;

/// Encoded byte length of a single `MSG_ACK` frame (`tag: 1 + shard: 2 + offset: 8`).
const ACK_FRAME_LEN: usize = 11;

/// Estimated bytes per serialized `MSG_RECORD` frame for pre-sizing `BytesMut`.
const EST_RECORD_FRAME_BYTES: usize = 64;

type Conn = IdleTimeout<TcpStream>;

/// Tracks each replica's acknowledged offset per shard for WAIT.
///
/// A replica starts at offset 0 on every shard. It acknowledges the
/// snapshots' offsets once it has loaded them, then each record it
/// applies. WAIT compares these against the
/// shards' current offsets from [`Engine::replication_offsets`].
#[derive(Debug)]
pub struct ReplicaTracker {
    /// Acknowledged offset of each shard, per replica, or `None` before the
    /// first acknowledgement. Keyed by an id assigned when the replica
    /// connects.
    acked: Mutex<HashMap<u64, Vec<Option<u64>>>>,
    next_id: AtomicU64,
    /// Full syncs started since the server started.
    full_syncs: AtomicU64,
    /// Wakes `WAIT` commands whenever a replica acknowledges or disconnects.
    notify: Notify,
}

impl Default for ReplicaTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplicaTracker {
    pub fn new() -> Self {
        Self {
            acked: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
            full_syncs: AtomicU64::new(0),
            notify: Notify::new(),
        }
    }

    /// Returns a future that resolves on the next replica ACK or disconnect.
    ///
    /// Callers (such as `WAIT`) should create and enable this future before
    /// checking [`count_caught_up`](Self::count_caught_up) so no wakeup is
    /// missed between the check and the await.
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    /// Registers a replica of a primary with `shards` shards. Returns its
    /// id.
    pub fn register(&self, shards: usize) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut map) = self.acked.lock() {
            map.insert(id, vec![None; shards]);
        }
        id
    }

    /// Removes a replica connection from tracking.
    pub fn remove(&self, replica_id: u64) {
        let removed = self
            .acked
            .lock()
            .ok()
            .and_then(|mut map| map.remove(&replica_id))
            .is_some();
        if removed {
            self.notify.notify_waiters();
        }
    }

    /// Records that a replica applied `shard`'s events up to `offset`.
    /// Offsets only move forward.
    pub fn update(&self, replica_id: u64, shard: usize, offset: u64) {
        let updated = if let Ok(mut map) = self.acked.lock() {
            if let Some(acked) = map.get_mut(&replica_id).and_then(|a| a.get_mut(shard)) {
                let next = Some(acked.map_or(offset, |a| a.max(offset)));
                let changed = *acked != next;
                *acked = next;
                changed
            } else {
                false
            }
        } else {
            false
        };
        if updated {
            self.notify.notify_waiters();
        }
    }

    /// Returns how many replicas have reached `target` on every shard.
    pub fn count_caught_up(&self, target: &[u64]) -> usize {
        self.acked
            .lock()
            .map(|map| {
                map.values()
                    .filter(|acked| {
                        acked
                            .iter()
                            .zip(target)
                            .all(|(a, t)| a.is_some_and(|a| a >= *t))
                    })
                    .count()
            })
            .unwrap_or(0)
    }

    /// Counts a full sync sent to a replica.
    pub fn full_sync_started(&self) {
        self.full_syncs.fetch_add(1, Ordering::Relaxed);
    }

    /// Full syncs started since the server started.
    pub fn full_syncs(&self) -> u64 {
        self.full_syncs.load(Ordering::Relaxed)
    }

    /// Returns the total number of currently connected replicas.
    pub fn connected_count(&self) -> usize {
        self.acked.lock().map(|map| map.len()).unwrap_or(0)
    }

    /// Returns how many events each replica is behind `current`, summed
    /// over all shards. A lag of 0 means fully caught up.
    pub fn replica_lags(&self, current: &[u64]) -> Vec<u64> {
        self.acked
            .lock()
            .map(|map| {
                map.values()
                    .map(|acked| {
                        acked
                            .iter()
                            .zip(current)
                            .map(|(a, c)| c.saturating_sub(a.unwrap_or(0)))
                            .fold(0u64, u64::saturating_add)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Sums per-shard applied offsets with saturation so corrupt network-supplied
/// offsets can never trigger an overflow panic/abort.
fn total_applied(applied: &[u64]) -> u64 {
    applied.iter().copied().fold(0u64, u64::saturating_add)
}

/// The tag that proves the holder of `secret` speaks as `role`, answering
/// the other side's `nonce`. Without a secret it is all zeros.
fn auth_tag(
    secret: Option<&ClusterSecret>,
    role: &[u8],
    nonce: &[u8; NONCE_LEN],
) -> [u8; ember_cluster::TAG_LEN] {
    secret.map_or([0; ember_cluster::TAG_LEN], |secret| {
        secret.sign(&[role, nonce].concat())
    })
}

/// Whether `tag` is [`auth_tag`] for `role` and `nonce`. Without a secret
/// any tag is accepted.
fn auth_ok(
    secret: Option<&ClusterSecret>,
    role: &[u8],
    nonce: &[u8; NONCE_LEN],
    tag: &[u8],
) -> bool {
    secret.is_none_or(|secret| secret.verify(&[role, nonce].concat(), tag))
}

/// Runs `fut`, failing with `TimedOut` if it takes longer than `limit`.
async fn within<T>(
    limit: Duration,
    what: &str,
    fut: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    tokio::time::timeout(limit, fut).await.unwrap_or_else(|_| {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("{what} timed out"),
        ))
    })
}

/// Reads a `len`-byte body into `buf`. The buffer grows as the bytes
/// arrive, so a corrupt length can't make the reader allocate memory the
/// sender never fills.
async fn read_body(
    r: &mut (impl AsyncRead + Unpin),
    len: u32,
    buf: &mut Vec<u8>,
) -> io::Result<()> {
    if len > MAX_REPL_BODY_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("replication frame body length {len} exceeds maximum {MAX_REPL_BODY_BYTES}"),
        ));
    }
    buf.clear();
    let expected = u64::from(len);
    let read = r.take(expected).read_to_end(buf).await?;
    if u64::try_from(read) != Ok(expected) {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

/// Reads one byte and returns an error if it doesn't match `expected`.
///
/// Used throughout the handshake and snapshot-load path to assert that
/// the primary sent the message type we expected at this point in the
/// protocol.
async fn expect_tag(
    stream: &mut (impl AsyncRead + Unpin),
    expected: u8,
    label: &str,
) -> io::Result<()> {
    let tag = stream.read_u8().await?;
    if tag != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected {label} ({expected}), got {tag}"),
        ));
    }
    Ok(())
}

// -- primary-side server --

/// Listens for incoming replica connections and drives replication.
///
/// Each accepted connection performs a full-sync snapshot handshake
/// followed by an incremental stream from the broadcast channel.
pub struct ReplicationServer {
    engine: Arc<Engine>,
    primary_id: String,
    tracker: Arc<ReplicaTracker>,
    /// Replicas must prove they hold this secret before receiving data.
    secret: Option<Arc<ClusterSecret>>,
}

impl ReplicationServer {
    /// Binds the TCP listener on `addr` and starts accepting replica
    /// connections until `shutdown` signals `true`. `addr` uses the server's
    /// configured bind IP, so a server bound to loopback does not expose its
    /// dataset on every interface.
    ///
    /// Returns the bound address immediately after spawning the accept loop task.
    pub async fn start(
        engine: Arc<Engine>,
        primary_id: String,
        addr: SocketAddr,
        tracker: Arc<ReplicaTracker>,
        secret: Option<Arc<ClusterSecret>>,
        mut shutdown: watch::Receiver<bool>,
    ) -> io::Result<SocketAddr> {
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        info!(%addr, "replication server listening");

        let server = Arc::new(Self {
            engine,
            primary_id,
            tracker,
            secret,
        });

        let active_replicas = Arc::new(Semaphore::new(MAX_ACTIVE_REPLICAS));
        let handshakes = Arc::new(Semaphore::new(MAX_HANDSHAKES));
        tokio::spawn(async move {
            let shutdown_fut = crate::server::wait_shutdown(&mut shutdown);
            tokio::pin!(shutdown_fut);

            loop {
                let (stream, peer) = tokio::select! {
                    biased;
                    _ = &mut shutdown_fut => break,
                    result = listener.accept() => match result {
                        Ok(conn) => conn,
                        Err(e) => {
                            error!("replication accept error: {e}");
                            tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                            continue;
                        }
                    },
                };

                let Ok(active_permit) = Arc::clone(&active_replicas).try_acquire_owned() else {
                    warn!(%peer, "too many active replicas ({MAX_ACTIVE_REPLICAS}); closing connection");
                    continue;
                };
                let Ok(handshake_permit) = Arc::clone(&handshakes).try_acquire_owned() else {
                    warn!(%peer, "too many replication handshakes ({MAX_HANDSHAKES}); closing connection");
                    continue;
                };
                debug!(%peer, "replica connected");
                let server = Arc::clone(&server);
                tokio::spawn(async move {
                    let _active_permit = active_permit;
                    if let Err(e) = server.handle_replica(stream, handshake_permit).await {
                        debug!(%peer, "replication connection closed: {e}");
                    }
                });
            }
        });

        Ok(addr)
    }

    /// Handles a single replica connection: handshake + full sync + stream.
    /// `permit` holds one of the [`MAX_HANDSHAKES`] places until the
    /// handshake ends.
    async fn handle_replica(
        &self,
        stream: TcpStream,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> io::Result<()> {
        // wrap in a 64 KiB write buffer so the 4-5 small framing writes
        // (tag, shard_id, offset, length) per record are coalesced into
        // a single syscall. reads are delegated to the inner stream.
        let mut stream = BufWriter::with_capacity(65536, IdleTimeout::new(stream, REPL_TIMEOUT));
        let handshake = within(HANDSHAKE_TIMEOUT, "handshake", self.handshake(&mut stream)).await;
        // the status or error reply may still be in the buffer
        let flushed = stream.flush().await;
        handshake?;
        flushed?;
        drop(permit);

        // subscribe before snapshotting so we don't miss events that
        // happen between snapshot and incremental stream start
        let Some(rx) = self.engine.subscribe_replication() else {
            return Err(io::Error::other(
                "replication channel not configured on this engine",
            ));
        };
        // move events into this replica's own queue as they happen. the
        // broadcast ring holds a fixed number of events, too few to cover a
        // full sync under write load
        let (queue_tx, mut queue) = mpsc::unbounded_channel();
        let queued = Arc::new(AtomicUsize::new(0));
        // aborted on every return, including an error during the full sync
        let mut forwarder = AbortOnDrop(tokio::spawn(forward_events(
            rx,
            queue_tx,
            Arc::clone(&queued),
        )));

        // --- full sync ---
        // Cancel full sync and immediately drop queued bytes if the forwarder
        // exits early (e.g. REPLICA_QUEUE_LIMIT exceeded or broadcast lagged),
        // so up to 256 MiB is never pinned for the remainder of full sync.
        self.tracker.full_sync_started();
        let full_sync = async {
            // the schemas go first: the snapshots hold PROTO values of their
            // types, and later PROTO commands need them on the replica too
            for (name, descriptor) in self.schemas() {
                let name_len = u32::try_from(name.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "schema name too large")
                })?;
                let desc_len = u32::try_from(descriptor.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "schema descriptor too large")
                })?;
                stream.write_u8(MSG_SCHEMA).await?;
                stream.write_u32_le(name_len).await?;
                stream.write_all(name.as_bytes()).await?;
                stream.write_u32_le(desc_len).await?;
                stream.write_all(&descriptor).await?;
            }
            for shard_idx in 0..self.engine.shard_count() {
                let resp = self
                    .engine
                    .send_to_shard(shard_idx, ShardRequest::SerializeSnapshot)
                    .await
                    .map_err(|e| {
                        io::Error::other(format!("shard {shard_idx} serialize failed: {e:?}"))
                    })?;

                let (shard_id, offset, data) = match resp {
                    ShardResponse::SnapshotData {
                        shard_id,
                        offset,
                        data,
                    } => (shard_id, offset, data),
                    other => {
                        return Err(io::Error::other(format!(
                            "unexpected shard response: {other:?}"
                        )));
                    }
                };

                let data_len = u32::try_from(data.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "snapshot too large")
                })?;

                stream.write_u8(MSG_SHARD_SYNC).await?;
                stream.write_u16_le(shard_id).await?;
                stream.write_u32_le(data_len).await?;
                stream.write_all(&data).await?;

                stream.write_u8(MSG_SHARD_OFFSET).await?;
                stream.write_u16_le(shard_id).await?;
                stream.write_u64_le(offset).await?;
            }

            stream.flush().await
        };
        let full_sync_res = tokio::select! {
            biased;
            _ = &mut forwarder.0 => {
                queue.close();
                while queue.try_recv().is_ok() {}
                queued.store(0, Ordering::Relaxed);
                return Err(io::Error::other(
                    "replication queue overflowed during full sync; triggering resync",
                ));
            }
            res = full_sync => res,
        };
        full_sync_res?;
        info!("full sync complete, starting incremental stream");

        // --- split stream for concurrent read (ACKs) and write (records) ---
        // Unwrap to the raw TcpStream and use lock-free into_split() instead
        // of tokio::io::split's BiLock, wrapping each half with REPL_TIMEOUT.
        let tcp = stream.into_inner().into_inner();
        let (read_half, write_half) = tcp.into_split();
        let mut ack_reader = IdleTimeout::new(read_half, REPL_TIMEOUT);
        let mut writer =
            BufWriter::with_capacity(65536, IdleTimeout::new(write_half, REPL_TIMEOUT));

        // Register this replica and spawn an ACK reader task.
        // WAIT counts the replica once it acknowledges having loaded these
        let replica_id = self.tracker.register(self.engine.shard_count());
        let tracker = Arc::clone(&self.tracker);

        let mut ack_task = AbortOnDrop(tokio::spawn(async move {
            loop {
                match ack_reader.read_u8().await {
                    Ok(MSG_ACK) => {
                        let ack = async {
                            let shard = ack_reader.read_u16_le().await?;
                            let offset = ack_reader.read_u64_le().await?;
                            io::Result::Ok((shard, offset))
                        };
                        match ack.await {
                            Ok((shard, offset)) => tracker.update(replica_id, shard.into(), offset),
                            Err(e) => return Err(e),
                        }
                    }
                    Ok(MSG_PING) => {}
                    Ok(other) => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("unexpected message type from replica: {other}"),
                        ));
                    }
                    Err(e) => return Err(e),
                }
            }
        }));

        // --- incremental stream ---
        // the ACK reader ends when the replica goes quiet for REPL_TIMEOUT,
        // sends an invalid tag, or disconnects. stop streaming then too:
        // heartbeats alone would keep a dead replica's connection open.
        let result = tokio::select! {
            result = stream_records(&mut writer, &mut queue, &queued) => result,
            ack_res = &mut ack_task.0 => match ack_res {
                Ok(Err(e)) => Err(e),
                Ok(Ok(())) | Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the replica stopped acknowledging",
                )),
            },
        };

        drop(forwarder);
        self.tracker.remove(replica_id);

        result
    }

    /// The protobuf schemas registered on this primary.
    fn schemas(&self) -> Vec<(String, Bytes)> {
        #[cfg(feature = "protobuf")]
        if let Some(registry) = self.engine.schema_registry() {
            if let Ok(registry) = registry.read() {
                return registry
                    .iter_schemas()
                    .map(|(name, descriptor)| (name.to_owned(), descriptor.clone()))
                    .collect();
            }
        }
        Vec::new()
    }

    /// Checks the replica's version and shard count, and that both sides
    /// hold the cluster secret.
    async fn handshake(&self, stream: &mut BufWriter<Conn>) -> io::Result<()> {
        let replica_version = stream.read_u8().await?;
        if replica_version != REPL_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsupported replication version: {replica_version}"),
            ));
        }
        let replica_shards = stream.read_u16_le().await?;
        let mut replica_nonce = [0u8; NONCE_LEN];
        stream.read_exact(&mut replica_nonce).await?;

        let our_shards = u16::try_from(self.engine.shard_count())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "shard count exceeds u16"))?;
        let id_bytes = self.primary_id.as_bytes();
        let id_len = u8::try_from(id_bytes.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "primary id exceeds u8"))?;

        stream.write_u8(REPL_VERSION).await?;
        stream.write_u16_le(our_shards).await?;
        stream.write_u8(id_len).await?;
        stream.write_all(id_bytes).await?;

        if replica_shards != our_shards {
            stream.write_u8(STATUS_SHARD_MISMATCH).await?;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("shard count mismatch: replica={replica_shards} primary={our_shards}"),
            ));
        }
        stream.write_u8(STATUS_OK).await?;

        // each side proves it holds the cluster secret by signing a fresh
        // nonce from the other, so a captured answer can't be replayed.
        // the primary answers first, and the replica gets no data until
        // it has answered too
        let secret = self.secret.as_deref();
        let nonce: [u8; NONCE_LEN] = rand::random();
        stream.write_all(&nonce).await?;
        stream
            .write_all(&auth_tag(secret, PRIMARY_ROLE, &replica_nonce))
            .await?;
        stream.flush().await?;
        let mut tag = [0u8; ember_cluster::TAG_LEN];
        stream.read_exact(&mut tag).await?;
        if !auth_ok(secret, REPLICA_ROLE, &nonce, &tag) {
            stream.write_u8(STATUS_AUTH_FAILED).await?;
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "replica failed cluster authentication",
            ));
        }
        stream.write_u8(STATUS_OK).await
    }
}

/// Encodes the records of each replication event as MSG_RECORD frames and
/// queues them for one replica. Stops, closing the queue, when the replica
/// falls more than [`REPLICA_QUEUE_LIMIT`] bytes behind or the broadcast
/// ring overruns.
async fn forward_events(
    mut rx: broadcast::Receiver<ember_core::ReplicationEvent>,
    queue: mpsc::UnboundedSender<Bytes>,
    queued: Arc<AtomicUsize>,
) {
    loop {
        let event = match rx.recv().await {
            Ok(event) => event,
            Err(broadcast::error::RecvError::Lagged(count)) => {
                warn!("replication stream lagged by {count} events; triggering resync");
                return;
            }
            Err(broadcast::error::RecvError::Closed) => return,
        };
        let mut frames =
            BytesMut::with_capacity(event.records.len().saturating_mul(EST_RECORD_FRAME_BYTES));
        for (offset, record) in (event.offset..).zip(event.records.iter()) {
            let bytes = match record.to_bytes() {
                Ok(bytes) => bytes,
                Err(e) => {
                    error!("replication record serialization failed: {e}");
                    return;
                }
            };
            let Ok(len) = u32::try_from(bytes.len()) else {
                error!("replication record too large: {} bytes", bytes.len());
                return;
            };
            frames.put_u8(MSG_RECORD);
            frames.put_u16_le(event.shard_id);
            frames.put_u64_le(offset);
            frames.put_u32_le(len);
            frames.put_slice(&bytes);
        }

        let size = frames.len();
        if queued.fetch_add(size, Ordering::Relaxed) + size > REPLICA_QUEUE_LIMIT {
            warn!("replica is over {REPLICA_QUEUE_LIMIT} bytes behind; triggering resync");
            return;
        }
        if queue.send(frames.freeze()).is_err() {
            return;
        }
    }
}

/// Writes queued records to the replica, flushing whenever the queue runs
/// dry, and MSG_PING when there has been nothing to send for
/// [`HEARTBEAT_INTERVAL`]. Once the forwarder closes the queue, the rest of
/// it is stale: it sends MSG_RESYNC instead, so the replica starts over
/// with a full sync.
async fn stream_records(
    writer: &mut BufWriter<IdleTimeout<OwnedWriteHalf>>,
    queue: &mut mpsc::UnboundedReceiver<Bytes>,
    queued: &AtomicUsize,
) -> io::Result<()> {
    loop {
        let frame = match tokio::time::timeout(HEARTBEAT_INTERVAL, queue.recv()).await {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(_) => {
                writer.write_u8(MSG_PING).await?;
                writer.flush().await?;
                continue;
            }
        };
        if queue.is_closed() {
            break;
        }
        queued.fetch_sub(frame.len(), Ordering::Relaxed);
        writer.write_all(&frame).await?;
        if queue.is_empty() {
            writer.flush().await?;
        }
    }
    writer.write_u8(MSG_RESYNC).await?;
    writer.flush().await
}

// -- replica-side client --

const INITIAL_BACKOFF: Duration = Duration::from_millis(500);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Connects to a primary's replication port and applies the incoming
/// snapshot and incremental record stream to the local engine.
///
/// Reconnects automatically with exponential backoff on failure.
pub struct ReplicationClient {
    engine: Arc<Engine>,
    primary_addr: SocketAddr,
    /// When set, the primary's reported node ID in the handshake must match
    /// this ID before the replica flushes local state or loads snapshots.
    expected_primary_id: Option<NodeId>,
    /// Proves this replica may pull the primary's data.
    secret: Option<Arc<ClusterSecret>>,
    /// The offsets this replica has applied and acknowledged, summed over
    /// the shards.
    applied: Arc<AtomicU64>,
    /// `true` while a full sync is in progress (from before `FlushDb` until
    /// snapshot application and ACKs succeed). Remains `true` if a full sync
    /// fails mid-way so automatic failover never elects a half-loaded replica.
    syncing: Arc<AtomicBool>,
}

impl ReplicationClient {
    /// Starts the replication client in a background task.
    ///
    /// Connects to `primary_addr` and applies the stream indefinitely,
    /// reconnecting with backoff on any error. The caller must abort the
    /// returned task when this node stops replicating that primary, or it
    /// keeps pulling the old primary's data in.
    pub fn start(
        engine: Arc<Engine>,
        primary_addr: SocketAddr,
        expected_primary_id: Option<NodeId>,
        secret: Option<Arc<ClusterSecret>>,
        applied: Arc<AtomicU64>,
        syncing: Arc<AtomicBool>,
    ) -> tokio::task::JoinHandle<()> {
        let client = Self {
            engine,
            primary_addr,
            expected_primary_id,
            secret,
            applied,
            syncing,
        };
        tokio::spawn(async move {
            client.run().await;
        })
    }

    /// Returns `true` if a full resync is currently in progress or ended
    /// mid-way without completing.
    #[cfg(test)]
    pub fn is_syncing(&self) -> bool {
        self.syncing.load(Ordering::Acquire)
    }

    async fn run(&self) {
        let mut backoff = INITIAL_BACKOFF;

        loop {
            info!(primary = %self.primary_addr, "connecting to primary for replication");
            match TcpStream::connect(self.primary_addr).await {
                Ok(stream) => match self.sync(stream, &mut backoff).await {
                    Ok(()) => {
                        info!("replication connection ended cleanly");
                    }
                    Err(e) => {
                        warn!("replication error: {e}");
                    }
                },
                Err(e) => {
                    warn!(primary = %self.primary_addr, "failed to connect to primary: {e}");
                }
            }

            // back off before reconnecting
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    /// Performs full sync + incremental stream for one connection session.
    /// Resets `backoff` once the handshake succeeds, so a replica that ran
    /// fine for hours does not wait the maximum delay after one drop.
    async fn sync(&self, stream: TcpStream, backoff: &mut Duration) -> io::Result<()> {
        // reads come through a buffer; writes go straight to the socket
        let mut stream = BufReader::with_capacity(65536, IdleTimeout::new(stream, REPL_TIMEOUT));
        let (primary_id, primary_shards) = self.handshake(&mut stream).await?;

        info!(primary_id = %primary_id, "handshake ok, loading full sync");
        *backoff = INITIAL_BACKOFF;

        let snapshot_offsets = self.run_full_sync(&mut stream, primary_shards).await?;
        info!("full sync applied, starting incremental replay");

        self.run_incremental_replay(&mut stream, &snapshot_offsets)
            .await
    }

    /// Flushes local state, loads schemas and per-shard snapshots from the
    /// primary, acknowledges their offsets, and returns the per-shard snapshot
    /// offsets.
    async fn run_full_sync(
        &self,
        stream: &mut BufReader<Conn>,
        primary_shards: u16,
    ) -> io::Result<Vec<u64>> {
        // Mark syncing and zero the advertised offset BEFORE flushing local
        // data so a mid-sync failure or failover election never treats an
        // empty/partial replica as caught up.
        self.syncing.store(true, Ordering::Release);
        self.applied.store(0, Ordering::Release);

        // a full sync replaces everything: keys the primary no longer has
        // must not survive it
        self.engine
            .broadcast_ok(|| ShardRequest::FlushDb)
            .await
            .map_err(|e| io::Error::other(format!("flush before sync failed: {e}")))?;

        let shard_count = usize::from(primary_shards);
        let mut batch = Batch::new(shard_count);
        let mut snapshot_offsets = vec![0u64; shard_count];
        // the snapshot buffer holds the largest shard's snapshot, so it is
        // freed once the full sync is in, not kept for the whole stream
        let mut snap_buf = Vec::new();

        let mut tag = self.read_full_sync_schemas(stream, &mut snap_buf).await?;
        for i in 0..primary_shards {
            if i > 0 {
                tag = stream.read_u8().await?;
            }
            let (shard_id, offset) = self
                .read_and_apply_shard_snapshot(stream, tag, shard_count, &mut snap_buf, &mut batch)
                .await?;
            snapshot_offsets[usize::from(shard_id)] = offset;
        }
        drop(snap_buf);
        batch.apply(&self.engine).await?;

        let mut acks = Vec::with_capacity(shard_count.saturating_mul(ACK_FRAME_LEN));
        for (shard, &offset) in snapshot_offsets.iter().enumerate() {
            let shard_u16 = u16::try_from(shard)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "shard id exceeds u16"))?;
            encode_ack(&mut acks, shard_u16, offset);
        }
        if !acks.is_empty() {
            stream.write_all(&acks).await?;
        }
        self.applied
            .store(total_applied(&snapshot_offsets), Ordering::Release);
        self.syncing.store(false, Ordering::Release);

        Ok(snapshot_offsets)
    }

    /// Reads leading `MSG_SCHEMA` messages until the first non-schema tag.
    async fn read_full_sync_schemas(
        &self,
        stream: &mut BufReader<Conn>,
        snap_buf: &mut Vec<u8>,
    ) -> io::Result<u8> {
        let mut schema_count = 0usize;
        let mut tag = stream.read_u8().await?;
        while tag == MSG_SCHEMA {
            if schema_count >= MAX_REPL_SCHEMAS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("too many schemas in full sync (limit {MAX_REPL_SCHEMAS})"),
                ));
            }
            schema_count += 1;
            self.load_schema(stream, snap_buf).await?;
            tag = stream.read_u8().await?;
        }
        Ok(tag)
    }

    /// Reads one `MSG_SHARD_SYNC` + `MSG_SHARD_OFFSET` pair, queues its entries
    /// into `batch`, and returns `(shard_id, offset)`.
    async fn read_and_apply_shard_snapshot(
        &self,
        stream: &mut BufReader<Conn>,
        tag: u8,
        shard_count: usize,
        snap_buf: &mut Vec<u8>,
        batch: &mut Batch,
    ) -> io::Result<(u16, u64)> {
        if tag != MSG_SHARD_SYNC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("expected MSG_SHARD_SYNC ({MSG_SHARD_SYNC}), got {tag}"),
            ));
        }
        let shard_id = stream.read_u16_le().await?;
        if usize::from(shard_id) >= shard_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot shard_id {shard_id} out of range (shards={shard_count})"),
            ));
        }
        let snap_len = stream.read_u32_le().await?;
        read_body(stream, snap_len, snap_buf).await?;
        self.apply_snapshot(batch, shard_id, snap_buf).await?;

        expect_tag(stream, MSG_SHARD_OFFSET, "MSG_SHARD_OFFSET").await?;
        let offset_shard = stream.read_u16_le().await?;
        if offset_shard != shard_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot offset shard mismatch: expected {shard_id}, got {offset_shard}"),
            ));
        }
        let offset = stream.read_u64_le().await?;
        Ok((shard_id, offset))
    }

    /// Replays incremental `MSG_RECORD` frames, responds to heartbeats, and
    /// acknowledges applied batches until resync or disconnect.
    async fn run_incremental_replay(
        &self,
        stream: &mut BufReader<Conn>,
        snapshot_offsets: &[u64],
    ) -> io::Result<()> {
        let mut state = ReplayState::new(snapshot_offsets);

        loop {
            match stream.read_u8().await? {
                MSG_RECORD => self.read_and_queue_record(stream, &mut state).await?,
                MSG_PING => stream.write_u8(MSG_PING).await?,
                MSG_RESYNC => {
                    info!("primary requested resync; reconnecting");
                    return Ok(());
                }
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unknown replication message type: {other}"),
                    ));
                }
            }

            // acknowledge once the records are applied, so WAIT can count
            // this replica. skip empty batches (e.g. after MSG_PING).
            if !state.batch.is_empty() && (stream.buffer().is_empty() || state.batch.is_full()) {
                self.apply_and_ack_batch(stream, &mut state).await?;
            }
        }
    }

    /// Reads one `MSG_RECORD` frame, validates monotonic per-shard offsets,
    /// and queues the decoded shard request into `state.batch`.
    async fn read_and_queue_record(
        &self,
        stream: &mut BufReader<Conn>,
        state: &mut ReplayState<'_>,
    ) -> io::Result<()> {
        let shard_count = state.snapshot_offsets.len();
        let shard_id = stream.read_u16_le().await?;
        let shard_idx = usize::from(shard_id);
        if shard_idx >= shard_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "replication record shard_id {shard_id} out of range (shards={shard_count})"
                ),
            ));
        }
        let offset = stream.read_u64_le().await?;
        let record_len = stream.read_u32_le().await?;
        read_body(stream, record_len, &mut state.record_bytes).await?;

        let record = AofRecord::from_bytes(&state.record_bytes).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid AOF record: {e}"),
            )
        })?;

        // the primary subscribed before taking the snapshots, so the stream may
        // repeat events a snapshot already holds at the start of replay. skip
        // those overlaps without regressing offsets, and reject any gap or
        // regression once replay moves past the snapshot.
        let snapshot_offset = state.snapshot_offsets[shard_idx];
        let last_seen = state.seen_offsets[shard_idx];
        if offset <= snapshot_offset {
            if last_seen > snapshot_offset {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "replication offset regressed on shard {shard_id}: \
                         got {offset}, last seen {last_seen}"
                    ),
                ));
            }
            return Ok(());
        }

        let expected = last_seen.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("replication offset overflow on shard {shard_id}"),
            )
        })?;
        if offset != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "non-monotonic replication offset on shard {shard_id}: \
                     expected {expected}, got {offset}"
                ),
            ));
        }
        state.seen_offsets[shard_idx] = offset;

        // the handshake checked that both sides have the same shard count, so
        // the primary's shard id picks the same shard a key lookup would, and
        // it also covers keyless records
        let request = if matches!(record, AofRecord::Checkpoint { .. }) {
            None
        } else {
            Some(ember_core::from_aof_record(record).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "unsupported or malformed AOF record on shard {shard_id} \
                         at offset {offset}"
                    ),
                )
            })?)
        };
        state.batch.push(shard_id, request, Some(offset));
        Ok(())
    }

    /// Applies the queued replay batch to local shards and writes `MSG_ACK`
    /// frames back to the primary.
    async fn apply_and_ack_batch(
        &self,
        stream: &mut BufReader<Conn>,
        state: &mut ReplayState<'_>,
    ) -> io::Result<()> {
        state.acks.clear();
        for (shard, offset) in state.batch.apply(&self.engine).await? {
            encode_ack(&mut state.acks, shard, offset);
            if let Some(slot) = state.applied.get_mut(usize::from(shard)) {
                *slot = (*slot).max(offset);
            }
        }
        if !state.acks.is_empty() {
            stream.write_all(&state.acks).await?;
            self.applied
                .store(total_applied(&state.applied), Ordering::Release);
        }
        Ok(())
    }

    /// Checks the primary's version and shard count, and that both sides
    /// hold the cluster secret. Returns the primary's id and shard count.
    async fn handshake(&self, stream: &mut BufReader<Conn>) -> io::Result<(String, u16)> {
        let our_shards = u16::try_from(self.engine.shard_count())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "shard count exceeds u16"))?;
        let nonce: [u8; NONCE_LEN] = rand::random();
        stream.write_u8(REPL_VERSION).await?;
        stream.write_u16_le(our_shards).await?;
        stream.write_all(&nonce).await?;

        let primary_version = stream.read_u8().await?;
        if primary_version != REPL_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsupported primary replication version: {primary_version}"),
            ));
        }
        let primary_shards = stream.read_u16_le().await?;
        let id_len = usize::from(stream.read_u8().await?);
        let mut id_buf = vec![0u8; id_len];
        stream.read_exact(&mut id_buf).await?;
        let primary_id = String::from_utf8_lossy(&id_buf).into_owned();

        if let Some(expected) = self.expected_primary_id {
            if NodeId::parse(&primary_id).ok() != Some(expected) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("primary node ID mismatch: expected {expected}, got {primary_id}"),
                ));
            }
        }

        match stream.read_u8().await? {
            STATUS_OK => {}
            STATUS_SHARD_MISMATCH => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "shard count mismatch with primary {primary_id}: \
                         ours={our_shards} primary={primary_shards}"
                    ),
                ));
            }
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected handshake status from primary {primary_id}: {other}"),
                ));
            }
        }

        // the primary proves it holds the cluster secret before this node
        // flushes its data for the primary's, then this node proves it
        let secret = self.secret.as_deref();
        let mut primary_nonce = [0u8; NONCE_LEN];
        stream.read_exact(&mut primary_nonce).await?;
        let mut tag = [0u8; ember_cluster::TAG_LEN];
        stream.read_exact(&mut tag).await?;
        if !auth_ok(secret, PRIMARY_ROLE, &nonce, &tag) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("primary {primary_id} failed cluster authentication"),
            ));
        }
        stream
            .write_all(&auth_tag(secret, REPLICA_ROLE, &primary_nonce))
            .await?;
        match stream.read_u8().await? {
            STATUS_OK => {}
            STATUS_AUTH_FAILED => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("primary {primary_id} rejected our cluster credentials"),
                ));
            }
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected auth status from primary {primary_id}: {other}"),
                ));
            }
        }
        Ok((primary_id, primary_shards))
    }

    /// Reads one MSG_SCHEMA body and registers the schema, unless it is
    /// already registered. `buf` is scratch space.
    async fn load_schema(
        &self,
        stream: &mut (impl AsyncRead + Unpin),
        buf: &mut Vec<u8>,
    ) -> io::Result<()> {
        let name_len = stream.read_u32_le().await?;
        read_body(stream, name_len, buf).await?;
        let name = String::from_utf8(std::mem::take(buf))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "schema name isn't UTF-8"))?;
        let descriptor_len = stream.read_u32_le().await?;
        read_body(stream, descriptor_len, buf).await?;
        #[cfg(feature = "protobuf")]
        if let Some(registry) = self.engine.schema_registry() {
            if let Ok(mut registry) = registry.write() {
                registry.restore(name, Bytes::copy_from_slice(buf));
            }
        }
        #[cfg(not(feature = "protobuf"))]
        let _ = name;
        Ok(())
    }

    /// Loads a snapshot blob into the given shard.
    ///
    /// Each entry goes in through RESTORE, which replaces the key with the
    /// snapshot's value as is, for every value type.
    async fn apply_snapshot(
        &self,
        batch: &mut Batch,
        shard_id: u16,
        data: &[u8],
    ) -> io::Result<()> {
        let (_, entries) = snapshot::read_snapshot_from_bytes(data).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot parse error: {e}"),
            )
        })?;

        for entry in entries {
            // the time the key expires at, or 0 for no expiry. RESTORE
            // takes the time left, with 0 for none
            let ttl_ms = match entry.expires_at_ms {
                0 => 0,
                at => match ember_persistence::aof::ms_until(at) {
                    Some(ms) => ms,
                    None => continue, // expired while the snapshot was in flight
                },
            };
            let data = snapshot::serialize_snap_value(&entry.value)
                .map_err(|e| io::Error::other(format!("snapshot value encode failed: {e}")))?;
            let request = ShardRequest::RestoreKey {
                key: entry.key,
                ttl_ms,
                data: Bytes::from(data),
                replace: true,
            };
            batch.push(shard_id, Some(request), None);
            if batch.is_full() {
                batch.apply(&self.engine).await?;
            }
        }
        Ok(())
    }
}

/// Per-connection mutable state for incremental replication replay.
struct ReplayState<'a> {
    snapshot_offsets: &'a [u64],
    seen_offsets: Vec<u64>,
    applied: Vec<u64>,
    batch: Batch,
    acks: Vec<u8>,
    record_bytes: Vec<u8>,
}

impl<'a> ReplayState<'a> {
    fn new(snapshot_offsets: &'a [u64]) -> Self {
        let shard_count = snapshot_offsets.len();
        Self {
            snapshot_offsets,
            seen_offsets: snapshot_offsets.to_vec(),
            applied: snapshot_offsets.to_vec(),
            batch: Batch::new(shard_count),
            acks: Vec::with_capacity(shard_count.saturating_mul(ACK_FRAME_LEN)),
            record_bytes: Vec::new(),
        }
    }
}

/// Appends one `MSG_ACK` frame `(tag, shard_id, offset)` to `buf`.
fn encode_ack(buf: &mut Vec<u8>, shard: u16, offset: u64) {
    buf.push(MSG_ACK);
    buf.extend_from_slice(&shard.to_le_bytes());
    buf.extend_from_slice(&offset.to_le_bytes());
}

/// Aborts the task when dropped, so it doesn't outlive the connection it
/// serves.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Requests a replica has collected for its shards, and the offsets to
/// acknowledge once they are applied.
///
/// Each shard gets its requests as one message, and the shards apply them
/// in parallel.
struct Batch {
    requests: Vec<Vec<ShardRequest>>,
    /// The newest offset collected for each shard.
    acks: Vec<Option<u64>>,
    len: usize,
    has_acks: bool,
}

impl Batch {
    fn new(shards: usize) -> Self {
        Self {
            requests: (0..shards).map(|_| Vec::new()).collect(),
            acks: vec![None; shards],
            len: 0,
            has_acks: false,
        }
    }

    /// Adds `request` for `shard`, if there is one, and `offset` to
    /// acknowledge once it is applied.
    fn push(&mut self, shard: u16, request: Option<ShardRequest>, offset: Option<u64>) {
        let shard = usize::from(shard);
        if let (Some(request), Some(requests)) = (request, self.requests.get_mut(shard)) {
            requests.push(request);
            self.len += 1;
        }
        if let (Some(offset), Some(ack)) = (offset, self.acks.get_mut(shard)) {
            *ack = Some(offset);
            self.has_acks = true;
        }
    }

    fn is_empty(&self) -> bool {
        self.len == 0 && !self.has_acks
    }

    fn is_full(&self) -> bool {
        self.len >= MAX_BATCH
    }

    /// Sends the requests to their shards and waits until all are applied.
    /// Returns the `(shard, offset)` pairs this covers.
    ///
    /// The primary only streams writes that succeeded there, so one that
    /// fails here means this copy differs from the primary's. That's an
    /// error: the offsets aren't acknowledged, and the caller drops the
    /// connection, which starts a full resync.
    async fn apply(&mut self, engine: &Engine) -> io::Result<Vec<(u16, u64)>> {
        let mut replies = Vec::with_capacity(self.len);
        for (shard, requests) in self.requests.iter_mut().enumerate() {
            if requests.is_empty() {
                continue;
            }
            let batch = engine
                .dispatch_batch_to_shard(shard, std::mem::take(requests))
                .await
                .map_err(|e| io::Error::other(format!("replication apply failed: {e:?}")))?;
            replies.extend(batch);
        }
        self.len = 0;
        for reply in replies {
            match reply.await {
                Ok(ShardResponse::Err(e)) => {
                    return Err(io::Error::other(format!("replication apply failed: {e}")))
                }
                Ok(ShardResponse::OutOfMemory) => {
                    return Err(io::Error::other(
                        "replication apply failed: out of memory; raise maxmemory on the replica",
                    ))
                }
                Ok(ShardResponse::WrongType) => {
                    return Err(io::Error::other(
                        "replication apply failed: a key holds another type than on the primary",
                    ))
                }
                Ok(_) => {}
                Err(_) => {
                    return Err(io::Error::other(
                        "replication apply failed: shard dropped the request",
                    ))
                }
            }
        }
        self.has_acks = false;
        self.acks
            .iter_mut()
            .enumerate()
            .filter_map(|(shard, ack)| {
                let offset = ack.take()?;
                Some(u16::try_from(shard).map(|s| (s, offset)).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "shard id exceeds u16")
                }))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ember_core::{EngineConfig, Value};
    use tokio::time::Instant;

    fn secret(password: &str) -> Option<Arc<ClusterSecret>> {
        Some(Arc::new(ClusterSecret::from_password(password)))
    }

    fn set(key: &str, value: &'static str) -> ShardRequest {
        ShardRequest::Set {
            key: key.into(),
            value: Bytes::from_static(value.as_bytes()),
            expire: None,
            condition: ember_core::SetCondition::Always,
        }
    }

    /// The value of `key` on `engine`, if it is a string.
    async fn get(engine: &Engine, key: &str) -> Option<Bytes> {
        let get = ShardRequest::Get { key: key.into() };
        match engine.send_to_shard(0, get).await.unwrap() {
            ShardResponse::Value(Some(Value::String(v))) => Some(v),
            _ => None,
        }
    }

    /// Starts a primary with one shard holding `greeting = hello`. Returns
    /// its replication address, engine, and shutdown sender (keep alive for
    /// the duration of the test).
    async fn start_primary(
        secret: Option<Arc<ClusterSecret>>,
    ) -> (SocketAddr, Arc<Engine>, watch::Sender<bool>) {
        let (tx, _) = broadcast::channel(16);
        let config = EngineConfig {
            replication_tx: Some(tx),
            ..Default::default()
        };
        let engine = Arc::new(Engine::with_config(1, config));
        engine
            .send_to_shard(0, set("greeting", "hello"))
            .await
            .unwrap();
        let addr = "127.0.0.1:0".parse().unwrap();
        let tracker = Arc::new(ReplicaTracker::new());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let addr = ReplicationServer::start(
            Arc::clone(&engine),
            "primary".into(),
            addr,
            tracker,
            secret,
            shutdown_rx,
        )
        .await
        .unwrap();
        (addr, engine, shutdown_tx)
    }

    fn client(secret: Option<Arc<ClusterSecret>>) -> ReplicationClient {
        ReplicationClient {
            engine: Arc::new(Engine::new(1)),
            primary_addr: "127.0.0.1:1".parse().unwrap(),
            expected_primary_id: None,
            secret,
            applied: Arc::default(),
            syncing: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Runs one replication session against `addr`, for at most two
    /// replication timeouts.
    async fn sync_once(client: &ReplicationClient, addr: SocketAddr) -> io::Result<()> {
        let stream = TcpStream::connect(addr).await?;
        let mut backoff = INITIAL_BACKOFF;
        within(REPL_TIMEOUT * 2, "sync", client.sync(stream, &mut backoff)).await
    }

    #[tokio::test]
    async fn each_side_checks_that_the_other_holds_the_secret() {
        let denied = |result: io::Result<()>| matches!(result, Err(e) if e.kind() == io::ErrorKind::PermissionDenied);

        // a primary with another secret, or none, can't feed this replica
        let (primary, _, _s1) = start_primary(secret("other")).await;
        assert!(denied(sync_once(&client(secret("ours")), primary).await));
        let (open_primary, _, _s2) = start_primary(None).await;
        assert!(denied(
            sync_once(&client(secret("ours")), open_primary).await
        ));

        // a replica without the secret gets nothing
        let (primary, _, _s3) = start_primary(secret("ours")).await;
        assert!(denied(sync_once(&client(None), primary).await));

        // with the same secret the replica syncs, then streams until the
        // test stops it
        let replica = client(secret("ours"));
        let result = sync_once(&replica, primary).await;
        assert!(matches!(result, Err(e) if e.kind() == io::ErrorKind::TimedOut));
        assert_eq!(get(&replica.engine, "greeting").await.unwrap(), "hello");
        // the snapshot's offset is advertised for failover elections
        assert!(replica.applied.load(Ordering::Relaxed) > 0);
    }

    #[tokio::test]
    async fn heartbeats_keep_a_quiet_connection_open() {
        let (primary, primary_engine, _shutdown) = start_primary(None).await;
        let replica = Arc::new(client(None));
        let session = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move {
                let stream = TcpStream::connect(primary).await?;
                let mut backoff = INITIAL_BACKOFF;
                replica.sync(stream, &mut backoff).await
            }
        });

        tokio::time::sleep(REPL_TIMEOUT * 3).await;
        assert!(!session.is_finished(), "{:?}", session.await);

        // the connection still carries writes
        primary_engine
            .send_to_shard(0, set("later", "still here"))
            .await
            .unwrap();
        for _ in 0..100 {
            if get(&replica.engine, "later").await.is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the write never reached the replica");
    }

    #[tokio::test]
    async fn the_primary_drops_a_peer_that_never_finishes_the_handshake() {
        let (primary, _, _shutdown) = start_primary(None).await;
        let start = Instant::now();
        let mut peer = TcpStream::connect(primary).await.unwrap();
        // the primary closes the connection without a byte
        let mut buf = [0u8; 1];
        assert_eq!(peer.read(&mut buf).await.unwrap(), 0);
        assert!(start.elapsed() >= HANDSHAKE_TIMEOUT);
    }

    #[tokio::test]
    async fn a_replica_drops_a_primary_that_goes_quiet() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // a primary with no shards that completes the handshake, then
        // sends nothing, not even heartbeats
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 3 + NONCE_LEN];
            stream.read_exact(&mut request).await.unwrap();
            let mut reply = vec![REPL_VERSION, 0, 0, 1, b'p', STATUS_OK];
            reply.extend_from_slice(&[0; NONCE_LEN]);
            reply.extend_from_slice(&[0; ember_cluster::TAG_LEN]);
            stream.write_all(&reply).await.unwrap();
            let mut tag = [0u8; ember_cluster::TAG_LEN];
            stream.read_exact(&mut tag).await.unwrap();
            stream.write_all(&[STATUS_OK]).await.unwrap();
            std::future::pending::<()>().await;
        });

        let replica = client(None);
        let start = Instant::now();
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut backoff = INITIAL_BACKOFF;
        let result = replica.sync(stream, &mut backoff).await;
        assert!(matches!(result, Err(e) if e.kind() == io::ErrorKind::TimedOut));
        assert!(start.elapsed() >= REPL_TIMEOUT);
    }

    #[tokio::test]
    async fn replica_rejects_unknown_handshake_status() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 3 + NONCE_LEN];
            stream.read_exact(&mut request).await.unwrap();
            // send an unrecognized status byte (99)
            let reply = vec![REPL_VERSION, 1, 0, 1, b'p', 99];
            stream.write_all(&reply).await.unwrap();
        });

        let replica = client(None);
        let err = sync_once(&replica, addr).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn total_applied_saturates_on_overflow() {
        assert_eq!(total_applied(&[u64::MAX, 10]), u64::MAX);
        assert_eq!(total_applied(&[3, 4, 5]), 12);
    }

    #[tokio::test]
    async fn tracker_notifies_waiters_on_update_and_remove() {
        let tracker = Arc::new(ReplicaTracker::new());
        let id = tracker.register(1);

        let notified = tracker.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        tracker.update(id, 0, 5);
        tokio::time::timeout(Duration::from_millis(100), notified)
            .await
            .expect("update should wake waiters");

        let notified = tracker.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        tracker.remove(id);
        tokio::time::timeout(Duration::from_millis(100), notified)
            .await
            .expect("remove should wake waiters");
    }

    #[test]
    fn tracker_counts_replicas_that_reached_every_shard() {
        let tracker = ReplicaTracker::new();
        let a = tracker.register(2);
        let b = tracker.register(2);
        // both loaded snapshots at offsets [3, 0]
        tracker.update(a, 0, 3);
        tracker.update(b, 0, 3);
        tracker.update(a, 1, 2);
        // a replica that is ahead on one shard but behind on another does not count
        tracker.update(b, 0, 9);

        assert_eq!(tracker.count_caught_up(&[3, 2]), 1);
        let mut lags = tracker.replica_lags(&[3, 2]);
        lags.sort();
        assert_eq!(lags, [0, 2]);
        tracker.update(a, 1, 1); // offsets never move backward
        assert_eq!(tracker.count_caught_up(&[3, 2]), 1);
        tracker.remove(a);
        assert_eq!(tracker.count_caught_up(&[3, 2]), 0);
    }

    #[test]
    fn a_replica_counts_for_wait_only_after_acknowledging() {
        // after a primary restart every offset is 0, and a replica still
        // loading its full sync must not count yet
        let tracker = ReplicaTracker::new();
        let replica = tracker.register(2);
        assert_eq!(tracker.count_caught_up(&[0, 0]), 0);
        tracker.update(replica, 0, 0);
        assert_eq!(tracker.count_caught_up(&[0, 0]), 0);
        tracker.update(replica, 1, 0);
        assert_eq!(tracker.count_caught_up(&[0, 0]), 1);
    }

    #[tokio::test]
    async fn a_write_that_fails_on_the_replica_is_not_acknowledged() {
        let engine = Engine::new(1);
        engine.route("k", set("k", "v")).await.unwrap();
        let mut batch = Batch::new(1);
        // a list push onto the string fails with WRONGTYPE
        let push = ShardRequest::LPush {
            key: "k".into(),
            values: vec![Bytes::from_static(b"x")],
        };
        batch.push(0, Some(push), Some(7));
        assert!(batch.apply(&engine).await.is_err());
    }

    /// Helper: completes the primary side of an unauthenticated handshake for a
    /// mock server with `primary_id` and `shards` shards.
    async fn mock_handshake(stream: &mut TcpStream, primary_id: &str, shards: u16) {
        let mut req = [0u8; 3 + NONCE_LEN];
        stream.read_exact(&mut req).await.unwrap();
        let id_bytes = primary_id.as_bytes();
        let mut reply = Vec::with_capacity(6 + id_bytes.len() + NONCE_LEN + ember_cluster::TAG_LEN);
        reply.push(REPL_VERSION);
        reply.extend_from_slice(&shards.to_le_bytes());
        reply.push(id_bytes.len() as u8);
        reply.extend_from_slice(id_bytes);
        reply.push(STATUS_OK);
        reply.extend_from_slice(&[0u8; NONCE_LEN]);
        reply.extend_from_slice(&[0u8; ember_cluster::TAG_LEN]);
        stream.write_all(&reply).await.unwrap();
        let mut tag = [0u8; ember_cluster::TAG_LEN];
        stream.read_exact(&mut tag).await.unwrap();
        stream.write_all(&[STATUS_OK]).await.unwrap();
    }

    /// Helper: writes an empty shard 0 snapshot + offset `snap_offset`, and
    /// reads the replica's snapshot ACK.
    async fn mock_empty_full_sync(stream: &mut TcpStream, snap_offset: u64) {
        let snap = snapshot::write_snapshot_bytes(0, &[]).unwrap();
        stream.write_u8(MSG_SHARD_SYNC).await.unwrap();
        stream.write_u16_le(0).await.unwrap();
        stream.write_u32_le(snap.len() as u32).await.unwrap();
        stream.write_all(&snap).await.unwrap();
        stream.write_u8(MSG_SHARD_OFFSET).await.unwrap();
        stream.write_u16_le(0).await.unwrap();
        stream.write_u64_le(snap_offset).await.unwrap();

        let mut ack = [0u8; ACK_FRAME_LEN];
        stream.read_exact(&mut ack).await.unwrap();
        assert_eq!(ack[0], MSG_ACK);
    }

    /// Helper: writes one `MSG_RECORD` frame for `(shard, offset, record)`.
    async fn write_record_frame(
        stream: &mut TcpStream,
        shard: u16,
        offset: u64,
        record: &AofRecord,
    ) {
        let bytes = record.to_bytes().unwrap();
        stream.write_u8(MSG_RECORD).await.unwrap();
        stream.write_u16_le(shard).await.unwrap();
        stream.write_u64_le(offset).await.unwrap();
        stream.write_u32_le(bytes.len() as u32).await.unwrap();
        stream.write_all(&bytes).await.unwrap();
    }

    #[tokio::test]
    async fn read_body_rejects_oversized_frame() {
        let mut cursor = io::Cursor::new(Vec::<u8>::new());
        let mut buf = Vec::new();
        let err = read_body(&mut cursor, MAX_REPL_BODY_BYTES + 1, &mut buf)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn full_sync_resets_applied_and_keeps_syncing_on_mid_sync_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            mock_handshake(&mut stream, "primary", 1).await;
            // Start a shard sync frame and abruptly disconnect mid-body.
            stream.write_u8(MSG_SHARD_SYNC).await.unwrap();
            stream.write_u16_le(0).await.unwrap();
            stream.write_u32_le(64).await.unwrap();
            stream.write_all(&[1, 2, 3]).await.unwrap();
        });

        let replica = client(None);
        // Simulate a replica that previously had a high offset before resyncing.
        replica.applied.store(999, Ordering::Release);
        replica
            .engine
            .send_to_shard(0, set("stale", "data"))
            .await
            .unwrap();

        let err = sync_once(&replica, addr).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(
            replica.applied.load(Ordering::Acquire),
            0,
            "stale repl_offset must be cleared before FlushDb"
        );
        assert!(
            replica.is_syncing(),
            "syncing flag must remain true when full sync fails mid-way"
        );
        assert!(
            get(&replica.engine, "stale").await.is_none(),
            "FlushDb should have cleared stale data"
        );
    }

    #[tokio::test]
    async fn handshake_rejects_mismatched_expected_primary_id_before_flush() {
        let expected_id = NodeId::new();
        let wrong_id = NodeId::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 3 + NONCE_LEN];
            stream.read_exact(&mut req).await.unwrap();
            let id_str = wrong_id.to_string();
            let mut reply = Vec::new();
            reply.push(REPL_VERSION);
            reply.extend_from_slice(&1u16.to_le_bytes());
            reply.push(id_str.len() as u8);
            reply.extend_from_slice(id_str.as_bytes());
            reply.push(STATUS_OK);
            let _ = stream.write_all(&reply).await;
        });

        let mut replica = client(None);
        replica.expected_primary_id = Some(expected_id);
        replica.applied.store(42, Ordering::Release);
        replica
            .engine
            .send_to_shard(0, set("keep", "alive"))
            .await
            .unwrap();

        let err = sync_once(&replica, addr).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            get(&replica.engine, "keep").await.unwrap(),
            "alive",
            "wrong primary ID must be rejected before FlushDb"
        );
        assert_eq!(replica.applied.load(Ordering::Acquire), 42);
        assert!(!replica.is_syncing());
    }

    #[tokio::test]
    async fn full_sync_rejects_too_many_schemas() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            mock_handshake(&mut stream, "primary", 1).await;
            let mut frame = Vec::new();
            frame.push(MSG_SCHEMA);
            frame.extend_from_slice(&1u32.to_le_bytes());
            frame.push(b'a');
            frame.extend_from_slice(&0u32.to_le_bytes());
            for _ in 0..=MAX_REPL_SCHEMAS {
                if stream.write_all(&frame).await.is_err() {
                    break;
                }
            }
        });

        let replica = client(None);
        let err = sync_once(&replica, addr).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn incremental_stream_rejects_bad_shard_gap_regression_and_malformed_record() {
        let set_rec = |k: &str| AofRecord::Set {
            key: k.into(),
            value: Bytes::from_static(b"v"),
            expire_ms: -1,
        };

        // 1. Pre-snapshot overlap does NOT regress `applied`, then gap (offset 4 after 2) errors.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            mock_handshake(&mut stream, "primary", 1).await;
            mock_empty_full_sync(&mut stream, 2).await;
            // Overlap (offset 1 <= snapshot 2): must be ignored without regressing applied.
            write_record_frame(&mut stream, 0, 1, &set_rec("overlap")).await;
            // Gap (expected 3, got 4): must fail with InvalidData.
            write_record_frame(&mut stream, 0, 4, &set_rec("gap")).await;
        });
        let replica = client(None);
        let err = sync_once(&replica, addr).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(replica.applied.load(Ordering::Acquire), 2);
        assert!(get(&replica.engine, "overlap").await.is_none());

        // 2. Duplicate/regressed offset after advancing past snapshot errors.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            mock_handshake(&mut stream, "primary", 1).await;
            mock_empty_full_sync(&mut stream, 2).await;
            write_record_frame(&mut stream, 0, 3, &set_rec("ok")).await;
            write_record_frame(&mut stream, 0, 3, &set_rec("dup")).await;
        });
        let replica = client(None);
        let err = sync_once(&replica, addr).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // 3. Out-of-range shard_id errors.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            mock_handshake(&mut stream, "primary", 1).await;
            mock_empty_full_sync(&mut stream, 0).await;
            write_record_frame(&mut stream, 5, 1, &set_rec("bad_shard")).await;
        });
        let replica = client(None);
        let err = sync_once(&replica, addr).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // 4. Non-checkpoint record returning None from from_aof_record errors.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            mock_handshake(&mut stream, "primary", 1).await;
            mock_empty_full_sync(&mut stream, 0).await;
            let bad = AofRecord::BitOp {
                op: 255,
                dest: "d".into(),
                keys: vec!["k".into()],
            };
            write_record_frame(&mut stream, 0, 1, &bad).await;
        });
        let replica = client(None);
        let err = sync_once(&replica, addr).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn hyperloglog_replicates_via_full_sync_and_incremental_stream() {
        let (primary, primary_engine, _shutdown) = start_primary(None).await;

        // Pre-populate a HyperLogLog before the replica connects (replicated via snapshot).
        let snap_elems: Vec<Bytes> = (0..1_500)
            .map(|i| Bytes::from(format!("snap-{i}")))
            .collect();
        primary_engine
            .send_to_shard(
                0,
                ShardRequest::PfAdd {
                    key: "hll:snap".into(),
                    elements: snap_elems,
                },
            )
            .await
            .unwrap();

        let replica = Arc::new(client(None));
        let session = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move {
                let stream = TcpStream::connect(primary).await?;
                let mut backoff = INITIAL_BACKOFF;
                replica.sync(stream, &mut backoff).await
            }
        });

        async fn pfcount(engine: &Engine, key: &str) -> i64 {
            match engine
                .send_to_shard(0, ShardRequest::PfCount { key: key.into() })
                .await
                .unwrap()
            {
                ShardResponse::Integer(n) => n,
                other => panic!("unexpected pfcount response: {other:?}"),
            }
        }

        let expected_snap = pfcount(&primary_engine, "hll:snap").await;
        assert!(expected_snap > 1_400);

        // Wait for full sync to apply `hll:snap`.
        let mut synced = false;
        for _ in 0..200 {
            if pfcount(&replica.engine, "hll:snap").await == expected_snap {
                synced = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(synced, "full sync did not replicate hll:snap");

        // Stream incremental PfAdd.
        primary_engine
            .send_to_shard(
                0,
                ShardRequest::PfAdd {
                    key: "hll:live".into(),
                    elements: vec![Bytes::from("x"), Bytes::from("y"), Bytes::from("z")],
                },
            )
            .await
            .unwrap();

        // Stream incremental PfMergeRegisters (simulating a cross-shard PFMERGE whose
        // source keys do not live on shard 0; logs AofRecord::PfSetRegisters).
        let mut external_src = ember_core::HyperLogLog::new();
        for i in 0..50 {
            external_src.add(format!("ext-{i}").as_bytes());
        }
        primary_engine
            .send_to_shard(
                0,
                ShardRequest::PfMergeRegisters {
                    key: "hll:merged".into(),
                    registers: external_src.to_dense_bytes(),
                },
            )
            .await
            .unwrap();
        let expected_merged = pfcount(&primary_engine, "hll:merged").await;
        assert_eq!(expected_merged, external_src.count() as i64);

        // Wait for both incremental records to reach the replica.
        let mut converged = false;
        for _ in 0..200 {
            if pfcount(&replica.engine, "hll:live").await == 3
                && pfcount(&replica.engine, "hll:merged").await == expected_merged
            {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            converged,
            "incremental HLL writes did not replicate: live={}, merged={}",
            pfcount(&replica.engine, "hll:live").await,
            pfcount(&replica.engine, "hll:merged").await,
        );

        session.abort();
    }
}
