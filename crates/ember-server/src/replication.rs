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
//! [MSG_SHARD_SYNC_START: 1B][shard_id: 2B][snapshot_offset: 8B]
//!   0..N chunks, each capped at ~4 MiB (or a single oversized entry):
//!   [MSG_SHARD_SYNC_CHUNK: 1B][shard_id: 2B][chunk_len: 4B][chunk_bytes]
//! [MSG_SHARD_SYNC_END: 1B][shard_id: 2B]
//!
//! // After all shards finish streaming, the primary sends per-shard catch-up
//! // offsets covering every event already queued during full sync so the
//! // replica can hold expiry on expired snapshot entries until post-T0
//! // `PERSIST`/`EXPIRE`/`RENAME` records replay:
//! [MSG_FULL_SYNC_END: 1B][shard_count: 2B][catchup_offset_0: 8B]..[catchup_offset_N-1: 8B]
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
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, watch, Notify, Semaphore};
use tracing::{debug, error, info, warn};

use crate::server::ACCEPT_ERROR_BACKOFF;
use crate::write_timeout::IdleTimeout;

// -- protocol constants --

/// Version 3 authenticates both sides and adds heartbeats. Version 4 sends
/// protobuf schemas at the start of a full sync. Version 5 streams full-sync
/// snapshots in bounded chunks and coordinates catch-up offsets for expired
/// snapshot entries.
const REPL_VERSION: u8 = 5;
const STATUS_OK: u8 = 0;
const STATUS_SHARD_MISMATCH: u8 = 1;
const STATUS_AUTH_FAILED: u8 = 2;
const NONCE_LEN: usize = 16;

const MSG_RECORD: u8 = 4;
const MSG_RESYNC: u8 = 5;
const MSG_ACK: u8 = 6;
const MSG_PING: u8 = 7;
/// A protobuf schema, sent before the snapshots of a full sync:
/// `[name_len: u32][name][descriptor_len: u32][descriptor]`.
const MSG_SCHEMA: u8 = 8;
/// Begins a chunked shard snapshot stream: `[shard_id: u16][offset: u64]`.
const MSG_SHARD_SYNC_START: u8 = 9;
/// One encoded snapshot chunk for `shard_id`: `[shard_id: u16][len: u32][bytes]`.
const MSG_SHARD_SYNC_CHUNK: u8 = 10;
/// Marks the end of chunks for `shard_id`: `[shard_id: u16]`.
const MSG_SHARD_SYNC_END: u8 = 11;
/// Marks the end of full sync and carries per-shard catch-up offsets:
/// `[shard_count: u16][catchup_offset_0: u64]...`.
const MSG_FULL_SYNC_END: u8 = 12;

/// Target serialized entry payload per full-sync snapshot chunk (4 MiB), well
/// below [`MAX_REPL_BODY_BYTES`] so shards of arbitrary size sync cleanly.
const REPL_SYNC_CHUNK_BYTES: usize = 4 * 1024 * 1024;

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
    /// Target uncompressed entry bytes per full-sync chunk frame.
    chunk_bytes: usize,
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
        shutdown: watch::Receiver<bool>,
    ) -> io::Result<SocketAddr> {
        Self::start_with_chunk_bytes(
            engine,
            primary_id,
            addr,
            tracker,
            secret,
            shutdown,
            REPL_SYNC_CHUNK_BYTES,
        )
        .await
    }

    async fn start_with_chunk_bytes(
        engine: Arc<Engine>,
        primary_id: String,
        addr: SocketAddr,
        tracker: Arc<ReplicaTracker>,
        secret: Option<Arc<ClusterSecret>>,
        mut shutdown: watch::Receiver<bool>,
        chunk_bytes: usize,
    ) -> io::Result<SocketAddr> {
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        info!(%addr, "replication server listening");

        let server = Arc::new(Self {
            engine,
            primary_id,
            tracker,
            secret,
            chunk_bytes: chunk_bytes.max(1),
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
        let latest_queued: Arc<[AtomicU64]> = (0..self.engine.shard_count())
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into();
        // aborted on every return, including an error during the full sync
        let mut forwarder = AbortOnDrop(tokio::spawn(forward_events(
            rx,
            queue_tx,
            Arc::clone(&queued),
            Arc::clone(&latest_queued),
        )));

        // --- full sync ---
        // Cancel full sync and immediately drop queued bytes if the forwarder
        // exits early (e.g. REPLICA_QUEUE_LIMIT exceeded or broadcast lagged),
        // so up to 256 MiB is never pinned for the remainder of full sync.
        self.tracker.full_sync_started();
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
            res = self.send_full_sync(&mut stream, &latest_queued) => res,
        };
        full_sync_res?;
        info!("full sync complete, starting incremental stream");

        // --- split stream for concurrent read (ACKs) and write (records) ---
        // Unwrap to the raw TcpStream and use lock-free into_split() instead
        // of tokio::io::split's BiLock, wrapping each half with REPL_TIMEOUT.
        let tcp = stream.into_inner().into_inner();
        let (read_half, write_half) = tcp.into_split();
        let ack_reader = IdleTimeout::new(read_half, REPL_TIMEOUT);
        let mut writer =
            BufWriter::with_capacity(65536, IdleTimeout::new(write_half, REPL_TIMEOUT));

        // Register this replica and spawn an ACK reader task.
        // WAIT counts the replica once it acknowledges having loaded these.
        let replica_id = self.tracker.register(self.engine.shard_count());
        let mut ack_task = AbortOnDrop(tokio::spawn(run_ack_reader(
            ack_reader,
            Arc::clone(&self.tracker),
            replica_id,
        )));

        // --- incremental stream ---
        // The ACK reader ends when the replica goes quiet for REPL_TIMEOUT,
        // sends an invalid tag, or disconnects. Stop streaming then too:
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

    /// Streams registered protobuf schemas followed by every shard's chunked
    /// point-in-time CoW snapshot and per-shard catch-up offsets, then flushes
    /// the write buffer.
    async fn send_full_sync(
        &self,
        stream: &mut BufWriter<Conn>,
        latest_queued: &[AtomicU64],
    ) -> io::Result<()> {
        // Send schemas first: snapshots may hold PROTO values of their types,
        // and later PROTO commands need them on the replica too.
        for (name, descriptor) in self.schemas() {
            let name_len = u32::try_from(name.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "schema name too large"))?;
            let desc_len = u32::try_from(descriptor.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "schema descriptor too large")
            })?;
            stream.write_u8(MSG_SCHEMA).await?;
            stream.write_u32_le(name_len).await?;
            stream.write_all(name.as_bytes()).await?;
            stream.write_u32_le(desc_len).await?;
            stream.write_all(&descriptor).await?;
        }

        let shard_count = self.engine.shard_count();
        let mut snapshot_offsets = vec![0u64; shard_count];

        for (shard_idx, snap_offset_slot) in snapshot_offsets.iter_mut().enumerate() {
            let resp = self
                .engine
                .send_to_shard(shard_idx, ShardRequest::StreamSnapshot)
                .await
                .map_err(|e| {
                    io::Error::other(format!("shard {shard_idx} snapshot stream failed: {e:?}"))
                })?;

            let (shard_id, offset, mut stream_rx) = match resp {
                ShardResponse::SnapshotStream {
                    shard_id,
                    offset,
                    rx,
                } => (shard_id, offset, rx),
                other => {
                    return Err(io::Error::other(format!(
                        "unexpected shard response: {other:?}"
                    )));
                }
            };
            *snap_offset_slot = offset;

            stream.write_u8(MSG_SHARD_SYNC_START).await?;
            stream.write_u16_le(shard_id).await?;
            stream.write_u64_le(offset).await?;

            let mut chunk: Vec<snapshot::SnapEntry> = Vec::new();
            let mut chunk_est_bytes: usize = 0;
            let mut saw_eof = false;

            while let Some(item) = stream_rx.recv().await {
                let batch = match item {
                    Ok(Some(batch)) => batch,
                    Ok(None) => {
                        saw_eof = true;
                        break;
                    }
                    Err(msg) => {
                        return Err(io::Error::other(format!(
                            "shard {shard_id} snapshot stream aborted: {msg}"
                        )));
                    }
                };
                for entry in batch {
                    let entry_est = entry.estimated_size();
                    if !chunk.is_empty()
                        && chunk_est_bytes.saturating_add(entry_est) > self.chunk_bytes
                    {
                        write_snapshot_chunk(stream, shard_id, &chunk).await?;
                        chunk.clear();
                        chunk_est_bytes = 0;
                    }
                    chunk.push(entry);
                    chunk_est_bytes = chunk_est_bytes.saturating_add(entry_est);
                    if chunk_est_bytes >= self.chunk_bytes {
                        write_snapshot_chunk(stream, shard_id, &chunk).await?;
                        chunk.clear();
                        chunk_est_bytes = 0;
                    }
                }
            }

            if !saw_eof {
                return Err(io::Error::other(format!(
                    "shard {shard_id} snapshot stream ended unexpectedly before EOF"
                )));
            }
            if !chunk.is_empty() {
                write_snapshot_chunk(stream, shard_id, &chunk).await?;
            }

            stream.write_u8(MSG_SHARD_SYNC_END).await?;
            stream.write_u16_le(shard_id).await?;
        }

        // Briefly allow `forward_events` to drain any events already broadcast
        // by shards during full sync so catch-up offsets cover post-T0
        // `PERSIST`/`EXPIRE` mutations without ever advertising an uncommitted
        // or discarded offset.
        let targets = self.engine.replication_offsets();
        for _ in 0..5 {
            let caught_up = targets.iter().enumerate().all(|(i, &t)| {
                latest_queued
                    .get(i)
                    .is_none_or(|q| q.load(Ordering::Acquire) >= t)
            });
            if caught_up {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        let shard_count_u16 = u16::try_from(shard_count)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "shard count exceeds u16"))?;
        stream.write_u8(MSG_FULL_SYNC_END).await?;
        stream.write_u16_le(shard_count_u16).await?;
        for (i, &snap_off) in snapshot_offsets.iter().enumerate() {
            let queued_off = latest_queued
                .get(i)
                .map_or(0, |q| q.load(Ordering::Acquire));
            stream.write_u64_le(queued_off.max(snap_off)).await?;
        }

        stream.flush().await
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

/// Reads `MSG_ACK` and `MSG_PING` frames from a connected replica until it
/// disconnects, times out, or sends an unexpected message tag.
async fn run_ack_reader(
    mut ack_reader: IdleTimeout<OwnedReadHalf>,
    tracker: Arc<ReplicaTracker>,
    replica_id: u64,
) -> io::Result<()> {
    loop {
        match ack_reader.read_u8().await? {
            MSG_ACK => {
                let shard = ack_reader.read_u16_le().await?;
                let offset = ack_reader.read_u64_le().await?;
                tracker.update(replica_id, shard.into(), offset);
            }
            MSG_PING => {}
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected message type from replica: {other}"),
                ));
            }
        }
    }
}

/// Encodes one chunk of [`snapshot::SnapEntry`]s into a `MSG_SHARD_SYNC_CHUNK`
/// frame and writes it to `stream`.
async fn write_snapshot_chunk(
    stream: &mut BufWriter<Conn>,
    shard_id: u16,
    entries: &[snapshot::SnapEntry],
) -> io::Result<()> {
    let data = snapshot::write_snapshot_bytes(shard_id, entries)
        .map_err(|e| io::Error::other(format!("snapshot chunk encode failed: {e}")))?;
    let data_len = u32::try_from(data.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "snapshot chunk too large"))?;
    if data_len > MAX_REPL_BODY_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("snapshot chunk length {data_len} exceeds maximum {MAX_REPL_BODY_BYTES}"),
        ));
    }
    stream.write_u8(MSG_SHARD_SYNC_CHUNK).await?;
    stream.write_u16_le(shard_id).await?;
    stream.write_u32_le(data_len).await?;
    stream.write_all(&data).await?;
    Ok(())
}

/// Encodes the records of each replication event as MSG_RECORD frames and
/// queues them for one replica. Stops, closing the queue, when the replica
/// falls more than [`REPLICA_QUEUE_LIMIT`] bytes behind or the broadcast
/// ring overruns.
async fn forward_events(
    mut rx: broadcast::Receiver<ember_core::ReplicationEvent>,
    queue: mpsc::UnboundedSender<Bytes>,
    queued: Arc<AtomicUsize>,
    latest_queued: Arc<[AtomicU64]>,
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
        let last_offset = event
            .offset
            .saturating_add(event.records.len().saturating_sub(1) as u64);
        if queue.send(frames.freeze()).is_err() {
            return;
        }
        if !event.records.is_empty() {
            if let Some(slot) = latest_queued.get(usize::from(event.shard_id)) {
                slot.fetch_max(last_offset, Ordering::Release);
            }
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

        let mut expiry_hold =
            ExpiryHoldGuard::new(Arc::clone(&self.engine), usize::from(primary_shards));
        let (snapshot_offsets, catchup_offsets) = self
            .run_full_sync(&mut stream, primary_shards, &mut expiry_hold)
            .await?;
        info!("full sync applied, starting incremental replay");

        self.run_incremental_replay(
            &mut stream,
            &snapshot_offsets,
            &catchup_offsets,
            &mut expiry_hold,
        )
        .await
    }

    /// Flushes local state, holds shard expiry while loading schemas and
    /// chunked per-shard snapshots from the primary, acknowledges snapshot
    /// offsets, and returns `(snapshot_offsets, catchup_offsets)`.
    async fn run_full_sync(
        &self,
        stream: &mut BufReader<Conn>,
        primary_shards: u16,
        expiry_hold: &mut ExpiryHoldGuard,
    ) -> io::Result<(Vec<u64>, Vec<u64>)> {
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

        // Hold shard expiration across snapshot loading and initial catch-up
        // replay so snapshot keys whose TTL elapsed in transit can still be
        // revived by post-T0 `PERSIST`/`EXPIRE`/`RENAME` records.
        expiry_hold.enable_all().await?;

        let shard_count = usize::from(primary_shards);
        let mut batch = Batch::new(shard_count);
        let mut snapshot_offsets = vec![0u64; shard_count];
        let mut seen_shards = vec![false; shard_count];
        // Holds at most one chunk (4 MiB nominal) at a time.
        let mut snap_buf = Vec::new();

        let mut tag = self.read_full_sync_schemas(stream, &mut snap_buf).await?;
        for i in 0..primary_shards {
            if i > 0 {
                tag = stream.read_u8().await?;
            }
            let (shard_id, offset) = self
                .read_and_apply_shard_stream(
                    stream,
                    tag,
                    shard_count,
                    &mut seen_shards,
                    &mut snap_buf,
                    &mut batch,
                )
                .await?;
            snapshot_offsets[usize::from(shard_id)] = offset;
        }
        drop(snap_buf);

        // Read `MSG_FULL_SYNC_END` carrying per-shard catch-up offsets.
        if primary_shards > 0 {
            expect_tag(stream, MSG_FULL_SYNC_END, "MSG_FULL_SYNC_END").await?;
        } else if tag != MSG_FULL_SYNC_END {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("expected MSG_FULL_SYNC_END ({MSG_FULL_SYNC_END}), got {tag}"),
            ));
        }
        let end_shards = stream.read_u16_le().await?;
        if end_shards != primary_shards {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("MSG_FULL_SYNC_END shard count mismatch: expected {primary_shards}, got {end_shards}"),
            ));
        }
        let mut catchup_offsets = Vec::with_capacity(shard_count);
        for &snap_off in &snapshot_offsets {
            let catchup = stream.read_u64_le().await?;
            catchup_offsets.push(catchup.max(snap_off));
        }

        batch.apply(&self.engine).await?;

        // Any shard that had no queued post-T0 events can purge expired
        // snapshot keys immediately without waiting for incremental records.
        for (shard_idx, (&snap_off, &catchup_off)) in
            snapshot_offsets.iter().zip(&catchup_offsets).enumerate()
        {
            if catchup_off <= snap_off {
                expiry_hold.release_shard(shard_idx).await?;
            }
        }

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

        Ok((snapshot_offsets, catchup_offsets))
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

    /// Reads one `MSG_SHARD_SYNC_START`, zero or more `MSG_SHARD_SYNC_CHUNK`
    /// frames, and the terminating `MSG_SHARD_SYNC_END`, applying each chunk
    /// incrementally into `batch`. Returns `(shard_id, snapshot_offset)`.
    async fn read_and_apply_shard_stream(
        &self,
        stream: &mut BufReader<Conn>,
        tag: u8,
        shard_count: usize,
        seen_shards: &mut [bool],
        snap_buf: &mut Vec<u8>,
        batch: &mut Batch,
    ) -> io::Result<(u16, u64)> {
        if tag != MSG_SHARD_SYNC_START {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("expected MSG_SHARD_SYNC_START ({MSG_SHARD_SYNC_START}), got {tag}"),
            ));
        }
        let shard_id = stream.read_u16_le().await?;
        let shard_idx = usize::from(shard_id);
        if shard_idx >= shard_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot shard_id {shard_id} out of range (shards={shard_count})"),
            ));
        }
        if seen_shards[shard_idx] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("duplicate snapshot stream for shard {shard_id}"),
            ));
        }
        seen_shards[shard_idx] = true;
        let offset = stream.read_u64_le().await?;

        loop {
            match stream.read_u8().await? {
                MSG_SHARD_SYNC_CHUNK => {
                    let chunk_shard = stream.read_u16_le().await?;
                    if chunk_shard != shard_id {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "snapshot chunk shard mismatch: expected {shard_id}, got {chunk_shard}"
                            ),
                        ));
                    }
                    let chunk_len = stream.read_u32_le().await?;
                    read_body(stream, chunk_len, snap_buf).await?;
                    self.apply_snapshot_chunk(batch, shard_id, snap_buf).await?;
                }
                MSG_SHARD_SYNC_END => {
                    let end_shard = stream.read_u16_le().await?;
                    if end_shard != shard_id {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "snapshot end shard mismatch: expected {shard_id}, got {end_shard}"
                            ),
                        ));
                    }
                    break;
                }
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "expected MSG_SHARD_SYNC_CHUNK ({MSG_SHARD_SYNC_CHUNK}) or \
                             MSG_SHARD_SYNC_END ({MSG_SHARD_SYNC_END}), got {other}"
                        ),
                    ));
                }
            }
        }

        Ok((shard_id, offset))
    }

    /// Replays incremental `MSG_RECORD` frames, responds to heartbeats,
    /// releases per-shard expiry holds once catch-up offsets are reached, and
    /// acknowledges applied batches until resync or disconnect.
    async fn run_incremental_replay(
        &self,
        stream: &mut BufReader<Conn>,
        snapshot_offsets: &[u64],
        catchup_offsets: &[u64],
        expiry_hold: &mut ExpiryHoldGuard,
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
                self.apply_and_ack_batch(stream, &mut state, catchup_offsets, expiry_hold)
                    .await?;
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

    /// Applies the queued replay batch to local shards, releases any shard's
    /// expiry hold once it reaches its catch-up offset, and writes `MSG_ACK`
    /// frames back to the primary.
    async fn apply_and_ack_batch(
        &self,
        stream: &mut BufReader<Conn>,
        state: &mut ReplayState<'_>,
        catchup_offsets: &[u64],
        expiry_hold: &mut ExpiryHoldGuard,
    ) -> io::Result<()> {
        state.acks.clear();
        for (shard, offset) in state.batch.apply(&self.engine).await? {
            encode_ack(&mut state.acks, shard, offset);
            let shard_idx = usize::from(shard);
            if let Some(slot) = state.applied.get_mut(shard_idx) {
                *slot = (*slot).max(offset);
                if catchup_offsets.get(shard_idx).is_some_and(|&c| *slot >= c) {
                    expiry_hold.release_shard(shard_idx).await?;
                }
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

    /// Reads one MSG_SCHEMA body, registers it in the schema registry, and
    /// persists a `ProtoRegister` record to shard 0's AOF so replica restarts
    /// preserve all full-sync schemas. `buf` is scratch space.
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
            let descriptor = Bytes::copy_from_slice(buf);
            if self.engine.shard_count() > 0 {
                // `ProtoRegisterAof` both restores into `schema_registry` and
                // logs `AofRecord::ProtoRegister` into shard 0's AOF.
                match self
                    .engine
                    .send_to_shard(0, ShardRequest::ProtoRegisterAof { name, descriptor })
                    .await
                {
                    Ok(ShardResponse::Ok) => {}
                    Ok(ShardResponse::Err(e)) => {
                        return Err(io::Error::other(format!(
                            "failed to persist replicated schema: {e}"
                        )));
                    }
                    Ok(other) => {
                        return Err(io::Error::other(format!(
                            "unexpected response persisting replicated schema: {other:?}"
                        )));
                    }
                    Err(e) => {
                        return Err(io::Error::other(format!(
                            "failed to persist replicated schema: {e:?}"
                        )));
                    }
                }
            } else if let Ok(mut registry) = registry.write() {
                registry.restore(name, descriptor);
            }
        }
        #[cfg(not(feature = "protobuf"))]
        let _ = name;
        Ok(())
    }

    /// Loads one snapshot chunk into `shard_id`.
    ///
    /// Each entry is applied via [`ShardRequest::ReplicateRestoreKey`], which
    /// replaces the key and bypasses `max_memory`/LRU eviction. Already-expired
    /// entries are restored with `Some(Duration::ZERO)` while the shard's
    /// expiry hold is active so post-T0 `PERSIST`/`EXPIRE`/`RENAME` records can
    /// revive them before final cleanup.
    async fn apply_snapshot_chunk(
        &self,
        batch: &mut Batch,
        shard_id: u16,
        data: &[u8],
    ) -> io::Result<()> {
        let (chunk_shard_id, entries) = snapshot::read_snapshot_from_bytes(data).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot parse error: {e}"),
            )
        })?;
        if chunk_shard_id != shard_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "snapshot payload shard mismatch: expected {shard_id}, got {chunk_shard_id}"
                ),
            ));
        }

        for entry in entries {
            let ttl = match entry.expires_at_ms {
                0 => None,
                at => Some(Duration::from_millis(
                    ember_persistence::aof::ms_until(at).unwrap_or(0),
                )),
            };
            let data = snapshot::serialize_snap_value(&entry.value)
                .map_err(|e| io::Error::other(format!("snapshot value encode failed: {e}")))?;
            let request = ShardRequest::ReplicateRestoreKey {
                key: entry.key,
                ttl,
                data: Bytes::from(data),
            };
            batch.push(shard_id, Some(request), None);
            if batch.is_full() {
                batch.apply(&self.engine).await?;
            }
        }
        Ok(())
    }
}

/// Ensures per-shard expiry holds are released even if a full sync or catch-up
/// replay terminates early due to an error, resync, or task cancellation.
struct ExpiryHoldGuard {
    engine: Arc<Engine>,
    held: Vec<bool>,
}

impl ExpiryHoldGuard {
    fn new(engine: Arc<Engine>, shard_count: usize) -> Self {
        Self {
            engine,
            held: vec![false; shard_count],
        }
    }

    async fn enable_all(&mut self) -> io::Result<()> {
        if self.held.is_empty() {
            return Ok(());
        }
        self.engine
            .broadcast_ok(|| ShardRequest::SetExpiryHold { hold: true })
            .await
            .map_err(|e| io::Error::other(format!("enable expiry hold failed: {e}")))?;
        self.held.fill(true);
        Ok(())
    }

    async fn release_shard(&mut self, shard_idx: usize) -> io::Result<()> {
        if self.held.get(shard_idx).copied().unwrap_or(false) {
            self.engine
                .send_to_shard(shard_idx, ShardRequest::SetExpiryHold { hold: false })
                .await
                .map_err(|e| {
                    io::Error::other(format!(
                        "release expiry hold on shard {shard_idx} failed: {e:?}"
                    ))
                })?;
            self.held[shard_idx] = false;
        }
        Ok(())
    }
}

impl Drop for ExpiryHoldGuard {
    fn drop(&mut self) {
        let remaining: Vec<usize> = self
            .held
            .iter()
            .enumerate()
            .filter_map(|(i, &h)| h.then_some(i))
            .collect();
        if !remaining.is_empty() {
            let engine = Arc::clone(&self.engine);
            tokio::spawn(async move {
                for shard_idx in remaining {
                    let _ = engine
                        .send_to_shard(shard_idx, ShardRequest::SetExpiryHold { hold: false })
                        .await;
                }
            });
        }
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

    /// Helper: writes an empty shard 0 v5 full sync at offset `snap_offset`
    /// (with catch-up offset equal to `snap_offset`), and reads the replica's
    /// snapshot ACK.
    async fn mock_empty_full_sync(stream: &mut TcpStream, snap_offset: u64) {
        stream.write_u8(MSG_SHARD_SYNC_START).await.unwrap();
        stream.write_u16_le(0).await.unwrap();
        stream.write_u64_le(snap_offset).await.unwrap();
        stream.write_u8(MSG_SHARD_SYNC_END).await.unwrap();
        stream.write_u16_le(0).await.unwrap();
        stream.write_u8(MSG_FULL_SYNC_END).await.unwrap();
        stream.write_u16_le(1).await.unwrap();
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
            // Start a shard sync chunk frame and abruptly disconnect mid-body.
            stream.write_u8(MSG_SHARD_SYNC_START).await.unwrap();
            stream.write_u16_le(0).await.unwrap();
            stream.write_u64_le(1).await.unwrap();
            stream.write_u8(MSG_SHARD_SYNC_CHUNK).await.unwrap();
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

    #[tokio::test]
    async fn chunked_full_sync_streams_multiple_chunks_and_concurrent_writes() {
        let (tx, _) = broadcast::channel(64);
        let engine = Arc::new(Engine::with_config(
            2,
            EngineConfig {
                replication_tx: Some(tx),
                ..Default::default()
            },
        ));
        for i in 0..40 {
            engine
                .route(
                    &format!("chunk_key:{i}"),
                    ShardRequest::Set {
                        key: format!("chunk_key:{i}"),
                        value: Bytes::from(vec![b'a' + (i % 26) as u8; 256]),
                        expire: None,
                        condition: ember_core::SetCondition::Always,
                    },
                )
                .await
                .unwrap();
        }
        let tracker = Arc::new(ReplicaTracker::new());
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        // Tiny chunk cap (512 bytes) forces dozens of MSG_SHARD_SYNC_CHUNK frames per shard.
        let addr = ReplicationServer::start_with_chunk_bytes(
            Arc::clone(&engine),
            "primary".into(),
            "127.0.0.1:0".parse().unwrap(),
            tracker,
            None,
            shutdown_rx,
            512,
        )
        .await
        .unwrap();

        let replica = Arc::new(ReplicationClient {
            engine: Arc::new(Engine::new(2)),
            primary_addr: addr,
            expected_primary_id: None,
            secret: None,
            applied: Arc::default(),
            syncing: Arc::new(AtomicBool::new(false)),
        });
        let session = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move {
                let stream = TcpStream::connect(addr).await?;
                let mut backoff = INITIAL_BACKOFF;
                replica.sync(stream, &mut backoff).await
            }
        });

        // Perform concurrent mutations while chunked full sync runs.
        for i in 0..10 {
            engine
                .route(
                    &format!("post_key:{i}"),
                    ShardRequest::Set {
                        key: format!("post_key:{i}"),
                        value: Bytes::from(format!("post-{i}")),
                        expire: None,
                        condition: ember_core::SetCondition::Always,
                    },
                )
                .await
                .unwrap();
        }

        let mut converged = false;
        for _ in 0..200 {
            let mut all_ok = true;
            for i in 0..40 {
                let key = format!("chunk_key:{i}");
                match replica
                    .engine
                    .route(&key, ShardRequest::Get { key: key.clone() })
                    .await
                    .unwrap()
                {
                    ShardResponse::Value(Some(Value::String(v))) if v.len() == 256 => {}
                    _ => {
                        all_ok = false;
                        break;
                    }
                }
            }
            if all_ok {
                for i in 0..10 {
                    let key = format!("post_key:{i}");
                    match replica
                        .engine
                        .route(&key, ShardRequest::Get { key: key.clone() })
                        .await
                        .unwrap()
                    {
                        ShardResponse::Value(Some(Value::String(v)))
                            if v == format!("post-{i}") => {}
                        _ => {
                            all_ok = false;
                            break;
                        }
                    }
                }
            }
            if all_ok {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            converged,
            "chunked full sync + concurrent writes did not converge"
        );
        session.abort();
    }

    #[tokio::test]
    async fn replica_full_sync_bypasses_max_memory_limit() {
        let (tx, _) = broadcast::channel(32);
        let primary_engine = Arc::new(Engine::with_config(
            1,
            EngineConfig {
                replication_tx: Some(tx),
                ..Default::default()
            },
        ));
        for i in 0..5 {
            primary_engine
                .send_to_shard(
                    0,
                    ShardRequest::Set {
                        key: format!("big:{i}"),
                        value: Bytes::from(vec![b'z'; 1024]),
                        expire: None,
                        condition: ember_core::SetCondition::Always,
                    },
                )
                .await
                .unwrap();
        }
        let tracker = Arc::new(ReplicaTracker::new());
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let addr = ReplicationServer::start(
            Arc::clone(&primary_engine),
            "primary".into(),
            "127.0.0.1:0".parse().unwrap(),
            tracker,
            None,
            shutdown_rx,
        )
        .await
        .unwrap();

        // Replica has a tight max_memory well below the 5 KiB dataset under NoEviction.
        let replica_engine = Arc::new(Engine::with_config(
            1,
            EngineConfig {
                shard: ember_core::ShardConfig {
                    max_memory: Some(1024),
                    eviction_policy: ember_core::EvictionPolicy::NoEviction,
                    ..Default::default()
                },
                ..Default::default()
            },
        ));
        let replica = Arc::new(ReplicationClient {
            engine: Arc::clone(&replica_engine),
            primary_addr: addr,
            expected_primary_id: None,
            secret: None,
            applied: Arc::default(),
            syncing: Arc::new(AtomicBool::new(false)),
        });
        let session = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move {
                let stream = TcpStream::connect(addr).await?;
                let mut backoff = INITIAL_BACKOFF;
                replica.sync(stream, &mut backoff).await
            }
        });

        let mut synced = false;
        for _ in 0..200 {
            let mut count = 0;
            for i in 0..5 {
                if get(&replica_engine, &format!("big:{i}")).await.is_some() {
                    count += 1;
                }
            }
            if count == 5 {
                synced = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(synced, "replica full sync must bypass max_memory");
        session.abort();
    }

    #[tokio::test]
    async fn replica_replays_expired_snapshot_persist_and_expired_key_reuse_cleanly() {
        // 1. Mock server sends a chunk with an already-expired snapshot entry
        //    plus catchup_offset = 2, then incremental PERSIST at offset 2 ->
        //    key must survive, while another expired entry without PERSIST is purged.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            mock_handshake(&mut stream, "primary", 1).await;

            let entries = vec![
                snapshot::SnapEntry {
                    key: "revived".into(),
                    value: snapshot::SnapValue::String(Bytes::from_static(b"alive")),
                    expires_at_ms: 1, // already expired in Unix ms
                },
                snapshot::SnapEntry {
                    key: "dead".into(),
                    value: snapshot::SnapValue::String(Bytes::from_static(b"gone")),
                    expires_at_ms: 1, // already expired in Unix ms
                },
            ];
            let chunk = snapshot::write_snapshot_bytes(0, &entries).unwrap();
            stream.write_u8(MSG_SHARD_SYNC_START).await.unwrap();
            stream.write_u16_le(0).await.unwrap();
            stream.write_u64_le(1).await.unwrap();
            stream.write_u8(MSG_SHARD_SYNC_CHUNK).await.unwrap();
            stream.write_u16_le(0).await.unwrap();
            stream.write_u32_le(chunk.len() as u32).await.unwrap();
            stream.write_all(&chunk).await.unwrap();
            stream.write_u8(MSG_SHARD_SYNC_END).await.unwrap();
            stream.write_u16_le(0).await.unwrap();
            stream.write_u8(MSG_FULL_SYNC_END).await.unwrap();
            stream.write_u16_le(1).await.unwrap();
            stream.write_u64_le(2).await.unwrap(); // catchup_offset = 2

            let mut ack = [0u8; ACK_FRAME_LEN];
            stream.read_exact(&mut ack).await.unwrap();
            assert_eq!(ack[0], MSG_ACK);

            write_record_frame(
                &mut stream,
                0,
                2,
                &AofRecord::Persist {
                    key: "revived".into(),
                },
            )
            .await;
            stream.read_exact(&mut ack).await.unwrap();
            assert_eq!(ack[0], MSG_ACK);
            std::future::pending::<()>().await;
        });

        let replica = Arc::new(client(None));
        let session = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move {
                let stream = TcpStream::connect(addr).await?;
                let mut backoff = INITIAL_BACKOFF;
                replica.sync(stream, &mut backoff).await
            }
        });

        let mut caught_up = false;
        for _ in 0..200 {
            if replica.applied.load(Ordering::Acquire) >= 2 {
                caught_up = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(caught_up);
        assert_eq!(
            get(&replica.engine, "revived").await,
            Some(Bytes::from_static(b"alive"))
        );
        assert_eq!(get(&replica.engine, "dead").await, None);
        session.abort();

        // 2. Live primary -> replica expired-key reuse: SET k "41" PX 30 -> expires -> INCR k / LPUSH.
        let (primary, primary_engine, _shutdown) = start_primary(None).await;
        let replica2 = Arc::new(client(None));
        let session2 = tokio::spawn({
            let replica2 = Arc::clone(&replica2);
            async move {
                let stream = TcpStream::connect(primary).await?;
                let mut backoff = INITIAL_BACKOFF;
                replica2.sync(stream, &mut backoff).await
            }
        });
        // Wait for initial sync.
        for _ in 0..100 {
            if get(&replica2.engine, "greeting").await.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        primary_engine
            .send_to_shard(
                0,
                ShardRequest::Set {
                    key: "reuse_ctr".into(),
                    value: Bytes::from_static(b"41"),
                    expire: Some(Duration::from_millis(30)),
                    condition: ember_core::SetCondition::Always,
                },
            )
            .await
            .unwrap();
        primary_engine
            .send_to_shard(
                0,
                ShardRequest::Set {
                    key: "reuse_list".into(),
                    value: Bytes::from_static(b"not_a_list"),
                    expire: Some(Duration::from_millis(30)),
                    condition: ember_core::SetCondition::Always,
                },
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        primary_engine
            .send_to_shard(
                0,
                ShardRequest::Incr {
                    key: "reuse_ctr".into(),
                },
            )
            .await
            .unwrap();
        primary_engine
            .send_to_shard(
                0,
                ShardRequest::LPush {
                    key: "reuse_list".into(),
                    values: vec![Bytes::from_static(b"fresh")],
                },
            )
            .await
            .unwrap();

        let mut reused = false;
        for _ in 0..200 {
            let ctr = get(&replica2.engine, "reuse_ctr").await;
            let list = replica2
                .engine
                .send_to_shard(
                    0,
                    ShardRequest::LRange {
                        key: "reuse_list".into(),
                        start: 0,
                        stop: -1,
                    },
                )
                .await
                .unwrap();
            if ctr == Some(Bytes::from_static(b"1"))
                && matches!(list, ShardResponse::Array(ref v) if v == &vec![Bytes::from_static(b"fresh")])
            {
                reused = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            reused,
            "expired-key reuse with INCR/LPUSH did not replicate cleanly"
        );
        session2.abort();
    }

    #[cfg(feature = "protobuf")]
    #[tokio::test]
    async fn full_sync_persists_protobuf_schemas_to_replica_aof_across_restart() {
        // Minimal valid protobuf FileDescriptorSet:
        // file[0] = FileDescriptorProto { name: "test.proto", package: "demo",
        //   message_type[0] = DescriptorProto { name: "Ping" } }
        let msg_proto: &[u8] = &[0x0a, 4, b'P', b'i', b'n', b'g'];
        let mut file_proto = Vec::new();
        file_proto.extend_from_slice(&[0x0a, 10]);
        file_proto.extend_from_slice(b"test.proto");
        file_proto.extend_from_slice(&[0x12, 4]);
        file_proto.extend_from_slice(b"demo");
        file_proto.extend_from_slice(&[0x22, msg_proto.len() as u8]);
        file_proto.extend_from_slice(msg_proto);
        let mut fds_bytes = Vec::with_capacity(2 + file_proto.len());
        fds_bytes.extend_from_slice(&[0x0a, file_proto.len() as u8]);
        fds_bytes.extend_from_slice(&file_proto);
        let descriptor = Bytes::from(fds_bytes);

        // Primary with registered schema.
        let primary_registry = ember_core::schema::SchemaRegistry::shared();
        primary_registry
            .write()
            .unwrap()
            .register("demo_schema".into(), descriptor.clone())
            .unwrap();
        let (tx, _) = broadcast::channel(16);
        let primary_engine = Arc::new(Engine::with_config(
            1,
            EngineConfig {
                replication_tx: Some(tx),
                schema_registry: Some(Arc::clone(&primary_registry)),
                ..Default::default()
            },
        ));
        let tracker = Arc::new(ReplicaTracker::new());
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let addr = ReplicationServer::start(
            Arc::clone(&primary_engine),
            "primary".into(),
            "127.0.0.1:0".parse().unwrap(),
            tracker,
            None,
            shutdown_rx,
        )
        .await
        .unwrap();

        // Replica with AOF enabled on disk.
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ember_core::ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: ember_persistence::aof::FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let replica_registry = ember_core::schema::SchemaRegistry::shared();
        let replica_engine = Arc::new(Engine::with_config(
            1,
            EngineConfig {
                persistence: Some(pcfg.clone()),
                schema_registry: Some(Arc::clone(&replica_registry)),
                ..Default::default()
            },
        ));
        replica_engine.wait_ready().await.unwrap();

        let replica = Arc::new(ReplicationClient {
            engine: Arc::clone(&replica_engine),
            primary_addr: addr,
            expected_primary_id: None,
            secret: None,
            applied: Arc::default(),
            syncing: Arc::new(AtomicBool::new(false)),
        });
        let session = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move {
                let stream = TcpStream::connect(addr).await?;
                let mut backoff = INITIAL_BACKOFF;
                replica.sync(stream, &mut backoff).await
            }
        });

        let mut loaded = false;
        for _ in 0..200 {
            if replica_registry
                .read()
                .unwrap()
                .iter_schemas()
                .any(|(name, _)| name == "demo_schema")
            {
                loaded = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(loaded, "full sync should load schema into replica registry");
        session.abort();
        drop(replica);
        drop(replica_engine);
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Restart replica from disk with a brand-new empty SchemaRegistry:
        // shard 0's AOF replay must restore `demo_schema`!
        let restarted_registry = ember_core::schema::SchemaRegistry::shared();
        let restarted_engine = Engine::with_config(
            1,
            EngineConfig {
                persistence: Some(pcfg),
                schema_registry: Some(Arc::clone(&restarted_registry)),
                ..Default::default()
            },
        );
        restarted_engine.wait_ready().await.unwrap();
        assert!(
            restarted_registry
                .read()
                .unwrap()
                .iter_schemas()
                .any(|(name, bytes)| name == "demo_schema" && *bytes == descriptor),
            "replicated schema must survive replica restart via shard 0 AOF"
        );
    }
}
