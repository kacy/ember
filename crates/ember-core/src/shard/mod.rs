//! Shard: an independent partition of the keyspace.
//!
//! ## thread-per-core, shared-nothing model
//!
//! Each shard runs as a single tokio task that exclusively owns its [`Keyspace`]
//! partition. All reads and mutations execute serially inside one task, with no
//! mutexes, read-write locks, or cross-thread cache-line bouncing on the hot path.
//!
//! ## bounded channel backpressure & reply modes
//!
//! Callers send requests over a bounded `mpsc` channel using `send().await`,
//! which applies async backpressure when a shard falls behind rather than
//! growing an unbounded queue. Three message shapes keep channel overhead low:
//! - single requests with a one-shot reply channel,
//! - single requests using a caller-owned reusable `mpsc(1)` reply channel on
//!   the P=1 fast path (avoiding per-command `oneshot` allocation), and
//! - batched vectors of pipelined requests sharing one channel slot.
//!
//! ## pipeline draining
//!
//! After waking from `select!`, the loop drains queued messages with
//! `try_recv()` (up to [`MAX_DRAIN`]) before flushing the AOF/replication burst
//! and re-entering `select!`, amortizing scheduler wakeups and syscalls across
//! pipelined bursts while keeping expiry and fsync ticks responsive.
//!
//! ## AOF linearizability
//!
//! Because all mutations execute serially in one task, the AOF and replication
//! stream form a linearized per-shard history indexed by a monotonically
//! increasing offset.

mod aof;
mod blocking;
mod dispatch;
mod persistence;
mod request;

pub use aof::from_aof_record;
pub use blocking::{BlockingWaiter, PopDelivery, PopWaiter, ZPopDelivery, ZPopWaiter};
pub use request::{
    LInsertRequest, ScoreSide, ShardRequest, ShardResponse, ZLexCountRequest, ZRangeByLexRequest,
};
#[cfg(feature = "protobuf")]
pub use request::{ProtoFindRequest, ProtoSetRequest};
#[cfg(feature = "vector")]
pub use request::{VAddBatchRequest, VAddRequest};

use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ember_persistence::aof::{AofRecord, AofWriter, FsyncPolicy};
use smallvec::SmallVec;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tracing::{debug, error, info};

use crate::dropper::DropHandle;
use crate::error::ShardError;
use crate::expiry;
use crate::keyspace::{Keyspace, ListSide, ShardConfig};
use crate::types::Value;

use dispatch::dispatch;
use request::ShardMessage;

/// Maximum queued messages drained per `select!` wakeup before returning to
/// service expiry and fsync ticks.
const MAX_DRAIN: usize = 256;

/// Maximum fsync ticks (60 seconds at the default 1s interval) to wait between
/// automatic encrypted-AOF rekey retries after persistent I/O errors.
const MAX_REKEY_BACKOFF_TICKS: u32 = 60;

/// Reply to a write that applied in memory but failed to persist to the AOF.
const AOF_WRITE_FAILED: &str = "ERR write applied in memory but could not be persisted to the AOF";

/// Reply when writes are blocked because the AOF is in a failing state.
const AOF_REJECTING_WRITES: &str =
    "ERR the aof can't be written (disk full?), so writes are rejected until it can";

/// Mutations broadcast to replication subscribers, one event per burst of
/// requests a shard handles.
///
/// Each record has a per-shard offset that increases by one per record.
/// The first record's offset is `offset`, the next is `offset + 1`, and so on.
#[derive(Debug, Clone)]
pub struct ReplicationEvent {
    /// The shard that produced this event.
    pub shard_id: u16,
    /// Offset of the first record.
    pub offset: u64,
    /// The mutation records, in order, ready to replay on a replica.
    pub records: Arc<[AofRecord]>,
}

/// Optional persistence configuration for a shard.
#[derive(Debug, Clone)]
pub struct ShardPersistenceConfig {
    /// Directory where AOF and snapshot files live.
    pub data_dir: PathBuf,
    /// Whether to write an AOF log of mutations.
    pub append_only: bool,
    /// When to fsync the AOF file.
    pub fsync_policy: FsyncPolicy,
    /// Optional encryption key for data at rest (v3 encrypted format).
    #[cfg(feature = "encryption")]
    pub encryption_key: Option<ember_persistence::encryption::EncryptionKey>,
}

/// Parameters for constructing a shard via [`prepare_shard`] or [`spawn_shard`].
pub(crate) struct ShardInit {
    pub buffer: usize,
    pub config: ShardConfig,
    pub persistence: Option<ShardPersistenceConfig>,
    pub drop_handle: Option<DropHandle>,
    pub replication_tx: Option<broadcast::Sender<ReplicationEvent>>,
    pub expired_tx: Option<broadcast::Sender<String>>,
    #[cfg(feature = "protobuf")]
    pub schema_registry: Option<crate::schema::SharedSchemaRegistry>,
}

#[cfg(test)]
impl ShardInit {
    pub(super) fn for_test(buffer: usize, config: ShardConfig) -> Self {
        Self {
            buffer,
            config,
            persistence: None,
            drop_handle: None,
            replication_tx: None,
            expired_tx: None,
            #[cfg(feature = "protobuf")]
            schema_registry: None,
        }
    }
}

/// A cloneable handle for sending commands to a shard task.
#[derive(Debug, Clone)]
pub struct ShardHandle {
    tx: mpsc::Sender<ShardMessage>,
    replication_offset: Arc<AtomicU64>,
}

impl ShardHandle {
    /// Returns the offset of the last replication event this shard recorded.
    ///
    /// The shard advances it before replying to a write, so once a client has
    /// its reply the offset already covers that write (`WAIT` relies on this).
    pub fn replication_offset(&self) -> u64 {
        self.replication_offset.load(Ordering::Acquire)
    }

    /// Sends a request and waits for the response.
    ///
    /// Returns [`ShardError::Unavailable`] if the shard task has stopped.
    pub async fn send(&self, request: ShardRequest) -> Result<ShardResponse, ShardError> {
        let rx = self.dispatch(request).await?;
        rx.await.map_err(|_| ShardError::Unavailable)
    }

    /// Sends a request and returns its reply receiver without awaiting the result.
    pub async fn dispatch(
        &self,
        request: ShardRequest,
    ) -> Result<oneshot::Receiver<ShardResponse>, ShardError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(ShardMessage::Single {
                request,
                reply: reply_tx,
            })
            .await
            .map_err(|_| ShardError::Unavailable)?;
        Ok(reply_rx)
    }

    /// Sends a request using a caller-owned reusable `mpsc` reply channel,
    /// avoiding a per-command `oneshot` heap allocation on the P=1 path.
    pub async fn dispatch_reusable(
        &self,
        request: ShardRequest,
        reply: mpsc::Sender<ShardResponse>,
    ) -> Result<(), ShardError> {
        self.tx
            .send(ShardMessage::SingleReusable { request, reply })
            .await
            .map_err(|_| ShardError::Unavailable)
    }

    /// Sends a batch of requests as a single channel message, returning one
    /// receiver per request in order.
    pub async fn dispatch_batch(
        &self,
        mut requests: Vec<ShardRequest>,
    ) -> Result<Vec<oneshot::Receiver<ShardResponse>>, ShardError> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        if requests.len() == 1 {
            if let Some(req) = requests.pop() {
                let rx = self.dispatch(req).await?;
                return Ok(vec![rx]);
            }
        }
        let mut receivers = Vec::with_capacity(requests.len());
        let mut entries = Vec::with_capacity(requests.len());
        for request in requests {
            let (tx, rx) = oneshot::channel();
            entries.push((request, tx));
            receivers.push(rx);
        }
        self.tx
            .send(ShardMessage::Batch(entries))
            .await
            .map_err(|_| ShardError::Unavailable)?;
        Ok(receivers)
    }
}

/// Everything needed to drive a shard on a specific runtime.
///
/// Created by [`Engine::prepare`](crate::Engine::prepare) without spawning any
/// tasks. Pass this to [`run_prepared`] on the target tokio runtime.
pub struct PreparedShard {
    rx: mpsc::Receiver<ShardMessage>,
    config: ShardConfig,
    persistence: Option<ShardPersistenceConfig>,
    drop_handle: Option<DropHandle>,
    replication_tx: Option<broadcast::Sender<ReplicationEvent>>,
    replication_offset: Arc<AtomicU64>,
    expired_tx: Option<broadcast::Sender<String>>,
    #[cfg(feature = "protobuf")]
    schema_registry: Option<crate::schema::SharedSchemaRegistry>,
}

/// Creates a channel and [`PreparedShard`] without spawning a task.
pub(crate) fn prepare_shard(init: ShardInit) -> (ShardHandle, PreparedShard) {
    let (tx, rx) = mpsc::channel(init.buffer);
    let replication_offset = Arc::new(AtomicU64::new(0));
    let prepared = PreparedShard {
        rx,
        config: init.config,
        persistence: init.persistence,
        drop_handle: init.drop_handle,
        replication_tx: init.replication_tx,
        replication_offset: Arc::clone(&replication_offset),
        expired_tx: init.expired_tx,
        #[cfg(feature = "protobuf")]
        schema_registry: init.schema_registry,
    };
    (
        ShardHandle {
            tx,
            replication_offset,
        },
        prepared,
    )
}

/// Spawns a shard task on the current runtime and returns its [`ShardHandle`].
#[cfg(test)]
pub(crate) fn spawn_shard(init: ShardInit) -> ShardHandle {
    let (handle, prepared) = prepare_shard(init);
    tokio::spawn(run_prepared(prepared));
    handle
}

/// Runs the shard's main event loop on the current runtime.
///
/// Recovers persisted state before reading the first request, then processes
/// commands, active expiration ticks, and periodic AOF fsyncs until all
/// [`ShardHandle`] senders are dropped.
pub async fn run_prepared(prepared: PreparedShard) {
    run_prepared_inner(prepared, std::future::pending()).await;
}

/// Runs the shard's main event loop until either all [`ShardHandle`] senders
/// are dropped or `shutdown` transitions to `true`.
///
/// When `shutdown` fires, drains any already-queued requests in `rx`, finishes
/// any in-flight background snapshot cleanly (feeding all remaining entries,
/// awaiting the writer, and re-anchoring the AOF), and drops `AofWriter`
/// (which flushes and fsyncs remaining records) before returning.
pub async fn run_prepared_until(prepared: PreparedShard, mut shutdown: watch::Receiver<bool>) {
    let stop = async move {
        let _ = shutdown.wait_for(|&s| s).await;
    };
    run_prepared_inner(prepared, stop).await;
}

async fn run_prepared_inner(prepared: PreparedShard, stop: impl Future<Output = ()>) {
    let Some((mut state, mut rx, expiry_interval, fsync_interval)) = ShardState::init(prepared)
    else {
        return;
    };

    let mut expiry_tick = tokio::time::interval(expiry_interval);
    expiry_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut fsync_tick = tokio::time::interval(fsync_interval);
    fsync_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    tokio::pin!(stop);

    loop {
        tokio::select! {
            _ = &mut stop => {
                state.drain_all_queued(&mut rx);
                break;
            }
            msg = rx.recv() => {
                let Some(msg) = msg else { break };
                state.handle_burst(msg, &mut rx);
            }
            _ = expiry_tick.tick() => {
                state.on_expiry_tick();
            }
            _ = fsync_tick.tick(), if state.aof.is_some() => {
                state.on_fsync_tick();
            }
            event = async {
                match state.bg_save.as_mut() {
                    Some(bg) => persistence::next_bg_save_event(bg).await,
                    None => std::future::pending().await,
                }
            }, if state.bg_save.is_some() => {
                state.handle_bg_save_event(event);
            }
            (idx, channel_open) = async {
                persistence::next_repl_sync_ready(&mut state.repl_syncs).await
            }, if !state.repl_syncs.is_empty() => {
                state.handle_repl_sync_ready(idx, channel_open);
            }
        }
    }

    // Abort any in-flight replication snapshot streams so replicas observe a
    // clean disconnect instead of a silently truncated snapshot, and finish
    // any in-flight background snapshot cleanly before exiting.
    state.abort_repl_syncs_on_shutdown();
    state.finish_bg_save_on_shutdown().await;

    // Dropping `state.aof` drops the underlying `AofWriter`, which flushes and
    // fsyncs any remaining records before the task exits.
}

/// Optional completion notifier supplied by `StartBackgroundSnapshot`.
type BgSaveDoneTx = oneshot::Sender<Result<(), String>>;

/// A client-triggered snapshot request deferred while an internal encrypted-AOF
/// auto-rekey background snapshot finishes on this shard.
enum PendingSnapshot {
    Background {
        done: Option<BgSaveDoneTx>,
        require_aof_compaction: bool,
    },
    Sync {
        reply: ReplySender,
    },
}

/// Owns all shard-local runtime state for the event loop.
struct ShardState {
    keyspace: Keyspace,
    aof: Option<aof::AofLog>,
    hold_replies: bool,
    held_replies: Vec<HeldReply>,
    held_deliveries: Vec<blocking::HeldDelivery>,
    persistence: Option<ShardPersistenceConfig>,
    bg_save: Option<persistence::BgSaveState>,
    repl_syncs: Vec<persistence::ReplSyncState>,
    expiry_hold: bool,
    pending_snapshot: Option<PendingSnapshot>,
    rekey_backoff_ticks: u32,
    rekey_cooldown_ticks: u32,
    shard_id: u16,
    replication: Option<aof::ReplicationLog>,
    expired_tx: Option<broadcast::Sender<String>>,
    waiters: blocking::WaiterMap,
    zset_waiters: blocking::ZSetWaiterMap,
    #[cfg(feature = "protobuf")]
    schema_registry: Option<crate::schema::SharedSchemaRegistry>,
    #[cfg(test)]
    force_needs_rekey: bool,
    #[cfg(test)]
    auto_rekey_attempts: u32,
}

impl ShardState {
    /// Recovers persisted files, opens and anchors the AOF if configured, and
    /// returns the initialized state alongside the receiver and tick intervals.
    /// Returns `None` if recovery or AOF startup fails so the shard exits
    /// cleanly without modifying files on disk.
    fn init(
        prepared: PreparedShard,
    ) -> Option<(Self, mpsc::Receiver<ShardMessage>, Duration, Duration)> {
        let PreparedShard {
            rx,
            config,
            persistence,
            drop_handle,
            replication_tx,
            replication_offset,
            expired_tx,
            #[cfg(feature = "protobuf")]
            schema_registry,
        } = prepared;

        let shard_id = config.shard_id;
        let replication =
            replication_tx.map(|tx| aof::ReplicationLog::new(tx, replication_offset, shard_id));
        // tokio::time::interval panics on zero durations.
        let expiry_interval = config.expiry_interval.max(Duration::from_millis(1));
        let fsync_interval = config.fsync_interval.max(Duration::from_millis(1));

        let mut keyspace = Keyspace::with_config(config);
        if let Some(handle) = drop_handle {
            keyspace.set_drop_handle(handle);
        }

        // Recover snapshot + AOF before opening the AOF writer so a corrupt
        // file leaves disk state untouched and makes `Engine::wait_ready` fail.
        let (mut stale_aof, mut unanchored_aof) = (false, false);
        if let Some(ref pcfg) = persistence {
            match persistence::recover(
                &mut keyspace,
                pcfg,
                shard_id,
                #[cfg(feature = "protobuf")]
                schema_registry.as_ref(),
            ) {
                Ok(result) => {
                    stale_aof = result.stale_aof;
                    unanchored_aof = result.unanchored_aof;
                }
                Err(e) => {
                    error!(
                        shard_id,
                        "{e}; the shard is not starting and its files are untouched"
                    );
                    return None;
                }
            }
        }
        // Keys that expired during recovery are not live notifications.
        keyspace.take_expired();

        let fsync_policy = persistence
            .as_ref()
            .map_or(FsyncPolicy::No, |p| p.fsync_policy);
        let mut aof = match persistence.as_ref().filter(|p| p.append_only) {
            Some(pcfg) => {
                let path = ember_persistence::aof::aof_path(&pcfg.data_dir, shard_id);
                #[cfg(feature = "encryption")]
                let writer = match pcfg.encryption_key {
                    Some(ref key) => {
                        AofWriter::open_encrypted_for_shard(path, key.clone(), shard_id)
                    }
                    None => AofWriter::open(path),
                };
                #[cfg(not(feature = "encryption"))]
                let writer = AofWriter::open(path);

                match writer {
                    Ok(w) => Some(aof::AofLog::new(w, fsync_policy, shard_id)),
                    Err(e) => {
                        error!(
                            shard_id,
                            "failed to open the aof, so the shard is not starting: {e}"
                        );
                        return None;
                    }
                }
            }
            None => None,
        };

        // Only rewrite when an AOF writer is actually active and needs anchoring,
        // format conversion, rekeying, or replacement of a stale pre-snapshot log.
        if aof
            .as_ref()
            .is_some_and(|a| stale_aof || unanchored_aof || a.needs_rewrite() || a.needs_rekey())
        {
            info!(shard_id, "rewriting the aof from a snapshot");
            if let ShardResponse::Err(e) = persistence::handle_snapshot(
                &keyspace,
                persistence.as_ref(),
                aof.as_mut(),
                shard_id,
                #[cfg(feature = "protobuf")]
                schema_registry.as_ref(),
            ) {
                error!(
                    shard_id,
                    "aof rewrite failed, so the shard is not starting: {e}"
                );
                return None;
            }
        }

        // Hold replies and blocking-pop deliveries until the burst's AOF write
        // reaches the OS. Under `Always`, `append` already fsyncs before replying.
        let hold_replies = aof.is_some() && fsync_policy != FsyncPolicy::Always;

        let state = Self {
            keyspace,
            aof,
            hold_replies,
            held_replies: Vec::new(),
            held_deliveries: Vec::new(),
            persistence,
            bg_save: None,
            repl_syncs: Vec::new(),
            expiry_hold: false,
            pending_snapshot: None,
            rekey_backoff_ticks: 0,
            rekey_cooldown_ticks: 0,
            shard_id,
            replication,
            expired_tx,
            waiters: blocking::WaiterMap::new(),
            zset_waiters: blocking::ZSetWaiterMap::new(),
            #[cfg(feature = "protobuf")]
            schema_registry,
            #[cfg(test)]
            force_needs_rekey: false,
            #[cfg(test)]
            auto_rekey_attempts: 0,
        };
        Some((state, rx, expiry_interval, fsync_interval))
    }

    #[inline]
    fn aof_failing(&self) -> bool {
        self.aof.as_ref().is_some_and(aof::AofLog::failing)
    }

    /// Sends a reply for a request that logged nothing, or holds it until the
    /// burst's AOF flush completes.
    #[inline]
    fn respond(&mut self, reply: ReplySender, response: ShardResponse) {
        self.respond_logged(reply, response, false);
    }

    /// Sends or holds a reply, flagging whether AOF flush failure must turn it
    /// into [`AOF_WRITE_FAILED`].
    #[inline]
    fn respond_logged(&mut self, reply: ReplySender, response: ShardResponse, logged: bool) {
        if self.hold_replies {
            self.held_replies.push(HeldReply {
                reply,
                response,
                logged,
            });
        } else {
            reply.send(response);
        }
    }

    fn drain_all_queued(&mut self, rx: &mut mpsc::Receiver<ShardMessage>) {
        while let Ok(msg) = rx.try_recv() {
            self.handle_burst(msg, rx);
        }
    }

    fn has_unsettled_burst(&self) -> bool {
        !self.held_deliveries.is_empty()
            || !self.held_replies.is_empty()
            || self.aof.as_ref().is_some_and(aof::AofLog::has_pending)
            || self
                .replication
                .as_ref()
                .is_some_and(aof::ReplicationLog::has_pending)
    }

    fn handle_burst(&mut self, first: ShardMessage, rx: &mut mpsc::Receiver<ShardMessage>) {
        self.process_message(first);
        drain_queued(rx, |msg| self.process_message(msg));
        self.settle_burst();
    }

    /// Flushes pending AOF and replication records for the current burst,
    /// delivers or rolls back held blocking-pop deliveries, and sends all held
    /// replies.
    fn settle_burst(&mut self) {
        let flushed = self.aof.as_mut().is_none_or(aof::AofLog::flush);
        if let Some(ref mut replication) = self.replication {
            if flushed {
                replication.flush();
            } else {
                replication.discard();
            }
        }
        self.send_expired();

        // Deliver blocking-pop items before held replies so a client whose
        // immediate BLPOP/BRPOP returned `Ok` already sees its item in `rx`.
        // On AOF flush failure, roll back in reverse order so multi-pop bursts
        // restore the list's exact element order.
        if flushed {
            for delivery in self.held_deliveries.drain(..) {
                delivery.deliver();
            }
        } else {
            for delivery in self.held_deliveries.drain(..).rev() {
                if let (Some(idx), Some(ref mut bg)) = (delivery.bg_aof_index, &mut self.bg_save) {
                    bg.remove_post_aof_at(idx);
                }
                delivery.cancel(&mut self.keyspace);
            }
        }
        for held in self.held_replies.drain(..) {
            let response = if held.logged && !flushed {
                ShardResponse::Err(AOF_WRITE_FAILED.into())
            } else {
                held.response
            };
            held.reply.send(response);
        }
    }

    fn on_expiry_tick(&mut self) {
        if self.expiry_hold {
            self.waiters.prune();
            self.zset_waiters.prune();
            return;
        }
        expiry::run_expiration_cycle(&mut self.keyspace);
        self.propagate_expired_keys();
        if self.has_unsettled_burst() {
            self.settle_burst();
        }
        self.waiters.prune();
        self.zset_waiters.prune();
    }

    #[inline]
    fn aof_needs_rekey(&self) -> bool {
        #[cfg(test)]
        if self.force_needs_rekey {
            return true;
        }
        self.aof.as_ref().is_some_and(aof::AofLog::needs_rekey)
    }

    fn reset_auto_rekey_backoff(&mut self) {
        self.rekey_backoff_ticks = 0;
        self.rekey_cooldown_ticks = 0;
    }

    fn record_auto_rekey_failure(&mut self) {
        self.rekey_backoff_ticks = if self.rekey_backoff_ticks == 0 {
            1
        } else {
            self.rekey_backoff_ticks
                .saturating_mul(2)
                .min(MAX_REKEY_BACKOFF_TICKS)
        };
        self.rekey_cooldown_ticks = self.rekey_backoff_ticks;
    }

    fn on_fsync_tick(&mut self) {
        if let Some(ref mut aof) = self.aof {
            aof.tick();
        }
        if !self.aof_needs_rekey() {
            self.reset_auto_rekey_backoff();
            return;
        }
        if self.bg_save.is_some() {
            return;
        }
        if self.rekey_cooldown_ticks > 0 {
            self.rekey_cooldown_ticks -= 1;
            if self.rekey_cooldown_ticks > 0 {
                return;
            }
        }
        #[cfg(test)]
        {
            self.auto_rekey_attempts += 1;
        }
        info!(
            shard_id = self.shard_id,
            "encrypted aof reached rekey threshold, rotating via background snapshot"
        );
        if let Err((e, _)) =
            self.try_start_bg_save(None, persistence::BgSaveOrigin::AutoRekey, false)
        {
            self.record_auto_rekey_failure();
            error!(
                shard_id = self.shard_id,
                backoff_ticks = self.rekey_backoff_ticks,
                "encrypted aof auto-rekey background snapshot failed to start: {e}"
            );
        }
    }

    fn try_start_bg_save(
        &mut self,
        done: Option<BgSaveDoneTx>,
        origin: persistence::BgSaveOrigin,
        require_aof_compaction: bool,
    ) -> Result<(), (String, Option<BgSaveDoneTx>)> {
        if self.bg_save.is_some() {
            return Err(("ERR Background save already in progress".into(), done));
        }
        match persistence::start_bg_save(
            &self.keyspace,
            self.persistence.as_ref(),
            self.aof.as_mut(),
            self.shard_id,
            None,
            #[cfg(feature = "protobuf")]
            self.schema_registry.as_ref(),
        ) {
            Ok(mut bg) => {
                bg.set_origin(origin);
                bg.set_done(done);
                bg.set_require_aof_compaction(require_aof_compaction);
                self.bg_save = Some(bg);
                self.sync_capture_evicted();
                Ok(())
            }
            Err(msg) => Err((msg, done)),
        }
    }

    fn run_sync_snapshot(&mut self) -> ShardResponse {
        let resp = persistence::handle_snapshot(
            &self.keyspace,
            self.persistence.as_ref(),
            self.aof.as_mut(),
            self.shard_id,
            #[cfg(feature = "protobuf")]
            self.schema_registry.as_ref(),
        );
        if matches!(resp, ShardResponse::Ok) && !self.aof_needs_rekey() {
            self.reset_auto_rekey_backoff();
        }
        resp
    }

    fn on_bg_save_finished(&mut self, finished: persistence::BgSaveFinished) {
        if finished.succeeded && !self.aof_needs_rekey() {
            self.reset_auto_rekey_backoff();
        } else if finished.origin == persistence::BgSaveOrigin::AutoRekey {
            self.record_auto_rekey_failure();
        }

        let Some(pending) = self.pending_snapshot.take() else {
            return;
        };
        if self.has_unsettled_burst() {
            self.settle_burst();
        }
        match pending {
            PendingSnapshot::Background {
                done,
                require_aof_compaction,
            } => {
                if let Err((msg, Some(tx))) = self.try_start_bg_save(
                    done,
                    persistence::BgSaveOrigin::Client,
                    require_aof_compaction,
                ) {
                    let _ = tx.send(Err(msg));
                }
            }
            PendingSnapshot::Sync { reply } => {
                let resp = self.run_sync_snapshot();
                reply.send(resp);
            }
        }
    }

    #[inline]
    pub(super) fn needs_cow(&self) -> bool {
        self.bg_save
            .as_ref()
            .is_some_and(persistence::BgSaveState::needs_cow)
            || self
                .repl_syncs
                .iter()
                .any(persistence::ReplSyncState::needs_cow)
    }

    fn sync_capture_evicted(&mut self) {
        self.keyspace.set_capture_evicted(self.needs_cow());
    }

    fn prune_finished_repl_syncs(&mut self) {
        self.repl_syncs.retain(|sync| !sync.is_done());
    }

    fn handle_repl_sync_ready(&mut self, idx: usize, channel_open: bool) {
        if let Some(sync) = self.repl_syncs.get_mut(idx) {
            if channel_open {
                sync.feed_chunk(&self.keyspace);
            } else {
                sync.on_channel_closed(&self.keyspace);
            }
            if sync.is_done() {
                self.repl_syncs.swap_remove(idx);
            }
        }
        self.sync_capture_evicted();
    }

    fn abort_repl_syncs_on_shutdown(&mut self) {
        for sync in self.repl_syncs.drain(..) {
            sync.abort_on_shutdown(&self.keyspace);
        }
        self.sync_capture_evicted();
    }

    fn handle_bg_save_event(&mut self, event: persistence::BgSaveEvent) {
        match event {
            persistence::BgSaveEvent::ReadyToFeed => {
                if let Some(ref mut bg) = self.bg_save {
                    bg.feed_chunk(&self.keyspace);
                }
                self.sync_capture_evicted();
            }
            persistence::BgSaveEvent::WriterChannelClosed => {
                if let Some(ref mut bg) = self.bg_save {
                    bg.on_writer_channel_closed(&self.keyspace);
                }
                self.sync_capture_evicted();
            }
            persistence::BgSaveEvent::SnapshotCompleted(result) => {
                if let Some(bg) = self.bg_save.take() {
                    match persistence::on_snapshot_completed(
                        bg,
                        result,
                        &self.keyspace,
                        self.aof.as_ref(),
                        self.shard_id,
                    ) {
                        persistence::SnapshotPhaseOutcome::Compacting(compacting) => {
                            self.bg_save = Some(compacting);
                        }
                        persistence::SnapshotPhaseOutcome::Finished(finished) => {
                            self.on_bg_save_finished(finished);
                        }
                    }
                }
                self.sync_capture_evicted();
            }
            persistence::BgSaveEvent::AofCompactionCompleted(result) => {
                if let Some(bg) = self.bg_save.take() {
                    let finished = persistence::complete_aof_compaction(
                        bg,
                        result,
                        self.aof.as_mut(),
                        self.shard_id,
                    );
                    self.on_bg_save_finished(finished);
                }
            }
        }
    }

    async fn finish_bg_save_on_shutdown(&mut self) {
        self.keyspace.set_capture_evicted(false);
        if let Some(bg) = self.bg_save.take() {
            bg.finish_on_shutdown(&self.keyspace, self.aof.as_mut(), self.shard_id)
                .await;
        }
        if let Some(pending) = self.pending_snapshot.take() {
            let resp = self.run_sync_snapshot();
            match pending {
                PendingSnapshot::Background { done, .. } => {
                    if let Some(tx) = done {
                        let outcome = match resp {
                            ShardResponse::Ok => Ok(()),
                            ShardResponse::Err(msg) => Err(msg),
                            other => Err(format!("ERR unexpected snapshot response: {other:?}")),
                        };
                        let _ = tx.send(outcome);
                    }
                }
                PendingSnapshot::Sync { reply } => {
                    reply.send(resp);
                }
            }
        }
    }

    /// Captures a single key's pre-mutation snapshot entry if a background save
    /// or replication snapshot stream is active and the key has not yet been emitted.
    #[cold]
    #[inline(never)]
    pub(super) fn cow_capture_key(&mut self, key: &str) {
        if let Some(ref mut bg) = self.bg_save {
            bg.capture_key(key, &self.keyspace);
        }
        for sync in &mut self.repl_syncs {
            sync.capture_key(key, &self.keyspace);
        }
        self.prune_finished_repl_syncs();
        self.sync_capture_evicted();
    }

    /// Captures any entries evicted during the preceding write command so active
    /// background snapshots and replication streams never drop a T0 key due to
    /// LRU eviction.
    #[cold]
    #[inline(never)]
    fn cow_capture_evicted(&mut self) {
        let evicted = self.keyspace.take_evicted_entries();
        if evicted.is_empty() {
            return;
        }
        for (key, entry) in evicted {
            if let Some(ref mut bg) = self.bg_save {
                bg.capture_evicted_entry(
                    key.as_str(),
                    &entry.value,
                    entry.expires_at_ms,
                    &self.keyspace,
                );
            }
            for sync in &mut self.repl_syncs {
                sync.capture_evicted_entry(
                    key.as_str(),
                    &entry.value,
                    entry.expires_at_ms,
                    &self.keyspace,
                );
            }
            self.keyspace.defer_drop_value(entry.value);
        }
        self.prune_finished_repl_syncs();
        self.sync_capture_evicted();
    }

    /// Pre-mutation CoW hook invoked when a background snapshot or replication
    /// full-sync stream is active.
    ///
    /// Matches every `ShardRequest` variant exhaustively so adding a new write
    /// command requires specifying which key(s) it mutates.
    #[cold]
    #[inline(never)]
    fn cow_capture_for_request(&mut self, request: &ShardRequest) {
        match request {
            // Whole-keyspace wipes move the owned EntryMap out of Keyspace in
            // O(1) without cloning so unemitted entries drain incrementally
            // without a 2x RAM spike.
            ShardRequest::FlushDb | ShardRequest::FlushDbAsync => {
                let bg_needs = self
                    .bg_save
                    .as_ref()
                    .is_some_and(persistence::BgSaveState::needs_flush_take);
                let repl_needs = self
                    .repl_syncs
                    .iter()
                    .filter(|s| s.needs_flush_take())
                    .count();
                let total = usize::from(bg_needs) + repl_needs;
                if total == 1 {
                    let old = self.keyspace.take_entries_for_flush();
                    if bg_needs {
                        if let Some(ref mut bg) = self.bg_save {
                            bg.install_flushed_entries(persistence::FlushedEntries::Owned(old));
                        }
                    } else if let Some(sync) =
                        self.repl_syncs.iter_mut().find(|s| s.needs_flush_take())
                    {
                        sync.install_flushed_entries(persistence::FlushedEntries::Owned(old));
                    }
                    self.sync_capture_evicted();
                } else if total > 1 {
                    let shared = Arc::new(self.keyspace.take_entries_for_flush());
                    if bg_needs {
                        if let Some(ref mut bg) = self.bg_save {
                            bg.install_flushed_entries(persistence::FlushedEntries::Shared(
                                Arc::clone(&shared),
                            ));
                        }
                    }
                    for sync in &mut self.repl_syncs {
                        if sync.needs_flush_take() {
                            sync.install_flushed_entries(persistence::FlushedEntries::Shared(
                                Arc::clone(&shared),
                            ));
                        }
                    }
                    self.sync_capture_evicted();
                }
            }

            // Single-key mutations targeting `key`.
            ShardRequest::Set { key, .. }
            | ShardRequest::Incr { key }
            | ShardRequest::Decr { key }
            | ShardRequest::IncrBy { key, .. }
            | ShardRequest::DecrBy { key, .. }
            | ShardRequest::IncrByFloat { key, .. }
            | ShardRequest::Append { key, .. }
            | ShardRequest::SetRange { key, .. }
            | ShardRequest::SetBit { key, .. }
            | ShardRequest::Del { key }
            | ShardRequest::DelIfVersion { key, .. }
            | ShardRequest::Unlink { key }
            | ShardRequest::Expire { key, .. }
            | ShardRequest::Persist { key }
            | ShardRequest::Pexpire { key, .. }
            | ShardRequest::Expireat { key, .. }
            | ShardRequest::Pexpireat { key, .. }
            | ShardRequest::GetDel { key }
            | ShardRequest::GetSet { key, .. }
            | ShardRequest::GetEx { key, .. }
            | ShardRequest::RestoreKey { key, .. }
            | ShardRequest::ReplicateRestoreKey { key, .. }
            | ShardRequest::LPush { key, .. }
            | ShardRequest::LPushX { key, .. }
            | ShardRequest::RPush { key, .. }
            | ShardRequest::RPushX { key, .. }
            | ShardRequest::LPop { key }
            | ShardRequest::RPop { key }
            | ShardRequest::LPopCount { key, .. }
            | ShardRequest::RPopCount { key, .. }
            | ShardRequest::BLPop { key, .. }
            | ShardRequest::BRPop { key, .. }
            | ShardRequest::LSet { key, .. }
            | ShardRequest::LTrim { key, .. }
            | ShardRequest::LRem { key, .. }
            | ShardRequest::LmpopSingle { key, .. }
            | ShardRequest::ZAdd { key, .. }
            | ShardRequest::ZRem { key, .. }
            | ShardRequest::ZIncrBy { key, .. }
            | ShardRequest::ZPopMin { key, .. }
            | ShardRequest::ZPopMax { key, .. }
            | ShardRequest::BZPopMin { key, .. }
            | ShardRequest::BZPopMax { key, .. }
            | ShardRequest::ZmpopSingle { key, .. }
            | ShardRequest::HSet { key, .. }
            | ShardRequest::HDel { key, .. }
            | ShardRequest::HIncrBy { key, .. }
            | ShardRequest::HIncrByFloat { key, .. }
            | ShardRequest::SAdd { key, .. }
            | ShardRequest::SRem { key, .. }
            | ShardRequest::SPop { key, .. }
            | ShardRequest::PfAdd { key, .. }
            | ShardRequest::PfMergeRegisters { key, .. }
            | ShardRequest::PfSetRegisters { key, .. } => {
                self.cow_capture_key(key);
            }
            ShardRequest::LInsert(req) => {
                self.cow_capture_key(&req.key);
            }

            // Single-key mutations targeting `dest` / `destination`.
            ShardRequest::BitOp { dest, .. }
            | ShardRequest::ZDiffStore { dest, .. }
            | ShardRequest::ZInterStore { dest, .. }
            | ShardRequest::ZUnionStore { dest, .. }
            | ShardRequest::SUnionStore { dest, .. }
            | ShardRequest::SInterStore { dest, .. }
            | ShardRequest::SDiffStore { dest, .. }
            | ShardRequest::PfMerge { dest, .. } => {
                self.cow_capture_key(dest);
            }
            ShardRequest::Copy { destination, .. } => {
                self.cow_capture_key(destination);
            }

            // Two-key mutations: both keys can be modified or overwritten.
            ShardRequest::Rename { key, newkey } | ShardRequest::RenameNx { key, newkey } => {
                self.cow_capture_key(key);
                self.cow_capture_key(newkey);
            }
            ShardRequest::LMove {
                source,
                destination,
                ..
            }
            | ShardRequest::SMove {
                source,
                destination,
                ..
            } => {
                self.cow_capture_key(source);
                self.cow_capture_key(destination);
            }

            // Multi-key atomic set.
            ShardRequest::MSetNx { pairs } => {
                for (key, _) in pairs {
                    self.cow_capture_key(key);
                }
            }

            // Vector writes.
            #[cfg(feature = "vector")]
            ShardRequest::VAdd(req) => {
                self.cow_capture_key(&req.key);
            }
            #[cfg(feature = "vector")]
            ShardRequest::VAddBatch(req) => {
                self.cow_capture_key(&req.key);
            }
            #[cfg(feature = "vector")]
            ShardRequest::VRem { key, .. } => {
                self.cow_capture_key(key);
            }

            // Protobuf writes.
            #[cfg(feature = "protobuf")]
            ShardRequest::ProtoSet(req) => {
                self.cow_capture_key(&req.key);
            }
            #[cfg(feature = "protobuf")]
            ShardRequest::ProtoSetField { key, .. } | ShardRequest::ProtoDelField { key, .. } => {
                self.cow_capture_key(key);
            }
            #[cfg(feature = "protobuf")]
            ShardRequest::ProtoRegisterAof { .. } => {
                // Schema registration writes only to the AOF (captured via post_snapshot_aof).
            }

            // Read-only and admin requests do not mutate keyspace entries.
            ShardRequest::Get { .. }
            | ShardRequest::Strlen { .. }
            | ShardRequest::GetRange { .. }
            | ShardRequest::GetBit { .. }
            | ShardRequest::BitCount { .. }
            | ShardRequest::BitPos { .. }
            | ShardRequest::Keys { .. }
            | ShardRequest::ObjectEncoding { .. }
            | ShardRequest::Exists { .. }
            | ShardRequest::RandomKey
            | ShardRequest::Touch { .. }
            | ShardRequest::Sort { .. }
            | ShardRequest::Ttl { .. }
            | ShardRequest::MemoryUsage { .. }
            | ShardRequest::Pttl { .. }
            | ShardRequest::Type { .. }
            | ShardRequest::Expiretime { .. }
            | ShardRequest::Pexpiretime { .. }
            | ShardRequest::LRange { .. }
            | ShardRequest::LLen { .. }
            | ShardRequest::LIndex { .. }
            | ShardRequest::LPos { .. }
            | ShardRequest::ZScore { .. }
            | ShardRequest::ZMScore { .. }
            | ShardRequest::ZRank { .. }
            | ShardRequest::ZRevRank { .. }
            | ShardRequest::ZCard { .. }
            | ShardRequest::ZRange { .. }
            | ShardRequest::ZRevRange { .. }
            | ShardRequest::ZCount { .. }
            | ShardRequest::ZRangeByScore { .. }
            | ShardRequest::ZRevRangeByScore { .. }
            | ShardRequest::ZRangeByLex(_)
            | ShardRequest::ZLexCount(_)
            | ShardRequest::ZDiff { .. }
            | ShardRequest::ZInter { .. }
            | ShardRequest::ZUnion { .. }
            | ShardRequest::ZRandMember { .. }
            | ShardRequest::HGet { .. }
            | ShardRequest::HGetAll { .. }
            | ShardRequest::HExists { .. }
            | ShardRequest::HLen { .. }
            | ShardRequest::HKeys { .. }
            | ShardRequest::HVals { .. }
            | ShardRequest::HMGet { .. }
            | ShardRequest::HRandField { .. }
            | ShardRequest::SMembers { .. }
            | ShardRequest::SIsMember { .. }
            | ShardRequest::SCard { .. }
            | ShardRequest::SUnion { .. }
            | ShardRequest::SInter { .. }
            | ShardRequest::SDiff { .. }
            | ShardRequest::SRandMember { .. }
            | ShardRequest::SMisMember { .. }
            | ShardRequest::SInterCard { .. }
            | ShardRequest::PfCount { .. }
            | ShardRequest::PfCountMulti { .. }
            | ShardRequest::PfMergeRead { .. }
            | ShardRequest::DbSize
            | ShardRequest::Stats
            | ShardRequest::KeyVersion { .. }
            | ShardRequest::Scan { .. }
            | ShardRequest::SScan { .. }
            | ShardRequest::HScan { .. }
            | ShardRequest::ZScan { .. }
            | ShardRequest::CountKeysInSlot { .. }
            | ShardRequest::GetKeysInSlot { .. }
            | ShardRequest::DumpKey { .. }
            | ShardRequest::UpdateMemoryConfig { .. }
            | ShardRequest::Snapshot
            | ShardRequest::StartBackgroundSnapshot { .. }
            | ShardRequest::StartBackgroundAofRewrite { .. }
            | ShardRequest::SerializeSnapshot
            | ShardRequest::StreamSnapshot
            | ShardRequest::SetExpiryHold { .. }
            | ShardRequest::RewriteAof
            | ShardRequest::DropBlockedWaiters => {}
            #[cfg(feature = "vector")]
            ShardRequest::VSim { .. }
            | ShardRequest::VGet { .. }
            | ShardRequest::VCard { .. }
            | ShardRequest::VDim { .. }
            | ShardRequest::VInfo { .. } => {}
            #[cfg(feature = "protobuf")]
            ShardRequest::ProtoGet { .. }
            | ShardRequest::ProtoType { .. }
            | ShardRequest::ProtoScan { .. }
            | ShardRequest::ProtoFind(_) => {}
        }
    }

    fn send_expired(&mut self) {
        let expired = self.keyspace.take_expired();
        if let Some(tx) = self
            .expired_tx
            .as_ref()
            .filter(|tx| tx.receiver_count() > 0)
        {
            for key in expired {
                let _ = tx.send(key);
            }
        }
    }

    /// Drains keys removed by lazy or active expiration, broadcasts keyspace
    /// notifications, and emits synthetic `DEL` records to the AOF, in-flight
    /// background snapshot delta, and replication stream so AOF replay and
    /// replicas always delete expired keys before a later write reuses them.
    #[cold]
    #[inline(never)]
    pub(super) fn propagate_expired_keys(&mut self) {
        let expired = self.keyspace.take_expired();
        if expired.is_empty() {
            return;
        }
        if let Some(tx) = self
            .expired_tx
            .as_ref()
            .filter(|tx| tx.receiver_count() > 0)
        {
            for key in &expired {
                let _ = tx.send(key.clone());
            }
        }
        if (self.aof.is_none() && self.replication.is_none()) || self.expiry_hold {
            return;
        }
        let records: Vec<AofRecord> = expired
            .into_iter()
            .map(|key| AofRecord::Del { key })
            .collect();
        let mut records = Some(records);
        let mut aof_ok = true;
        if let Some(ref mut aof) = self.aof {
            if aof.failing() {
                aof_ok = false;
            } else {
                aof_ok = aof.append(records.as_ref().expect("records present"));
                if let Some(ref mut bg) = self.bg_save {
                    let bg_records = if aof_ok && self.replication.is_some() {
                        records.clone().expect("records present")
                    } else {
                        records.take().expect("records present")
                    };
                    bg.extend_post_aof(bg_records);
                }
            }
        }
        if aof_ok {
            if let (Some(ref mut replication), Some(records)) = (&mut self.replication, records) {
                replication.push(records);
            }
        }
    }

    fn process_message(&mut self, msg: ShardMessage) {
        match msg {
            ShardMessage::Single { request, reply } => {
                self.process_single(request, ReplySender::Oneshot(reply));
            }
            ShardMessage::SingleReusable { request, reply } => {
                self.process_single(request, ReplySender::Reusable(reply));
            }
            ShardMessage::Batch(entries) => {
                for (request, reply) in entries {
                    self.process_single(request, ReplySender::Oneshot(reply));
                }
            }
        }
    }

    fn process_single(&mut self, request: ShardRequest, reply: ReplySender) {
        // Handle SetExpiryHold before acquiring any thread-local expiry hold
        // guard so clearing `hold` immediately purges remaining expired keys.
        if let ShardRequest::SetExpiryHold { hold } = request {
            self.expiry_hold = hold;
            if !hold {
                self.keyspace.remove_expired();
                // Keys expired during full-sync catch-up are not live events.
                self.keyspace.take_expired();
            }
            self.respond(reply, ShardResponse::Ok);
            return;
        }

        // Scoped to this synchronous call so other shards on the same worker
        // thread are never affected while a replica shard catches up.
        let _expiry_hold = self.expiry_hold.then(crate::time::hold_expiry);

        // Ultra-hot read fast path: GET never mutates, evicts, or wakes waiters.
        if let ShardRequest::Get { key } = request {
            let resp = match self.keyspace.get_string(&key) {
                Ok(v) => ShardResponse::Value(v.map(Value::String)),
                Err(_) => ShardResponse::WrongType,
            };
            if self.keyspace.has_expired() {
                self.propagate_expired_keys();
            }
            self.respond(reply, resp);
            return;
        }

        // Reject writes while the AOF is failing. Reads and admin commands
        // still proceed so operators can inspect and compact.
        if self.aof_failing() && request.is_write() {
            self.respond(reply, ShardResponse::Err(AOF_REJECTING_WRITES.into()));
            return;
        }

        // Intercept admin control commands, stats, and blocking pops before dispatch.
        match request {
            ShardRequest::Stats => {
                let mut stats = self.keyspace.stats();
                if let Some(ref aof) = self.aof {
                    stats.aof_failing = aof.failing();
                    stats.aof_sync_failed = aof.is_sync_failed_latched();
                }
                self.respond(reply, ShardResponse::Stats(Box::new(stats)));
                return;
            }
            ShardRequest::BLPop { key, waiter } => {
                blocking::handle_blocking_pop(key, waiter, ListSide::Left, reply, self);
                return;
            }
            ShardRequest::BRPop { key, waiter } => {
                blocking::handle_blocking_pop(key, waiter, ListSide::Right, reply, self);
                return;
            }
            ShardRequest::BZPopMin { key, waiter } => {
                blocking::handle_blocking_zpop(key, waiter, ScoreSide::Min, reply, self);
                return;
            }
            ShardRequest::BZPopMax { key, waiter } => {
                blocking::handle_blocking_zpop(key, waiter, ScoreSide::Max, reply, self);
                return;
            }
            ShardRequest::DropBlockedWaiters => {
                self.waiters.clear();
                self.zset_waiters.clear();
                self.respond(reply, ShardResponse::Ok);
                return;
            }
            ShardRequest::SerializeSnapshot => {
                if self.has_unsettled_burst() {
                    self.settle_burst();
                }
                let offset = self
                    .replication
                    .as_ref()
                    .map_or(0, aof::ReplicationLog::offset);
                let resp =
                    persistence::handle_serialize_snapshot(&self.keyspace, self.shard_id, offset);
                self.respond(reply, resp);
                return;
            }
            ShardRequest::StreamSnapshot => {
                if self.has_unsettled_burst() {
                    self.settle_burst();
                }
                let offset = self
                    .replication
                    .as_ref()
                    .map_or(0, aof::ReplicationLog::offset);
                let (sync_state, resp) =
                    persistence::start_repl_sync(&self.keyspace, self.shard_id, offset);
                if let Some(sync) = sync_state {
                    self.repl_syncs.push(sync);
                    self.sync_capture_evicted();
                }
                self.respond(reply, resp);
                return;
            }
            ShardRequest::StartBackgroundSnapshot { done } => {
                self.handle_start_background_persistence(done, false, reply);
                return;
            }
            ShardRequest::StartBackgroundAofRewrite { done } => {
                self.handle_start_background_persistence(done, true, reply);
                return;
            }
            ShardRequest::Snapshot | ShardRequest::RewriteAof => {
                if let Some(ref bg) = self.bg_save {
                    if bg.is_auto_rekey() && self.pending_snapshot.is_none() {
                        if self.has_unsettled_burst() {
                            self.settle_burst();
                        }
                        self.pending_snapshot = Some(PendingSnapshot::Sync { reply });
                    } else {
                        self.respond(
                            reply,
                            ShardResponse::Err("ERR Background save already in progress".into()),
                        );
                    }
                    return;
                }
                if self.has_unsettled_burst() {
                    self.settle_burst();
                }
                let resp = self.run_sync_snapshot();
                self.respond(reply, resp);
                return;
            }
            ShardRequest::UpdateMemoryConfig {
                max_memory,
                eviction_policy,
            } => {
                self.keyspace
                    .update_memory_config(max_memory, eviction_policy);
                self.respond(reply, ShardResponse::Ok);
                return;
            }
            _ => {}
        }

        // Pre-mutation point-in-time CoW capture when a background snapshot or
        // replication full-sync stream is active.
        if self.needs_cow() && request.is_write() {
            self.cow_capture_for_request(&request);
            self.sync_capture_evicted();
        }

        // Only check/clone a wake target when clients are actually blocked on that key.
        let wake_key = (!self.waiters.is_empty())
            .then(|| wake_target(&request))
            .flatten()
            .filter(|k| self.waiters.contains_key(k))
            .map(str::to_owned);
        let zset_wake_key = (!self.zset_waiters.is_empty())
            .then(|| zset_wake_target(&request))
            .flatten()
            .filter(|k| self.zset_waiters.contains_key(k))
            .map(str::to_owned);

        let (response, logged) = if self.aof.is_some() || self.replication.is_some() {
            self.dispatch_logged(request)
        } else {
            let resp = dispatch(
                &mut self.keyspace,
                request,
                None,
                #[cfg(feature = "protobuf")]
                self.schema_registry.as_ref(),
            );
            self.keyspace.clear_evicted();
            (resp, false)
        };

        if self.needs_cow() {
            self.cow_capture_evicted();
        }

        // Wake blocked waiters AFTER the write is logged so their pop
        // records always follow the write in the AOF and replication stream.
        if let Some(key) = wake_key {
            if is_wake_success(&response) && !self.aof_failing() {
                blocking::wake_blocked_waiters(&key, self);
            }
        }
        if let Some(key) = zset_wake_key {
            if is_zset_wake_success(&response) && !self.aof_failing() {
                blocking::wake_blocked_zset_waiters(&key, self);
            }
        }

        self.respond_logged(reply, response, logged);
    }

    fn handle_start_background_persistence(
        &mut self,
        done: Option<BgSaveDoneTx>,
        require_aof_compaction: bool,
        reply: ReplySender,
    ) {
        if let Some(ref bg) = self.bg_save {
            if bg.is_auto_rekey() && self.pending_snapshot.is_none() {
                if self.has_unsettled_burst() {
                    self.settle_burst();
                }
                self.pending_snapshot = Some(PendingSnapshot::Background {
                    done,
                    require_aof_compaction,
                });
                self.respond(reply, ShardResponse::Ok);
            } else {
                self.respond(
                    reply,
                    ShardResponse::Err("ERR Background save already in progress".into()),
                );
            }
            return;
        }
        // Always start BGSAVE / BGREWRITEAOF on a clean burst boundary so any
        // prior pending AOF writes and held blocking-pop deliveries are
        // flushed/settled (or rolled back) BEFORE capturing T0 state.
        if self.has_unsettled_burst() {
            self.settle_burst();
        }
        let resp = match self.try_start_bg_save(
            done,
            persistence::BgSaveOrigin::Client,
            require_aof_compaction,
        ) {
            Ok(()) => ShardResponse::Ok,
            Err((msg, _)) => ShardResponse::Err(msg),
        };
        self.respond(reply, resp);
    }

    /// Dispatches `request` with AOF/replication record collection enabled.
    /// Out-of-line so `SmallVec<[AofRecord; 1]>` stays off the memory-only hot
    /// path's stack frame.
    #[inline(never)]
    fn dispatch_logged(&mut self, request: ShardRequest) -> (ShardResponse, bool) {
        let is_write = request.is_write();
        let mut records: aof::AofBatch = SmallVec::new();
        let mut response = dispatch(
            &mut self.keyspace,
            request,
            Some(&mut records),
            #[cfg(feature = "protobuf")]
            self.schema_registry.as_ref(),
        );

        let expired = self.keyspace.take_expired();
        if !expired.is_empty() {
            if let Some(tx) = self
                .expired_tx
                .as_ref()
                .filter(|tx| tx.receiver_count() > 0)
            {
                for key in &expired {
                    let _ = tx.send(key.clone());
                }
            }
        }
        let evicted = self.keyspace.take_evicted();
        let emit_expired = !expired.is_empty() && !self.expiry_hold;
        if emit_expired || !evicted.is_empty() {
            // Lazy expirations and LRU evictions ran before the write applied,
            // so their synthetic DEL records must precede the command's own
            // records (e.g. DEL before INCR / LPUSH) even if the write failed.
            let extra = if emit_expired { expired.len() } else { 0 } + evicted.len();
            let mut ordered = aof::AofBatch::with_capacity(extra + records.len());
            if emit_expired {
                ordered.extend(expired.into_iter().map(|key| AofRecord::Del { key }));
            }
            ordered.extend(evicted.into_iter().map(|key| AofRecord::Del { key }));
            ordered.extend(records);
            records = ordered;
        }

        let mut logged = false;
        if !records.is_empty() {
            let mut records = Some(records);
            let mut aof_ok = true;
            if let Some(ref mut aof) = self.aof {
                if !is_write && aof.failing() {
                    aof_ok = false;
                } else {
                    if is_write {
                        logged = true;
                    }
                    aof_ok = aof.append(records.as_ref().expect("records present"));
                    if !aof_ok && is_write {
                        response = ShardResponse::Err(AOF_WRITE_FAILED.into());
                    }
                    if let Some(ref mut bg) = self.bg_save {
                        let bg_records = if aof_ok && self.replication.is_some() {
                            records.clone().expect("records present")
                        } else {
                            records.take().expect("records present")
                        };
                        bg.extend_post_aof(bg_records);
                    }
                }
            }
            if aof_ok {
                if let (Some(ref mut replication), Some(records)) = (&mut self.replication, records)
                {
                    replication.push(records);
                }
            }
        }
        (response, logged)
    }
}

/// Returns the destination key that could supply elements to blocked list
/// waiters if `request` succeeds.
fn wake_target(request: &ShardRequest) -> Option<&str> {
    match request {
        ShardRequest::LPush { key, .. }
        | ShardRequest::LPushX { key, .. }
        | ShardRequest::RPush { key, .. }
        | ShardRequest::RPushX { key, .. }
        | ShardRequest::RestoreKey { key, .. }
        | ShardRequest::ReplicateRestoreKey { key, .. } => Some(key),
        ShardRequest::LMove { destination, .. } | ShardRequest::Copy { destination, .. } => {
            Some(destination)
        }
        ShardRequest::Rename { newkey, .. } | ShardRequest::RenameNx { newkey, .. } => Some(newkey),
        _ => None,
    }
}

/// Returns `true` if `response` represents a successful mutation for any of
/// the commands matched by [`wake_target`].
fn is_wake_success(response: &ShardResponse) -> bool {
    matches!(
        response,
        ShardResponse::Ok
            | ShardResponse::Len(1..)
            | ShardResponse::Value(Some(_))
            | ShardResponse::Bool(true)
    )
}

/// Returns the destination key that could supply elements to blocked sorted-set
/// waiters if `request` succeeds.
fn zset_wake_target(request: &ShardRequest) -> Option<&str> {
    match request {
        ShardRequest::ZAdd { key, .. }
        | ShardRequest::ZIncrBy { key, .. }
        | ShardRequest::RestoreKey { key, .. }
        | ShardRequest::ReplicateRestoreKey { key, .. } => Some(key),
        ShardRequest::ZDiffStore { dest, .. }
        | ShardRequest::ZInterStore { dest, .. }
        | ShardRequest::ZUnionStore { dest, .. } => Some(dest),
        ShardRequest::Copy { destination, .. } => Some(destination),
        ShardRequest::Rename { newkey, .. } | ShardRequest::RenameNx { newkey, .. } => Some(newkey),
        _ => None,
    }
}

/// Returns `true` if `response` represents a successful mutation for any of
/// the commands matched by [`zset_wake_target`].
fn is_zset_wake_success(response: &ShardResponse) -> bool {
    matches!(
        response,
        ShardResponse::Ok
            | ShardResponse::Len(1..)
            | ShardResponse::Score(Some(_))
            | ShardResponse::Bool(true)
    )
}

/// Drains up to [`MAX_DRAIN`] already-queued messages from `rx` without
/// re-entering `select!`.
fn drain_queued(rx: &mut mpsc::Receiver<ShardMessage>, mut handle: impl FnMut(ShardMessage)) {
    for _ in 0..MAX_DRAIN {
        match rx.try_recv() {
            Ok(msg) => handle(msg),
            Err(_) => break,
        }
    }
}

/// Wraps either a one-shot or reusable `mpsc` sender for reply delivery.
enum ReplySender {
    Oneshot(oneshot::Sender<ShardResponse>),
    Reusable(mpsc::Sender<ShardResponse>),
}

impl ReplySender {
    fn send(self, response: ShardResponse) {
        match self {
            ReplySender::Oneshot(tx) => {
                let _ = tx.send(response);
            }
            ReplySender::Reusable(tx) => {
                if let Err(e) = tx.try_send(response) {
                    debug!("reusable reply channel full or closed: {e}");
                }
            }
        }
    }
}

/// A reply held until the burst's AOF flush finishes.
struct HeldReply {
    reply: ReplySender,
    response: ShardResponse,
    logged: bool,
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::keyspace::{EvictionPolicy, SetCondition};
    use crate::types::Value;

    #[tokio::test]
    async fn shard_round_trip() {
        let handle = spawn_shard(ShardInit::for_test(16, ShardConfig::default()));

        let resp = handle
            .send(ShardRequest::Set {
                key: "hello".into(),
                value: Bytes::from("world"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Ok));

        let resp = handle
            .send(ShardRequest::Get {
                key: "hello".into(),
            })
            .await
            .unwrap();
        match resp {
            ShardResponse::Value(Some(Value::String(data))) => {
                assert_eq!(data, Bytes::from("world"));
            }
            other => panic!("expected Value(Some(String)), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn expired_key_through_shard() {
        let handle = spawn_shard(ShardInit::for_test(16, ShardConfig::default()));

        handle
            .send(ShardRequest::Set {
                key: "temp".into(),
                value: Bytes::from("gone"),
                expire: Some(Duration::from_millis(10)),
                condition: SetCondition::Always,
            })
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(30)).await;

        let resp = handle
            .send(ShardRequest::Get { key: "temp".into() })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Value(None)));
    }

    #[tokio::test]
    async fn active_expiration_cleans_up_without_access() {
        let handle = spawn_shard(ShardInit::for_test(16, ShardConfig::default()));

        handle
            .send(ShardRequest::Set {
                key: "ephemeral".into(),
                value: Bytes::from("temp"),
                expire: Some(Duration::from_millis(10)),
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        handle
            .send(ShardRequest::Set {
                key: "persistent".into(),
                value: Bytes::from("stays"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(250)).await;

        assert!(matches!(
            handle
                .send(ShardRequest::Exists {
                    key: "ephemeral".into(),
                })
                .await
                .unwrap(),
            ShardResponse::Bool(false)
        ));
        assert!(matches!(
            handle
                .send(ShardRequest::Exists {
                    key: "persistent".into(),
                })
                .await
                .unwrap(),
            ShardResponse::Bool(true)
        ));
    }

    #[tokio::test]
    async fn dispatch_batch_handles_empty_single_and_multi() {
        let handle = spawn_shard(ShardInit::for_test(16, ShardConfig::default()));

        assert!(handle.dispatch_batch(Vec::new()).await.unwrap().is_empty());

        let single = handle
            .dispatch_batch(vec![ShardRequest::DbSize])
            .await
            .unwrap();
        assert_eq!(single.len(), 1);
        assert!(matches!(
            single.into_iter().next().unwrap().await.unwrap(),
            ShardResponse::Len(0)
        ));

        let multi = handle
            .dispatch_batch(vec![
                ShardRequest::Incr { key: "n".into() },
                ShardRequest::Incr { key: "n".into() },
            ])
            .await
            .unwrap();
        assert_eq!(multi.len(), 2);
        let mut results = Vec::new();
        for rx in multi {
            results.push(rx.await.unwrap());
        }
        assert!(matches!(results[0], ShardResponse::Integer(1)));
        assert!(matches!(results[1], ShardResponse::Integer(2)));
    }

    #[test]
    fn drain_stops_at_the_cap() {
        let (tx, mut rx) = mpsc::channel(MAX_DRAIN * 2);
        for _ in 0..MAX_DRAIN + 10 {
            tx.try_send(ShardMessage::Batch(Vec::new())).unwrap();
        }
        let mut handled = 0;
        drain_queued(&mut rx, |_| handled += 1);
        assert_eq!(handled, MAX_DRAIN);
        assert_eq!(rx.len(), 10);
    }

    #[test]
    fn is_write_classifies_read_admin_and_write_correctly() {
        // write commands
        assert!(ShardRequest::Set {
            key: "k".into(),
            value: Bytes::from("v"),
            expire: None,
            condition: SetCondition::Always,
        }
        .is_write());
        assert!(ShardRequest::Del { key: "k".into() }.is_write());
        assert!(ShardRequest::Incr { key: "k".into() }.is_write());
        assert!(ShardRequest::LPush {
            key: "k".into(),
            values: vec![],
        }
        .is_write());
        assert!(ShardRequest::HSet {
            key: "k".into(),
            fields: vec![],
        }
        .is_write());
        assert!(ShardRequest::SAdd {
            key: "k".into(),
            members: vec![],
        }
        .is_write());
        assert!(ShardRequest::PfAdd {
            key: "k".into(),
            elements: vec![],
        }
        .is_write());
        assert!(ShardRequest::PfMerge {
            dest: "d".into(),
            sources: vec![],
        }
        .is_write());
        assert!(ShardRequest::PfMergeRegisters {
            key: "d".into(),
            registers: Bytes::new(),
        }
        .is_write());
        assert!(ShardRequest::PfSetRegisters {
            key: "d".into(),
            registers: Bytes::new(),
        }
        .is_write());
        assert!(ShardRequest::FlushDb.is_write());
        assert!(ShardRequest::FlushDbAsync.is_write());

        // admin commands
        assert!(!ShardRequest::Snapshot.is_write());
        assert!(!ShardRequest::StartBackgroundSnapshot { done: None }.is_write());
        assert!(!ShardRequest::RewriteAof.is_write());
        assert!(!ShardRequest::SerializeSnapshot.is_write());
        assert!(!ShardRequest::DropBlockedWaiters.is_write());
        assert!(!ShardRequest::UpdateMemoryConfig {
            max_memory: None,
            eviction_policy: EvictionPolicy::NoEviction,
        }
        .is_write());

        // read commands
        assert!(!ShardRequest::Get { key: "k".into() }.is_write());
        assert!(!ShardRequest::Exists { key: "k".into() }.is_write());
        assert!(!ShardRequest::Ttl { key: "k".into() }.is_write());
        assert!(!ShardRequest::DbSize.is_write());
        assert!(!ShardRequest::Stats.is_write());
        assert!(!ShardRequest::LLen { key: "k".into() }.is_write());
        assert!(!ShardRequest::HGet {
            key: "k".into(),
            field: "f".into(),
        }
        .is_write());
        assert!(!ShardRequest::SMembers { key: "k".into() }.is_write());
        assert!(!ShardRequest::PfCount { key: "k".into() }.is_write());
        assert!(!ShardRequest::PfCountMulti { keys: vec![] }.is_write());
        assert!(!ShardRequest::PfMergeRead { keys: vec![] }.is_write());
    }

    #[test]
    fn shard_message_and_response_footprints_stay_bounded() {
        let req_size = std::mem::size_of::<ShardRequest>();
        let msg_size = std::mem::size_of::<ShardMessage>();
        let resp_size = std::mem::size_of::<ShardResponse>();
        assert!(req_size <= 88, "ShardRequest grew to {req_size} bytes");
        assert!(msg_size <= 104, "ShardMessage grew to {msg_size} bytes");
        assert!(resp_size <= 64, "ShardResponse grew to {resp_size} bytes");
    }

    #[tokio::test]
    async fn mid_burst_blpop_and_bzpopmin_rollback_settles_before_start_background_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::EverySec,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let mut init = ShardInit::for_test(32, ShardConfig::default());
        init.persistence = Some(pcfg.clone());
        let (_handle, prepared) = prepare_shard(init);
        let (mut state, mut rx, _, _) = ShardState::init(prepared).expect("shard init");
        assert!(state.hold_replies);

        // Seed list "q" = ["a", "b"] and sorted set "z" = [(1.0, "m1"), (2.0, "m2")].
        let (tx1, rx1) = oneshot::channel();
        let (tx2, rx2) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Batch(vec![
                (
                    ShardRequest::RPush {
                        key: "q".into(),
                        values: vec![Bytes::from("a"), Bytes::from("b")],
                    },
                    tx1,
                ),
                (
                    ShardRequest::ZAdd {
                        key: "z".into(),
                        members: vec![(1.0, "m1".into()), (2.0, "m2".into())],
                        flags: crate::types::sorted_set::ZAddFlags::default(),
                    },
                    tx2,
                ),
            ]),
            &mut rx,
        );
        assert!(matches!(rx1.await.unwrap(), ShardResponse::Len(2)));
        assert!(matches!(rx2.await.unwrap(), ShardResponse::Len(2)));

        // Inject a 1-shot AOF flush failure on the burst containing:
        //   [BLPop("q"), BZPopMin("z"), StartBackgroundSnapshot]
        // `StartBackgroundSnapshot` MUST flush/settle the prior burst BEFORE
        // capturing T0, so the failed flush rolls back BOTH pops BEFORE T0!
        state.aof.as_mut().unwrap().fail_next_flush = true;

        let (blpop_waiter, mut blpop_rx) = PopWaiter::new();
        let (bzpop_waiter, mut bzpop_rx) = ZPopWaiter::new();
        let (done_tx, done_rx) = oneshot::channel();
        let (r1_tx, r1_rx) = oneshot::channel();
        let (r2_tx, r2_rx) = oneshot::channel();
        let (r3_tx, r3_rx) = oneshot::channel();

        state.handle_burst(
            ShardMessage::Batch(vec![
                (
                    ShardRequest::BLPop {
                        key: "q".into(),
                        waiter: blpop_waiter,
                    },
                    r1_tx,
                ),
                (
                    ShardRequest::BZPopMin {
                        key: "z".into(),
                        waiter: bzpop_waiter,
                    },
                    r2_tx,
                ),
                (
                    ShardRequest::StartBackgroundSnapshot {
                        done: Some(done_tx),
                    },
                    r3_tx,
                ),
            ]),
            &mut rx,
        );

        // Both pops must have been rolled back and notified with failure/None.
        assert!(matches!(
            r1_rx.await.unwrap(),
            ShardResponse::Err(ref m) if m == AOF_WRITE_FAILED
        ));
        assert!(matches!(
            r2_rx.await.unwrap(),
            ShardResponse::Err(ref m) if m == AOF_WRITE_FAILED
        ));
        assert_eq!(blpop_rx.recv().await, Some(None));
        assert_eq!(bzpop_rx.recv().await, Some(None));
        assert!(matches!(r3_rx.await.unwrap(), ShardResponse::Ok));

        // Live keyspace holds exact restored elements in original order.
        assert_eq!(
            state.keyspace.lrange("q", 0, -1).unwrap(),
            vec![Bytes::from("a"), Bytes::from("b")]
        );
        assert_eq!(
            state.keyspace.zrange("z", 0, -1).unwrap(),
            vec![("m1".into(), 1.0), ("m2".into(), 2.0)]
        );

        // Complete the background snapshot and verify the snapshot on disk
        // captured the restored pre-pop T0 state (neither "a" nor "m1" missing!).
        state.finish_bg_save_on_shutdown().await;
        done_rx.await.unwrap().unwrap();
        drop(state);

        let snap_path = ember_persistence::snapshot::snapshot_path(dir.path(), 0);
        let mut reader = ember_persistence::snapshot::SnapshotReader::open(&snap_path).unwrap();
        let mut snap_map = std::collections::HashMap::new();
        while let Some(entry) = reader.read_entry().unwrap() {
            snap_map.insert(entry.key, entry.value);
        }
        reader.verify_footer().unwrap();
        assert_eq!(
            snap_map.get("q"),
            Some(&ember_persistence::snapshot::SnapValue::List(
                std::collections::VecDeque::from([Bytes::from("a"), Bytes::from("b")])
            ))
        );
        assert_eq!(
            snap_map.get("z"),
            Some(&ember_persistence::snapshot::SnapValue::SortedSet(vec![
                (1.0, "m1".into()),
                (2.0, "m2".into()),
            ]))
        );

        // Full restart recovery also restores exact intact list & sorted set.
        let mut recovered = Keyspace::new();
        let res = persistence::recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert!(res.loaded_snapshot && !res.stale_aof);
        assert_eq!(
            recovered.lrange("q", 0, -1).unwrap(),
            vec![Bytes::from("a"), Bytes::from("b")]
        );
        assert_eq!(
            recovered.zrange("z", 0, -1).unwrap(),
            vec![("m1".into(), 1.0), ("m2".into(), 2.0)]
        );
    }

    #[tokio::test]
    async fn mid_burst_separate_messages_and_post_t0_blpop_rollback_stay_consistent() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::EverySec,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let mut init = ShardInit::for_test(32, ShardConfig::default());
        init.persistence = Some(pcfg.clone());
        let (handle, prepared) = prepare_shard(init);
        let (mut state, mut rx, _, _) = ShardState::init(prepared).expect("shard init");

        // Seed list "q" = ["x", "y"].
        let (tx, rx_r) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::RPush {
                    key: "q".into(),
                    values: vec![Bytes::from("x"), Bytes::from("y")],
                },
                reply: tx,
            },
            &mut rx,
        );
        assert!(matches!(rx_r.await.unwrap(), ShardResponse::Len(2)));

        // Part 1: Separate queued messages drained in `handle_burst`:
        // BLPop("q") as first message, StartBackgroundSnapshot queued in `rx`,
        // with persistent AOF flush failure.
        state.aof.as_mut().unwrap().fail_all_flushes = true;
        let (w1, mut w1_rx) = PopWaiter::new();
        let (r1_tx, r1_rx) = oneshot::channel();
        let r2_rx = handle
            .dispatch(ShardRequest::StartBackgroundSnapshot { done: None })
            .await
            .unwrap();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::BLPop {
                    key: "q".into(),
                    waiter: w1,
                },
                reply: r1_tx,
            },
            &mut rx,
        );
        assert!(matches!(
            r1_rx.await.unwrap(),
            ShardResponse::Err(ref m) if m == AOF_WRITE_FAILED
        ));
        assert_eq!(w1_rx.recv().await, Some(None));
        assert!(matches!(
            r2_rx.await.unwrap(),
            ShardResponse::Err(ref m) if m.starts_with("ERR aof checkpoint failed:")
        ));
        assert!(state.bg_save.is_none());
        assert_eq!(
            state.keyspace.lrange("q", 0, -1).unwrap(),
            vec![Bytes::from("x"), Bytes::from("y")]
        );

        // Part 2: Disk recovers for BGSAVE start, then flush fails AFTER T0
        // on `[StartBackgroundSnapshot, BLPop("q")]`.
        state.aof.as_mut().unwrap().fail_all_flushes = false;
        assert!(state.aof.as_mut().unwrap().flush());
        // After StartBackgroundSnapshot succeeds (0 pending), the subsequent
        // BLPop in the same burst fails flush -> must CoW capture T0 AND remove
        // its record from post_snapshot_aof on rollback.
        let (done_tx, done_rx) = oneshot::channel();
        let (w2, mut w2_rx) = PopWaiter::new();
        let (b1_tx, b1_rx) = oneshot::channel();
        let (b2_tx, b2_rx) = oneshot::channel();
        state.process_single(
            ShardRequest::StartBackgroundSnapshot {
                done: Some(done_tx),
            },
            ReplySender::Oneshot(b1_tx),
        );
        state.process_single(
            ShardRequest::BLPop {
                key: "q".into(),
                waiter: w2,
            },
            ReplySender::Oneshot(b2_tx),
        );
        state.aof.as_mut().unwrap().fail_next_flush = true;
        state.settle_burst();

        assert!(matches!(b1_rx.await.unwrap(), ShardResponse::Ok));
        assert!(matches!(
            b2_rx.await.unwrap(),
            ShardResponse::Err(ref m) if m == AOF_WRITE_FAILED
        ));
        assert_eq!(w2_rx.recv().await, Some(None));
        assert_eq!(
            state.keyspace.lrange("q", 0, -1).unwrap(),
            vec![Bytes::from("x"), Bytes::from("y")]
        );

        state.finish_bg_save_on_shutdown().await;
        done_rx.await.unwrap().unwrap();
        drop(state);

        let mut recovered = Keyspace::new();
        persistence::recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert_eq!(
            recovered.lrange("q", 0, -1).unwrap(),
            vec![Bytes::from("x"), Bytes::from("y")]
        );
    }

    async fn drive_bg_saves_to_idle(state: &mut ShardState) {
        while let Some(bg) = state.bg_save.as_mut() {
            let event = persistence::next_bg_save_event(bg).await;
            state.handle_bg_save_event(event);
        }
    }

    fn read_snapshot_strings(dir: &std::path::Path) -> std::collections::HashMap<String, Bytes> {
        let snap_path = ember_persistence::snapshot::snapshot_path(dir, 0);
        let mut reader = ember_persistence::snapshot::SnapshotReader::open(&snap_path).unwrap();
        let mut out = std::collections::HashMap::new();
        while let Some(entry) = reader.read_entry().unwrap() {
            if let ember_persistence::snapshot::SnapValue::String(val) = entry.value {
                out.insert(entry.key, val);
            }
        }
        reader.verify_footer().unwrap();
        out
    }

    #[tokio::test]
    async fn auto_rekey_exponential_backoff_on_start_and_completion_errors_and_reset() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::EverySec,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let mut init = ShardInit::for_test(32, ShardConfig::default());
        init.persistence = Some(pcfg);
        let (_handle, prepared) = prepare_shard(init);
        let (mut state, _rx, _, _) = ShardState::init(prepared).expect("shard init");

        // 1. Persistent start errors (anchor_bg_save flush failure) back off
        //    exponentially: 1 -> 2 -> 4 -> 8 -> 16 -> 32 -> 60 (max) ticks.
        state.force_needs_rekey = true;
        state.aof.as_mut().unwrap().fail_all_flushes = true;

        let mut attempt_ticks = Vec::new();
        for tick in 1..=200u32 {
            let before = state.auto_rekey_attempts;
            state.on_fsync_tick();
            if state.auto_rekey_attempts > before {
                attempt_ticks.push(tick);
            }
        }
        assert_eq!(attempt_ticks, vec![1, 2, 4, 8, 16, 32, 64, 124, 184]);
        assert_eq!(state.rekey_backoff_ticks, MAX_REKEY_BACKOFF_TICKS);

        // 2. Clearing `needs_rekey()` resets backoff immediately on the next tick.
        state.force_needs_rekey = false;
        state.on_fsync_tick();
        assert_eq!(state.rekey_backoff_ticks, 0);
        assert_eq!(state.rekey_cooldown_ticks, 0);

        // 3. Asynchronous completion failure during an auto-rekey also engages
        //    backoff, and a subsequent successful save resets it to 0.
        //    Placing a directory at `shard-0.snap.tmp` makes the real blocking
        //    snapshot writer fail deterministically without orphaned threads.
        state.aof.as_mut().unwrap().fail_all_flushes = false;
        assert!(state.aof.as_mut().unwrap().flush());
        let snap_tmp =
            ember_persistence::snapshot::snapshot_path(dir.path(), 0).with_extension("snap.tmp");
        std::fs::create_dir(&snap_tmp).unwrap();

        state.force_needs_rekey = true;
        state.on_fsync_tick();
        assert!(state
            .bg_save
            .as_ref()
            .is_some_and(persistence::BgSaveState::is_auto_rekey));
        drive_bg_saves_to_idle(&mut state).await;
        assert!(state.bg_save.is_none());
        assert_eq!(state.rekey_backoff_ticks, 1);
        assert_eq!(state.rekey_cooldown_ticks, 1);

        // Next tick retries (1 tick later) and hits the same async writer error -> backoff 2.
        state.on_fsync_tick();
        assert!(state.bg_save.is_some());
        drive_bg_saves_to_idle(&mut state).await;
        assert_eq!(state.rekey_backoff_ticks, 2);
        assert_eq!(state.rekey_cooldown_ticks, 2);

        // Following tick is skipped while cooling down; removing the blocker lets
        // the retry succeed and reset backoff to 0.
        state.on_fsync_tick();
        assert!(state.bg_save.is_none());
        assert_eq!(state.rekey_cooldown_ticks, 1);

        std::fs::remove_dir(&snap_tmp).unwrap();
        state.on_fsync_tick();
        assert!(state.bg_save.is_some());
        state.force_needs_rekey = false;
        drive_bg_saves_to_idle(&mut state).await;
        assert_eq!(state.rekey_backoff_ticks, 0);
        assert_eq!(state.rekey_cooldown_ticks, 0);
    }

    #[tokio::test]
    async fn auto_rekey_coordinates_cleanly_with_concurrent_bgsave_save_and_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let mut init = ShardInit::for_test(32, ShardConfig::default());
        init.persistence = Some(pcfg);
        let (_handle, prepared) = prepare_shard(init);
        let (mut state, mut rx, _, _) = ShardState::init(prepared).expect("shard init");

        // Seed initial key and trigger an internal auto-rekey.
        let (t1, r1) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::Set {
                    key: "k_before".into(),
                    value: Bytes::from("v0"),
                    expire: None,
                    condition: SetCondition::Always,
                },
                reply: t1,
            },
            &mut rx,
        );
        assert!(matches!(r1.await.unwrap(), ShardResponse::Ok));

        state.force_needs_rekey = true;
        state.on_fsync_tick();
        assert!(state
            .bg_save
            .as_ref()
            .is_some_and(persistence::BgSaveState::is_auto_rekey));

        // Write a new key AFTER auto-rekey captured its T0.
        let (t2, r2) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::Set {
                    key: "k_after_rekey".into(),
                    value: Bytes::from("v1"),
                    expire: None,
                    condition: SetCondition::Always,
                },
                reply: t2,
            },
            &mut rx,
        );
        assert!(matches!(r2.await.unwrap(), ShardResponse::Ok));

        // 1. Concurrent BGSAVE queues cleanly behind AutoRekey without error,
        //    while a duplicate second BGSAVE is still rejected.
        let (done_tx, done_rx) = oneshot::channel();
        let (bg1_tx, bg1_rx) = oneshot::channel();
        let (bg2_tx, bg2_rx) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Batch(vec![
                (
                    ShardRequest::StartBackgroundSnapshot {
                        done: Some(done_tx),
                    },
                    bg1_tx,
                ),
                (ShardRequest::StartBackgroundSnapshot { done: None }, bg2_tx),
            ]),
            &mut rx,
        );
        assert!(matches!(bg1_rx.await.unwrap(), ShardResponse::Ok));
        assert!(matches!(
            bg2_rx.await.unwrap(),
            ShardResponse::Err(ref msg) if msg.contains("already in progress")
        ));

        state.force_needs_rekey = false;
        drive_bg_saves_to_idle(&mut state).await;
        done_rx.await.unwrap().unwrap();
        let snap = read_snapshot_strings(dir.path());
        assert_eq!(snap.get("k_before"), Some(&Bytes::from("v0")));
        assert_eq!(snap.get("k_after_rekey"), Some(&Bytes::from("v1")));

        // 2. Concurrent synchronous SAVE (`ShardRequest::Snapshot`) waits for
        //    the in-flight AutoRekey and then executes cleanly.
        state.force_needs_rekey = true;
        state.on_fsync_tick();
        assert!(state
            .bg_save
            .as_ref()
            .is_some_and(persistence::BgSaveState::is_auto_rekey));

        let (t3, r3) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::Set {
                    key: "k_sync".into(),
                    value: Bytes::from("v2"),
                    expire: None,
                    condition: SetCondition::Always,
                },
                reply: t3,
            },
            &mut rx,
        );
        assert!(matches!(r3.await.unwrap(), ShardResponse::Ok));

        let (save_tx, mut save_rx) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::Snapshot,
                reply: save_tx,
            },
            &mut rx,
        );
        // Deferred until auto-rekey finishes (not rejected with error).
        assert!(matches!(
            save_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        state.force_needs_rekey = false;
        drive_bg_saves_to_idle(&mut state).await;
        assert!(matches!(save_rx.await.unwrap(), ShardResponse::Ok));
        let snap = read_snapshot_strings(dir.path());
        assert_eq!(snap.get("k_sync"), Some(&Bytes::from("v2")));

        // 3. Shutdown while AutoRekey + deferred BGSAVE are active completes
        //    both cleanly and resolves the caller's completion channel.
        state.force_needs_rekey = true;
        state.on_fsync_tick();
        let (t4, r4) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::Set {
                    key: "k_shutdown".into(),
                    value: Bytes::from("v3"),
                    expire: None,
                    condition: SetCondition::Always,
                },
                reply: t4,
            },
            &mut rx,
        );
        assert!(matches!(r4.await.unwrap(), ShardResponse::Ok));

        let (sd_done_tx, sd_done_rx) = oneshot::channel();
        let (sd_reply_tx, sd_reply_rx) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::StartBackgroundSnapshot {
                    done: Some(sd_done_tx),
                },
                reply: sd_reply_tx,
            },
            &mut rx,
        );
        assert!(matches!(sd_reply_rx.await.unwrap(), ShardResponse::Ok));
        state.force_needs_rekey = false;
        state.finish_bg_save_on_shutdown().await;
        sd_done_rx.await.unwrap().unwrap();
        let snap = read_snapshot_strings(dir.path());
        assert_eq!(snap.get("k_shutdown"), Some(&Bytes::from("v3")));

        // 4. Deferred BGSAVE propagates start errors cleanly via `done` when
        //    the disk is failing right after AutoRekey ends.
        let snap_tmp =
            ember_persistence::snapshot::snapshot_path(dir.path(), 0).with_extension("snap.tmp");
        std::fs::create_dir(&snap_tmp).unwrap();
        state.force_needs_rekey = true;
        state.on_fsync_tick();
        let (err_done_tx, err_done_rx) = oneshot::channel();
        let (err_reply_tx, err_reply_rx) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::StartBackgroundSnapshot {
                    done: Some(err_done_tx),
                },
                reply: err_reply_tx,
            },
            &mut rx,
        );
        assert!(matches!(err_reply_rx.await.unwrap(), ShardResponse::Ok));
        state.aof.as_mut().unwrap().fail_all_flushes = true;
        drive_bg_saves_to_idle(&mut state).await;
        std::fs::remove_dir(&snap_tmp).unwrap();
        let err = err_done_rx.await.unwrap().unwrap_err();
        assert!(err.starts_with("ERR aof checkpoint failed:"), "{err}");
    }

    #[tokio::test]
    async fn stream_snapshot_settles_burst_and_captures_point_in_time_across_mutations() {
        let dir = tempfile::tempdir().unwrap();
        let (repl_tx, mut repl_rx) = broadcast::channel(64);
        let mut init = ShardInit::for_test(32, ShardConfig::default());
        init.persistence = Some(ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::EverySec,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        });
        init.replication_tx = Some(repl_tx);

        let (_handle, prepared) = prepare_shard(init);
        let (mut state, mut rx, _, _) = ShardState::init(prepared).unwrap();

        // Pipeline a SET followed immediately by StreamSnapshot in the SAME burst.
        let (t1, r1) = oneshot::channel();
        let (t2, r2) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Batch(vec![
                (
                    ShardRequest::Set {
                        key: "k1".into(),
                        value: Bytes::from("v1"),
                        expire: None,
                        condition: SetCondition::Always,
                    },
                    t1,
                ),
                (ShardRequest::StreamSnapshot, t2),
            ]),
            &mut rx,
        );
        assert!(matches!(r1.await.unwrap(), ShardResponse::Ok));
        let ShardResponse::SnapshotStream {
            shard_id,
            offset,
            rx: mut stream_rx,
        } = r2.await.unwrap()
        else {
            panic!("expected SnapshotStream");
        };
        assert_eq!(shard_id, 0);
        // The SET in the same burst MUST have been settled and broadcast before offset capture.
        assert_eq!(offset, 1);
        let ev1 = repl_rx
            .try_recv()
            .expect("settled SET event must be published");
        assert_eq!(ev1.offset, 1);

        // Mutate k1 and add k2 while streaming is still in progress: stream must see T0 ("v1") only.
        let (t3, r3) = oneshot::channel();
        let (t4, r4) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Batch(vec![
                (
                    ShardRequest::Set {
                        key: "k1".into(),
                        value: Bytes::from("v2"),
                        expire: None,
                        condition: SetCondition::Always,
                    },
                    t3,
                ),
                (
                    ShardRequest::Set {
                        key: "k2".into(),
                        value: Bytes::from("new"),
                        expire: None,
                        condition: SetCondition::Always,
                    },
                    t4,
                ),
            ]),
            &mut rx,
        );
        assert!(matches!(r3.await.unwrap(), ShardResponse::Ok));
        assert!(matches!(r4.await.unwrap(), ShardResponse::Ok));

        while !state.repl_syncs.is_empty() {
            let (idx, open) = persistence::next_repl_sync_ready(&mut state.repl_syncs).await;
            state.handle_repl_sync_ready(idx, open);
        }

        let mut entries = Vec::new();
        let mut saw_eof = false;
        while let Some(item) = stream_rx.recv().await {
            match item.unwrap() {
                Some(batch) => entries.extend(batch),
                None => {
                    saw_eof = true;
                    break;
                }
            }
        }
        assert!(saw_eof);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key, "k1");
        assert_eq!(
            entries[0].value,
            ember_persistence::snapshot::SnapValue::String(Bytes::from("v1"))
        );
    }

    #[tokio::test]
    async fn stats_reports_aof_failing_and_sync_failed_and_lazy_expiry_emits_del_before_incr() {
        let dir = tempfile::tempdir().unwrap();
        let (repl_tx, mut repl_rx) = broadcast::channel(64);
        let mut init = ShardInit::for_test(
            32,
            ShardConfig {
                expiry_interval: Duration::from_secs(60),
                ..ShardConfig::default()
            },
        );
        init.persistence = Some(ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        });
        init.replication_tx = Some(repl_tx);

        let (_handle, prepared) = prepare_shard(init);
        let (mut state, mut rx, _, _) = ShardState::init(prepared).unwrap();

        // 1. Set short-TTL key, wait for expiry, then INCR -> replication stream must see DEL before INCR.
        let (t1, r1) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::Set {
                    key: "exp_ctr".into(),
                    value: Bytes::from("99"),
                    expire: Some(Duration::from_millis(25)),
                    condition: SetCondition::Always,
                },
                reply: t1,
            },
            &mut rx,
        );
        assert!(matches!(r1.await.unwrap(), ShardResponse::Ok));
        let _ = repl_rx.try_recv().unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;

        let (t2, r2) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::Incr {
                    key: "exp_ctr".into(),
                },
                reply: t2,
            },
            &mut rx,
        );
        assert!(matches!(r2.await.unwrap(), ShardResponse::Integer(1)));
        let ev = repl_rx.try_recv().expect("replication event");
        assert_eq!(ev.records.len(), 2);
        assert!(matches!(&ev.records[0], AofRecord::Del { key } if key == "exp_ctr"));
        assert!(matches!(&ev.records[1], AofRecord::Incr { key } if key == "exp_ctr"));

        // 2. Stats surfaces aof_failing when frame_limit_reached is active.
        let (t3, r3) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::Stats,
                reply: t3,
            },
            &mut rx,
        );
        let ShardResponse::Stats(st) = r3.await.unwrap() else {
            panic!("expected Stats");
        };
        assert!(!st.aof_failing);
        assert!(!st.aof_sync_failed);

        state.aof.as_mut().unwrap().force_frame_limit_reached = true;
        let (t4, r4) = oneshot::channel();
        state.handle_burst(
            ShardMessage::Single {
                request: ShardRequest::Stats,
                reply: t4,
            },
            &mut rx,
        );
        let ShardResponse::Stats(st) = r4.await.unwrap() else {
            panic!("expected Stats");
        };
        assert!(st.aof_failing);
        assert!(!st.aof_sync_failed);
    }
}
