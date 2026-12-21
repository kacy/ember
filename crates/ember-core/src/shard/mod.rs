//! Shard: an independent partition of the keyspace.
//!
//! ## thread-per-core, shared-nothing model
//!
//! Each shard runs as a single tokio task that exclusively owns its [`Keyspace`]
//! partition. All reads and mutations execute serially inside one task — no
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
pub use blocking::{PopDelivery, PopWaiter, ZPopDelivery, ZPopWaiter};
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
        }
    }

    // Finish any in-flight background snapshot cleanly before exiting so no
    // half-written snapshot is abandoned and the AOF is re-anchored.
    state.finish_bg_save_on_shutdown().await;

    // Dropping `state.aof` drops the underlying `AofWriter`, which flushes and
    // fsyncs any remaining records before the task exits.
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
    shard_id: u16,
    replication: Option<aof::ReplicationLog>,
    expired_tx: Option<broadcast::Sender<String>>,
    waiters: blocking::WaiterMap,
    zset_waiters: blocking::ZSetWaiterMap,
    #[cfg(feature = "protobuf")]
    schema_registry: Option<crate::schema::SharedSchemaRegistry>,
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
            shard_id,
            replication,
            expired_tx,
            waiters: blocking::WaiterMap::new(),
            zset_waiters: blocking::ZSetWaiterMap::new(),
            #[cfg(feature = "protobuf")]
            schema_registry,
        };
        Some((state, rx, expiry_interval, fsync_interval))
    }

    #[inline]
    fn hold_replies(&self) -> bool {
        self.hold_replies
    }

    #[inline]
    fn hold_delivery(&mut self, delivery: blocking::HeldDelivery) {
        self.held_deliveries.push(delivery);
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

    fn handle_burst(&mut self, first: ShardMessage, rx: &mut mpsc::Receiver<ShardMessage>) {
        self.process_message(first);
        drain_queued(rx, |msg| self.process_message(msg));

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
        expiry::run_expiration_cycle(&mut self.keyspace);
        self.send_expired();
        blocking::prune_waiters(&mut self.waiters);
        blocking::prune_waiters(&mut self.zset_waiters);
    }

    fn on_fsync_tick(&mut self) {
        if let Some(ref mut aof) = self.aof {
            aof.tick();
        }
        if self.bg_save.is_none() && self.aof.as_ref().is_some_and(aof::AofLog::needs_rekey) {
            info!(
                shard_id = self.shard_id,
                "encrypted aof reached rekey threshold, rotating via background snapshot"
            );
            if let ShardResponse::Err(e) = self.start_bg_save(None) {
                error!(
                    shard_id = self.shard_id,
                    "encrypted aof auto-rekey background snapshot failed to start: {e}"
                );
            }
        }
    }

    fn start_bg_save(
        &mut self,
        done: Option<oneshot::Sender<Result<(), String>>>,
    ) -> ShardResponse {
        if self.bg_save.is_some() {
            return ShardResponse::Err("ERR Background save already in progress".into());
        }
        match persistence::start_bg_save(
            &self.keyspace,
            self.persistence.as_ref(),
            self.aof.is_some(),
            self.shard_id,
            done,
            #[cfg(feature = "protobuf")]
            self.schema_registry.as_ref(),
        ) {
            Ok(bg) => {
                self.keyspace.set_capture_evicted(true);
                self.bg_save = Some(bg);
                ShardResponse::Ok
            }
            Err(msg) => ShardResponse::Err(msg),
        }
    }

    fn handle_bg_save_event(&mut self, event: persistence::BgSaveEvent) {
        match event {
            persistence::BgSaveEvent::ReadyToFeed => {
                if let Some(ref mut bg) = self.bg_save {
                    bg.feed_chunk(&self.keyspace);
                }
            }
            persistence::BgSaveEvent::WriterChannelClosed => {
                if let Some(ref mut bg) = self.bg_save {
                    bg.on_writer_channel_closed();
                }
            }
            persistence::BgSaveEvent::Completed(result) => {
                self.keyspace.set_capture_evicted(false);
                if let Some(bg) = self.bg_save.take() {
                    persistence::complete_bg_save(bg, result, self.aof.as_mut(), self.shard_id);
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
    }

    /// Captures a single key's pre-mutation snapshot entry if a background save
    /// is active and the key has not yet been emitted.
    #[cold]
    #[inline(never)]
    fn cow_capture_key(&mut self, key: &str) {
        if let Some(ref mut bg) = self.bg_save {
            bg.capture_key(key, &self.keyspace);
        }
    }

    /// Captures any entries evicted during the preceding write command so the
    /// active background snapshot never drops a $T_0$ key due to LRU eviction.
    #[cold]
    #[inline(never)]
    fn cow_capture_evicted(&mut self) {
        let evicted = self.keyspace.take_evicted_entries();
        if evicted.is_empty() {
            return;
        }
        for (key, entry) in evicted {
            if let Some(ref mut bg) = self.bg_save {
                bg.capture_evicted_entry(key.as_str(), &entry.value, entry.expires_at_ms);
            }
            self.keyspace.defer_drop_value(entry.value);
        }
    }

    /// Pre-mutation CoW hook invoked when a background snapshot is active.
    ///
    /// Matches every `ShardRequest` variant exhaustively so adding a new write
    /// command requires specifying which key(s) it mutates.
    #[cold]
    #[inline(never)]
    fn cow_capture_for_request(&mut self, request: &ShardRequest) {
        let Some(ref mut bg) = self.bg_save else {
            return;
        };
        match request {
            // Whole-keyspace wipes must capture all remaining unemitted keys first.
            ShardRequest::FlushDb | ShardRequest::FlushDbAsync => {
                bg.capture_all(&self.keyspace);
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
                bg.capture_key(key, &self.keyspace);
            }
            ShardRequest::LInsert(req) => {
                bg.capture_key(&req.key, &self.keyspace);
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
                bg.capture_key(dest, &self.keyspace);
            }
            ShardRequest::Copy { destination, .. } => {
                bg.capture_key(destination, &self.keyspace);
            }

            // Two-key mutations: both keys can be modified or overwritten.
            ShardRequest::Rename { key, newkey } | ShardRequest::RenameNx { key, newkey } => {
                bg.capture_key(key, &self.keyspace);
                bg.capture_key(newkey, &self.keyspace);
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
                bg.capture_key(source, &self.keyspace);
                bg.capture_key(destination, &self.keyspace);
            }

            // Multi-key atomic set.
            ShardRequest::MSetNx { pairs } => {
                for (key, _) in pairs {
                    bg.capture_key(key, &self.keyspace);
                }
            }

            // Vector writes.
            #[cfg(feature = "vector")]
            ShardRequest::VAdd(req) => {
                bg.capture_key(&req.key, &self.keyspace);
            }
            #[cfg(feature = "vector")]
            ShardRequest::VAddBatch(req) => {
                bg.capture_key(&req.key, &self.keyspace);
            }
            #[cfg(feature = "vector")]
            ShardRequest::VRem { key, .. } => {
                bg.capture_key(key, &self.keyspace);
            }

            // Protobuf writes.
            #[cfg(feature = "protobuf")]
            ShardRequest::ProtoSet(req) => {
                bg.capture_key(&req.key, &self.keyspace);
            }
            #[cfg(feature = "protobuf")]
            ShardRequest::ProtoSetField { key, .. } | ShardRequest::ProtoDelField { key, .. } => {
                bg.capture_key(key, &self.keyspace);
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
            | ShardRequest::SerializeSnapshot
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
        // Ultra-hot read fast path: GET never mutates, evicts, logs AOF, or wakes waiters.
        if let ShardRequest::Get { key } = request {
            let resp = match self.keyspace.get_string(&key) {
                Ok(v) => ShardResponse::Value(v.map(Value::String)),
                Err(_) => ShardResponse::WrongType,
            };
            self.respond(reply, resp);
            return;
        }

        // Reject writes while the AOF is failing. Reads and admin commands
        // still proceed so operators can inspect and compact.
        if self.aof_failing() && request.is_write() {
            self.respond(reply, ShardResponse::Err(AOF_REJECTING_WRITES.into()));
            return;
        }

        // Intercept admin control commands and blocking list pops before dispatch.
        match request {
            ShardRequest::BLPop { key, waiter } => {
                if self.bg_save.is_some() {
                    self.cow_capture_key(&key);
                }
                blocking::handle_blocking_pop(key, waiter, ListSide::Left, reply, self);
                return;
            }
            ShardRequest::BRPop { key, waiter } => {
                if self.bg_save.is_some() {
                    self.cow_capture_key(&key);
                }
                blocking::handle_blocking_pop(key, waiter, ListSide::Right, reply, self);
                return;
            }
            ShardRequest::BZPopMin { key, waiter } => {
                if self.bg_save.is_some() {
                    self.cow_capture_key(&key);
                }
                blocking::handle_blocking_zpop(key, waiter, ScoreSide::Min, reply, self);
                return;
            }
            ShardRequest::BZPopMax { key, waiter } => {
                if self.bg_save.is_some() {
                    self.cow_capture_key(&key);
                }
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
                let offset = self
                    .replication
                    .as_ref()
                    .map_or(0, aof::ReplicationLog::offset);
                let resp =
                    persistence::handle_serialize_snapshot(&self.keyspace, self.shard_id, offset);
                self.respond(reply, resp);
                return;
            }
            ShardRequest::StartBackgroundSnapshot { done } => {
                let resp = self.start_bg_save(done);
                self.respond(reply, resp);
                return;
            }
            ShardRequest::Snapshot | ShardRequest::RewriteAof => {
                let resp = if self.bg_save.is_some() {
                    ShardResponse::Err("ERR Background save already in progress".into())
                } else {
                    persistence::handle_snapshot(
                        &self.keyspace,
                        self.persistence.as_ref(),
                        self.aof.as_mut(),
                        self.shard_id,
                        #[cfg(feature = "protobuf")]
                        self.schema_registry.as_ref(),
                    )
                };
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

        // Pre-mutation point-in-time CoW capture when a background snapshot is active.
        // Guarded by a single `Option::is_some()` check (zero overhead when idle,
        // and skipped for read-only commands).
        if self.bg_save.is_some() && request.is_write() {
            self.cow_capture_for_request(&request);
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

        if self.bg_save.is_some() {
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

    /// Dispatches `request` with AOF/replication record collection enabled.
    /// Out-of-line so `SmallVec<[AofRecord; 1]>` stays off the memory-only hot
    /// path's stack frame.
    #[inline(never)]
    fn dispatch_logged(&mut self, request: ShardRequest) -> (ShardResponse, bool) {
        let mut records: aof::AofBatch = SmallVec::new();
        let mut response = dispatch(
            &mut self.keyspace,
            request,
            Some(&mut records),
            #[cfg(feature = "protobuf")]
            self.schema_registry.as_ref(),
        );

        let evicted = self.keyspace.take_evicted();
        if !evicted.is_empty() {
            // Evictions ran before the write applied, so their DEL records
            // precede the write's records even if the write itself failed.
            let mut ordered = aof::AofBatch::with_capacity(evicted.len() + records.len());
            ordered.extend(evicted.into_iter().map(|key| AofRecord::Del { key }));
            ordered.extend(records);
            records = ordered;
        }

        let mut logged = false;
        if !records.is_empty() {
            let mut aof_ok = true;
            if let Some(ref mut aof) = self.aof {
                logged = true;
                aof_ok = aof.append(&records);
                if !aof_ok {
                    response = ShardResponse::Err(AOF_WRITE_FAILED.into());
                }
                if let Some(ref mut bg) = self.bg_save {
                    if aof_ok && self.replication.is_some() {
                        bg.extend_post_aof(records.iter().cloned());
                    } else {
                        bg.extend_post_aof(records);
                        return (response, logged);
                    }
                }
            }
            if aof_ok {
                if let Some(ref mut replication) = self.replication {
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
        | ShardRequest::RestoreKey { key, .. } => Some(key),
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
        | ShardRequest::RestoreKey { key, .. } => Some(key),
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
}
