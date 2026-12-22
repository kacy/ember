//! Specialized connection handlers: transactions, blocking ops, monitor, and pub/sub.

use std::fmt::Write as _;
use std::io;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use ember_core::{
    Engine, ListSide, PopDelivery, PopWaiter, ScoreSide, ShardRequest, ShardResponse, ZAddFlags,
    ZPopDelivery, ZPopWaiter,
};
use ember_protocol::{parse_request, Command, Frame};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{broadcast, mpsc, watch};

use crate::monitor::format_monitor_event;
use crate::pubsub::{PubMessage, Subscriber};
use crate::server::ServerContext;
use crate::session::Session;
use crate::validation::{validate_command_sizes, MAX_CHANNEL_LEN};

use super::ConnDeps;

/// Maximum duration a blocking pop (`BLPOP`/`BRPOP`) may wait, even when the
/// client passes `0` or a very large finite timeout.
const MAX_BLOCKING_TIMEOUT: Duration = Duration::from_secs(300);

/// Per-connection transaction state for MULTI/EXEC/DISCARD.
///
/// When a client sends MULTI, subsequent commands are queued as raw frames
/// rather than dispatched. EXEC replays them in order and collects results
/// into a single Array response. DISCARD drops the queue.
pub(super) enum TransactionState {
    /// Normal mode: commands are dispatched immediately.
    None,
    /// Queuing mode: frames accumulate until EXEC or DISCARD.
    Queuing {
        queue: Vec<Frame>,
        /// Bytes the queue and the watched keys hold, which may not pass
        /// `max_command_memory`: a transaction counts as one command.
        bytes: usize,
        /// Set when a command in the queue had a parse error, or the queue
        /// grew too large. EXEC returns EXECABORT instead of executing.
        error: bool,
    },
}

/// Outcome of [`handle_blocking_pop_cmd`].
#[derive(Debug)]
pub(super) enum BlockingPopExit {
    /// Reply frame to write back to the client.
    Reply(Frame),
    /// The client disconnected while blocked; close the connection cleanly.
    Disconnected,
}

/// Mutable per-connection state threaded through transaction helpers.
struct TxContext<'a> {
    tx_state: &'a mut TransactionState,
    watched_keys: &'a mut Vec<(String, u64)>,
    deps: &'a ConnDeps<'a>,
    asking: &'a mut bool,
    session: &'a mut Session,
}

/// Handles a single frame with transaction awareness.
///
/// When not in a transaction, dispatches the frame normally (falling back to
/// serial execution since transactions break the pipeline model). When
/// queuing, most frames are buffered and `+QUEUED` is returned. EXEC replays
/// the queue through the normal dispatch path and returns an array of results.
pub(super) async fn handle_frame_with_tx(
    frame: Frame,
    tx_state: &mut TransactionState,
    watched_keys: &mut Vec<(String, u64)>,
    deps: &ConnDeps<'_>,
    asking: &mut bool,
    session: &mut Session,
) -> Frame {
    // Peek at the command name without consuming the frame.
    let cmd_name = super::peek_command_name(&frame);

    // Commands handled here, and every command queued inside MULTI,
    // consume ASKING like any other: it covers only the next command.
    let handled_here = matches!(tx_state, TransactionState::Queuing { .. })
        || matches!(
            cmd_name,
            Some("MULTI" | "EXEC" | "DISCARD" | "WATCH" | "UNWATCH")
        );
    let was_asking = if handled_here {
        std::mem::take(asking)
    } else {
        false
    };

    let mut tx = TxContext {
        tx_state,
        watched_keys,
        deps,
        asking,
        session,
    };

    match tx.tx_state {
        TransactionState::None => handle_tx_none(frame, cmd_name, was_asking, &mut tx).await,
        TransactionState::Queuing { .. } => {
            handle_tx_queuing(frame, cmd_name, was_asking, &mut tx).await
        }
    }
}

/// Dispatches a frame when no `MULTI` transaction is active.
async fn handle_tx_none(
    frame: Frame,
    cmd_name: Option<&'static str>,
    was_asking: bool,
    tx: &mut TxContext<'_>,
) -> Frame {
    let Some(name) = cmd_name else {
        return super::dispatch::process(frame, tx.deps, tx.asking, tx.session, "toplevel").await;
    };
    let cmd = match tx
        .session
        .parse_and_check_audited(frame, tx.deps.audit("toplevel"))
    {
        Ok(cmd) => cmd,
        Err(err) => return err,
    };
    match (name, cmd) {
        ("MULTI", Command::Multi) => {
            *tx.tx_state = TransactionState::Queuing {
                queue: Vec::new(),
                bytes: watched_bytes(tx.watched_keys),
                error: false,
            };
            Frame::Simple("OK".into())
        }
        ("EXEC", Command::Exec) => Frame::Error("ERR EXEC without MULTI".into()),
        ("DISCARD", Command::Discard) => Frame::Error("ERR DISCARD without MULTI".into()),
        ("WATCH", cmd @ Command::Watch { .. }) => {
            handle_watch(cmd, was_asking, tx.watched_keys, tx.deps).await
        }
        ("UNWATCH", Command::Unwatch) => {
            tx.watched_keys.clear();
            Frame::Simple("OK".into())
        }
        _ => Frame::Error("ERR unexpected parse result".into()),
    }
}

/// Validates and registers keys for `WATCH`, staging versions locally so a
/// mid-loop shard error never leaks partial watches.
async fn handle_watch(
    cmd: Command,
    was_asking: bool,
    watched_keys: &mut Vec<(String, u64)>,
    deps: &ConnDeps<'_>,
) -> Frame {
    if let Some(err) = validate_command_sizes(&cmd, &deps.ctx.limits) {
        return err;
    }
    if let Some(redirect) =
        super::dispatch::cluster_slot_check(deps.ctx, deps.engine, &cmd, was_asking).await
    {
        return redirect;
    }
    let Command::Watch { keys } = cmd else {
        unreachable!();
    };
    let watched = watched_bytes(watched_keys);
    let adding = keys
        .iter()
        .fold(0usize, |acc, k| acc.saturating_add(watch_size(k)));
    if watched.saturating_add(adding) > deps.ctx.limits.max_command_memory {
        return Frame::Error("ERR too many keys watched".into());
    }
    let mut staged = Vec::with_capacity(keys.len());
    for key in keys {
        match deps
            .engine
            .route(&key, ShardRequest::KeyVersion { key: key.clone() })
            .await
        {
            Ok(ShardResponse::Version(ver)) => staged.push((key, ver)),
            Ok(other) => {
                return Frame::Error(format!("ERR unexpected shard response: {other:?}"));
            }
            Err(e) => return Frame::Error(format!("ERR {e}")),
        }
    }
    watched_keys.extend(staged);
    Frame::Simple("OK".into())
}

/// Handles a frame while queuing inside `MULTI`: processes `MULTI`/`WATCH`/
/// `EXEC`/`DISCARD` immediately and validates and buffers all other commands.
async fn handle_tx_queuing(
    frame: Frame,
    cmd_name: Option<&'static str>,
    was_asking: bool,
    tx: &mut TxContext<'_>,
) -> Frame {
    if matches!(cmd_name, Some("MULTI" | "WATCH" | "EXEC" | "DISCARD")) {
        tx.session.refresh(tx.deps.ctx);
        let cmd = match tx
            .session
            .parse_and_check_audited(frame, tx.deps.audit("multi"))
        {
            Ok(cmd) => cmd,
            Err(err) => {
                if let TransactionState::Queuing { error, .. } = tx.tx_state {
                    *error = true;
                }
                return err;
            }
        };
        return match cmd {
            Command::Multi => Frame::Error("ERR MULTI calls can not be nested".into()),
            Command::Watch { .. } => Frame::Error("ERR WATCH inside MULTI is not allowed".into()),
            Command::Discard => {
                *tx.tx_state = TransactionState::None;
                tx.watched_keys.clear();
                Frame::Simple("OK".into())
            }
            Command::Exec => handle_exec(was_asking, tx).await,
            _ => Frame::Error("ERR unexpected parse result".into()),
        };
    }

    let TransactionState::Queuing {
        queue,
        bytes,
        error,
    } = tx.tx_state
    else {
        unreachable!();
    };

    let req_size = request_size(&frame);
    if bytes.saturating_add(req_size) > tx.deps.ctx.limits.max_command_memory {
        *error = true;
        return Frame::Error("ERR transaction too large; it will be discarded".into());
    }

    // Validate the command parses correctly before queuing.
    match Command::from_frame(frame.clone()) {
        Ok(cmd) => {
            if let Some(disallowed) = disallowed_in_multi(&cmd) {
                *error = true;
                return Frame::Error(format!("ERR {disallowed} inside MULTI is not allowed"));
            }
            // UNWATCH is a transaction command: check ACL at queue time, as Redis does.
            if matches!(cmd, Command::Unwatch) {
                if let Some(err) = tx.session.check_audited(&cmd, tx.deps.audit("multi")) {
                    *error = true;
                    return err;
                }
            }
            *bytes = bytes.saturating_add(req_size);
            queue.push(frame);
            Frame::Simple("QUEUED".into())
        }
        Err(e) => {
            *error = true;
            Frame::Error(format!("ERR {e}"))
        }
    }
}

/// Returns the canonical command name if `cmd` is a connection-scoped or
/// mode-switching command that cannot be queued inside `MULTI`.
fn disallowed_in_multi(cmd: &Command) -> Option<&'static str> {
    match cmd {
        Command::Auth { .. } => Some("AUTH"),
        Command::Monitor => Some("MONITOR"),
        Command::Subscribe { .. } => Some("SUBSCRIBE"),
        Command::Unsubscribe { .. } => Some("UNSUBSCRIBE"),
        Command::PSubscribe { .. } => Some("PSUBSCRIBE"),
        Command::PUnsubscribe { .. } => Some("PUNSUBSCRIBE"),
        _ => None,
    }
}

/// Replays a queued `MULTI` transaction after checking error state, cluster
/// slot health, and `WATCH` versions.
async fn handle_exec(was_asking: bool, tx: &mut TxContext<'_>) -> Frame {
    let TransactionState::Queuing { queue, error, .. } =
        std::mem::replace(tx.tx_state, TransactionState::None)
    else {
        unreachable!();
    };

    if error {
        tx.watched_keys.clear();
        return Frame::Error("EXECABORT Transaction discarded because of previous errors.".into());
    }
    if let Some(err) =
        super::dispatch::cluster_slot_check(tx.deps.ctx, tx.deps.engine, &Command::Exec, was_asking)
            .await
    {
        tx.watched_keys.clear();
        return err;
    }
    let watches_ok = check_watched_keys(tx.watched_keys, tx.deps.engine).await;
    tx.watched_keys.clear();
    if !watches_ok {
        return Frame::Null;
    }

    let mut results = Vec::with_capacity(queue.len());
    for queued_frame in queue {
        tx.session.refresh(tx.deps.ctx);
        let response =
            super::dispatch::process(queued_frame, tx.deps, tx.asking, tx.session, "multi").await;
        results.push(response);
    }
    Frame::Array(results)
}

/// The memory a watched key takes, counting its entry.
fn watch_size(key: &str) -> usize {
    key.len().saturating_add(32)
}

fn watched_bytes(watched_keys: &[(String, u64)]) -> usize {
    watched_keys
        .iter()
        .fold(0usize, |acc, (key, _)| acc.saturating_add(watch_size(key)))
}

/// The memory a queued request takes: its arguments, plus the overhead of each.
fn request_size(frame: &Frame) -> usize {
    match frame {
        Frame::Array(args) => args.iter().fold(0usize, |acc, arg| {
            let item = match arg {
                Frame::Bulk(b) => b.len().saturating_add(32),
                _ => 32,
            };
            acc.saturating_add(item)
        }),
        _ => 32,
    }
}

/// Re-queries all watched key versions and returns true if none have changed.
async fn check_watched_keys(watched: &[(String, u64)], engine: &Engine) -> bool {
    for (key, original_ver) in watched {
        match engine
            .route(key, ShardRequest::KeyVersion { key: key.clone() })
            .await
        {
            Ok(ShardResponse::Version(current)) if current == *original_ver => {}
            _ => return false,
        }
    }
    true
}

/// Per-type operations for a blocking pop (`BLPOP`/`BRPOP` vs `BZPOPMIN`/`BZPOPMAX`).
trait BlockingPop: Copy {
    type Waiter: Clone;
    type Delivery;

    fn new_waiter() -> (Self::Waiter, mpsc::Receiver<Option<Self::Delivery>>);
    fn claim(waiter: &Self::Waiter) -> bool;
    fn register_request(self, key: String, waiter: Self::Waiter) -> ShardRequest;
    fn rollback_request(self, engine: &Engine, delivery: Self::Delivery) -> (usize, ShardRequest);
    fn format_delivery(delivery: Self::Delivery) -> Frame;
    fn cmd_name(self) -> &'static str;
}

impl BlockingPop for ListSide {
    type Waiter = PopWaiter;
    type Delivery = PopDelivery;

    fn new_waiter() -> (Self::Waiter, mpsc::Receiver<Option<Self::Delivery>>) {
        PopWaiter::new()
    }
    fn claim(waiter: &Self::Waiter) -> bool {
        waiter.claim()
    }
    fn register_request(self, key: String, waiter: Self::Waiter) -> ShardRequest {
        match self {
            ListSide::Left => ShardRequest::BLPop { key, waiter },
            ListSide::Right => ShardRequest::BRPop { key, waiter },
        }
    }
    fn rollback_request(
        self,
        engine: &Engine,
        (key, data): Self::Delivery,
    ) -> (usize, ShardRequest) {
        let idx = engine.shard_for_key(&key);
        let req = match self {
            ListSide::Left => ShardRequest::LPush {
                key,
                values: vec![data],
            },
            ListSide::Right => ShardRequest::RPush {
                key,
                values: vec![data],
            },
        };
        (idx, req)
    }
    fn format_delivery((key, data): Self::Delivery) -> Frame {
        Frame::Array(vec![Frame::Bulk(Bytes::from(key)), Frame::Bulk(data)])
    }
    fn cmd_name(self) -> &'static str {
        match self {
            ListSide::Left => "blpop",
            ListSide::Right => "brpop",
        }
    }
}

impl BlockingPop for ScoreSide {
    type Waiter = ZPopWaiter;
    type Delivery = ZPopDelivery;

    fn new_waiter() -> (Self::Waiter, mpsc::Receiver<Option<Self::Delivery>>) {
        ZPopWaiter::new()
    }
    fn claim(waiter: &Self::Waiter) -> bool {
        waiter.claim()
    }
    fn register_request(self, key: String, waiter: Self::Waiter) -> ShardRequest {
        match self {
            ScoreSide::Min => ShardRequest::BZPopMin { key, waiter },
            ScoreSide::Max => ShardRequest::BZPopMax { key, waiter },
        }
    }
    fn rollback_request(
        self,
        engine: &Engine,
        (key, member, score): Self::Delivery,
    ) -> (usize, ShardRequest) {
        let idx = engine.shard_for_key(&key);
        let req = ShardRequest::ZAdd {
            key,
            members: vec![(score, member)],
            flags: ZAddFlags::default(),
        };
        (idx, req)
    }
    fn format_delivery((key, member, score): Self::Delivery) -> Frame {
        Frame::Array(vec![
            Frame::Bulk(Bytes::from(key)),
            Frame::Bulk(Bytes::from(member)),
            Frame::Bulk(Bytes::from(score.to_string())),
        ])
    }
    fn cmd_name(self) -> &'static str {
        match self {
            ScoreSide::Min => "bzpopmin",
            ScoreSide::Max => "bzpopmax",
        }
    }
}

/// Connection resources borrowed by [`run_blocking_pop`].
struct BlockingConn<'a, S> {
    deps: &'a ConnDeps<'a>,
    session: &'a mut Session,
    stream: &'a mut S,
    buf: &'a mut BytesMut,
    kill_rx: &'a mut watch::Receiver<bool>,
}

fn blocking_timeout(timeout_secs: f64) -> Duration {
    if timeout_secs == 0.0 {
        MAX_BLOCKING_TIMEOUT
    } else {
        Duration::try_from_secs_f64(timeout_secs)
            .unwrap_or(MAX_BLOCKING_TIMEOUT)
            .min(MAX_BLOCKING_TIMEOUT)
    }
}

/// Handles a parsed `BLPOP`, `BRPOP`, `BZPOPMIN`, or `BZPOPMAX` command.
///
/// Blocking pops break the pipeline model, since the connection may need
/// to wait for data to arrive. Each key's shard gets the same waiter,
/// and the client takes one element in total.
pub(super) async fn handle_blocking_pop_cmd<S>(
    cmd: Command,
    deps: &ConnDeps<'_>,
    asking: &mut bool,
    session: &mut Session,
    stream: &mut S,
    buf: &mut BytesMut,
    kill_rx: &mut watch::Receiver<bool>,
) -> BlockingPopExit
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Some(err) = validate_command_sizes(&cmd, &deps.ctx.limits) {
        return BlockingPopExit::Reply(err);
    }

    let was_asking = std::mem::take(asking);
    if let Some(redirect) =
        super::dispatch::cluster_slot_check(deps.ctx, deps.engine, &cmd, was_asking).await
    {
        return BlockingPopExit::Reply(redirect);
    }

    let mut conn = BlockingConn {
        deps,
        session,
        stream,
        buf,
        kill_rx,
    };
    match &cmd {
        Command::BLPop { keys, timeout_secs } => {
            run_blocking_pop(ListSide::Left, keys, *timeout_secs, &cmd, &mut conn).await
        }
        Command::BRPop { keys, timeout_secs } => {
            run_blocking_pop(ListSide::Right, keys, *timeout_secs, &cmd, &mut conn).await
        }
        Command::BZPopMin { keys, timeout_secs } => {
            run_blocking_pop(ScoreSide::Min, keys, *timeout_secs, &cmd, &mut conn).await
        }
        Command::BZPopMax { keys, timeout_secs } => {
            run_blocking_pop(ScoreSide::Max, keys, *timeout_secs, &cmd, &mut conn).await
        }
        _ => BlockingPopExit::Reply(Frame::Error(
            "ERR expected BLPOP, BRPOP, BZPOPMIN, or BZPOPMAX".into(),
        )),
    }
}

/// Receives an item already claimed by a shard on `rx` while guarding against
/// phase-2 shard shutdown (not phase-1 connection shutdown, which may already
/// be resolved when `run_blocking_pop` is aborting due to SIGTERM).
async fn resolve_claimed_delivery<T>(
    rx: &mut mpsc::Receiver<Option<T>>,
    ctx: &ServerContext,
) -> Option<T> {
    tokio::select! {
        biased;
        res = rx.recv() => res.flatten(),
        _ = ctx.wait_shard_shutdown() => None,
    }
}

/// Probes whether `shard_idx` is no longer serving requests.
///
/// Only called on the cold path after [`ServerContext::shards_exited`]
/// indicates at least one shard task has exited, so normal empty-key
/// blocking-pop registrations incur a single atomic load and zero extra
/// shard round-trips.
async fn is_shard_unavailable(engine: &Engine, shard_idx: usize) -> bool {
    engine
        .send_to_shard(shard_idx, ShardRequest::DbSize)
        .await
        .is_err()
}

/// Returns `true` if any shard in `shards` is no longer serving requests.
async fn any_shard_unavailable(engine: &Engine, shards: &[usize]) -> bool {
    for &idx in shards {
        if is_shard_unavailable(engine, idx).await {
            return true;
        }
    }
    false
}

/// Shared blocking-pop driver for both list (`BLPOP`/`BRPOP`) and sorted-set
/// (`BZPOPMIN`/`BZPOPMAX`) operations.
async fn run_blocking_pop<P, S>(
    pop: P,
    keys: &[String],
    timeout_secs: f64,
    cmd: &Command,
    conn: &mut BlockingConn<'_, S>,
) -> BlockingPopExit
where
    P: BlockingPop,
    S: AsyncRead + AsyncWrite + Unpin,
{
    let deps = conn.deps;
    let start = super::dispatch::start_timer(deps.ctx, deps.slow_log);

    let (waiter, mut rx) = P::new_waiter();
    let mut stop_with = None;
    let mut watched_shards: Vec<usize> = Vec::with_capacity(keys.len());
    for key in keys {
        let idx = deps.engine.shard_for_key(key);
        let req = pop.register_request(key.clone(), waiter.clone());
        match deps.engine.dispatch_to_shard(idx, req).await {
            Ok(reply) => match reply.await {
                Ok(ShardResponse::WrongType) => {
                    stop_with = Some(super::exec::wrongtype_error());
                    break;
                }
                Ok(ShardResponse::Err(msg)) => {
                    stop_with = Some(Frame::Error(msg));
                    break;
                }
                Ok(ShardResponse::OutOfMemory) => {
                    stop_with = Some(super::exec::oom_error());
                    break;
                }
                Err(_) => {
                    // `ember-core` intentionally drops `reply` after registering
                    // a waiter on an empty key; only fail if a shard has exited
                    // and this target shard is actually unavailable.
                    if deps.ctx.shards_exited.load(Ordering::Acquire) > 0
                        && is_shard_unavailable(deps.engine, idx).await
                    {
                        stop_with = Some(Frame::Error("ERR shard unavailable".into()));
                        break;
                    }
                }
                Ok(_) => {}
            },
            Err(e) => {
                stop_with = Some(Frame::Error(format!("ERR {e}")));
                break;
            }
        }
        if !watched_shards.contains(&idx) {
            watched_shards.push(idx);
        }
        if !rx.is_empty() {
            break;
        }
    }

    let timeout_dur = blocking_timeout(timeout_secs);

    let mut received = false;
    let mut disconnected = false;
    let mut shutting_down = false;
    let mut popped: Option<P::Delivery> = None;

    if stop_with.is_none() {
        let sleep = tokio::time::sleep(timeout_dur);
        tokio::pin!(sleep);
        let shutdown = deps.ctx.wait_shutdown();
        tokio::pin!(shutdown);
        let max_buf = deps.ctx.limits.max_buf_size;
        let mut seen_exits = deps.ctx.shards_exited.load(Ordering::Acquire);

        // Close any narrow race where a shard panicked and dropped `reply`
        // just before `ShardExitGuard` incremented `shards_exited`.
        if seen_exits > 0 && any_shard_unavailable(deps.engine, &watched_shards).await {
            stop_with = Some(Frame::Error("ERR shard unavailable".into()));
        }

        while stop_with.is_none() {
            let shard_exited = deps.ctx.shard_exit.notified();
            tokio::pin!(shard_exited);
            shard_exited.as_mut().enable();
            let current_exits = deps.ctx.shards_exited.load(Ordering::Acquire);
            if current_exits != seen_exits {
                seen_exits = current_exits;
                if any_shard_unavailable(deps.engine, &watched_shards).await {
                    stop_with = Some(Frame::Error("ERR shard unavailable".into()));
                    break;
                }
                continue;
            }

            let can_read = conn.buf.len() < max_buf;
            tokio::select! {
                biased;
                res = rx.recv() => {
                    received = true;
                    popped = res.flatten();
                    break;
                }
                _ = crate::server::wait_killed(conn.kill_rx) => {
                    disconnected = true;
                    break;
                }
                _ = &mut shutdown => {
                    shutting_down = true;
                    break;
                }
                _ = shard_exited => {}
                _ = &mut sleep => {
                    break;
                }
                res = conn.stream.read_buf(conn.buf), if can_read => {
                    match res {
                        Ok(0) | Err(_) => {
                            disconnected = true;
                            break;
                        }
                        Ok(_) => {}
                    }
                }
            }
        }
    }

    // Resolve any race between exit and a shard claiming our waiter.
    // Wait against phase-2 shard shutdown (not phase-1 connection shutdown,
    // which is already resolved when `shutting_down` is true) so a shard
    // delivery racing with SIGTERM is reliably received and rolled back before
    // shards stop.
    let popped = match popped {
        Some(item) => Some(item),
        None if received => None,
        None if P::claim(&waiter) => None,
        None => resolve_claimed_delivery(&mut rx, deps.ctx).await,
    };

    let abort_exit = if disconnected {
        Some(BlockingPopExit::Disconnected)
    } else if shutting_down {
        Some(BlockingPopExit::Reply(Frame::Error(
            "ERR server shutting down".into(),
        )))
    } else {
        // Re-check ACL after wakeup so a user revoked or modified while blocked
        // cannot receive popped data.
        conn.session.refresh(deps.ctx);
        conn.session
            .check_audited(cmd, deps.audit("toplevel"))
            .map(BlockingPopExit::Reply)
    };

    if let Some(exit) = abort_exit {
        if let Some(item) = popped {
            let (idx, req) = pop.rollback_request(deps.engine, item);
            match deps.engine.send_to_shard(idx, req).await {
                Ok(ShardResponse::Len(_)) => {}
                Ok(other) => {
                    tracing::warn!(
                        cmd = pop.cmd_name(),
                        shard = idx,
                        response = ?other,
                        "blocking pop rollback returned unexpected shard response"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        cmd = pop.cmd_name(),
                        shard = idx,
                        error = %e,
                        "failed to roll back popped item during blocking pop abort"
                    );
                }
            }
        }
        return exit;
    }

    let response = match popped {
        Some(item) => P::format_delivery(item),
        None => stop_with.unwrap_or(Frame::Null),
    };

    super::dispatch::record_telemetry(deps.ctx, deps.slow_log, pop.cmd_name(), start, &response);
    deps.ctx.commands_processed.fetch_add(1, Ordering::Relaxed);

    BlockingPopExit::Reply(response)
}

/// Monitor mode: streams every command processed by the server to this
/// connection until the client disconnects, is killed, loses MONITOR permission,
/// or the server shuts down.
pub(super) async fn handle_monitor_mode<S>(
    stream: &mut S,
    buf: &mut BytesMut,
    ctx: &ServerContext,
    session: &mut Session,
    kill_rx: &mut watch::Receiver<bool>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut rx = ctx.monitor_tx.subscribe();
    let mut out = BytesMut::with_capacity(4096);
    let shutdown = ctx.wait_shutdown();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            biased;
            _ = crate::server::wait_killed(kill_rx) => return Ok(()),
            _ = &mut shutdown => return Ok(()),
            event = rx.recv() => {
                // stop streaming to a user that was deleted, switched off,
                // or lost MONITOR
                if !session.still_allowed(ctx, &Command::Monitor) {
                    return Ok(());
                }
                match event {
                    Ok(event) => {
                        let line = format_monitor_event(&event);
                        Frame::Simple(line).serialize(&mut out);
                        stream.write_all(&out).await?;
                        out.clear();
                        super::maybe_shrink_buf(&mut out, ctx.limits.buf_capacity);
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        // Subscriber fell behind; skip missed events.
                        let msg = format!("monitor: skipped {n} events (slow consumer)");
                        Frame::Simple(msg).serialize(&mut out);
                        stream.write_all(&out).await?;
                        out.clear();
                        super::maybe_shrink_buf(&mut out, ctx.limits.buf_capacity);
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        return Ok(());
                    }
                }
            }
            // detect client disconnect
            result = stream.read_buf(buf) => {
                match result {
                    Ok(0) | Err(_) => return Ok(()),
                    Ok(_) => {
                        // Discard any data sent while in monitor mode
                        // (matches Redis, where MONITOR clients cannot send commands).
                        buf.clear();
                        super::maybe_shrink_buf(buf, ctx.limits.buf_capacity);
                    }
                }
            }
        }
    }
}

/// How subscriber mode ended.
pub(super) enum SubscriberExit {
    /// The client dropped its last subscription and is back in normal mode.
    Unsubscribed,
    /// The connection is finished: closed, idle too long, or broken.
    Close,
}

/// Result of processing buffered frames in subscriber mode.
enum BufferedStatus {
    /// No more complete frames remain in `buf`; wait for network or pub/sub.
    NeedRead,
    /// Stopped at `max_pipeline_depth` with remaining bytes in `buf`.
    MoreBuffered,
    /// Leave subscriber mode.
    Exit(SubscriberExit),
}

/// Subscriber mode: listens for both pub/sub push messages and client commands.
///
/// In this mode the connection can only process SUBSCRIBE, UNSUBSCRIBE,
/// PSUBSCRIBE, PUNSUBSCRIBE, and PING. All other commands return an error.
/// `first` is the already-authorized command that entered the mode.
///
/// Returns when the last subscription is removed, leaving any later frames
/// in `buf` for normal mode, or when the connection should close.
pub(super) async fn handle_subscriber_mode<S>(
    stream: &mut S,
    buf: &mut BytesMut,
    out: &mut BytesMut,
    deps: &ConnDeps<'_>,
    session: &mut Session,
    kill_rx: &mut watch::Receiver<bool>,
    first: Command,
) -> io::Result<SubscriberExit>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let ctx = deps.ctx;
    let pubsub = deps.pubsub;
    // dropping the subscriber releases its subscriptions on every return path
    let mut subs = Subscriber::new(Arc::clone(pubsub));
    handle_sub_command(first, ctx, &mut subs, out);

    let partial_frame_timeout = ctx
        .limits
        .idle_timeout
        .unwrap_or(super::DEFAULT_PARTIAL_FRAME_TIMEOUT);
    let mut partial_frame_deadline: Option<tokio::time::Instant> = None;

    loop {
        // the client may have pipelined more commands behind the first one
        session.refresh(ctx);
        let status = run_buffered_frames(stream, buf, out, deps, session, &mut subs).await?;
        if !out.is_empty() {
            stream.write_all(out).await?;
            out.clear();
        }
        super::maybe_shrink_buf(out, ctx.limits.buf_capacity);
        super::maybe_shrink_buf(buf, ctx.limits.buf_capacity);

        match status {
            BufferedStatus::Exit(exit) => return Ok(exit),
            BufferedStatus::MoreBuffered => {
                partial_frame_deadline = None;
                tokio::task::yield_now().await;
                continue;
            }
            BufferedStatus::NeedRead => {
                if buf.is_empty() {
                    partial_frame_deadline = None;
                } else {
                    partial_frame_deadline
                        .get_or_insert_with(|| tokio::time::Instant::now() + partial_frame_timeout);
                }
            }
        }

        tokio::select! {
            biased;
            _ = crate::server::wait_killed(kill_rx) => return Ok(SubscriberExit::Close),
            msg = subs.recv() => {
                // Only recheck subscriptions when the ACL users actually changed.
                if !session.check_subscriptions(ctx, &subs) {
                    return Ok(SubscriberExit::Close);
                }
                serialize_push_message(&msg, out);
            }
            // No idle timeout when `buf` is empty: a subscriber may only listen.
            // When `buf` holds a partial frame, bound completion with a fixed deadline.
            result = async {
                match partial_frame_deadline {
                    Some(deadline) => tokio::time::timeout_at(deadline, stream.read_buf(buf))
                        .await
                        .ok(),
                    None => Some(stream.read_buf(buf).await),
                }
            } => {
                match result {
                    None => return Ok(SubscriberExit::Close),
                    Some(Ok(0)) => return Ok(SubscriberExit::Close),
                    Some(Ok(_)) if buf.len() > ctx.limits.max_buf_size => {
                        return Ok(SubscriberExit::Close);
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return Err(e),
                }
            }
        }
    }
}

/// Runs up to `max_pipeline_depth` complete frames from `buf`. Stops once no
/// subscriptions are left, so frames after the last UNSUBSCRIBE go to normal
/// mode. Flushes `out` mid-batch once [`super::OUTPUT_FLUSH_BYTES`] accumulate.
async fn run_buffered_frames<S>(
    stream: &mut S,
    buf: &mut BytesMut,
    out: &mut BytesMut,
    deps: &ConnDeps<'_>,
    session: &Session,
    subs: &mut Subscriber,
) -> io::Result<BufferedStatus>
where
    S: AsyncWrite + Unpin,
{
    let ctx = deps.ctx;
    let max_batch = ctx.limits.max_pipeline_depth.max(1);
    let mut processed = 0usize;

    loop {
        if subs.count() == 0 {
            // no more subscriptions: back to normal mode, as in Redis
            return Ok(BufferedStatus::Exit(SubscriberExit::Unsubscribed));
        }
        if processed >= max_batch {
            return Ok(BufferedStatus::MoreBuffered);
        }
        match parse_request(buf) {
            Ok(Some((frame, consumed))) => {
                let _ = buf.split_to(consumed);
                processed += 1;
                handle_subscriber_frame(frame, deps, session, subs, out);
                if out.len() >= super::OUTPUT_FLUSH_BYTES {
                    stream.write_all(out).await?;
                    out.clear();
                    super::maybe_shrink_buf(out, ctx.limits.buf_capacity);
                }
            }
            Ok(None) => return Ok(BufferedStatus::NeedRead),
            Err(e) => {
                Frame::Error(format!("ERR protocol error: {e}")).serialize(out);
                return Ok(BufferedStatus::Exit(SubscriberExit::Close));
            }
        }
    }
}

/// Runs one command in subscriber mode.
fn handle_subscriber_frame(
    frame: Frame,
    deps: &ConnDeps<'_>,
    session: &Session,
    subs: &mut Subscriber,
    out: &mut BytesMut,
) {
    let ctx = deps.ctx;
    let max_reply_bytes = ctx.limits.max_command_memory;
    let cmd = match Command::from_frame(frame) {
        Ok(cmd) => cmd,
        Err(e) => {
            super::serialize_reply(&Frame::Error(format!("ERR {e}")), out, max_reply_bytes);
            return;
        }
    };
    let audit = deps.audit("pubsub");
    match cmd {
        Command::Subscribe { .. }
        | Command::Unsubscribe { .. }
        | Command::PSubscribe { .. }
        | Command::PUnsubscribe { .. } => {
            if let Some(err) = session.check_audited(&cmd, audit) {
                super::serialize_reply(&err, out, max_reply_bytes);
            } else if let Some(err) = validate_command_sizes(&cmd, &ctx.limits) {
                super::serialize_reply(&err, out, max_reply_bytes);
            } else {
                handle_sub_command(cmd, ctx, subs, out);
            }
        }
        Command::Ping(_) => {
            if let Some(err) = session.check_audited(&cmd, audit) {
                super::serialize_reply(&err, out, max_reply_bytes);
            } else {
                let reply = match cmd {
                    Command::Ping(Some(m)) => Frame::Bulk(m),
                    Command::Ping(None) => Frame::Simple("PONG".into()),
                    _ => unreachable!(),
                };
                super::serialize_reply(&reply, out, max_reply_bytes);
            }
        }
        _ => Frame::Error(
            "ERR only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING are allowed in this context".into(),
        )
        .serialize(out),
    }
}

/// Processes a subscribe/unsubscribe command, updating the subscriptions
/// and writing RESP3 responses.
fn handle_sub_command(
    cmd: Command,
    ctx: &ServerContext,
    subs: &mut Subscriber,
    out: &mut BytesMut,
) {
    let max_channel_len = ctx.limits.max_key_len.min(MAX_CHANNEL_LEN);
    let full = |subs: &Subscriber, out: &mut BytesMut| {
        let full = subs.count() >= ctx.limits.max_subscriptions_per_conn;
        if full {
            Frame::Error("ERR max subscriptions per connection reached".into()).serialize(out);
        }
        full
    };
    match cmd {
        Command::Subscribe { channels } => {
            for ch in channels {
                if ch.len() > max_channel_len {
                    Frame::Error(format!(
                        "ERR channel length {} exceeds limit of {max_channel_len} bytes",
                        ch.len()
                    ))
                    .serialize(out);
                    continue;
                }
                if !subs.channels().contains(&ch) {
                    if full(subs, out) {
                        continue;
                    }
                    subs.subscribe(&ch);
                }
                serialize_sub_response(b"subscribe", &ch, subs.count(), out);
            }
        }
        Command::Unsubscribe { channels } => {
            let names = if channels.is_empty() {
                subs.channels().iter().cloned().collect()
            } else {
                channels
            };
            unsubscribe(names, subs, b"unsubscribe", Subscriber::unsubscribe, out);
        }
        Command::PSubscribe { patterns } => {
            for pat in patterns {
                if pat.len() > ctx.limits.max_pattern_len {
                    Frame::Error(format!(
                        "ERR pattern too long ({} bytes, max {})",
                        pat.len(),
                        ctx.limits.max_pattern_len
                    ))
                    .serialize(out);
                    continue;
                }
                if !subs.patterns().contains(&pat) {
                    if full(subs, out) {
                        continue;
                    }
                    // psubscribe refuses a pattern past its own length cap,
                    // a backstop for the check above
                    if !subs.psubscribe(&pat) {
                        Frame::Error(format!("ERR pattern too long ({} bytes)", pat.len()))
                            .serialize(out);
                        continue;
                    }
                }
                serialize_sub_response(b"psubscribe", &pat, subs.count(), out);
            }
        }
        Command::PUnsubscribe { patterns } => {
            let names = if patterns.is_empty() {
                subs.patterns().iter().cloned().collect()
            } else {
                patterns
            };
            unsubscribe(names, subs, b"punsubscribe", Subscriber::punsubscribe, out);
        }
        _ => {}
    }
}

/// Writes a single RESP bulk string directly into `out` without intermediate allocations.
#[inline]
fn put_bulk(data: &[u8], out: &mut BytesMut) {
    let _ = write!(out, "${}\r\n", data.len());
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

/// Serializes a subscribe/unsubscribe response directly: `["type", channel, count]`.
fn serialize_sub_response(kind: &'static [u8], channel: &str, count: usize, out: &mut BytesMut) {
    out.extend_from_slice(b"*3\r\n");
    put_bulk(kind, out);
    put_bulk(channel.as_bytes(), out);
    let _ = write!(out, ":{count}\r\n");
}

/// Serializes a pushed pub/sub message directly into `out` with zero intermediate
/// `Vec<Frame>` or `Bytes` allocations.
///
/// Exact subscriptions: `["message", channel, data]`
/// Pattern subscriptions: `["pmessage", pattern, channel, data]`
fn serialize_push_message(msg: &PubMessage, out: &mut BytesMut) {
    if let Some(ref pattern) = msg.pattern {
        out.extend_from_slice(b"*4\r\n$8\r\npmessage\r\n");
        put_bulk(pattern.as_bytes(), out);
    } else {
        out.extend_from_slice(b"*3\r\n$7\r\nmessage\r\n");
    }
    put_bulk(msg.channel.as_bytes(), out);
    put_bulk(&msg.data, out);
}

/// Handles UNSUBSCRIBE and PUNSUBSCRIBE for `names`, the subscriptions of
/// one kind to drop. Replies once per name, including names the client was
/// not subscribed to, as Redis does; with no names, it replies once with
/// an empty name.
fn unsubscribe(
    names: Vec<String>,
    subs: &mut Subscriber,
    kind: &'static [u8],
    release: fn(&mut Subscriber, &str),
    out: &mut BytesMut,
) {
    if names.is_empty() {
        serialize_sub_response(kind, "", subs.count(), out);
        return;
    }
    for name in names {
        release(subs, &name);
        serialize_sub_response(kind, &name, subs.count(), out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_push_serialization_matches_frame_serialize() {
        let exact = PubMessage {
            channel: Arc::from("events"),
            data: Bytes::from_static(b"hello\x00world"),
            pattern: None,
        };
        let mut direct = BytesMut::new();
        serialize_push_message(&exact, &mut direct);
        let mut via_frame = BytesMut::new();
        Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"message")),
            Frame::Bulk(Bytes::from_static(b"events")),
            Frame::Bulk(Bytes::from_static(b"hello\x00world")),
        ])
        .serialize(&mut via_frame);
        assert_eq!(direct, via_frame);

        let pat = PubMessage {
            channel: Arc::from("news.tech"),
            data: Bytes::from_static(b"payload"),
            pattern: Some(Arc::from("news.*")),
        };
        direct.clear();
        via_frame.clear();
        serialize_push_message(&pat, &mut direct);
        Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"pmessage")),
            Frame::Bulk(Bytes::from_static(b"news.*")),
            Frame::Bulk(Bytes::from_static(b"news.tech")),
            Frame::Bulk(Bytes::from_static(b"payload")),
        ])
        .serialize(&mut via_frame);
        assert_eq!(direct, via_frame);
    }

    #[test]
    fn direct_sub_response_matches_frame_serialize() {
        let mut direct = BytesMut::new();
        serialize_sub_response(b"subscribe", "ch", 2, &mut direct);
        let mut via_frame = BytesMut::new();
        Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"subscribe")),
            Frame::Bulk(Bytes::from_static(b"ch")),
            Frame::Integer(2),
        ])
        .serialize(&mut via_frame);
        assert_eq!(direct, via_frame);
    }

    #[tokio::test]
    async fn resolve_claimed_delivery_receives_after_phase1_shutdown_and_stops_on_phase2() {
        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx = ServerContext::test_with_shutdown(acl, shutdown_rx, shard_shutdown_rx);

        // Fire phase-1 shutdown first (simulating SIGTERM while a shard has
        // already claimed the waiter and is about to send the popped element).
        shutdown_tx.send(true).unwrap();

        let (tx, mut rx) = mpsc::channel::<Option<PopDelivery>>(1);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let _ = tx
                .send(Some(("jobs".to_string(), Bytes::from_static(b"item-1"))))
                .await;
        });

        let delivered = tokio::time::timeout(
            Duration::from_secs(1),
            resolve_claimed_delivery(&mut rx, &ctx),
        )
        .await
        .expect("resolve_claimed_delivery timed out");
        assert_eq!(
            delivered,
            Some(("jobs".to_string(), Bytes::from_static(b"item-1")))
        );

        // When phase-2 shard shutdown fires with no delivery, it unblocks promptly.
        let (_tx2, mut rx2) = mpsc::channel::<Option<ZPopDelivery>>(1);
        shard_shutdown_tx.send(true).unwrap();
        let none = tokio::time::timeout(
            Duration::from_secs(1),
            resolve_claimed_delivery(&mut rx2, &ctx),
        )
        .await
        .expect("phase-2 shutdown did not unblock resolve_claimed_delivery");
        assert!(none.is_none());
    }

    #[tokio::test]
    async fn blocking_pop_concurrent_phase1_shutdown_never_loses_blpop_or_bzpopmin_items() {
        use crate::pubsub::PubSubManager;
        use crate::slowlog::{SlowLog, SlowLogConfig};

        let engine = Engine::new(1);
        let slow_log = SlowLog::new(SlowLogConfig::default());
        let pubsub = Arc::new(PubSubManager::new());
        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));

        // Stress concurrent Phase-1 shutdown vs RPUSH on BLPOP and ZADD on BZPOPMIN.
        // In every single iteration the item must either be delivered to the client
        // or rolled back intact into the shard (never dropped).
        for iter in 0..25usize {
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let (_shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
            let ctx =
                ServerContext::test_with_shutdown(Arc::clone(&acl), shutdown_rx, shard_shutdown_rx);

            // 1. BLPOP race
            let list_key = format!("shutdown_list:{iter}");
            let expected_val = Bytes::from(format!("val-{iter}"));
            let (mut server_stream, _client_stream) = tokio::io::duplex(256);
            let mut buf = BytesMut::new();
            let mut session = Session::new(&ctx);
            let (_kill_tx, mut kill_rx) = watch::channel(false);
            let mut asking = false;
            let deps = ConnDeps {
                engine: &engine,
                ctx: &ctx,
                slow_log: &slow_log,
                pubsub: &pubsub,
                peer_addr: "127.0.0.1:12345",
                client_id: 1,
            };
            let cmd = Command::BLPop {
                keys: vec![list_key.clone()],
                timeout_secs: 5.0,
            };

            let engine_push = engine.clone();
            let push_key = list_key.clone();
            let push_val = expected_val.clone();
            let push_shutdown = shutdown_tx.clone();
            let racer = tokio::spawn(async move {
                // Barrier through the shard so BLPop is registered before racing.
                let _ = engine_push
                    .send_to_shard(
                        0,
                        ShardRequest::LLen {
                            key: push_key.clone(),
                        },
                    )
                    .await;
                let push_fut = engine_push.send_to_shard(
                    0,
                    ShardRequest::RPush {
                        key: push_key,
                        values: vec![push_val],
                    },
                );
                let _ = push_shutdown.send(true);
                push_fut.await.unwrap()
            });

            let exit = handle_blocking_pop_cmd(
                cmd,
                &deps,
                &mut asking,
                &mut session,
                &mut server_stream,
                &mut buf,
                &mut kill_rx,
            )
            .await;
            racer.await.unwrap();

            let popped_after = engine
                .send_to_shard(0, ShardRequest::LPop { key: list_key })
                .await
                .unwrap();
            match exit {
                BlockingPopExit::Reply(Frame::Array(elems)) => {
                    assert_eq!(elems.len(), 2);
                    assert_eq!(elems[1], Frame::Bulk(expected_val));
                    assert!(matches!(popped_after, ShardResponse::Value(None)));
                }
                BlockingPopExit::Reply(Frame::Error(msg)) if msg.contains("shutting down") => {
                    assert!(
                        matches!(
                            popped_after,
                            ShardResponse::Value(Some(ember_core::Value::String(ref b)))
                                if b == &expected_val
                        ),
                        "BLPOP lost item on phase-1 shutdown (iter {iter}): {popped_after:?}"
                    );
                }
                other => panic!("unexpected BLPOP exit on iter {iter}: {other:?}"),
            }

            // 2. BZPOPMIN race
            let (shutdown_tx2, shutdown_rx2) = watch::channel(false);
            let (_shard_shutdown_tx2, shard_shutdown_rx2) = watch::channel(false);
            let ctx2 = ServerContext::test_with_shutdown(
                Arc::clone(&acl),
                shutdown_rx2,
                shard_shutdown_rx2,
            );
            let zkey = format!("shutdown_zset:{iter}");
            let member = format!("member-{iter}");
            let (mut server_stream2, _client_stream2) = tokio::io::duplex(256);
            let mut buf2 = BytesMut::new();
            let mut session2 = Session::new(&ctx2);
            let (_kill_tx2, mut kill_rx2) = watch::channel(false);
            let mut asking2 = false;
            let deps2 = ConnDeps {
                engine: &engine,
                ctx: &ctx2,
                slow_log: &slow_log,
                pubsub: &pubsub,
                peer_addr: "127.0.0.1:12346",
                client_id: 2,
            };
            let zcmd = Command::BZPopMin {
                keys: vec![zkey.clone()],
                timeout_secs: 5.0,
            };

            let engine_zadd = engine.clone();
            let zadd_key = zkey.clone();
            let zadd_member = member.clone();
            let zadd_shutdown = shutdown_tx2.clone();
            let zracer = tokio::spawn(async move {
                let _ = engine_zadd
                    .send_to_shard(
                        0,
                        ShardRequest::ZCard {
                            key: zadd_key.clone(),
                        },
                    )
                    .await;
                let zadd_fut = engine_zadd.send_to_shard(
                    0,
                    ShardRequest::ZAdd {
                        key: zadd_key,
                        members: vec![(42.5, zadd_member)],
                        flags: ZAddFlags::default(),
                    },
                );
                let _ = zadd_shutdown.send(true);
                zadd_fut.await.unwrap()
            });

            let zexit = handle_blocking_pop_cmd(
                zcmd,
                &deps2,
                &mut asking2,
                &mut session2,
                &mut server_stream2,
                &mut buf2,
                &mut kill_rx2,
            )
            .await;
            zracer.await.unwrap();

            let zscore_after = engine
                .send_to_shard(
                    0,
                    ShardRequest::ZScore {
                        key: zkey,
                        member: member.clone(),
                    },
                )
                .await
                .unwrap();
            match zexit {
                BlockingPopExit::Reply(Frame::Array(elems)) => {
                    assert_eq!(elems.len(), 3);
                    assert_eq!(elems[1], Frame::Bulk(Bytes::from(member)));
                    assert!(matches!(zscore_after, ShardResponse::Score(None)));
                }
                BlockingPopExit::Reply(Frame::Error(msg)) if msg.contains("shutting down") => {
                    assert!(
                        matches!(zscore_after, ShardResponse::Score(Some(s)) if (s - 42.5).abs() < 1e-9),
                        "BZPOPMIN lost item on phase-1 shutdown (iter {iter}): {zscore_after:?}"
                    );
                }
                other => panic!("unexpected BZPOPMIN exit on iter {iter}: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn blocking_pop_unblocks_with_shard_unavailable_when_target_shard_exits() {
        use crate::pubsub::PubSubManager;
        use crate::slowlog::{SlowLog, SlowLogConfig};

        let (engine, mut prepared) = Engine::prepare(1, ember_core::EngineConfig::default());
        let slow_log = SlowLog::new(SlowLogConfig::default());
        let pubsub = Arc::new(PubSubManager::new());
        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let (shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx = ServerContext::test_with_shutdown(acl, shutdown_rx, shard_shutdown_rx.clone());

        let shard = prepared.pop().unwrap();
        let shard_ctx = Arc::clone(&ctx);
        let shard_task = tokio::spawn(async move {
            ember_core::shard::run_prepared_until(shard, shard_shutdown_rx).await;
            shard_ctx.record_shard_exited();
        });

        let (mut server_stream, _client_stream) = tokio::io::duplex(256);
        let mut buf = BytesMut::new();
        let mut session = Session::new(&ctx);
        let (_kill_tx, mut kill_rx) = watch::channel(false);
        let mut asking = false;
        let deps = ConnDeps {
            engine: &engine,
            ctx: &ctx,
            slow_log: &slow_log,
            pubsub: &pubsub,
            peer_addr: "127.0.0.1:12349",
            client_id: 9,
        };
        let cmd = Command::BLPop {
            keys: vec!["empty_list".into()],
            timeout_secs: 30.0,
        };

        // Stop the shard shortly after BLPOP registers on the empty key.
        let engine_stop = engine.clone();
        let stopper = tokio::spawn(async move {
            let _ = engine_stop
                .send_to_shard(
                    0,
                    ShardRequest::LLen {
                        key: "empty_list".into(),
                    },
                )
                .await;
            tokio::time::sleep(Duration::from_millis(25)).await;
            let _ = shard_shutdown_tx.send(true);
            shard_task.await.unwrap();
        });

        let exit = tokio::time::timeout(
            Duration::from_secs(2),
            handle_blocking_pop_cmd(
                cmd,
                &deps,
                &mut asking,
                &mut session,
                &mut server_stream,
                &mut buf,
                &mut kill_rx,
            ),
        )
        .await
        .expect("BLPOP hung until timeout instead of waking when shard exited");
        stopper.await.unwrap();

        assert!(
            matches!(exit, BlockingPopExit::Reply(Frame::Error(ref msg)) if msg == "ERR shard unavailable"),
            "expected ERR shard unavailable, got {exit:?}"
        );
    }

    #[test]
    fn disallowed_in_multi_identifies_connection_and_mode_commands() {
        assert_eq!(
            disallowed_in_multi(&Command::Auth {
                username: None,
                password: "pw".into(),
            }),
            Some("AUTH")
        );
        assert_eq!(disallowed_in_multi(&Command::Monitor), Some("MONITOR"));
        assert_eq!(
            disallowed_in_multi(&Command::Subscribe {
                channels: vec!["ch".into()],
            }),
            Some("SUBSCRIBE")
        );
        assert_eq!(
            disallowed_in_multi(&Command::Unsubscribe { channels: vec![] }),
            Some("UNSUBSCRIBE")
        );
        assert_eq!(
            disallowed_in_multi(&Command::PSubscribe {
                patterns: vec!["p*".into()],
            }),
            Some("PSUBSCRIBE")
        );
        assert_eq!(
            disallowed_in_multi(&Command::PUnsubscribe { patterns: vec![] }),
            Some("PUNSUBSCRIBE")
        );
        assert_eq!(disallowed_in_multi(&Command::Get { key: "k".into() }), None);
    }
}
