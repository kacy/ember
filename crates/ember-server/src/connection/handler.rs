//! Specialized connection handlers — transactions, blocking ops, monitor, pub/sub.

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
use tokio::sync::{broadcast, watch};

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
    /// Normal mode — commands are dispatched immediately.
    None,
    /// Queuing mode — frames accumulate until EXEC or DISCARD.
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
pub(super) enum BlockingPopExit {
    /// Reply frame to write back to the client.
    Reply(Frame),
    /// The client disconnected while blocked; close the connection cleanly.
    Disconnected,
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
    // peek at the command name without consuming the frame
    let cmd_name = super::peek_command_name(&frame);

    // the commands handled here, and every command queued inside MULTI,
    // use up ASKING like any other: it covers only the next command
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

    match tx_state {
        TransactionState::None => {
            let Some(name) = cmd_name else {
                return super::dispatch::process(frame, deps, asking, session, "toplevel").await;
            };
            let cmd = match session.parse_and_check_audited(frame, deps.audit("toplevel")) {
                Ok(cmd) => cmd,
                Err(err) => return err,
            };
            match (name, cmd) {
                ("MULTI", Command::Multi) => {
                    *tx_state = TransactionState::Queuing {
                        queue: Vec::new(),
                        bytes: watched_bytes(watched_keys),
                        error: false,
                    };
                    Frame::Simple("OK".into())
                }
                ("EXEC", Command::Exec) => Frame::Error("ERR EXEC without MULTI".into()),
                ("DISCARD", Command::Discard) => Frame::Error("ERR DISCARD without MULTI".into()),
                ("WATCH", cmd @ Command::Watch { .. }) => {
                    if let Some(err) = validate_command_sizes(&cmd, &deps.ctx.limits) {
                        return err;
                    }
                    if let Some(redirect) =
                        super::dispatch::cluster_slot_check(deps.ctx, deps.engine, &cmd, was_asking)
                            .await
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
                    // Stage versions locally so a mid-loop error leaks no partial watches.
                    let mut staged = Vec::with_capacity(keys.len());
                    for key in keys {
                        match deps
                            .engine
                            .route(&key, ShardRequest::KeyVersion { key: key.clone() })
                            .await
                        {
                            Ok(ShardResponse::Version(ver)) => staged.push((key, ver)),
                            Ok(other) => {
                                return Frame::Error(format!(
                                    "ERR unexpected shard response: {other:?}"
                                ));
                            }
                            Err(e) => return Frame::Error(format!("ERR {e}")),
                        }
                    }
                    watched_keys.extend(staged);
                    Frame::Simple("OK".into())
                }
                ("UNWATCH", Command::Unwatch) => {
                    watched_keys.clear();
                    Frame::Simple("OK".into())
                }
                _ => Frame::Error("ERR unexpected parse result".into()),
            }
        }
        TransactionState::Queuing {
            queue,
            bytes,
            error,
        } => {
            if matches!(cmd_name, Some("MULTI" | "WATCH" | "EXEC" | "DISCARD")) {
                session.refresh(deps.ctx);
                let cmd = match session.parse_and_check_audited(frame, deps.audit("multi")) {
                    Ok(cmd) => cmd,
                    Err(err) => {
                        *error = true;
                        return err;
                    }
                };
                return match cmd {
                    Command::Multi => Frame::Error("ERR MULTI calls can not be nested".into()),
                    Command::Watch { .. } => {
                        Frame::Error("ERR WATCH inside MULTI is not allowed".into())
                    }
                    Command::Discard => {
                        *tx_state = TransactionState::None;
                        watched_keys.clear();
                        Frame::Simple("OK".into())
                    }
                    Command::Exec => {
                        if *error {
                            *tx_state = TransactionState::None;
                            watched_keys.clear();
                            return Frame::Error(
                                "EXECABORT Transaction discarded because of previous errors."
                                    .into(),
                            );
                        }
                        if let Some(err) = super::dispatch::cluster_slot_check(
                            deps.ctx,
                            deps.engine,
                            &Command::Exec,
                            was_asking,
                        )
                        .await
                        {
                            *tx_state = TransactionState::None;
                            watched_keys.clear();
                            return err;
                        }
                        let watches_ok = check_watched_keys(watched_keys, deps.engine).await;
                        watched_keys.clear();
                        if !watches_ok {
                            *tx_state = TransactionState::None;
                            return Frame::Null;
                        }

                        let q = std::mem::take(queue);
                        *tx_state = TransactionState::None;
                        let mut results = Vec::with_capacity(q.len());
                        for queued_frame in q {
                            session.refresh(deps.ctx);
                            let response = super::dispatch::process(
                                queued_frame,
                                deps,
                                asking,
                                session,
                                "multi",
                            )
                            .await;
                            results.push(response);
                        }
                        Frame::Array(results)
                    }
                    _ => Frame::Error("ERR unexpected parse result".into()),
                };
            }

            let req_size = request_size(&frame);
            if bytes.saturating_add(req_size) > deps.ctx.limits.max_command_memory {
                *error = true;
                return Frame::Error("ERR transaction too large; it will be discarded".into());
            }

            // validate the command parses correctly before queuing
            match Command::from_frame(frame.clone()) {
                Ok(cmd) => {
                    // UNWATCH is a transaction command: check ACL at queue time, as Redis does
                    if matches!(cmd, Command::Unwatch) {
                        if let Some(err) = session.check_audited(&cmd, deps.audit("multi")) {
                            *error = true;
                            return err;
                        }
                    }
                    // AUTH and QUIT execute immediately, not queued
                    if matches!(cmd, Command::Auth { .. } | Command::Quit) {
                        super::dispatch::process(frame, deps, asking, session, "multi").await
                    } else {
                        *bytes = bytes.saturating_add(req_size);
                        queue.push(frame);
                        Frame::Simple("QUEUED".into())
                    }
                }
                Err(e) => {
                    *error = true;
                    Frame::Error(format!("ERR {e}"))
                }
            }
        }
    }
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

/// Pushes a popped element back onto the list end it was taken from.
/// Used when a blocking pop received an element right as the client
/// disconnected, was killed, the server began shutting down, or the session was revoked.
async fn push_back_popped(engine: &Engine, key: String, data: Bytes, side: ListSide) {
    let idx = engine.shard_for_key(&key);
    let req = match side {
        ListSide::Left => ShardRequest::LPush {
            key,
            values: vec![data],
        },
        ListSide::Right => ShardRequest::RPush {
            key,
            values: vec![data],
        },
    };
    let _ = engine.send_to_shard(idx, req).await;
}

/// Restores a popped sorted-set member when a blocking `BZPOPMIN`/`BZPOPMAX`
/// delivery raced with client disconnect, `CLIENT KILL`, shutdown, or ACL revocation.
async fn push_back_zpopped(engine: &Engine, key: String, member: String, score: f64) {
    let idx = engine.shard_for_key(&key);
    let req = ShardRequest::ZAdd {
        key,
        members: vec![(score, member)],
        flags: ZAddFlags::default(),
    };
    let _ = engine.send_to_shard(idx, req).await;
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

    match &cmd {
        Command::BLPop { .. } | Command::BRPop { .. } => {
            handle_blocking_list_pop(cmd, deps, session, stream, buf, kill_rx).await
        }
        Command::BZPopMin { .. } | Command::BZPopMax { .. } => {
            handle_blocking_zset_pop(cmd, deps, session, stream, buf, kill_rx).await
        }
        _ => BlockingPopExit::Reply(Frame::Error(
            "ERR expected BLPOP, BRPOP, BZPOPMIN, or BZPOPMAX".into(),
        )),
    }
}

async fn handle_blocking_list_pop<S>(
    cmd: Command,
    deps: &ConnDeps<'_>,
    session: &mut Session,
    stream: &mut S,
    buf: &mut BytesMut,
    kill_rx: &mut watch::Receiver<bool>,
) -> BlockingPopExit
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (keys, timeout_secs, side) = match &cmd {
        Command::BLPop { keys, timeout_secs } => (keys.as_slice(), *timeout_secs, ListSide::Left),
        Command::BRPop { keys, timeout_secs } => (keys.as_slice(), *timeout_secs, ListSide::Right),
        _ => unreachable!(),
    };

    let start = super::dispatch::start_timer(deps.ctx, deps.slow_log);

    let (waiter, mut rx) = PopWaiter::new();
    let mut stop_with = None;
    for key in keys {
        let idx = deps.engine.shard_for_key(key);
        let req = match side {
            ListSide::Left => ShardRequest::BLPop {
                key: key.clone(),
                waiter: waiter.clone(),
            },
            ListSide::Right => ShardRequest::BRPop {
                key: key.clone(),
                waiter: waiter.clone(),
            },
        };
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
                _ => {}
            },
            Err(e) => {
                stop_with = Some(Frame::Error(format!("ERR {e}")));
                break;
            }
        }
        if !rx.is_empty() {
            break;
        }
    }

    let timeout_dur = blocking_timeout(timeout_secs);

    let mut received = false;
    let mut disconnected = false;
    let mut shutting_down = false;
    let mut popped: Option<PopDelivery> = None;

    if stop_with.is_none() {
        let sleep = tokio::time::sleep(timeout_dur);
        tokio::pin!(sleep);
        let shutdown = deps.ctx.wait_shutdown();
        tokio::pin!(shutdown);
        let max_buf = deps.ctx.limits.max_buf_size;

        loop {
            let can_read = buf.len() < max_buf;
            tokio::select! {
                biased;
                res = rx.recv() => {
                    received = true;
                    popped = res.flatten();
                    break;
                }
                _ = crate::server::wait_killed(kill_rx) => {
                    disconnected = true;
                    break;
                }
                _ = &mut shutdown => {
                    shutting_down = true;
                    break;
                }
                _ = &mut sleep => {
                    break;
                }
                res = stream.read_buf(buf), if can_read => {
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

    let popped = match popped {
        Some(item) => Some(item),
        None if received => None,
        None if waiter.claim() => None,
        None => tokio::select! {
            res = rx.recv() => res.flatten(),
            _ = deps.ctx.wait_shutdown() => None,
        },
    };

    if disconnected {
        if let Some((key, data)) = popped {
            push_back_popped(deps.engine, key, data, side).await;
        }
        return BlockingPopExit::Disconnected;
    }

    if shutting_down {
        if let Some((key, data)) = popped {
            push_back_popped(deps.engine, key, data, side).await;
        }
        return BlockingPopExit::Reply(Frame::Error("ERR server shutting down".into()));
    }

    // Re-check ACL after wakeup so a user revoked/modified while blocked
    // cannot receive popped data.
    session.refresh(deps.ctx);
    if let Some(err) = session.check_audited(&cmd, deps.audit("toplevel")) {
        if let Some((key, data)) = popped {
            push_back_popped(deps.engine, key, data, side).await;
        }
        return BlockingPopExit::Reply(err);
    }

    let cmd_name = match side {
        ListSide::Left => "blpop",
        ListSide::Right => "brpop",
    };

    let response = match popped {
        Some((key, data)) => Frame::Array(vec![
            Frame::Bulk(Bytes::from(key.into_bytes())),
            Frame::Bulk(data),
        ]),
        None => stop_with.unwrap_or(Frame::Null),
    };

    super::dispatch::record_telemetry(deps.ctx, deps.slow_log, cmd_name, start, &response);
    deps.ctx.commands_processed.fetch_add(1, Ordering::Relaxed);

    BlockingPopExit::Reply(response)
}

async fn handle_blocking_zset_pop<S>(
    cmd: Command,
    deps: &ConnDeps<'_>,
    session: &mut Session,
    stream: &mut S,
    buf: &mut BytesMut,
    kill_rx: &mut watch::Receiver<bool>,
) -> BlockingPopExit
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (keys, timeout_secs, side) = match &cmd {
        Command::BZPopMin { keys, timeout_secs } => {
            (keys.as_slice(), *timeout_secs, ScoreSide::Min)
        }
        Command::BZPopMax { keys, timeout_secs } => {
            (keys.as_slice(), *timeout_secs, ScoreSide::Max)
        }
        _ => unreachable!(),
    };

    let start = super::dispatch::start_timer(deps.ctx, deps.slow_log);

    let (waiter, mut rx) = ZPopWaiter::new();
    let mut stop_with = None;
    for key in keys {
        let idx = deps.engine.shard_for_key(key);
        let req = match side {
            ScoreSide::Min => ShardRequest::BZPopMin {
                key: key.clone(),
                waiter: waiter.clone(),
            },
            ScoreSide::Max => ShardRequest::BZPopMax {
                key: key.clone(),
                waiter: waiter.clone(),
            },
        };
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
                _ => {}
            },
            Err(e) => {
                stop_with = Some(Frame::Error(format!("ERR {e}")));
                break;
            }
        }
        if !rx.is_empty() {
            break;
        }
    }

    let timeout_dur = blocking_timeout(timeout_secs);

    let mut received = false;
    let mut disconnected = false;
    let mut shutting_down = false;
    let mut popped: Option<ZPopDelivery> = None;

    if stop_with.is_none() {
        let sleep = tokio::time::sleep(timeout_dur);
        tokio::pin!(sleep);
        let shutdown = deps.ctx.wait_shutdown();
        tokio::pin!(shutdown);
        let max_buf = deps.ctx.limits.max_buf_size;

        loop {
            let can_read = buf.len() < max_buf;
            tokio::select! {
                biased;
                res = rx.recv() => {
                    received = true;
                    popped = res.flatten();
                    break;
                }
                _ = crate::server::wait_killed(kill_rx) => {
                    disconnected = true;
                    break;
                }
                _ = &mut shutdown => {
                    shutting_down = true;
                    break;
                }
                _ = &mut sleep => {
                    break;
                }
                res = stream.read_buf(buf), if can_read => {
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

    let popped = match popped {
        Some(item) => Some(item),
        None if received => None,
        None if waiter.claim() => None,
        None => tokio::select! {
            res = rx.recv() => res.flatten(),
            _ = deps.ctx.wait_shutdown() => None,
        },
    };

    if disconnected {
        if let Some((key, member, score)) = popped {
            push_back_zpopped(deps.engine, key, member, score).await;
        }
        return BlockingPopExit::Disconnected;
    }

    if shutting_down {
        if let Some((key, member, score)) = popped {
            push_back_zpopped(deps.engine, key, member, score).await;
        }
        return BlockingPopExit::Reply(Frame::Error("ERR server shutting down".into()));
    }

    session.refresh(deps.ctx);
    if let Some(err) = session.check_audited(&cmd, deps.audit("toplevel")) {
        if let Some((key, member, score)) = popped {
            push_back_zpopped(deps.engine, key, member, score).await;
        }
        return BlockingPopExit::Reply(err);
    }

    let cmd_name = match side {
        ScoreSide::Min => "bzpopmin",
        ScoreSide::Max => "bzpopmax",
    };

    let response = match popped {
        Some((key, member, score)) => Frame::Array(vec![
            Frame::Bulk(Bytes::from(key)),
            Frame::Bulk(Bytes::from(member)),
            Frame::Bulk(Bytes::from(score.to_string())),
        ]),
        None => stop_with.unwrap_or(Frame::Null),
    };

    super::dispatch::record_telemetry(deps.ctx, deps.slow_log, cmd_name, start, &response);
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
                        // subscriber fell behind — skip missed events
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
                        // discard any data sent while in monitor mode
                        // (redis does the same — MONITOR clients can't send commands)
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
}
