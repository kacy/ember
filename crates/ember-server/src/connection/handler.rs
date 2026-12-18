//! Specialized connection handlers — transactions, blocking ops, monitor, pub/sub.

use std::fmt::Write as _;
use std::io;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use ember_core::{Engine, ListSide, PopWaiter, ShardRequest, ShardResponse};
use ember_protocol::{parse_request, Command, Frame};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::broadcast;

use crate::connection_common::{
    format_monitor_event, validate_command_sizes, Session, TransactionState,
};
use crate::pubsub::{PubMessage, PubSubManager, Subscriber};
use crate::server::ServerContext;

use super::ConnDeps;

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
    session: &Session,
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
    if handled_here {
        *asking = false;
    }

    match tx_state {
        TransactionState::None => {
            let Some(name) = cmd_name else {
                return super::dispatch::process(frame, deps, asking, session).await;
            };
            let cmd = match session.parse_and_check(frame) {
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
                ("WATCH", Command::Watch { keys }) => {
                    let watched = watched_bytes(watched_keys);
                    let adding = keys
                        .iter()
                        .fold(0usize, |acc, k| acc.saturating_add(watch_size(k)));
                    if watched.saturating_add(adding) > deps.ctx.limits.max_command_memory {
                        return Frame::Error("ERR too many keys watched".into());
                    }
                    for key in keys {
                        match deps
                            .engine
                            .route(&key, ShardRequest::KeyVersion { key: key.clone() })
                            .await
                        {
                            Ok(ShardResponse::Version(ver)) => watched_keys.push((key, ver)),
                            Ok(other) => {
                                return Frame::Error(format!(
                                    "ERR unexpected shard response: {other:?}"
                                ));
                            }
                            Err(e) => return Frame::Error(format!("ERR {e}")),
                        }
                    }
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
                let cmd = match session.parse_and_check(frame) {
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
                            let response =
                                super::dispatch::process(queued_frame, deps, asking, session).await;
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
                        if let Some(err) = session.check(&cmd) {
                            *error = true;
                            return err;
                        }
                    }
                    // AUTH and QUIT execute immediately, not queued
                    if matches!(cmd, Command::Auth { .. } | Command::Quit) {
                        super::dispatch::process(frame, deps, asking, session).await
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

/// Handles a parsed BLPOP or BRPOP command.
///
/// Blocking list pops break the pipeline model, since the connection may need
/// to wait for data to arrive. Each key's shard gets the same [`PopWaiter`],
/// and the client takes one element in total.
pub(super) async fn handle_blocking_pop_cmd(
    cmd: Command,
    deps: &ConnDeps<'_>,
    asking: &mut bool,
) -> Frame {
    if let Some(err) = validate_command_sizes(
        &cmd,
        deps.ctx.limits.max_key_len,
        deps.ctx.limits.max_value_len,
        deps.ctx.limits.max_command_memory,
    ) {
        return err;
    }

    let was_asking = std::mem::take(asking);
    if let Some(redirect) =
        super::dispatch::cluster_slot_check(deps.ctx, deps.engine, &cmd, was_asking).await
    {
        return redirect;
    }

    let (keys, timeout_secs, side) = match cmd {
        Command::BLPop { keys, timeout_secs } => (keys, timeout_secs, ListSide::Left),
        Command::BRPop { keys, timeout_secs } => (keys, timeout_secs, ListSide::Right),
        _ => return Frame::Error("ERR expected BLPOP or BRPOP".into()),
    };

    let start = super::dispatch::start_timer(deps.ctx, deps.slow_log);

    // every shard gets the same waiter, and the first claim takes it. keys
    // are tried in order and each shard replies before the next is asked,
    // so the first key holding a list with elements, or another type,
    // decides the reply, as in Redis
    let (waiter, mut rx) = PopWaiter::new();
    let mut stop_with = None;
    for key in &keys {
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
        // the shard drops the reply when it registers the waiter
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

    // a timeout of 0 means block indefinitely, capped at 300 seconds
    let timeout_dur = if timeout_secs == 0.0 {
        Duration::from_secs(300)
    } else {
        // the parser only allows finite, non-negative values, but a huge one
        // still overflows Duration, so saturate instead of panicking
        Duration::try_from_secs_f64(timeout_secs).unwrap_or(Duration::MAX)
    };
    let popped = match stop_with {
        Some(_) => None,
        None => tokio::time::timeout(timeout_dur, rx.recv())
            .await
            .ok()
            .flatten(),
    };

    // stopping without an element claims the waiter so no shard pops one
    // later. if a shard claimed it first, its element is already on the way
    let popped = match popped {
        Some(item) => Some(item),
        None if waiter.claim() => None,
        None => rx.recv().await,
    };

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

    response
}

/// Monitor mode: streams every command processed by the server to this
/// connection until the client disconnects or loses MONITOR permission.
pub(super) async fn handle_monitor_mode<S>(
    stream: &mut S,
    buf: &mut BytesMut,
    ctx: &ServerContext,
    session: &mut Session,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut rx = ctx.monitor_tx.subscribe();
    let mut out = BytesMut::with_capacity(4096);

    loop {
        tokio::select! {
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
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        // subscriber fell behind — skip missed events
                        let msg = format!("monitor: skipped {n} events (slow consumer)");
                        Frame::Simple(msg).serialize(&mut out);
                        stream.write_all(&out).await?;
                        out.clear();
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
    ctx: &ServerContext,
    pubsub: &Arc<PubSubManager>,
    session: &mut Session,
    first: Command,
) -> io::Result<SubscriberExit>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // dropping the subscriber releases its subscriptions on every return path
    let mut subs = Subscriber::new(Arc::clone(pubsub));
    handle_sub_command(first, ctx, &mut subs, out);

    loop {
        // the client may have pipelined more commands behind the first one
        session.refresh(ctx);
        let exit = run_buffered_frames(buf, out, ctx, session, &mut subs);
        if !out.is_empty() {
            stream.write_all(out).await?;
            out.clear();
        }
        if let Some(exit) = exit {
            return Ok(exit);
        }

        tokio::select! {
            msg = subs.recv() => {
                // Only recheck subscriptions when the ACL users actually changed.
                if !session.check_subscriptions(ctx, &subs) {
                    return Ok(SubscriberExit::Close);
                }
                serialize_push_message(&msg, out);
            }
            // no idle timeout here: a subscriber may only listen, and
            // Redis doesn't apply `timeout` to pub/sub clients either
            result = stream.read_buf(buf) => {
                match result {
                    Ok(0) => return Ok(SubscriberExit::Close),
                    Ok(_) if buf.len() > ctx.limits.max_buf_size => {
                        return Ok(SubscriberExit::Close);
                    }
                    Ok(_) => {}
                    Err(e) => return Err(e),
                }
            }
        }
    }
}

/// Runs the complete frames in `buf`. Stops once no subscriptions are
/// left, so the frames after the last UNSUBSCRIBE go to normal mode.
/// Returns how subscriber mode should end, or `None` to keep going.
fn run_buffered_frames(
    buf: &mut BytesMut,
    out: &mut BytesMut,
    ctx: &ServerContext,
    session: &Session,
    subs: &mut Subscriber,
) -> Option<SubscriberExit> {
    loop {
        if subs.count() == 0 {
            // no more subscriptions: back to normal mode, as in Redis
            return Some(SubscriberExit::Unsubscribed);
        }
        match parse_request(buf) {
            Ok(Some((frame, consumed))) => {
                let _ = buf.split_to(consumed);
                handle_subscriber_frame(frame, ctx, session, subs, out);
            }
            Ok(None) => return None,
            Err(e) => {
                Frame::Error(format!("ERR protocol error: {e}")).serialize(out);
                return Some(SubscriberExit::Close);
            }
        }
    }
}

/// Runs one command in subscriber mode.
fn handle_subscriber_frame(
    frame: Frame,
    ctx: &ServerContext,
    session: &Session,
    subs: &mut Subscriber,
    out: &mut BytesMut,
) {
    let cmd = match Command::from_frame(frame) {
        Ok(cmd) => cmd,
        Err(e) => return Frame::Error(format!("ERR {e}")).serialize(out),
    };
    match cmd {
        Command::Subscribe { .. }
        | Command::Unsubscribe { .. }
        | Command::PSubscribe { .. }
        | Command::PUnsubscribe { .. } => match session.check(&cmd) {
            Some(err) => err.serialize(out),
            None => handle_sub_command(cmd, ctx, subs, out),
        },
        Command::Ping(msg) => match msg {
            Some(m) => Frame::Bulk(m).serialize(out),
            None => Frame::Simple("PONG".into()).serialize(out),
        },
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
