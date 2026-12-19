//! Per-connection handler for sharded engine mode.
//!
//! Reads RESP3 frames from a TCP/TLS stream, routes them through the
//! sharded engine, and writes responses back. Supports pipelining
//! via a two-phase dispatch-collect pattern: all commands in a batch
//! are dispatched to shards without waiting, then responses are
//! collected in order.

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{BufMut, BytesMut};
use ember_core::{Engine, ShardResponse};
use ember_protocol::{parse_request, Command, Frame};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

use crate::connection_common::{
    is_allowed_before_auth, is_auth_frame, is_command_frame, is_monitor_frame,
    validate_command_sizes, Session, TransactionState,
};
use crate::metrics::on_auth_failure;
use crate::pubsub::PubSubManager;
use crate::server::ServerContext;
use crate::slowlog::SlowLog;
use crate::write_timeout::WriteTimeout;

pub(crate) mod dispatch;
pub(crate) mod exec;
mod execute;
mod handler;
mod response;
mod route;

/// Read buffer limit for a connection that has not authenticated yet. Big
/// enough for AUTH with a long password.
const UNAUTHENTICATED_MAX_BUF: usize = 64 * 1024;

/// Pipelined replies are written out once this many bytes build up.
const OUTPUT_FLUSH_BYTES: usize = 1024 * 1024;

/// Largest capacity an idle connection buffer keeps.
const RETAINED_BUFFER_MAX: usize = 1024 * 1024;

/// Default write timeout when idle timeout is disabled (`None`).
const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(300);

/// Maximum time allowed to complete a partial RESP frame once its first byte
/// arrives when `idle_timeout` is disabled (`None`).
pub(super) const DEFAULT_PARTIAL_FRAME_TIMEOUT: Duration = Duration::from_secs(60);

/// Serializes `frame` into `out`, capping its encoded wire size to
/// `max_reply_bytes` via [`Frame::serialize_bounded`]. If the reply exceeds
/// the cap, writes a protocol error frame instead.
pub(super) fn serialize_reply(frame: &Frame, out: &mut BytesMut, max_reply_bytes: usize) {
    if frame.serialize_bounded(out, max_reply_bytes).is_err() {
        Frame::Error("ERR reply exceeds maximum allowed size".into()).serialize(out);
    }
}

/// Reclaims excess capacity from a connection buffer that grew for a large
/// request or reply, preserving any buffered live bytes.
pub(super) fn maybe_shrink_buf(buf: &mut BytesMut, min_cap: usize) {
    if buf.capacity() > RETAINED_BUFFER_MAX && buf.len() <= RETAINED_BUFFER_MAX / 4 {
        let mut fresh = BytesMut::with_capacity(min_cap.max(buf.len()));
        fresh.extend_from_slice(buf);
        *buf = fresh;
    }
}

/// Shared per-connection dependencies bundled to avoid long parameter lists.
#[derive(Clone, Copy)]
pub(super) struct ConnDeps<'a> {
    pub engine: &'a Engine,
    pub ctx: &'a ServerContext,
    pub slow_log: &'a SlowLog,
    pub pubsub: &'a Arc<PubSubManager>,
    pub peer_addr: &'a str,
    pub client_id: u64,
}

impl<'a> ConnDeps<'a> {
    #[inline]
    pub(super) fn as_exec<'b>(&'b self, session: &'b Session) -> exec::ExecCtx<'b> {
        exec::ExecCtx {
            engine: self.engine,
            ctx: self.ctx,
            pubsub: self.pubsub,
            slow_log: self.slow_log,
            session,
        }
    }
}

/// A command that has been dispatched to a shard but not yet resolved.
///
/// Single-key commands are dispatched non-blocking: the request is sent
/// to the shard's mpsc channel and we hold the oneshot receiver. Complex
/// commands (broadcast, multi-key, cluster) are executed immediately.
pub(super) enum PendingResponse {
    /// Response is already available (non-shard commands, errors, or
    /// commands that needed special handling like broadcast/multi-key).
    Immediate(Frame),
    /// Waiting on a shard's oneshot reply. The `ResponseTag` tells the
    /// collect phase how to convert ShardResponse → Frame.
    Pending {
        rx: oneshot::Receiver<ShardResponse>,
        tag: ResponseTag,
        /// When the command was dispatched, for latency tracking.
        start: Option<Instant>,
        /// Command name for metrics/slowlog.
        cmd_name: &'static str,
        /// Keyspace event to publish if the command succeeds.
        notify: Option<route::Notify>,
    },
}

/// Lightweight tag for the few commands whose RESP3 formatting differs from
/// the 1:1 default mapping in [`response::resolve_shard_response`].
#[derive(Debug, Clone, Copy)]
pub(super) enum ResponseTag {
    /// Standard 1:1 `ShardResponse` → `Frame` conversion.
    Default,
    /// Omit scores/distances when `WITHSCORES` was not requested (`ZRANGE*`, `VSIM`).
    StripScores,
    /// Return only the first element or `Null` when `COUNT` was omitted (`LPOS`, `HRANDFIELD`, `ZRANDMEMBER`).
    FirstOrNull,
    /// Map `ShardResponse::Ok` to `Frame::Integer(1)` (`PROTO.DELFIELD`).
    #[cfg(feature = "protobuf")]
    OkAsOne,
}

/// Result of preparing a pipelined command before the batch dispatch phase.
///
/// `Immediate` commands (errors, fixed replies) are resolved during
/// preparation. `Routed` commands carry the shard index and request so the
/// caller can group them by shard for batch dispatch. `Execute` commands
/// (multi-key, broadcast, server) run through `execute::execute_other`.
pub(super) enum PreparedDispatch {
    /// Already resolved — no shard send needed.
    Immediate(PendingResponse),
    /// Needs to be dispatched to the route's shard.
    Routed {
        route: route::Route,
        start: Option<Instant>,
        cmd_name: &'static str,
    },
    /// Runs through `execute::execute_other`, after every command before it has finished.
    Execute {
        cmd: Command,
        start: Option<Instant>,
        cmd_name: &'static str,
    },
}

/// A command routed to a shard during the batch-dispatch prepare phase.
///
/// Bundles the output index (position in the result vec), the route, and
/// timing metadata.
pub(super) type ShardBucketEntry = (usize, route::Route, Option<Instant>, &'static str);

/// Drives a single client connection to completion.
///
/// Reads data into a buffer, parses complete frames, dispatches commands
/// through the engine, and writes serialized responses back. The loop
/// exits when the client disconnects or a protocol error occurs.
///
/// Generic over the stream type to support both plain TCP and TLS connections.
/// Callers should set TCP_NODELAY on the underlying socket before calling.
pub async fn handle<S>(
    stream: S,
    peer_addr: SocketAddr,
    engine: Engine,
    ctx: &ServerContext,
    slow_log: &SlowLog,
    pubsub: &Arc<PubSubManager>,
    client_id: u64,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // `timeout 0` (`None`) keeps idle clients forever, but a client that stops
    // reading its replies still gets cut off so it cannot hold buffers forever.
    let write_timeout = ctx.limits.idle_timeout.unwrap_or(DEFAULT_WRITE_TIMEOUT);
    let mut stream = WriteTimeout::new(stream, write_timeout);
    // per-connection auth + ACL state.
    let mut session = Session::new(ctx);
    // set when a batch contained QUIT; the connection closes once the
    // replies for the commands before it are written
    let mut quit_requested = false;
    let mut auth_failures: u32 = 0;
    // ASKING flag: set by the ASKING command, consumed by the next command.
    // allows the target node to serve importing slots during migration.
    let mut asking = false;
    // per-connection transaction state for MULTI/EXEC/DISCARD
    let mut tx_state = TransactionState::None;
    // per-connection WATCH state: (key, version_at_watch_time)
    let mut watched_keys: Vec<(String, u64)> = Vec::new();

    // cache the peer address string once; avoids an allocation per command
    // on the MONITOR hot path where every command needs a string representation.
    let peer_addr_str = peer_addr.to_string();
    let deps = ConnDeps {
        engine: &engine,
        ctx,
        slow_log,
        pubsub,
        peer_addr: &peer_addr_str,
        client_id,
    };

    let mut buf = BytesMut::with_capacity(ctx.limits.buf_capacity);
    let mut out = BytesMut::with_capacity(ctx.limits.buf_capacity);
    let mut frames = Vec::new();

    // per-connection reusable reply channel for the P=1 fast path.
    // avoids allocating a new oneshot::channel() on every single command
    // when the client isn't pipelining.
    let (mut reusable_tx, mut reusable_rx) = mpsc::channel::<ShardResponse>(1);
    let mut shutdown = ctx.shutdown.clone();
    let max_reply_bytes = ctx.limits.max_command_memory;
    let partial_frame_timeout = ctx
        .limits
        .idle_timeout
        .unwrap_or(DEFAULT_PARTIAL_FRAME_TIMEOUT);
    // Armed while `buf` contains an incomplete frame so trickling 1 byte per
    // second cannot extend the read timeout indefinitely (Slowloris defense).
    let mut partial_frame_deadline: Option<tokio::time::Instant> = None;

    // set when the buffer already holds work for the next iteration: the
    // parse loop stopped at the pipeline depth limit, or try_read grabbed
    // data after a write. the next iteration then skips the blocking read.
    let mut skip_read = false;

    loop {
        // QUIT from the previous batch: every reply before it is written
        if quit_requested {
            let _ = stream.write_all(b"+OK\r\n").await;
            return Ok(());
        }

        maybe_shrink_buf(&mut buf, ctx.limits.buf_capacity);

        if !skip_read {
            // read some data — returns 0 on clean disconnect, times out
            // after partial_frame_deadline (when a partial frame is in progress)
            // or idle_timeout (when idle between commands)
            let read_result = if let Some(deadline) = partial_frame_deadline {
                match tokio::time::timeout_at(deadline, stream.read_buf(&mut buf)).await {
                    Ok(res) => res,
                    Err(_) => return Ok(()), // slow partial frame — close silently
                }
            } else {
                match ctx.limits.idle_timeout {
                    Some(timeout) => {
                        match tokio::time::timeout(timeout, stream.read_buf(&mut buf)).await {
                            Ok(res) => res,
                            Err(_) => return Ok(()), // idle timeout — close silently
                        }
                    }
                    None => stream.read_buf(&mut buf).await,
                }
            };
            if read_result? == 0 {
                return Ok(());
            }
        }

        // checked after the read and before parsing, since one read can
        // bring in a whole oversized frame. before AUTH a client gets a
        // small buffer: it can only send AUTH and a few short commands, and
        // a large buffer would let it hold memory and parse time without a
        // password.
        let buf_limit = if session.is_authenticated() {
            ctx.limits.max_buf_size
        } else {
            UNAUTHENTICATED_MAX_BUF
        };
        if buf.len() > buf_limit {
            let msg = "ERR max buffer size exceeded, closing connection";
            let mut err_buf = BytesMut::new();
            Frame::Error(msg.into()).serialize(&mut err_buf);
            let _ = stream.write_all(&err_buf).await;
            return Ok(());
        }

        // parse all complete frames from the buffer first, then dispatch
        // them concurrently to shards. this allows pipelined commands to
        // be processed in parallel rather than serially.
        //
        // uses split_to(consumed) which is O(1) pointer adjustment —
        // unconsumed bytes stay in the buffer without copying.
        out.clear();
        frames.clear();
        // a buffer that grew for one large request or reply goes back to
        // its normal size instead of keeping its peak for the connection
        maybe_shrink_buf(&mut out, ctx.limits.buf_capacity);
        // set when the parse loop stops before the end of `buf`
        let mut cut_short = false;
        loop {
            if buf.is_empty() {
                break;
            }
            match parse_request(&buf) {
                Ok(Some((frame, consumed))) => {
                    let _ = buf.split_to(consumed);
                    // MONITOR, SUBSCRIBE and blocking pops change how the
                    // connection reads, so each one ends the batch. the
                    // frames after it wait in `buf` until it is done.
                    let ends_batch = is_mode_frame(&frame);
                    frames.push(frame);
                    if ends_batch || frames.len() >= ctx.limits.max_pipeline_depth {
                        cut_short = true;
                        break;
                    }
                }
                Ok(None) => break, // need more data
                Err(e) => {
                    let msg = format!("ERR protocol error: {e}");
                    Frame::Error(msg).serialize(&mut out);
                    stream.write_all(&out).await?;
                    return Ok(());
                }
            }
        }
        // frames after the batch are still in `buf`. the client may be
        // waiting for replies before it sends more, so blocking on a read
        // here would stall the connection.
        skip_read = cut_short;
        if cut_short || buf.is_empty() {
            partial_frame_deadline = None;
        } else if !frames.is_empty() {
            // completed at least one frame; start a fresh deadline for the trailing partial frame
            partial_frame_deadline = Some(tokio::time::Instant::now() + partial_frame_timeout);
        } else {
            // still accumulating the same partial frame — keep existing deadline if already armed
            partial_frame_deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + partial_frame_timeout);
        }

        // commands after a QUIT are never run
        if let Some(quit_at) = frames.iter().position(|f| is_command_frame(f, &[b"QUIT"])) {
            frames.truncate(quit_at);
            quit_requested = true;
        }

        // pick up ACL SETUSER/DELUSER changes to this connection's user
        session.refresh(ctx);

        // handled after the rest of the batch, see below
        let mode_frame = frames.pop_if(|f| is_mode_frame(f));

        // before authentication, or when the batch contains AUTH, process
        // frames serially so an AUTH takes effect for the frames after it.
        // AUTH on an authenticated connection switches its user and counts
        // toward the failure limit like any other AUTH.
        if !session.is_authenticated() || frames.iter().any(is_auth_frame) {
            for frame in frames.drain(..) {
                if is_auth_frame(&frame) {
                    // AUTH uses up ASKING like any other command
                    asking = false;
                    let (reply, ok) = session.auth(frame, ctx);
                    serialize_reply(&reply, &mut out, max_reply_bytes);
                    if !ok {
                        auth_failures = auth_failures.saturating_add(1);
                        if auth_failures >= ctx.limits.max_auth_failures {
                            Frame::Error("ERR too many AUTH failures, closing connection".into())
                                .serialize(&mut out);
                            let _ = stream.write_all(&out).await;
                            return Ok(());
                        }
                    }
                } else if session.is_authenticated() || is_allowed_before_auth(&frame) {
                    // through the transaction handler, so MULTI, EXEC and
                    // WATCH work in a batch with AUTH as they do without
                    let response = handler::handle_frame_with_tx(
                        frame,
                        &mut tx_state,
                        &mut watched_keys,
                        &deps,
                        &mut asking,
                        &mut session,
                    )
                    .await;
                    session.refresh(ctx);
                    serialize_reply(&response, &mut out, max_reply_bytes);
                } else {
                    on_auth_failure("noauth");
                    Frame::Error("NOAUTH Authentication required.".into()).serialize(&mut out);
                }
                if out.len() >= OUTPUT_FLUSH_BYTES {
                    stream.write_all(&out).await?;
                    out.clear();
                    maybe_shrink_buf(&mut out, ctx.limits.buf_capacity);
                }
            }
        }

        // two-phase pipeline: dispatch all commands to shards first,
        // then collect responses in order. this avoids creating N large
        // async state machines (one per pipelined command) and lets
        // shards process in parallel while we wait.
        //
        // when a transaction is active (or a batch contains MULTI/EXEC),
        // fall back to serial execution to preserve ordering guarantees.
        if !frames.is_empty() {
            let needs_serial = !matches!(tx_state, TransactionState::None)
                || frames.iter().any(is_transaction_frame);

            if needs_serial {
                // serial path: required during transactions
                for frame in frames.drain(..) {
                    session.refresh(ctx);
                    let response = handler::handle_frame_with_tx(
                        frame,
                        &mut tx_state,
                        &mut watched_keys,
                        &deps,
                        &mut asking,
                        &mut session,
                    )
                    .await;
                    serialize_reply(&response, &mut out, max_reply_bytes);
                    if out.len() >= OUTPUT_FLUSH_BYTES {
                        stream.write_all(&out).await?;
                        out.clear();
                        maybe_shrink_buf(&mut out, ctx.limits.buf_capacity);
                    }
                }
            } else if frames.len() == 1 {
                // P=1 fast path: single non-transactional command. uses the
                // per-connection reusable mpsc channel instead of allocating
                // a oneshot per command, and avoids the pipeline machinery
                // (shard buckets, batch dispatch, pending result vec).
                let Some(frame) = frames.pop() else {
                    continue;
                };
                let prepared = dispatch::prepare_command(frame, &deps, &mut asking, &session).await;
                match prepared {
                    PreparedDispatch::Immediate(pr) => {
                        let response = response::resolve_response(pr, ctx, slow_log, pubsub).await;
                        ctx.commands_processed.fetch_add(1, Ordering::Relaxed);
                        serialize_reply(&response, &mut out, max_reply_bytes);
                    }
                    PreparedDispatch::Execute {
                        cmd,
                        start,
                        cmd_name,
                    } => {
                        let response =
                            execute::execute_other(cmd, &deps.as_exec(&session), client_id).await;
                        dispatch::record_telemetry(ctx, slow_log, cmd_name, start, &response);
                        ctx.commands_processed.fetch_add(1, Ordering::Relaxed);
                        serialize_reply(&response, &mut out, max_reply_bytes);
                    }
                    PreparedDispatch::Routed {
                        route,
                        start,
                        cmd_name,
                    } => {
                        let frame = match engine
                            .dispatch_reusable_to_shard(
                                route.shard_idx,
                                route.request,
                                reusable_tx.clone(),
                            )
                            .await
                        {
                            Ok(()) => loop {
                                if let Ok(resp) = reusable_rx.try_recv() {
                                    break response::resolve_shard_response(resp, route.tag);
                                }
                                let shard_exited = ctx.shard_exit.notified();
                                tokio::pin!(shard_exited);
                                shard_exited.as_mut().enable();
                                // Check strong_count only BEFORE try_recv so a shard that
                                // sends and immediately drops its tx clone cannot be
                                // mistaken for a dropped request.
                                if reusable_tx.strong_count() == 1 {
                                    break match reusable_rx.try_recv() {
                                        Ok(resp) => {
                                            response::resolve_shard_response(resp, route.tag)
                                        }
                                        Err(_) => Frame::Error("ERR shard unavailable".into()),
                                    };
                                }
                                tokio::select! {
                                    biased;
                                    resp = reusable_rx.recv() => {
                                        break match resp {
                                            Some(resp) => response::resolve_shard_response(resp, route.tag),
                                            None => Frame::Error("ERR shard unavailable".into()),
                                        };
                                    }
                                    _ = crate::server::wait_shutdown(&mut shutdown) => {
                                        let (new_tx, new_rx) = mpsc::channel::<ShardResponse>(1);
                                        reusable_tx = new_tx;
                                        reusable_rx = new_rx;
                                        break Frame::Error("ERR server shutting down".into());
                                    }
                                    _ = shard_exited => {}
                                }
                            },
                            Err(e) => Frame::Error(format!("ERR {e}")),
                        };
                        if let Some(notify) = route.notify {
                            notify.send(&frame, ctx, pubsub);
                        }
                        dispatch::record_telemetry(ctx, slow_log, cmd_name, start, &frame);
                        ctx.commands_processed.fetch_add(1, Ordering::Relaxed);
                        serialize_reply(&frame, &mut out, max_reply_bytes);
                    }
                }
            } else {
                // pipeline path: batch dispatch to reduce channel contention.
                //
                // phase 1: prepare all commands (parse, validate, determine shard)
                // phase 2: group by shard and send one batch message per shard
                // phase 3: collect responses in original order
                let frame_count = frames.len();
                let shard_count = engine.shard_count();
                let mut result: Vec<PendingResponse> = Vec::with_capacity(frame_count);

                // per-shard buckets for grouping commands by target shard
                let mut shard_buckets: Vec<Vec<ShardBucketEntry>> =
                    (0..shard_count).map(|_| Vec::new()).collect();

                // replies before this index are all resolved
                let mut resolved = 0;

                // phase 1: prepare
                for frame in frames.drain(..) {
                    let idx = result.len();
                    let prepared =
                        dispatch::prepare_command(frame, &deps, &mut asking, &session).await;
                    match prepared {
                        PreparedDispatch::Immediate(pr) => {
                            result.push(pr);
                        }
                        PreparedDispatch::Routed {
                            route,
                            start,
                            cmd_name,
                        } => {
                            // placeholder — will be replaced in phase 2
                            result.push(PendingResponse::Immediate(Frame::Null));
                            shard_buckets[route.shard_idx].push((idx, route, start, cmd_name));
                        }
                        PreparedDispatch::Execute {
                            cmd,
                            start,
                            cmd_name,
                        } => {
                            // this command doesn't go through the batches, so
                            // the ones before it must finish first, or it
                            // would run before their writes
                            send_batches(&engine, &mut shard_buckets, &mut result).await;
                            for pending in &mut result[resolved..] {
                                if matches!(pending, PendingResponse::Pending { .. }) {
                                    let p = std::mem::replace(
                                        pending,
                                        PendingResponse::Immediate(Frame::Null),
                                    );
                                    let frame =
                                        response::resolve_response(p, ctx, slow_log, pubsub).await;
                                    *pending = PendingResponse::Immediate(frame);
                                }
                            }
                            let response =
                                execute::execute_other(cmd, &deps.as_exec(&session), client_id)
                                    .await;
                            session.refresh(ctx);
                            dispatch::record_telemetry(ctx, slow_log, cmd_name, start, &response);
                            result.push(PendingResponse::Immediate(response));
                            resolved = result.len();
                        }
                    }
                }

                // phase 2: batch dispatch — one channel send per shard
                send_batches(&engine, &mut shard_buckets, &mut result).await;

                // phase 3: collect in original order. write replies out as
                // they build up, so a long pipeline of large values does not
                // hold every reply in memory at once
                for p in result {
                    let response = response::resolve_response(p, ctx, slow_log, pubsub).await;
                    ctx.commands_processed.fetch_add(1, Ordering::Relaxed);
                    serialize_reply(&response, &mut out, max_reply_bytes);
                    if out.len() >= OUTPUT_FLUSH_BYTES {
                        stream.write_all(&out).await?;
                        out.clear();
                        maybe_shrink_buf(&mut out, ctx.limits.buf_capacity);
                    }
                }
            }
        }

        // MONITOR, SUBSCRIBE and blocking pops run after the frames before
        // them, and enter their own loops instead of normal dispatch
        if let Some(frame) = mode_frame {
            session.refresh(ctx);
            if !session.is_authenticated() {
                on_auth_failure("noauth");
                Frame::Error("NOAUTH Authentication required.".into()).serialize(&mut out);
            } else if !matches!(tx_state, TransactionState::None) {
                // inside MULTI they are queued like any other command
                let resp = handler::handle_frame_with_tx(
                    frame,
                    &mut tx_state,
                    &mut watched_keys,
                    &deps,
                    &mut asking,
                    &mut session,
                )
                .await;
                serialize_reply(&resp, &mut out, max_reply_bytes);
            } else {
                match session.parse_and_check(frame) {
                    Err(err) => serialize_reply(&err, &mut out, max_reply_bytes),
                    Ok(cmd) => {
                        // replies to the earlier frames go out first
                        if !out.is_empty() {
                            stream.write_all(&out).await?;
                            out.clear();
                            maybe_shrink_buf(&mut out, ctx.limits.buf_capacity);
                        }
                        match cmd {
                            Command::Monitor => {
                                stream.write_all(b"+OK\r\n").await?;
                                handler::handle_monitor_mode(
                                    &mut stream,
                                    &mut buf,
                                    ctx,
                                    &mut session,
                                )
                                .await?;
                                return Ok(());
                            }
                            Command::Subscribe { .. }
                            | Command::Unsubscribe { .. }
                            | Command::PSubscribe { .. }
                            | Command::PUnsubscribe { .. } => {
                                if let Some(err) = validate_command_sizes(&cmd, &ctx.limits) {
                                    serialize_reply(&err, &mut out, max_reply_bytes);
                                } else {
                                    let exit = handler::handle_subscriber_mode(
                                        &mut stream,
                                        &mut buf,
                                        &mut out,
                                        ctx,
                                        pubsub,
                                        &mut session,
                                        cmd,
                                    )
                                    .await?;
                                    if let handler::SubscriberExit::Close = exit {
                                        return Ok(());
                                    }
                                    // commands sent after the last UNSUBSCRIBE may
                                    // already be in the buffer
                                    skip_read = !buf.is_empty();
                                }
                            }
                            cmd => {
                                match handler::handle_blocking_pop_cmd(
                                    cmd,
                                    &deps,
                                    &mut asking,
                                    &mut session,
                                    &mut stream,
                                    &mut buf,
                                )
                                .await
                                {
                                    handler::BlockingPopExit::Reply(reply) => {
                                        serialize_reply(&reply, &mut out, max_reply_bytes);
                                        skip_read |= !buf.is_empty();
                                    }
                                    handler::BlockingPopExit::Disconnected => {
                                        return Ok(());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        if !out.is_empty() {
            stream.write_all(&out).await?;

            // try a non-blocking read before re-entering the event loop.
            // at P=1, the client often has the next command queued in the
            // kernel buffer already. grabbing it here saves a full
            // epoll/kqueue round-trip through the tokio scheduler.
            buf.reserve(4096);
            skip_read |= std::future::poll_fn(|cx| {
                let n = {
                    let dst = buf.chunk_mut();
                    // SAFETY: UninitSlice is repr(transparent) over
                    // [MaybeUninit<u8>]. this is the same cast tokio uses
                    // internally in its read_buf implementation.
                    let dst = unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>]) };
                    let mut rb = tokio::io::ReadBuf::uninit(dst);
                    match std::pin::Pin::new(&mut stream).poll_read(cx, &mut rb) {
                        std::task::Poll::Ready(Ok(())) => rb.filled().len(),
                        std::task::Poll::Pending => 0,
                        std::task::Poll::Ready(Err(_)) => {
                            // I/O error — the next blocking read will surface
                            // it properly and tear down the connection.
                            0
                        }
                    }
                };
                if n > 0 {
                    // SAFETY: poll_read filled exactly n bytes into the
                    // buffer's uninitialized tail. advance_mut marks them
                    // as initialized.
                    unsafe {
                        buf.advance_mut(n);
                    }
                    std::task::Poll::Ready(true)
                } else {
                    std::task::Poll::Ready(false)
                }
            })
            .await;
        }
    }
}

/// Sends each shard its bucket of pipelined requests as one batch and
/// stores the reply receivers at each request's index in `result`. Leaves
/// the buckets empty.
async fn send_batches(
    engine: &Engine,
    shard_buckets: &mut [Vec<ShardBucketEntry>],
    result: &mut [PendingResponse],
) {
    for (shard_idx, bucket) in shard_buckets.iter_mut().enumerate() {
        if bucket.is_empty() {
            continue;
        }
        let bucket = std::mem::take(bucket);
        let mut indices = Vec::with_capacity(bucket.len());
        let mut requests = Vec::with_capacity(bucket.len());
        let mut meta = Vec::with_capacity(bucket.len());
        for (i, route, start, cmd_name) in bucket {
            indices.push(i);
            requests.push(route.request);
            meta.push((route.tag, route.notify, start, cmd_name));
        }
        match engine.dispatch_batch_to_shard(shard_idx, requests).await {
            Ok(receivers) => {
                for ((rx, (tag, notify, start, cmd_name)), i) in
                    receivers.into_iter().zip(meta).zip(indices)
                {
                    result[i] = PendingResponse::Pending {
                        rx,
                        tag,
                        start,
                        cmd_name,
                        notify,
                    };
                }
            }
            Err(e) => {
                let err_msg = format!("ERR {e}");
                for i in indices {
                    result[i] = PendingResponse::Immediate(Frame::Error(err_msg.clone()));
                }
            }
        }
    }
}

/// Peeks at the command name from a raw frame without consuming it.
///
/// Returns a `&'static str` for known transaction commands, avoiding
/// heap allocations.
pub(super) fn peek_command_name(frame: &Frame) -> Option<&'static str> {
    if let Frame::Array(parts) = frame {
        if let Some(Frame::Bulk(name)) = parts.first() {
            if name.eq_ignore_ascii_case(b"MULTI") {
                return Some("MULTI");
            }
            if name.eq_ignore_ascii_case(b"EXEC") {
                return Some("EXEC");
            }
            if name.eq_ignore_ascii_case(b"DISCARD") {
                return Some("DISCARD");
            }
            if name.eq_ignore_ascii_case(b"WATCH") {
                return Some("WATCH");
            }
            if name.eq_ignore_ascii_case(b"UNWATCH") {
                return Some("UNWATCH");
            }
        }
    }
    None
}

/// Checks if a raw frame is a transaction-related command that requires
/// serial execution (MULTI, EXEC, DISCARD, WATCH, UNWATCH).
pub(super) fn is_transaction_frame(frame: &Frame) -> bool {
    is_command_frame(
        frame,
        &[b"MULTI", b"EXEC", b"DISCARD", b"WATCH", b"UNWATCH"],
    )
}

/// Checks if a raw frame is a BLPOP or BRPOP command.
pub(super) fn is_blocking_pop_frame(frame: &Frame) -> bool {
    is_command_frame(frame, &[b"BLPOP", b"BRPOP"])
}

/// Checks if a raw frame is MONITOR, a (P)(UN)SUBSCRIBE or a blocking pop:
/// the commands that leave the normal request-reply loop.
fn is_mode_frame(frame: &Frame) -> bool {
    is_monitor_frame(frame) || is_subscribe_frame(frame) || is_blocking_pop_frame(frame)
}

/// Checks if a raw frame is a SUBSCRIBE/PSUBSCRIBE/UNSUBSCRIBE/PUNSUBSCRIBE command.
pub(super) fn is_subscribe_frame(frame: &Frame) -> bool {
    is_command_frame(
        frame,
        &[b"SUBSCRIBE", b"PSUBSCRIBE", b"UNSUBSCRIBE", b"PUNSUBSCRIBE"],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn serialize_reply_replaces_oversized_frame_with_error() {
        let small = Frame::Simple("OK".into());
        let mut out = BytesMut::new();
        serialize_reply(&small, &mut out, 64);
        assert_eq!(&out[..], b"+OK\r\n");

        let huge = Frame::Bulk(Bytes::from(vec![b'x'; 128]));
        out.clear();
        serialize_reply(&huge, &mut out, 64);
        assert_eq!(&out[..], b"-ERR reply exceeds maximum allowed size\r\n");
    }

    #[test]
    fn maybe_shrink_buf_reclaims_oversized_capacity_and_preserves_live_bytes() {
        let mut buf = BytesMut::with_capacity(RETAINED_BUFFER_MAX * 2);
        buf.extend_from_slice(b"partial");
        assert!(buf.capacity() > RETAINED_BUFFER_MAX);

        maybe_shrink_buf(&mut buf, 4096);
        assert_eq!(&buf[..], b"partial");
        assert!(buf.capacity() <= RETAINED_BUFFER_MAX);

        // When live data exceeds RETAINED_BUFFER_MAX / 4, do not churn capacity.
        let mut busy = BytesMut::with_capacity(RETAINED_BUFFER_MAX * 2);
        busy.resize(RETAINED_BUFFER_MAX / 2, b'x');
        let cap_before = busy.capacity();
        maybe_shrink_buf(&mut busy, 4096);
        assert_eq!(busy.capacity(), cap_before);
    }
}
