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
use ember_core::{Engine, ShardRequest, ShardResponse};
use ember_protocol::{parse_request, Command, Frame};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, watch};

use crate::metrics::on_auth_failure;
use crate::monitor::is_monitor_frame;
use crate::pubsub::PubSubManager;
use crate::server::ServerContext;
use crate::session::{
    is_allowed_before_auth, is_auth_frame, is_command_frame, AclAuditContext, PeerAddr, Session,
};
use crate::slowlog::SlowLog;
use crate::validation::validate_command_sizes;
use crate::write_timeout::WriteTimeout;

use handler::TransactionState;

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

/// Per-connection dependencies passed to [`handle`].
pub(crate) struct ConnectionArgs<'a> {
    pub peer_addr: SocketAddr,
    pub engine: &'a Engine,
    pub ctx: &'a ServerContext,
    pub slow_log: &'a SlowLog,
    pub pubsub: &'a Arc<PubSubManager>,
    pub client_id: u64,
    pub kill_rx: watch::Receiver<bool>,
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

    #[inline]
    pub(super) fn audit(&self, context: &'static str) -> AclAuditContext<'a> {
        AclAuditContext {
            ctx: self.ctx,
            context,
            client_id: self.client_id,
            peer_addr: PeerAddr::Str(self.peer_addr),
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
    /// Map `ShardResponse::Len(_)` to `Frame::Simple("OK")` (`HMSET`).
    LenAsOk,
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
    /// Already resolved; no shard send needed.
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
pub(crate) async fn handle<S>(stream: S, args: ConnectionArgs<'_>) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // cache the peer address string once; avoids an allocation per command
    // on the MONITOR hot path where every command needs a string representation.
    let peer_addr_str = args.peer_addr.to_string();
    let deps = ConnDeps {
        engine: args.engine,
        ctx: args.ctx,
        slow_log: args.slow_log,
        pubsub: args.pubsub,
        peer_addr: &peer_addr_str,
        client_id: args.client_id,
    };
    let mut conn = ConnState::new(stream, deps, args.kill_rx);
    conn.run().await
}

/// Per-connection mutable state carried across iterations of the request loop.
struct ConnState<'a, S> {
    stream: WriteTimeout<S>,
    deps: ConnDeps<'a>,
    /// Per-connection auth + ACL state.
    session: Session,
    /// Set when a batch contained QUIT; the connection closes once the
    /// replies for the commands before it are written.
    quit_requested: bool,
    auth_failures: u32,
    /// ASKING flag: set by the ASKING command, consumed by the next command.
    /// Allows the target node to serve importing slots during migration.
    asking: bool,
    /// Per-connection transaction state for MULTI/EXEC/DISCARD.
    tx_state: TransactionState,
    /// Per-connection WATCH state: `(key, version_at_watch_time)`.
    watched_keys: Vec<(String, u64)>,
    buf: BytesMut,
    out: BytesMut,
    frames: Vec<Frame>,
    /// Per-connection reusable reply channel for the P=1 fast path.
    /// Avoids allocating a new `oneshot::channel()` on every single command
    /// when the client isn't pipelining.
    reusable_tx: mpsc::Sender<ShardResponse>,
    reusable_rx: mpsc::Receiver<ShardResponse>,
    shutdown: watch::Receiver<bool>,
    /// Signaled by `CLIENT KILL` to close this connection promptly.
    kill_rx: watch::Receiver<bool>,
    /// Armed while `buf` contains an incomplete frame so trickling 1 byte per
    /// second cannot extend the read timeout indefinitely (Slowloris defense).
    partial_frame_deadline: Option<tokio::time::Instant>,
    /// Set when the buffer already holds work for the next iteration: the
    /// parse loop stopped at the pipeline depth limit, or lookahead grabbed
    /// data after a write. The next iteration then skips the blocking read.
    skip_read: bool,
}

impl<'a, S> ConnState<'a, S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn new(stream: S, deps: ConnDeps<'a>, kill_rx: watch::Receiver<bool>) -> Self {
        // `timeout 0` (`None`) keeps idle clients forever, but a client that stops
        // reading its replies still gets cut off so it cannot hold buffers forever.
        let write_timeout = deps
            .ctx
            .limits
            .idle_timeout
            .unwrap_or(DEFAULT_WRITE_TIMEOUT);
        let buf_cap = deps.ctx.limits.buf_capacity;
        let (reusable_tx, reusable_rx) = mpsc::channel::<ShardResponse>(1);
        Self {
            stream: WriteTimeout::new(stream, write_timeout),
            session: Session::new(deps.ctx),
            quit_requested: false,
            auth_failures: 0,
            asking: false,
            tx_state: TransactionState::None,
            watched_keys: Vec::new(),
            buf: BytesMut::with_capacity(buf_cap),
            out: BytesMut::with_capacity(buf_cap),
            frames: Vec::new(),
            reusable_tx,
            reusable_rx,
            shutdown: deps.ctx.shutdown.clone(),
            kill_rx,
            partial_frame_deadline: None,
            skip_read: false,
            deps,
        }
    }

    #[inline]
    fn max_reply_bytes(&self) -> usize {
        self.deps.ctx.limits.max_command_memory
    }

    #[inline]
    fn partial_frame_timeout(&self) -> Duration {
        self.deps
            .ctx
            .limits
            .idle_timeout
            .unwrap_or(DEFAULT_PARTIAL_FRAME_TIMEOUT)
    }

    async fn run(&mut self) -> io::Result<()> {
        loop {
            // QUIT from the previous batch: every reply before it is written
            if self.quit_requested {
                let _ = self.stream.write_all(b"+OK\r\n").await;
                return Ok(());
            }
            if *self.kill_rx.borrow() || *self.shutdown.borrow() {
                return Ok(());
            }

            maybe_shrink_buf(&mut self.buf, self.deps.ctx.limits.buf_capacity);

            if !self.read_into_buf().await? {
                return Ok(());
            }

            if !self.parse_batch().await? {
                return Ok(());
            }

            // pick up ACL SETUSER/DELUSER changes to this connection's user
            self.session.refresh(self.deps.ctx);

            // handled after the rest of the batch
            let mode_frame = self.frames.pop_if(|f| is_mode_frame(f));

            // before authentication, or when the batch contains AUTH outside an
            // active MULTI transaction, process frames serially so an AUTH takes
            // effect for the frames after it. AUTH on an authenticated connection
            // switches its user and counts toward the failure limit like any other
            // AUTH. Inside MULTI, AUTH is routed through the transaction handler
            // and rejected at queue time instead of mutating session state mid-tx.
            if matches!(self.tx_state, TransactionState::None)
                && (!self.session.is_authenticated() || self.frames.iter().any(is_auth_frame))
                && !self.execute_auth_batch().await?
            {
                return Ok(());
            }

            if !self.frames.is_empty() {
                let needs_serial = !matches!(self.tx_state, TransactionState::None)
                    || self.frames.iter().any(is_transaction_frame);

                if needs_serial {
                    if !self.execute_serial_batch().await? {
                        return Ok(());
                    }
                } else if self.frames.len() == 1 {
                    if let Some(frame) = self.frames.pop() {
                        self.execute_single_command(frame).await;
                    }
                } else {
                    self.execute_pipeline_batch().await?;
                }
            }

            if let Some(frame) = mode_frame {
                if !self.handle_mode_frame(frame).await? {
                    return Ok(());
                }
            }

            if !self.out.is_empty() {
                self.stream.write_all(&self.out).await?;
                if *self.kill_rx.borrow() || (*self.shutdown.borrow() && !self.quit_requested) {
                    return Ok(());
                }
                self.skip_read |= try_nonblocking_read(&mut self.stream, &mut self.buf).await;
            }
        }
    }

    /// Reads more bytes into `self.buf` unless `skip_read` is set, enforcing
    /// idle/partial-frame timeouts, `CLIENT KILL`, and the pre/post-auth buffer size cap.
    ///
    /// Returns `Ok(false)` when the connection should close cleanly.
    async fn read_into_buf(&mut self) -> io::Result<bool> {
        if *self.kill_rx.borrow() || *self.shutdown.borrow() {
            return Ok(false);
        }
        if !self.skip_read {
            // Read some data; returns 0 on clean disconnect, closes immediately
            // if killed via CLIENT KILL or on phase-1 server shutdown, or times
            // out after partial_frame_deadline / idle_timeout.
            let read_result = tokio::select! {
                biased;
                _ = crate::server::wait_killed(&mut self.kill_rx) => return Ok(false),
                _ = crate::server::wait_shutdown(&mut self.shutdown) => return Ok(false),
                res = async {
                    if let Some(deadline) = self.partial_frame_deadline {
                        tokio::time::timeout_at(deadline, self.stream.read_buf(&mut self.buf))
                            .await
                            .ok()
                    } else if let Some(timeout) = self.deps.ctx.limits.idle_timeout {
                        tokio::time::timeout(timeout, self.stream.read_buf(&mut self.buf))
                            .await
                            .ok()
                    } else {
                        Some(self.stream.read_buf(&mut self.buf).await)
                    }
                } => match res {
                    Some(res) => res,
                    None => return Ok(false),
                },
            };
            if read_result? == 0 {
                return Ok(false);
            }
        }

        // checked after the read and before parsing, since one read can
        // bring in a whole oversized frame. before AUTH a client gets a
        // small buffer: it can only send AUTH and a few short commands, and
        // a large buffer would let it hold memory and parse time without a
        // password.
        let buf_limit = if self.session.is_authenticated() {
            self.deps.ctx.limits.max_buf_size
        } else {
            UNAUTHENTICATED_MAX_BUF
        };
        if self.buf.len() > buf_limit {
            let msg = "ERR max buffer size exceeded, closing connection";
            let mut err_buf = BytesMut::new();
            Frame::Error(msg.into()).serialize(&mut err_buf);
            let _ = self.stream.write_all(&err_buf).await;
            return Ok(false);
        }

        Ok(true)
    }

    /// Parses all complete RESP frames currently in `self.buf` up to a mode
    /// transition or the pipeline depth limit, updating `skip_read`,
    /// `partial_frame_deadline`, and `quit_requested`.
    ///
    /// Returns `Ok(false)` on protocol error after sending the error reply.
    async fn parse_batch(&mut self) -> io::Result<bool> {
        // Uses split_to(consumed), which is an O(1) pointer adjustment:
        // unconsumed bytes stay in the buffer without copying.
        self.out.clear();
        self.frames.clear();
        // a buffer that grew for one large request or reply goes back to
        // its normal size instead of keeping its peak for the connection
        maybe_shrink_buf(&mut self.out, self.deps.ctx.limits.buf_capacity);

        let max_pipeline = self.deps.ctx.limits.max_pipeline_depth;
        let mut cut_short = false;
        while !self.buf.is_empty() {
            match parse_request(&self.buf) {
                Ok(Some((frame, consumed))) => {
                    let _ = self.buf.split_to(consumed);
                    // MONITOR, SUBSCRIBE and blocking pops change how the
                    // connection reads, so each one ends the batch. the
                    // frames after it wait in `buf` until it is done.
                    let ends_batch = is_mode_frame(&frame);
                    self.frames.push(frame);
                    if ends_batch || self.frames.len() >= max_pipeline {
                        cut_short = true;
                        break;
                    }
                }
                Ok(None) => break, // need more data
                Err(e) => {
                    let msg = format!("ERR protocol error: {e}");
                    Frame::Error(msg).serialize(&mut self.out);
                    self.stream.write_all(&self.out).await?;
                    return Ok(false);
                }
            }
        }

        // frames after the batch are still in `buf`. the client may be
        // waiting for replies before it sends more, so blocking on a read
        // here would stall the connection.
        self.skip_read = cut_short;
        let partial_timeout = self.partial_frame_timeout();
        if cut_short || self.buf.is_empty() {
            self.partial_frame_deadline = None;
        } else if !self.frames.is_empty() {
            // completed at least one frame; start a fresh deadline for the trailing partial frame
            self.partial_frame_deadline = Some(tokio::time::Instant::now() + partial_timeout);
        } else {
            // Still accumulating the same partial frame: keep existing deadline if already armed.
            self.partial_frame_deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + partial_timeout);
        }

        // commands after a QUIT are never run
        if let Some(quit_at) = self
            .frames
            .iter()
            .position(|f| is_command_frame(f, &[b"QUIT"]))
        {
            self.frames.truncate(quit_at);
            self.quit_requested = true;
        }

        Ok(true)
    }

    /// Executes a single top-level `AUTH` frame (outside `MULTI`) and updates
    /// failure counters. Returns `Ok(false)` if max AUTH failures are exceeded.
    async fn handle_auth_frame(&mut self, frame: Frame) -> io::Result<bool> {
        let ctx = self.deps.ctx;
        let max_reply_bytes = self.max_reply_bytes();
        // AUTH uses up ASKING like any other command
        self.asking = false;
        let (reply, ok) = self
            .session
            .auth_audited(frame, self.deps.audit("toplevel"));
        serialize_reply(&reply, &mut self.out, max_reply_bytes);
        if !ok {
            self.auth_failures = self.auth_failures.saturating_add(1);
            if self.auth_failures >= ctx.limits.max_auth_failures {
                Frame::Error("ERR too many AUTH failures, closing connection".into())
                    .serialize(&mut self.out);
                let _ = self.stream.write_all(&self.out).await;
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Runs `self.frames` serially through auth and transaction handling,
    /// preserving the `self.frames` allocation across batches. Returns
    /// `Ok(false)` if max AUTH failures are exceeded.
    async fn execute_serial_frames(&mut self) -> io::Result<bool> {
        let ctx = self.deps.ctx;
        let max_reply_bytes = self.max_reply_bytes();
        let buf_cap = ctx.limits.buf_capacity;
        let mut frames = std::mem::take(&mut self.frames);
        let mut result = Ok(true);

        for frame in frames.drain(..) {
            self.session.refresh(ctx);
            if is_auth_frame(&frame) && matches!(self.tx_state, TransactionState::None) {
                match self.handle_auth_frame(frame).await {
                    Ok(true) => {}
                    other => {
                        result = other;
                        break;
                    }
                }
            } else if self.session.is_authenticated()
                || !matches!(self.tx_state, TransactionState::None)
                || is_allowed_before_auth(&frame)
            {
                // through the transaction handler, so MULTI, EXEC and
                // WATCH work in a batch with AUTH as they do without
                let response = handler::handle_frame_with_tx(
                    frame,
                    &mut self.tx_state,
                    &mut self.watched_keys,
                    &self.deps,
                    &mut self.asking,
                    &mut self.session,
                )
                .await;
                self.session.refresh(ctx);
                serialize_reply(&response, &mut self.out, max_reply_bytes);
            } else {
                on_auth_failure("noauth");
                Frame::Error("NOAUTH Authentication required.".into()).serialize(&mut self.out);
            }
            if let Err(e) = flush_out_if_large(&mut self.stream, &mut self.out, buf_cap).await {
                result = Err(e);
                break;
            }
        }

        frames.clear();
        self.frames = frames;
        result
    }

    /// Processes a batch serially when unauthenticated or when the batch
    /// contains `AUTH`. Returns `Ok(false)` if max AUTH failures are exceeded.
    async fn execute_auth_batch(&mut self) -> io::Result<bool> {
        self.execute_serial_frames().await
    }

    /// Executes a batch serially while a transaction is active or when the
    /// batch contains transaction commands (`MULTI`, `EXEC`, `DISCARD`, `WATCH`).
    /// Returns `Ok(false)` if a post-transaction `AUTH` in the same batch
    /// exceeds `max_auth_failures`.
    async fn execute_serial_batch(&mut self) -> io::Result<bool> {
        self.execute_serial_frames().await
    }

    /// P=1 fast path: executes a single non-transactional command using the
    /// per-connection reusable mpsc channel instead of allocating a oneshot
    /// per command or setting up pipeline shard buckets.
    async fn execute_single_command(&mut self, frame: Frame) {
        let ctx = self.deps.ctx;
        let slow_log = self.deps.slow_log;
        let pubsub = self.deps.pubsub;
        let max_reply_bytes = self.max_reply_bytes();

        let prepared =
            dispatch::prepare_command(frame, &self.deps, &mut self.asking, &self.session).await;
        let response = match prepared {
            PreparedDispatch::Immediate(pr) => {
                response::resolve_response(pr, ctx, slow_log, pubsub).await
            }
            PreparedDispatch::Execute {
                cmd,
                start,
                cmd_name,
            } => {
                let response = execute::execute_other(
                    cmd,
                    &self.deps.as_exec(&self.session),
                    self.deps.client_id,
                )
                .await;
                dispatch::record_telemetry(ctx, slow_log, cmd_name, start, &response);
                response
            }
            PreparedDispatch::Routed {
                route,
                start,
                cmd_name,
            } => {
                let frame = self
                    .dispatch_reusable(route.shard_idx, route.request, route.tag)
                    .await;
                if let Some(notify) = route.notify {
                    notify.send(&frame, ctx, pubsub);
                }
                dispatch::record_telemetry(ctx, slow_log, cmd_name, start, &frame);
                frame
            }
        };
        ctx.commands_processed.fetch_add(1, Ordering::Relaxed);
        serialize_reply(&response, &mut self.out, max_reply_bytes);
    }

    /// Dispatches a single routed request over the per-connection reusable
    /// channel and awaits its reply, handling shard exit and phase-2 shard
    /// shutdown without TOCTOU races.
    async fn dispatch_reusable(
        &mut self,
        shard_idx: usize,
        request: ShardRequest,
        tag: ResponseTag,
    ) -> Frame {
        match self
            .deps
            .engine
            .dispatch_reusable_to_shard(shard_idx, request, self.reusable_tx.clone())
            .await
        {
            Ok(()) => {
                await_reusable_reply(
                    &mut self.reusable_tx,
                    &mut self.reusable_rx,
                    self.deps.ctx,
                    tag,
                )
                .await
            }
            Err(e) => Frame::Error(format!("ERR {e}")),
        }
    }

    /// Two-phase pipeline batch dispatch to reduce channel contention:
    /// 1. Prepare all commands (parse, validate, determine shard).
    /// 2. Group by shard and send one batch message per shard.
    /// 3. Collect responses in original order, streaming large outputs out.
    async fn execute_pipeline_batch(&mut self) -> io::Result<()> {
        let engine = self.deps.engine;
        let ctx = self.deps.ctx;
        let slow_log = self.deps.slow_log;
        let pubsub = self.deps.pubsub;
        let max_reply_bytes = self.max_reply_bytes();
        let buf_cap = ctx.limits.buf_capacity;

        let frame_count = self.frames.len();
        let shard_count = engine.shard_count();
        let mut result: Vec<PendingResponse> = Vec::with_capacity(frame_count);
        let mut shard_buckets: Vec<Vec<ShardBucketEntry>> =
            (0..shard_count).map(|_| Vec::new()).collect();
        // replies before this index are all resolved
        let mut resolved = 0;

        // phase 1: prepare
        for frame in self.frames.drain(..) {
            let idx = result.len();
            let prepared =
                dispatch::prepare_command(frame, &self.deps, &mut self.asking, &self.session).await;
            match prepared {
                PreparedDispatch::Immediate(pr) => {
                    result.push(pr);
                }
                PreparedDispatch::Routed {
                    route,
                    start,
                    cmd_name,
                } => {
                    // Placeholder replaced in phase 2.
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
                    send_batches(engine, &mut shard_buckets, &mut result).await;
                    resolve_pending_slice(&mut result[resolved..], ctx, slow_log, pubsub).await;
                    let response = execute::execute_other(
                        cmd,
                        &self.deps.as_exec(&self.session),
                        self.deps.client_id,
                    )
                    .await;
                    self.session.refresh(ctx);
                    dispatch::record_telemetry(ctx, slow_log, cmd_name, start, &response);
                    result.push(PendingResponse::Immediate(response));
                    resolved = result.len();
                }
            }
        }

        // Phase 2: batch dispatch (one channel send per shard).
        send_batches(engine, &mut shard_buckets, &mut result).await;

        // phase 3: collect in original order. write replies out as
        // they build up, so a long pipeline of large values does not
        // hold every reply in memory at once
        for p in result {
            let response = response::resolve_response(p, ctx, slow_log, pubsub).await;
            ctx.commands_processed.fetch_add(1, Ordering::Relaxed);
            serialize_reply(&response, &mut self.out, max_reply_bytes);
            flush_out_if_large(&mut self.stream, &mut self.out, buf_cap).await?;
        }
        Ok(())
    }

    /// Handles a mode-transition frame (`MONITOR`, `(P)(UN)SUBSCRIBE`,
    /// `BLPOP`/`BRPOP`) after earlier commands in the batch have run.
    ///
    /// Returns `Ok(false)` when the connection should close cleanly.
    async fn handle_mode_frame(&mut self, frame: Frame) -> io::Result<bool> {
        let ctx = self.deps.ctx;
        let max_reply_bytes = self.max_reply_bytes();

        self.session.refresh(ctx);
        if !self.session.is_authenticated() {
            on_auth_failure("noauth");
            Frame::Error("NOAUTH Authentication required.".into()).serialize(&mut self.out);
            return Ok(true);
        }
        if !matches!(self.tx_state, TransactionState::None) {
            // Inside MULTI, route through the transaction handler: blocking
            // pops queue normally while MONITOR and (P)(UN)SUBSCRIBE are
            // rejected at queue time.
            let resp = handler::handle_frame_with_tx(
                frame,
                &mut self.tx_state,
                &mut self.watched_keys,
                &self.deps,
                &mut self.asking,
                &mut self.session,
            )
            .await;
            serialize_reply(&resp, &mut self.out, max_reply_bytes);
            return Ok(true);
        }

        let cmd = match self
            .session
            .parse_and_check_audited(frame, self.deps.audit("toplevel"))
        {
            Ok(cmd) => cmd,
            Err(err) => {
                serialize_reply(&err, &mut self.out, max_reply_bytes);
                return Ok(true);
            }
        };

        // replies to the earlier frames go out first
        if !self.out.is_empty() {
            self.stream.write_all(&self.out).await?;
            self.out.clear();
            maybe_shrink_buf(&mut self.out, ctx.limits.buf_capacity);
        }

        match cmd {
            Command::Monitor => {
                self.stream.write_all(b"+OK\r\n").await?;
                handler::handle_monitor_mode(
                    &mut self.stream,
                    &mut self.buf,
                    ctx,
                    &mut self.session,
                    &mut self.kill_rx,
                )
                .await?;
                Ok(false)
            }
            Command::Subscribe { .. }
            | Command::Unsubscribe { .. }
            | Command::PSubscribe { .. }
            | Command::PUnsubscribe { .. } => {
                if let Some(err) = validate_command_sizes(&cmd, &ctx.limits) {
                    serialize_reply(&err, &mut self.out, max_reply_bytes);
                    return Ok(true);
                }
                ctx.set_client_pubsub(self.deps.client_id, true);
                let _pubsub_guard = PubSubFlagGuard {
                    ctx,
                    client_id: self.deps.client_id,
                };
                let exit = tokio::select! {
                    biased;
                    _ = crate::server::wait_shutdown(&mut self.shutdown) => {
                        handler::SubscriberExit::Close
                    }
                    res = handler::handle_subscriber_mode(
                        &mut self.stream,
                        &mut self.buf,
                        &mut self.out,
                        &self.deps,
                        &mut self.session,
                        &mut self.kill_rx,
                        cmd,
                    ) => res?,
                };
                drop(_pubsub_guard);
                if let handler::SubscriberExit::Close = exit {
                    return Ok(false);
                }
                // commands sent after the last UNSUBSCRIBE may already be in the buffer
                self.skip_read = !self.buf.is_empty();
                Ok(true)
            }
            cmd => {
                match handler::handle_blocking_pop_cmd(
                    cmd,
                    &self.deps,
                    &mut self.asking,
                    &mut self.session,
                    &mut self.stream,
                    &mut self.buf,
                    &mut self.kill_rx,
                )
                .await
                {
                    handler::BlockingPopExit::Reply(reply) => {
                        serialize_reply(&reply, &mut self.out, max_reply_bytes);
                        self.skip_read |= !self.buf.is_empty();
                        Ok(true)
                    }
                    handler::BlockingPopExit::Disconnected => Ok(false),
                }
            }
        }
    }
}

/// Awaits a reply on the per-connection reusable channel after a request has
/// already been dispatched to a shard.
///
/// Selects on phase-2 shard shutdown (`ctx.wait_shard_shutdown()`) rather than
/// phase-1 connection shutdown so already-dispatched writes receive and return
/// their real shard response instead of a false-negative
/// `ERR server shutting down` while shards are still draining.
async fn await_reusable_reply(
    reusable_tx: &mut mpsc::Sender<ShardResponse>,
    reusable_rx: &mut mpsc::Receiver<ShardResponse>,
    ctx: &ServerContext,
    tag: ResponseTag,
) -> Frame {
    let shard_shutdown = ctx.wait_shard_shutdown();
    tokio::pin!(shard_shutdown);
    loop {
        if let Ok(resp) = reusable_rx.try_recv() {
            return response::resolve_shard_response(resp, tag);
        }
        let shard_exited = ctx.shard_exit.notified();
        tokio::pin!(shard_exited);
        shard_exited.as_mut().enable();
        // Check strong_count only BEFORE try_recv so a shard that sends and
        // immediately drops its tx clone cannot be mistaken for a dropped
        // request.
        if reusable_tx.strong_count() == 1 {
            return match reusable_rx.try_recv() {
                Ok(resp) => response::resolve_shard_response(resp, tag),
                Err(_) => Frame::Error("ERR shard unavailable".into()),
            };
        }
        tokio::select! {
            biased;
            resp = reusable_rx.recv() => {
                return match resp {
                    Some(resp) => response::resolve_shard_response(resp, tag),
                    None => Frame::Error("ERR shard unavailable".into()),
                };
            }
            _ = &mut shard_shutdown => {
                let (new_tx, new_rx) = mpsc::channel::<ShardResponse>(1);
                *reusable_tx = new_tx;
                *reusable_rx = new_rx;
                return Frame::Error("ERR server shutting down".into());
            }
            _ = shard_exited => {}
        }
    }
}

/// Clears a connection's pub/sub mode flag on drop so `CLIENT KILL TYPE pubsub`
/// never observes stale state after early returns or task cancellation.
struct PubSubFlagGuard<'a> {
    ctx: &'a ServerContext,
    client_id: u64,
}

impl Drop for PubSubFlagGuard<'_> {
    fn drop(&mut self) {
        self.ctx.set_client_pubsub(self.client_id, false);
    }
}

/// Flushes `out` to `stream` and shrinks excess capacity once it reaches
/// [`OUTPUT_FLUSH_BYTES`].
#[inline]
async fn flush_out_if_large<S>(
    stream: &mut WriteTimeout<S>,
    out: &mut BytesMut,
    buf_capacity: usize,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if out.len() >= OUTPUT_FLUSH_BYTES {
        stream.write_all(out).await?;
        out.clear();
        maybe_shrink_buf(out, buf_capacity);
    }
    Ok(())
}

/// Resolves every `PendingResponse::Pending` entry in `slice` in place.
async fn resolve_pending_slice(
    slice: &mut [PendingResponse],
    ctx: &ServerContext,
    slow_log: &SlowLog,
    pubsub: &PubSubManager,
) {
    for pending in slice {
        if matches!(pending, PendingResponse::Pending { .. }) {
            let p = std::mem::replace(pending, PendingResponse::Immediate(Frame::Null));
            let frame = response::resolve_response(p, ctx, slow_log, pubsub).await;
            *pending = PendingResponse::Immediate(frame);
        }
    }
}

/// Opportunistic non-blocking read performed right after writing replies.
///
/// At P=1, the client often has the next command queued in the kernel buffer
/// already. Grabbing it here saves a full epoll/kqueue round-trip through the
/// tokio scheduler.
async fn try_nonblocking_read<S>(stream: &mut WriteTimeout<S>, buf: &mut BytesMut) -> bool
where
    S: AsyncRead + Unpin,
{
    buf.reserve(4096);
    std::future::poll_fn(|cx| {
        let n = {
            let dst = buf.chunk_mut();
            // SAFETY: UninitSlice is repr(transparent) over
            // [MaybeUninit<u8>]. this is the same cast tokio uses
            // internally in its read_buf implementation.
            let dst = unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>]) };
            let mut rb = tokio::io::ReadBuf::uninit(dst);
            match std::pin::Pin::new(&mut *stream).poll_read(cx, &mut rb) {
                std::task::Poll::Ready(Ok(())) => rb.filled().len(),
                std::task::Poll::Pending => 0,
                std::task::Poll::Ready(Err(_)) => {
                    // Leave I/O errors for the next blocking read, which will
                    // surface them properly and tear down the connection.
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
    .await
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
    peek_command_name(frame).is_some()
}

/// Checks if a raw frame is a blocking pop command (`BLPOP`, `BRPOP`, `BZPOPMIN`, `BZPOPMAX`).
pub(super) fn is_blocking_pop_frame(frame: &Frame) -> bool {
    is_command_frame(frame, &[b"BLPOP", b"BRPOP", b"BZPOPMIN", b"BZPOPMAX"])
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

    #[tokio::test]
    async fn await_reusable_reply_survives_phase1_shutdown_and_unblocks_on_phase2() {
        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx = ServerContext::test_with_shutdown(acl, shutdown_rx, shard_shutdown_rx);

        // Fire phase-1 shutdown first (simulating SIGTERM arriving after a write
        // was already dispatched to a shard).
        shutdown_tx.send(true).unwrap();

        let (mut tx, mut rx) = mpsc::channel::<ShardResponse>(1);
        let shard_tx = tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let _ = shard_tx.send(ShardResponse::Ok).await;
        });

        let frame = tokio::time::timeout(
            Duration::from_secs(1),
            await_reusable_reply(&mut tx, &mut rx, &ctx, ResponseTag::Default),
        )
        .await
        .expect("await_reusable_reply timed out after phase-1 shutdown");
        assert_eq!(frame, Frame::Simple("OK".into()));

        // Once phase-2 shard shutdown fires with a shard still holding a tx
        // clone and no reply, await_reusable_reply unblocks and rotates the
        // channel so any late response cannot leak into a later command.
        let (mut tx2, mut rx2) = mpsc::channel::<ShardResponse>(1);
        let _held_shard_tx = tx2.clone();
        shard_shutdown_tx.send(true).unwrap();
        let err = tokio::time::timeout(
            Duration::from_secs(1),
            await_reusable_reply(&mut tx2, &mut rx2, &ctx, ResponseTag::Default),
        )
        .await
        .expect("phase-2 shutdown did not unblock await_reusable_reply");
        assert_eq!(err, Frame::Error("ERR server shutting down".into()));
        assert_eq!(tx2.strong_count(), 1);
    }

    #[tokio::test]
    async fn idle_and_subscriber_connections_exit_promptly_on_phase1_shutdown() {
        use crate::slowlog::SlowLogConfig;

        let engine = Engine::new(1);
        let slow_log = SlowLog::new(SlowLogConfig::default());
        let pubsub = Arc::new(PubSubManager::new());
        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));

        // 1. Idle connection waiting in read_into_buf closes immediately on phase-1 shutdown.
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx =
            ServerContext::test_with_shutdown(Arc::clone(&acl), shutdown_rx, shard_shutdown_rx);
        let (server_stream, _client_stream) = tokio::io::duplex(256);
        let (_kill_tx, kill_rx) = watch::channel(false);
        let args = ConnectionArgs {
            peer_addr: "127.0.0.1:40001".parse().unwrap(),
            engine: &engine,
            ctx: &ctx,
            slow_log: &slow_log,
            pubsub: &pubsub,
            client_id: 1,
            kill_rx,
        };
        let shutdown_trigger = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let _ = shutdown_tx.send(true);
        });
        tokio::time::timeout(Duration::from_secs(1), handle(server_stream, args))
            .await
            .expect("idle connection stalled past phase-1 shutdown")
            .unwrap();
        shutdown_trigger.await.unwrap();

        // 2. Active SUBSCRIBE connection exits promptly on phase-1 shutdown.
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx = ServerContext::test_with_shutdown(acl, shutdown_rx, shard_shutdown_rx);
        let (server_stream, mut client_stream) = tokio::io::duplex(1024);
        let (_kill_tx, kill_rx) = watch::channel(false);
        let args = ConnectionArgs {
            peer_addr: "127.0.0.1:40002".parse().unwrap(),
            engine: &engine,
            ctx: &ctx,
            slow_log: &slow_log,
            pubsub: &pubsub,
            client_id: 2,
            kill_rx,
        };
        let client_task = tokio::spawn(async move {
            client_stream
                .write_all(b"*2\r\n$9\r\nSUBSCRIBE\r\n$4\r\nnews\r\n")
                .await
                .unwrap();
            let mut reply = [0u8; 128];
            let n = client_stream.read(&mut reply).await.unwrap();
            assert!(n > 0);
            let _ = shutdown_tx.send(true);
            client_stream
        });
        tokio::time::timeout(Duration::from_secs(1), handle(server_stream, args))
            .await
            .expect("subscriber connection stalled past phase-1 shutdown")
            .unwrap();
        let _client = client_task.await.unwrap();
        assert!(!pubsub.has_subscribers());
    }
}
