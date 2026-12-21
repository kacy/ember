//! Command preparation, telemetry, and dispatch for serial and pipelined execution.

use std::sync::atomic::Ordering;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ember_core::{Engine, ShardRequest, ShardResponse};
use ember_protocol::{Command, Frame};

use crate::cluster::SlotCheck;
use crate::monitor::{frame_to_monitor_args, MonitorEvent};
use crate::server::ServerContext;
use crate::session::{AclAuditContext, Session};
use crate::slowlog::SlowLog;
use crate::validation::validate_command_sizes;

use super::exec::ExecCtx;
use super::route::Routing;
use super::{ConnDeps, PendingResponse, PreparedDispatch};

/// Starts a latency timer when either metrics or the slowlog is active.
#[inline]
pub(super) fn start_timer(ctx: &ServerContext, slow_log: &SlowLog) -> Option<Instant> {
    (ctx.metrics_enabled || slow_log.is_enabled()).then(Instant::now)
}

/// Records slowlog and Prometheus metrics for a completed command.
#[inline]
pub(super) fn record_telemetry(
    ctx: &ServerContext,
    slow_log: &SlowLog,
    cmd_name: &'static str,
    start: Option<Instant>,
    frame: &Frame,
) {
    if let Some(start) = start {
        let elapsed = start.elapsed();
        slow_log.maybe_record(elapsed, cmd_name);
        if ctx.metrics_enabled {
            crate::metrics::record_command(cmd_name, elapsed, matches!(frame, Frame::Error(_)));
        }
    }
}

/// Broadcasts a command frame to any connected MONITOR clients.
///
/// Single atomic load when no MONITOR subscribers are active.
#[inline]
fn broadcast_monitor(frame: &Frame, ctx: &ServerContext, peer_addr: &str) {
    if ctx.monitor_tx.receiver_count() > 0 {
        let args = frame_to_monitor_args(frame);
        if !args.is_empty() {
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs_f64();
            let _ = ctx.monitor_tx.send(MonitorEvent {
                timestamp,
                client_addr: peer_addr.to_owned(),
                args,
            });
        }
    }
}

enum PreCheck {
    Ready(Command),
    Reply(Frame),
}

/// Validates command sizes, checks ACL permissions, and handles
/// connection-scoped `ACL WHOAMI` / `ASKING`.
fn pre_check(
    cmd: Command,
    ctx: &ServerContext,
    asking: &mut bool,
    session: &Session,
    audit: AclAuditContext<'_>,
) -> PreCheck {
    if let Some(err) = validate_command_sizes(&cmd, &ctx.limits) {
        return PreCheck::Reply(err);
    }

    // permission check — fast path skips when unrestricted; must run BEFORE
    // connection-scoped commands like ACL WHOAMI so unauthorized or revoked
    // sessions cannot bypass ACLs.
    if let Some(err) = session.check_audited(&cmd, audit) {
        return PreCheck::Reply(err);
    }

    // ACL WHOAMI needs per-connection state
    if matches!(cmd, Command::AclWhoAmI) {
        return PreCheck::Reply(Frame::Bulk(Bytes::from(session.username().to_owned())));
    }

    // handle ASKING: set the flag and return OK immediately
    if matches!(cmd, Command::Asking) {
        *asking = true;
        return PreCheck::Reply(Frame::Simple("OK".into()));
    }

    PreCheck::Ready(cmd)
}

/// Converts a raw frame into a command and executes it serially.
pub(super) async fn process(
    frame: Frame,
    deps: &ConnDeps<'_>,
    asking: &mut bool,
    session: &Session,
    context: &'static str,
) -> Frame {
    broadcast_monitor(&frame, deps.ctx, deps.peer_addr);

    match Command::from_frame(frame) {
        Ok(cmd) => {
            run_command(
                cmd,
                &deps.as_exec(session),
                asking,
                deps.client_id,
                session,
                deps.audit(context),
            )
            .await
        }
        Err(e) => {
            // ASKING covers only the next command, even one that fails
            *asking = false;
            Frame::Error(format!("ERR {e}"))
        }
    }
}

/// Runs one parsed command for `session`: size limits, ACL WHOAMI, the
/// permission check and ASKING, then `execute` with timing for metrics and
/// the slowlog. RESP connections reach it through [`process`]; gRPC calls
/// it directly.
pub(crate) async fn run_command(
    cmd: Command,
    cx: &ExecCtx<'_>,
    asking: &mut bool,
    client_id: u64,
    session: &Session,
    audit: AclAuditContext<'_>,
) -> Frame {
    // ASKING covers only the next command, as in Redis, even one refused below
    let was_asking = std::mem::take(asking);

    let cmd = match pre_check(cmd, cx.ctx, asking, session, audit) {
        PreCheck::Ready(cmd) => cmd,
        PreCheck::Reply(frame) => return frame,
    };

    let cmd_name = cmd.command_name();
    let start = start_timer(cx.ctx, cx.slow_log);

    let response = super::execute::execute(cmd, cx, was_asking, client_id).await;
    cx.ctx.commands_processed.fetch_add(1, Ordering::Relaxed);
    record_telemetry(cx.ctx, cx.slow_log, cmd_name, start, &response);

    response
}

/// Prepares a single frame for batch dispatch without sending to a shard.
///
/// Runs parsing, size checks, ACL, cluster slot validation, and MONITOR
/// broadcast, then asks [`route`](super::route::route) for the command's
/// shard request. Errors and fixed replies come back as `Immediate`. Single-key
/// shard commands come back as `Routed`, and everything else comes back as
/// `Execute` (to be run via `execute::execute_other` once earlier shard batches
/// finish).
pub(super) async fn prepare_command(
    frame: Frame,
    deps: &ConnDeps<'_>,
    asking: &mut bool,
    session: &Session,
) -> PreparedDispatch {
    broadcast_monitor(&frame, deps.ctx, deps.peer_addr);

    // ASKING covers only the next command, as in Redis, even one that
    // fails to parse or is refused below
    let was_asking = std::mem::take(asking);

    let cmd = match Command::from_frame(frame) {
        Ok(cmd) => cmd,
        Err(e) => {
            return PreparedDispatch::Immediate(PendingResponse::Immediate(Frame::Error(format!(
                "ERR {e}"
            ))));
        }
    };

    let cmd = match pre_check(cmd, deps.ctx, asking, session, deps.audit("toplevel")) {
        PreCheck::Ready(cmd) => cmd,
        PreCheck::Reply(frame) => {
            return PreparedDispatch::Immediate(PendingResponse::Immediate(frame));
        }
    };

    let cmd_name = cmd.command_name();
    let start = start_timer(deps.ctx, deps.slow_log);

    // cluster slot validation (migration-aware when cluster is enabled)
    if let Some(redirect) = cluster_slot_check(deps.ctx, deps.engine, &cmd, was_asking).await {
        return PreparedDispatch::Immediate(PendingResponse::Immediate(redirect));
    }

    let notify = deps.ctx.keyspace_event_flags.load(Ordering::Relaxed) != 0;
    match super::route::route(cmd, deps.engine, notify) {
        Routing::Shard(route) => PreparedDispatch::Routed {
            route,
            start,
            cmd_name,
        },
        Routing::Reply(frame) => PreparedDispatch::Immediate(PendingResponse::Immediate(frame)),
        Routing::Other(cmd) => PreparedDispatch::Execute {
            cmd,
            start,
            cmd_name,
        },
    }
}

/// Checks whether this cluster node may run the command, using
/// [`check_command`](crate::cluster::ClusterCoordinator::check_command).
///
/// Returns `None` if the command should proceed, or the error to send.
/// While the slot migrates out, it looks up the keys here: it replies ASK
/// when none of them are still here, and TRYAGAIN when only some are, as in
/// Redis Cluster.
pub(super) async fn cluster_slot_check(
    ctx: &ServerContext,
    engine: &Engine,
    cmd: &Command,
    asking: bool,
) -> Option<Frame> {
    let cluster = ctx.cluster.as_ref()?;
    match cluster.check_command(cmd, asking) {
        SlotCheck::Local => None,
        SlotCheck::Reply(frame) => Some(frame),
        SlotCheck::AskIfMissing { slot, addr } => {
            let keys = cmd.keys();
            let mut here = 0;
            let mut total = 0;
            for key in keys.iter() {
                total += 1;
                let exists = ShardRequest::Exists {
                    key: key.to_owned(),
                };
                let idx = engine.shard_for_key(key);
                if let Ok(ShardResponse::Bool(true)) = engine.send_to_shard(idx, exists).await {
                    here += 1;
                }
            }
            if here == total {
                None
            } else if here == 0 {
                Some(Frame::Error(format!("ASK {slot} {addr}")))
            } else {
                Some(Frame::Error(
                    "TRYAGAIN Multiple keys request during rehashing of slot".into(),
                ))
            }
        }
    }
}
