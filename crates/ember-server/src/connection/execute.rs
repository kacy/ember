//! Command execution — routes parsed commands to engine shards.

use std::sync::atomic::Ordering;

use bytes::Bytes;
use ember_protocol::{Command, Frame};

use crate::server::format_client_list;

use super::exec::{self, ExecCtx, SetOp};
use super::route::Routing;

/// Executes a parsed command on the serial path (transactions, AUTH batches, gRPC).
///
/// Runs cluster slot checks and single-key routing first, then delegates any
/// remaining command to [`execute_other`].
pub(super) async fn execute(cmd: Command, cx: &ExecCtx<'_>, asking: bool, client_id: u64) -> Frame {
    if let Some(redirect) =
        super::dispatch::cluster_slot_check(cx.ctx, cx.engine, &cmd, asking).await
    {
        return redirect;
    }

    let notify = cx.ctx.keyspace_event_flags.load(Ordering::Relaxed) != 0;
    let cmd = match super::route::route(cmd, cx.engine, notify) {
        Routing::Shard(route) => {
            let frame = match cx
                .engine
                .send_to_shard(route.shard_idx, route.request)
                .await
            {
                Ok(resp) => super::response::resolve_shard_response(resp, route.tag),
                Err(e) => Frame::Error(format!("ERR {e}")),
            };
            if let Some(notify) = route.notify {
                notify.send(&frame, cx.ctx, cx.pubsub);
            }
            return frame;
        }
        Routing::Reply(frame) => return frame,
        Routing::Other(cmd) => cmd,
    };

    execute_other(cmd, cx, client_id).await
}

/// Executes commands that do not map to a single shard request (multi-key,
/// broadcast, server/admin, cluster, pub/sub, ACL, protobuf registry).
///
/// Callers must have already run `cluster_slot_check` and `route::route`.
pub(super) async fn execute_other(cmd: Command, cx: &ExecCtx<'_>, client_id: u64) -> Frame {
    match cmd {
        // -- no shard needed --
        Command::Ping(None) => Frame::Simple("PONG".into()),
        Command::Ping(Some(msg)) => Frame::Bulk(msg),
        Command::Echo(msg) => Frame::Bulk(msg),
        Command::Command { subcommand, args } => {
            ember_protocol::command::table::handle_command_cmd(subcommand.as_deref(), &args)
        }

        // -- client commands (connection-scoped) --
        Command::ClientId => Frame::Integer(client_id as i64),
        Command::ClientGetName => {
            let name = cx
                .ctx
                .clients
                .lock()
                .ok()
                .and_then(|map| map.get(&client_id).and_then(|c| c.name.clone()));
            match name {
                Some(n) => Frame::Bulk(Bytes::from(n)),
                None => Frame::Null,
            }
        }
        Command::ClientSetName { name } => {
            if let Ok(mut map) = cx.ctx.clients.lock() {
                if let Some(info) = map.get_mut(&client_id) {
                    info.name = if name.is_empty() { None } else { Some(name) };
                }
            }
            Frame::Simple("OK".into())
        }
        Command::ClientList => Frame::Bulk(Bytes::from(format_client_list(cx.ctx))),
        Command::ClientKill { target } => exec::server::client_kill(target, cx, client_id),

        // -- multi-key string & bitmap commands --
        Command::BitOp { op, dest, keys } => exec::strings::bitop(op, dest, keys, cx).await,
        Command::MGet { keys } => exec::strings::mget(keys, cx).await,
        Command::MSet { pairs } => exec::strings::mset(pairs, cx).await,
        Command::MSetNx { pairs } => exec::strings::msetnx(pairs, cx).await,

        // -- multi-key & broadcast keyspace commands --
        Command::Del { keys } => exec::keyspace::del(keys, cx).await,
        Command::Unlink { keys } => exec::keyspace::unlink(keys, cx).await,
        Command::Exists { keys } => exec::keyspace::exists(keys, cx).await,
        Command::Touch { keys } => exec::keyspace::touch(keys, cx).await,
        Command::Keys { pattern } => exec::keyspace::keys(pattern, cx).await,
        Command::Scan {
            cursor,
            pattern,
            count,
        } => exec::keyspace::scan(cursor, pattern, count, cx).await,
        Command::RandomKey => exec::keyspace::randomkey(cx).await,
        Command::Sort {
            key,
            desc,
            alpha,
            limit,
            store: Some(dest),
        } => exec::keyspace::sort_store(key, desc, alpha, limit, dest, cx).await,

        // -- server commands --
        Command::DbSize => exec::server::dbsize(cx).await,
        Command::Info { section } => exec::server::info(cx, section.as_deref()).await,
        Command::ConfigGet { pattern } => exec::server::config_get(pattern, cx),
        Command::ConfigSet { param, value } => exec::server::config_set(&param, &value, cx).await,
        Command::ConfigRewrite => exec::server::config_rewrite(cx).await,
        Command::BgSave => exec::server::bgsave(cx).await,
        Command::BgRewriteAof => exec::server::bgrewriteaof(cx).await,
        Command::Time => exec::server::time(),
        Command::LastSave => exec::server::lastsave(cx),
        Command::Role => exec::server::role(cx),
        Command::Wait {
            numreplicas,
            timeout_ms,
        } => exec::server::handle_wait(cx.ctx, cx.engine, numreplicas, timeout_ms).await,
        Command::FlushDb { async_mode } => exec::server::flushdb(async_mode, cx).await,
        Command::FlushAll { async_mode } => exec::server::flushall(async_mode, cx).await,
        Command::SlowLogGet { count } => exec::server::slowlog_get(count, cx),
        Command::SlowLogLen => exec::server::slowlog_len(cx),
        Command::SlowLogReset => exec::server::slowlog_reset(cx),

        // -- multi-key list commands --
        Command::LMove {
            source,
            destination,
            src_left,
            dst_left,
        } => exec::lists::lmove(source, destination, src_left, dst_left, cx).await,
        Command::Lmpop { keys, left, count } => exec::lists::lmpop(keys, left, count, cx).await,
        Command::BLPop { .. }
        | Command::BRPop { .. }
        | Command::BZPopMin { .. }
        | Command::BZPopMax { .. } => exec::lists::blocking_in_tx(),

        // -- multi-key sorted set commands --
        Command::Zmpop { keys, min, count } => exec::sorted_sets::zmpop(keys, min, count, cx).await,
        Command::ZDiff { keys, with_scores } => {
            exec::sorted_sets::zset_op(SetOp::Diff, keys, with_scores, cx).await
        }
        Command::ZInter { keys, with_scores } => {
            exec::sorted_sets::zset_op(SetOp::Inter, keys, with_scores, cx).await
        }
        Command::ZUnion { keys, with_scores } => {
            exec::sorted_sets::zset_op(SetOp::Union, keys, with_scores, cx).await
        }
        Command::ZDiffStore { dest, keys } => {
            exec::sorted_sets::zset_op_store(SetOp::Diff, dest, keys, cx).await
        }
        Command::ZInterStore { dest, keys } => {
            exec::sorted_sets::zset_op_store(SetOp::Inter, dest, keys, cx).await
        }
        Command::ZUnionStore { dest, keys } => {
            exec::sorted_sets::zset_op_store(SetOp::Union, dest, keys, cx).await
        }

        // -- multi-key set commands --
        Command::SMove {
            source,
            destination,
            member,
        } => exec::sets::smove(source, destination, member, cx).await,
        Command::SInterCard { keys, limit } => exec::sets::sintercard(keys, limit, cx).await,
        Command::SUnion { keys } => exec::sets::set_op(SetOp::Union, keys, cx).await,
        Command::SInter { keys } => exec::sets::set_op(SetOp::Inter, keys, cx).await,
        Command::SDiff { keys } => exec::sets::set_op(SetOp::Diff, keys, cx).await,
        Command::SUnionStore { dest, keys } => {
            exec::sets::set_op_store(SetOp::Union, dest, keys, cx).await
        }
        Command::SInterStore { dest, keys } => {
            exec::sets::set_op_store(SetOp::Inter, dest, keys, cx).await
        }
        Command::SDiffStore { dest, keys } => {
            exec::sets::set_op_store(SetOp::Diff, dest, keys, cx).await
        }

        // -- multi-key hyperloglog commands --
        Command::PfCount { keys } => exec::hyperloglog::pfcount(keys, cx).await,
        Command::PfMerge { dest, sources } => exec::hyperloglog::pfmerge(dest, sources, cx).await,

        // -- cluster commands --
        Command::ClusterKeySlot { key } => exec::cluster::cluster_keyslot(key),
        Command::ClusterInfo => exec::cluster::cluster_info(cx),
        Command::ClusterNodes => exec::cluster::cluster_nodes(cx),
        Command::ClusterSlots => exec::cluster::cluster_slots(cx),
        Command::ClusterMyId => exec::cluster::cluster_myid(cx),
        Command::ClusterMeet { ip, port } => exec::cluster::cluster_meet(ip, port, cx).await,
        Command::ClusterAddSlots { slots } => exec::cluster::cluster_addslots(slots, cx).await,
        Command::ClusterAddSlotsRange { ranges } => {
            exec::cluster::cluster_addslots_range(ranges, cx).await
        }
        Command::ClusterDelSlots { slots } => exec::cluster::cluster_delslots(slots, cx).await,
        Command::ClusterForget { node_id } => exec::cluster::cluster_forget(node_id, cx).await,
        Command::ClusterSetSlotImporting { slot, node_id } => {
            exec::cluster::cluster_setslot_importing(slot, node_id, cx)
        }
        Command::ClusterSetSlotMigrating { slot, node_id } => {
            exec::cluster::cluster_setslot_migrating(slot, node_id, cx)
        }
        Command::ClusterSetSlotNode { slot, node_id } => {
            exec::cluster::cluster_setslot_node(slot, node_id, cx).await
        }
        Command::ClusterSetSlotStable { slot } => exec::cluster::cluster_setslot_stable(slot, cx),
        Command::ClusterCountKeysInSlot { slot } => {
            exec::cluster::cluster_count_keys_in_slot(slot, cx).await
        }
        Command::ClusterGetKeysInSlot { slot, count } => {
            exec::cluster::cluster_get_keys_in_slot(slot, count, cx).await
        }
        Command::ClusterReplicate { node_id } => {
            exec::cluster::cluster_replicate(node_id, cx).await
        }
        Command::ClusterReplicas { node_id } => exec::cluster::cluster_replicas(node_id, cx),
        Command::ClusterFailover { force, takeover } => {
            exec::cluster::cluster_failover(force, takeover, cx).await
        }
        Command::Migrate {
            host,
            port,
            key,
            timeout_ms,
            copy,
            replace,
            auth,
            db: _,
        } => {
            let req = exec::cluster::MigrateRequest {
                host,
                port,
                key,
                timeout_ms,
                copy,
                replace,
                auth,
            };
            exec::cluster::migrate(req, cx).await
        }

        // -- pub/sub commands --
        Command::Publish { channel, message } => {
            Frame::Integer(cx.pubsub.publish(&channel, message) as i64)
        }
        Command::PubSubChannels { pattern } => Frame::Array(
            cx.pubsub
                .channel_names(pattern.as_deref())
                .into_iter()
                .map(|n| Frame::Bulk(n.into()))
                .collect(),
        ),
        Command::PubSubNumSub { channels } => {
            let pairs = cx.pubsub.numsub(&channels);
            let mut frames = Vec::with_capacity(pairs.len() * 2);
            for (ch, count) in pairs {
                frames.push(Frame::Bulk(ch.into()));
                frames.push(Frame::Integer(count as i64));
            }
            Frame::Array(frames)
        }
        Command::PubSubNumPat => Frame::Integer(cx.pubsub.active_patterns() as i64),
        Command::Subscribe { .. }
        | Command::Unsubscribe { .. }
        | Command::PSubscribe { .. }
        | Command::PUnsubscribe { .. } => {
            Frame::Error("ERR subscribe commands should not reach execute".into())
        }

        // -- ACL / AUTH commands --
        Command::Auth { username, password } => {
            let username = username.unwrap_or_else(|| "default".into());
            match crate::acl::authenticate(&cx.ctx.acl, &username, &password) {
                Ok(_) => Frame::Simple("OK".into()),
                Err(msg) => {
                    if msg.starts_with("WRONGPASS") {
                        crate::metrics::on_auth_failure("wrongpass");
                        let client_info = cx.ctx.format_client_info(client_id, "", &username);
                        cx.ctx.acl.record_log(
                            crate::acl::AclDenialReason::Auth,
                            "multi",
                            "AUTH".into(),
                            username,
                            client_info,
                        );
                    }
                    Frame::Error(msg)
                }
            }
        }
        Command::AclWhoAmI => Frame::Bulk(Bytes::from_static(b"default")),
        cmd @ (Command::AclList
        | Command::AclUsers
        | Command::AclGetUser { .. }
        | Command::AclDelUser { .. }
        | Command::AclSetUser { .. }
        | Command::AclCat { .. }
        | Command::AclLog { .. }) => crate::acl::run_admin_command(&cx.ctx.acl, cmd),
        Command::AclSave => exec::server::acl_save(cx).await,
        Command::AclLoad => exec::server::acl_load(cx).await,

        // -- vector commands when compiled without feature --
        #[cfg(not(feature = "vector"))]
        Command::VAdd { .. }
        | Command::VAddBatch { .. }
        | Command::VCard { .. }
        | Command::VDim { .. }
        | Command::VGet { .. }
        | Command::VInfo { .. }
        | Command::VRem { .. }
        | Command::VSim { .. } => {
            Frame::Error("ERR unknown command (vector support not compiled)".into())
        }

        // -- protobuf commands --
        #[cfg(feature = "protobuf")]
        Command::ProtoRegister { name, descriptor } => {
            exec::protobuf::proto_register(name, descriptor, cx).await
        }
        #[cfg(feature = "protobuf")]
        Command::ProtoSchemas => exec::protobuf::proto_schemas(cx),
        #[cfg(feature = "protobuf")]
        Command::ProtoDescribe { name } => exec::protobuf::proto_describe(name, cx),
        #[cfg(feature = "protobuf")]
        Command::ProtoGetField { key, field_path } => {
            exec::protobuf::proto_get_field(key, field_path, cx).await
        }
        #[cfg(feature = "protobuf")]
        Command::ProtoScan {
            cursor,
            pattern,
            count,
            type_name,
        } => exec::protobuf::proto_scan(cursor, pattern, count, type_name, cx).await,
        #[cfg(feature = "protobuf")]
        Command::ProtoFind {
            cursor,
            field_path,
            field_value,
            pattern,
            type_name,
            count,
        } => {
            exec::protobuf::proto_find(
                cursor,
                field_path,
                field_value,
                pattern,
                type_name,
                count,
                cx,
            )
            .await
        }
        #[cfg(not(feature = "protobuf"))]
        Command::ProtoRegister { .. }
        | Command::ProtoSet { .. }
        | Command::ProtoGet { .. }
        | Command::ProtoType { .. }
        | Command::ProtoSchemas
        | Command::ProtoDescribe { .. }
        | Command::ProtoGetField { .. }
        | Command::ProtoSetField { .. }
        | Command::ProtoDelField { .. }
        | Command::ProtoScan { .. }
        | Command::ProtoFind { .. } => {
            Frame::Error("ERR unknown command (protobuf support not compiled)".into())
        }

        // -- connection / transaction control --
        Command::Quit
        | Command::Asking
        | Command::Monitor
        | Command::Watch { .. }
        | Command::Unwatch => Frame::Simple("OK".into()),
        Command::Multi => Frame::Error("ERR MULTI calls can not be nested".into()),
        Command::Exec => Frame::Error("ERR EXEC without MULTI".into()),
        Command::Discard => Frame::Error("ERR DISCARD without MULTI".into()),
        Command::Unknown(name) => Frame::Error(format!("ERR unknown command '{name}'")),

        // All remaining variants are single-key commands handled by `route::route`.
        _ => {
            debug_assert!(false, "single-key command reached execute_other");
            Frame::Error("ERR internal error: command was not routed to a shard".into())
        }
    }
}
