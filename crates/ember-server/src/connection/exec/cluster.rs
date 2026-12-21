//! Cluster command handlers.

use std::future::Future;
use std::io;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use ember_core::{ShardRequest, ShardResponse};
use ember_protocol::{parse_frame, Frame, MigrateAuth};

use crate::cluster::{ClusterCoordinator, FailoverMode};

use super::ExecCtx;

const SLOT_COUNT: usize = ember_cluster::SLOT_COUNT as usize;

fn cluster_disabled() -> Frame {
    Frame::Error("ERR This instance has cluster support disabled".into())
}

fn with_cluster(cx: &ExecCtx<'_>, f: impl FnOnce(&ClusterCoordinator) -> Frame) -> Frame {
    match &cx.ctx.cluster {
        Some(c) => f(c),
        None => cluster_disabled(),
    }
}

async fn with_cluster_async<'a, F, Fut>(cx: &'a ExecCtx<'_>, f: F) -> Frame
where
    F: FnOnce(&'a ClusterCoordinator) -> Fut,
    Fut: Future<Output = Frame>,
{
    match &cx.ctx.cluster {
        Some(c) => f(c).await,
        None => cluster_disabled(),
    }
}

pub(in crate::connection) fn cluster_keyslot(key: String) -> Frame {
    Frame::Integer(ember_cluster::key_slot(key.as_bytes()) as i64)
}

pub(in crate::connection) fn cluster_info(cx: &ExecCtx<'_>) -> Frame {
    match &cx.ctx.cluster {
        Some(c) => c.cluster_info(),
        None => Frame::Bulk(Bytes::from_static(b"cluster_enabled:0\r\n")),
    }
}

pub(in crate::connection) fn cluster_nodes(cx: &ExecCtx<'_>) -> Frame {
    match &cx.ctx.cluster {
        Some(c) => c.cluster_nodes(),
        None => Frame::Bulk(Bytes::new()),
    }
}

pub(in crate::connection) fn cluster_slots(cx: &ExecCtx<'_>) -> Frame {
    match &cx.ctx.cluster {
        Some(c) => c.cluster_slots(),
        None => Frame::Array(vec![]),
    }
}

pub(in crate::connection) fn cluster_myid(cx: &ExecCtx<'_>) -> Frame {
    with_cluster(cx, ClusterCoordinator::cluster_myid)
}

pub(in crate::connection) async fn cluster_meet(ip: String, port: u16, cx: &ExecCtx<'_>) -> Frame {
    with_cluster_async(cx, |c| async move { c.cluster_meet(&ip, port).await }).await
}

pub(in crate::connection) async fn cluster_addslots(slots: Vec<u16>, cx: &ExecCtx<'_>) -> Frame {
    with_cluster_async(cx, |c| async move { c.cluster_addslots(&slots).await }).await
}

pub(in crate::connection) async fn cluster_addslots_range(
    ranges: Vec<(u16, u16)>,
    cx: &ExecCtx<'_>,
) -> Frame {
    with_cluster_async(cx, |c| async move {
        // Deduplicate and bound expansion to at most SLOT_COUNT (16,384) slots.
        let mut seen = [false; SLOT_COUNT];
        for &(start, end) in &ranges {
            if start > end || usize::from(end) >= SLOT_COUNT {
                return Frame::Error(format!("ERR invalid slot range {start}..={end}"));
            }
            for slot in start..=end {
                seen[usize::from(slot)] = true;
            }
        }
        let slots: Vec<u16> = seen
            .iter()
            .enumerate()
            .filter_map(|(i, &present)| present.then_some(i as u16))
            .collect();
        c.cluster_addslots(&slots).await
    })
    .await
}

pub(in crate::connection) async fn cluster_delslots(slots: Vec<u16>, cx: &ExecCtx<'_>) -> Frame {
    with_cluster_async(cx, |c| async move { c.cluster_delslots(&slots).await }).await
}

pub(in crate::connection) async fn cluster_forget(node_id: String, cx: &ExecCtx<'_>) -> Frame {
    with_cluster_async(cx, |c| async move { c.cluster_forget(&node_id).await }).await
}

pub(in crate::connection) fn cluster_setslot_importing(
    slot: u16,
    node_id: String,
    cx: &ExecCtx<'_>,
) -> Frame {
    with_cluster(cx, |c| c.cluster_setslot_importing(slot, &node_id))
}

pub(in crate::connection) fn cluster_setslot_migrating(
    slot: u16,
    node_id: String,
    cx: &ExecCtx<'_>,
) -> Frame {
    with_cluster(cx, |c| c.cluster_setslot_migrating(slot, &node_id))
}

pub(in crate::connection) async fn cluster_setslot_node(
    slot: u16,
    node_id: String,
    cx: &ExecCtx<'_>,
) -> Frame {
    with_cluster_async(cx, |c| async move {
        c.cluster_setslot_node(slot, &node_id).await
    })
    .await
}

pub(in crate::connection) fn cluster_setslot_stable(slot: u16, cx: &ExecCtx<'_>) -> Frame {
    with_cluster(cx, |c| c.cluster_setslot_stable(slot))
}

pub(in crate::connection) async fn cluster_count_keys_in_slot(
    slot: u16,
    cx: &ExecCtx<'_>,
) -> Frame {
    match cx
        .engine
        .broadcast(|| ShardRequest::CountKeysInSlot { slot })
        .await
    {
        Ok(responses) => {
            let total: usize = responses
                .iter()
                .map(|r| match r {
                    ShardResponse::Len(n) => *n,
                    _ => 0,
                })
                .sum();
            Frame::Integer(total as i64)
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

pub(in crate::connection) async fn cluster_get_keys_in_slot(
    slot: u16,
    count: u32,
    cx: &ExecCtx<'_>,
) -> Frame {
    let count = count as usize;
    match cx
        .engine
        .broadcast(|| ShardRequest::GetKeysInSlot { slot, count })
        .await
    {
        Ok(responses) => {
            let mut all_keys = Vec::new();
            for r in responses {
                if let ShardResponse::StringArray(keys) = r {
                    all_keys.extend(keys);
                }
            }
            all_keys.truncate(count);
            Frame::Array(
                all_keys
                    .into_iter()
                    .map(|k| Frame::Bulk(Bytes::from(k)))
                    .collect(),
            )
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

pub(in crate::connection) async fn cluster_replicate(node_id: String, cx: &ExecCtx<'_>) -> Frame {
    with_cluster_async(cx, |c| async move { c.cluster_replicate(&node_id).await }).await
}

pub(in crate::connection) fn cluster_replicas(node_id: String, cx: &ExecCtx<'_>) -> Frame {
    with_cluster(cx, |c| c.cluster_replicas(&node_id))
}

pub(in crate::connection) async fn cluster_failover(
    force: bool,
    takeover: bool,
    cx: &ExecCtx<'_>,
) -> Frame {
    let mode = if takeover {
        FailoverMode::Takeover
    } else if force {
        FailoverMode::Force
    } else {
        FailoverMode::Default
    };
    with_cluster_async(cx, |c| async move { c.cluster_failover(mode).await }).await
}

/// What MIGRATE was asked to do with one key.
pub(in crate::connection) struct MigrateRequest {
    pub host: String,
    pub port: u16,
    pub key: String,
    pub timeout_ms: u64,
    /// Keep the local key.
    pub copy: bool,
    /// Overwrite the key on the target.
    pub replace: bool,
    pub auth: Option<MigrateAuth>,
}

/// Minimum timeout for a single MIGRATE target round-trip (1 second).
const MIN_MIGRATE_TIMEOUT_MS: u64 = 1_000;

/// Maximum timeout for a single MIGRATE target round-trip (60 seconds).
const MAX_MIGRATE_TIMEOUT_MS: u64 = 60_000;

/// Clears a key's in-flight migration marker on drop so cancelled or panicked
/// `MIGRATE` calls never leave the key permanently stuck.
struct InFlightGuard<'a> {
    cluster: &'a ClusterCoordinator,
    key: &'a [u8],
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.cluster.end_key_transfer(self.key);
    }
}

fn migrate_timeout(timeout_ms: u64) -> Duration {
    Duration::from_millis(timeout_ms.clamp(MIN_MIGRATE_TIMEOUT_MS, MAX_MIGRATE_TIMEOUT_MS))
}

pub(in crate::connection) async fn migrate(req: MigrateRequest, cx: &ExecCtx<'_>) -> Frame {
    // MIGRATE moves keys between nodes of one cluster. any other target
    // would let a client make the server connect wherever it likes and
    // hand over data and the credentials given with AUTH
    let Some(cluster) = cx.ctx.cluster.as_ref() else {
        return cluster_disabled();
    };
    let target = match cluster_target(cluster, &req.host, req.port).await {
        Ok(addr) => addr,
        Err(reply) => return reply,
    };

    // other clients must not change the key between the dump and the local
    // delete, or their write is lost. hold it until the move is complete.
    if !cluster.begin_key_transfer(req.key.as_bytes()) {
        return Frame::Error("ERR the key is already being migrated".into());
    }
    let _guard = InFlightGuard {
        cluster,
        key: req.key.as_bytes(),
    };
    transfer_key(&req, target, cx).await
}

/// Resolves the MIGRATE target and checks it is a node of this cluster.
/// The address checked is the one connected to, so a DNS answer can't
/// change between the two.
async fn cluster_target(
    cluster: &ClusterCoordinator,
    host: &str,
    port: u16,
) -> Result<std::net::SocketAddr, Frame> {
    let addrs = tokio::net::lookup_host((host, port))
        .await
        .map_err(|e| Frame::Error(format!("IOERR can't resolve the target: {e}")))?;
    for addr in addrs {
        if cluster.is_node_addr(addr) {
            return Ok(addr);
        }
    }
    Err(Frame::Error(
        "ERR the MIGRATE target is not a node of this cluster".into(),
    ))
}

/// Copies the key to the target with RESTORE, then, unless COPY was given,
/// deletes it locally, so later commands for it are sent there with ASK.
///
/// A write that passed its slot check just before the transfer began can
/// still land between the copy and the delete. The delete therefore only
/// goes ahead if the key is unchanged since it was dumped; otherwise the
/// key is copied again, replacing the stale copy on the target.
async fn transfer_key(
    req: &MigrateRequest,
    target: std::net::SocketAddr,
    cx: &ExecCtx<'_>,
) -> Frame {
    /// Copies before giving up on a key that keeps changing.
    const MAX_ATTEMPTS: usize = 5;

    let key = &req.key;
    let idx = cx.engine.shard_for_key(key);
    for attempt in 0..MAX_ATTEMPTS {
        let dump_req = ShardRequest::DumpKey { key: key.clone() };
        let dump = match cx.engine.send_to_shard(idx, dump_req).await {
            Ok(ShardResponse::KeyDump {
                data,
                ttl_ms,
                version,
            }) => Some((data, ttl_ms, version)),
            Ok(ShardResponse::Value(None)) => None,
            Ok(ShardResponse::Err(msg)) => return Frame::Error(msg),
            Ok(_) => return Frame::Error("ERR internal error".into()),
            Err(e) => return Frame::Error(format!("ERR {e}")),
        };

        // a key deleted here after an earlier copy must go from the target
        // too; one that was never there needs nothing
        let Some((data, ttl_ms, version)) = dump else {
            if attempt == 0 {
                return Frame::Simple("NOKEY".into());
            }
            let del = Frame::Array(vec![bulk("DEL"), bulk(key)]);
            return match send_to_target(req, target, del).await {
                Ok(()) => Frame::Simple("OK".into()),
                Err(e) => e,
            };
        };

        // the target is importing the slot, so it serves the key only after
        // ASKING. a later attempt replaces the stale copy the first left
        let mut restore = vec![
            bulk("RESTORE"),
            bulk(key),
            bulk(&ttl_ms.max(0).to_string()),
            Frame::Bulk(Bytes::from(data)),
        ];
        if req.replace || attempt > 0 {
            restore.push(bulk("REPLACE"));
        }
        if let Err(e) = send_to_target(req, target, Frame::Array(restore)).await {
            return e;
        }
        if req.copy {
            return Frame::Simple("OK".into());
        }

        // if the delete fails, both nodes hold the key, and the client must
        // hear of it
        let del = ShardRequest::DelIfVersion {
            key: key.clone(),
            version,
        };
        match cx.engine.send_to_shard(idx, del).await {
            Ok(ShardResponse::Bool(true)) => return Frame::Simple("OK".into()),
            // changed since the dump: copy it again
            Ok(ShardResponse::Bool(false)) => {}
            Ok(ShardResponse::Err(e)) => return copied_not_deleted(&e),
            Ok(other) => return copied_not_deleted(&format!("{other:?}")),
            Err(e) => return copied_not_deleted(&e.to_string()),
        }
    }
    Frame::Error(format!(
        "ERR the key changed during each of {MAX_ATTEMPTS} attempts to move it; it is still here"
    ))
}

fn bulk(s: &str) -> Frame {
    Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))
}

fn copied_not_deleted(e: &str) -> Frame {
    Frame::Error(format!(
        "ERR the key was copied to the target but not deleted here: {e}"
    ))
}

/// Sends `command` to the MIGRATE target after ASKING, and AUTH when the
/// request carries credentials, as in Redis. Returns the reply to send the
/// client on failure.
async fn send_to_target(
    req: &MigrateRequest,
    target: std::net::SocketAddr,
    command: Frame,
) -> Result<(), Frame> {
    let mut commands = Vec::new();
    if let Some(auth) = &req.auth {
        let mut parts = vec![bulk("AUTH")];
        parts.extend(auth.username.as_deref().map(bulk));
        parts.push(bulk(&auth.password));
        commands.push(Frame::Array(parts));
    }
    commands.push(Frame::Array(vec![bulk("ASKING")]));
    commands.push(command);

    let timeout = migrate_timeout(req.timeout_ms);
    let replies = match tokio::time::timeout(timeout, send_commands(target, &commands)).await {
        Ok(Ok(replies)) => replies,
        Ok(Err(e)) => {
            return Err(Frame::Error(format!(
                "IOERR error talking to the target: {e}"
            )))
        }
        Err(_) => return Err(Frame::Error("IOERR timeout talking to the target".into())),
    };
    match replies.iter().find(|r| matches!(r, Frame::Error(_))) {
        Some(Frame::Error(e)) => Err(Frame::Error(format!("ERR target error: {e}"))),
        _ => Ok(()),
    }
}

/// Largest reply data MIGRATE reads from the target. The replies to AUTH,
/// ASKING and RESTORE are a few bytes each.
const MAX_MIGRATE_REPLY: usize = 64 * 1024;

/// Sends `commands` to `addr` in one write and reads one reply for each.
async fn send_commands(addr: std::net::SocketAddr, commands: &[Frame]) -> io::Result<Vec<Frame>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    let mut buf = BytesMut::new();
    for command in commands {
        command.serialize(&mut buf);
    }
    stream.write_all(&buf).await?;

    let mut replies = Vec::with_capacity(commands.len());
    let mut read_buf = BytesMut::with_capacity(256);
    while replies.len() < commands.len() {
        match parse_frame(&read_buf) {
            Ok(Some((frame, used))) => {
                let _ = read_buf.split_to(used);
                replies.push(frame);
            }
            Ok(None) => {
                if read_buf.len() > MAX_MIGRATE_REPLY {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "the target's reply is too long",
                    ));
                }
                if stream.read_buf(&mut read_buf).await? == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "connection closed by target",
                    ));
                }
            }
            Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string())),
        }
    }
    Ok(replies)
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::time::Duration;

    use ember_cluster::{GossipConfig, NodeId};

    use super::{
        migrate_timeout, ClusterCoordinator, InFlightGuard, MAX_MIGRATE_TIMEOUT_MS,
        MIN_MIGRATE_TIMEOUT_MS,
    };

    fn test_cluster() -> ClusterCoordinator {
        let addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
        ClusterCoordinator::new(
            NodeId::new(),
            addr,
            GossipConfig::default(),
            true,
            None,
            None,
        )
        .unwrap()
    }

    #[test]
    fn in_flight_guard_clears_key_on_normal_drop_and_panic() {
        let cluster = test_cluster();
        let key = b"migrating-key";

        assert!(cluster.begin_key_transfer(key));
        {
            let _guard = InFlightGuard {
                cluster: &cluster,
                key,
            };
            assert!(!cluster.begin_key_transfer(key));
        }
        // Guard dropped: key is released and can be acquired again.
        assert!(cluster.begin_key_transfer(key));

        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _guard = InFlightGuard {
                cluster: &cluster,
                key,
            };
            panic!("simulated migrate panic");
        }));
        assert!(panicked.is_err());
        // Guard still ran on unwind: key is not stuck in flight.
        assert!(cluster.begin_key_transfer(key));
        cluster.end_key_transfer(key);
    }

    #[test]
    fn migrate_timeout_clamps_to_min_and_max() {
        assert_eq!(
            migrate_timeout(0),
            Duration::from_millis(MIN_MIGRATE_TIMEOUT_MS)
        );
        assert_eq!(
            migrate_timeout(500),
            Duration::from_millis(MIN_MIGRATE_TIMEOUT_MS)
        );
        assert_eq!(migrate_timeout(5_000), Duration::from_millis(5_000));
        assert_eq!(
            migrate_timeout(u64::MAX),
            Duration::from_millis(MAX_MIGRATE_TIMEOUT_MS)
        );
    }
}
