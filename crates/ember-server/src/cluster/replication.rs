//! Starting and stopping replication between a primary and its replicas.

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use ember_cluster::{gossip_port, NodeId, NodeRole};
use ember_core::Engine;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::replication::{ReplicaTracker, ReplicationClient, ReplicationServer};

use super::ClusterCoordinator;

/// TCP port offset from the gossip bus port to the replication stream port.
const REPLICATION_PORT_OFFSET: u16 = 2;

/// Snapshot of replication status for the `INFO replication` command.
#[derive(Debug)]
pub struct ReplicationInfo {
    pub role: NodeRole,
    /// Address of the primary this node replicates from (replica only).
    pub primary_addr: Option<SocketAddr>,
}

impl ClusterCoordinator {
    /// Derives the replication TCP port from a data-plane port.
    ///
    /// The formula is `data_port + gossip_port_offset + REPLICATION_PORT_OFFSET`,
    /// which keeps replication off both the data port and the gossip port.
    fn replication_port(&self, data_port: u16) -> Option<u16> {
        gossip_port(data_port, self.gossip_port_offset)
            .and_then(|p| p.checked_add(REPLICATION_PORT_OFFSET))
    }

    /// Attaches the engine so replication can start on demand.
    ///
    /// Must be called once after the engine is built, before any `CLUSTER REPLICATE`
    /// commands are processed.
    pub fn set_engine(&self, engine: Arc<Engine>) {
        let _ = self.engine.set(engine);
    }

    /// Starts the replication server for this node.
    ///
    /// Binds a TCP listener on `bind_addr.port() + gossip_port_offset + 2`
    /// and accepts replica connections until `shutdown` signals `true`.
    /// This is a no-op if no engine has been attached via `set_engine`.
    pub async fn start_replication_server(
        &self,
        tracker: Arc<ReplicaTracker>,
        shutdown: watch::Receiver<bool>,
    ) {
        let Some(engine) = self.engine.get() else {
            warn!("start_replication_server called before set_engine; skipping");
            return;
        };

        let Some(repl_port) = self.replication_port(self.bind_addr.port()) else {
            error!("replication port overflows u16; not starting replication server");
            return;
        };

        let local_id = self.local_id.to_string();
        if let Err(e) = ReplicationServer::start(
            Arc::clone(engine),
            local_id,
            SocketAddr::new(self.bind_addr.ip(), repl_port),
            tracker,
            self.secret.clone(),
            shutdown,
        )
        .await
        {
            error!("failed to start replication server on port {repl_port}: {e}");
        }
    }

    /// Starts the replication client, connecting to the primary's replication port.
    ///
    /// The replication port of the primary is derived from its data-plane address
    /// by adding `gossip_port_offset + 2`.
    pub(super) fn start_replication_client(&self, primary_id: NodeId) {
        let Some(engine) = self.engine.get() else {
            warn!("start_replication_client called before set_engine; skipping");
            return;
        };

        let primary_addr = self.read_state().nodes.get(&primary_id).map(|n| n.addr);

        let Some(addr) = primary_addr else {
            warn!(
                primary_id = %primary_id.short(),
                "cannot start replication client: primary not found in state"
            );
            return;
        };

        let Some(repl_port) = self.replication_port(addr.port()) else {
            error!(
                primary_id = %primary_id.short(),
                "primary replication port overflows u16; not connecting"
            );
            return;
        };

        let repl_addr = SocketAddr::new(addr.ip(), repl_port);
        info!(
            primary_id = %primary_id.short(),
            %repl_addr,
            "starting replication client"
        );
        // an offset from another primary's stream means nothing for this one,
        // and automatic failover must not promote this replica until its first
        // full sync from the new primary completes.
        self.repl_offset.store(0, Ordering::Release);
        self.repl_syncing.store(true, Ordering::Release);
        let task = ReplicationClient::start(
            Arc::clone(engine),
            repl_addr,
            Some(primary_id),
            self.secret.clone(),
            Arc::clone(&self.repl_offset),
            Arc::clone(&self.repl_syncing),
        );
        // a second REPLICATE replaces the first; two streams would mix data
        if let Some(previous) = self.lock_replication_task().replace(task) {
            previous.abort();
        }
    }

    /// Stops pulling from the primary and waits for the replication task to
    /// terminate, ensuring no in-flight `FlushDb` or snapshot batch can race
    /// with subsequent writes after promotion.
    pub(super) async fn stop_replication_client(&self) {
        let task = self.lock_replication_task().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.repl_syncing.store(false, Ordering::Release);
    }

    /// Starts replicating from our primary if the saved cluster state says
    /// this node is a replica. Called once at startup, after the engine is
    /// attached, so a restarted replica picks its stream back up.
    pub fn resume_replication(&self) {
        if let Some(primary_id) = self.replicates() {
            self.start_replication_client(primary_id);
        }
    }

    /// Returns replication status for the `INFO replication` section.
    pub fn replication_info(&self) -> ReplicationInfo {
        let state = self.read_state();
        let local = state.local_node();
        let role = local.map_or(NodeRole::Primary, |n| n.role);
        let primary_addr = if role == NodeRole::Replica {
            local
                .and_then(|n| n.replicates)
                .and_then(|id| state.nodes.get(&id))
                .map(|n| n.addr)
        } else {
            None
        };
        ReplicationInfo { role, primary_addr }
    }
}
