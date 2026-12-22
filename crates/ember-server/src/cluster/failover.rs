//! Automatic failover: elections, votes and promotion, plus CLUSTER FAILOVER.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use ember_cluster::{
    ClusterError, Election, MemberStatus, NodeId, NodeRole, PeerRole, MAX_CONFIG_EPOCH,
};
use ember_protocol::Frame;
use tracing::{debug, error, info, warn};

use super::{ClusterCoordinator, ElectionAttempt};

/// Delay before a replica asks for votes, as in Redis Cluster. Each other
/// replica of the failed primary with more data adds `ELECTION_RANK_MS`, so
/// the replica with the most data usually asks first and wins, and up to
/// `ELECTION_JITTER_MS` more keeps equally ranked replicas from asking at
/// the same moment.
const ELECTION_DELAY_MS: u64 = 500;
const ELECTION_RANK_MS: u64 = 1000;
const ELECTION_JITTER_MS: u64 = 500;

/// Timeout for an in-progress election; clears state if quorum not reached.
const ELECTION_TIMEOUT_SECS: u64 = 5;

/// Election rounds a replica runs before giving up on a failover.
const ELECTION_ROUNDS: u64 = 5;

/// How far past this node's current epoch a vote request may be. Candidates
/// ask at most `ELECTION_ROUNDS` past theirs, and nodes see each other's
/// epochs through gossip, so a request much further ahead is bogus.
pub(super) const MAX_VOTE_EPOCH_AHEAD: u64 = 100;

/// Grace period given to the primary during a default (non-FORCE) failover.
const FAILOVER_GRACE_MS: u64 = 500;

/// Mode for `CLUSTER FAILOVER [FORCE|TAKEOVER]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailoverMode {
    /// Wait a short grace period (`FAILOVER_GRACE_MS`) for in-flight
    /// replication records before promoting and claiming slots over gossip.
    Default,
    /// Skip the grace period and promote immediately (for an unreachable primary).
    Force,
    /// Skip all primary coordination and promote locally immediately, relying
    /// on gossip convergence to propagate the new role and epoch.
    Takeover,
}

/// Clears `ClusterCoordinator::electing` whenever an election exits, including
/// on task cancellation or panic.
struct ElectingGuard<'a>(&'a AtomicBool);

impl Drop for ElectingGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl ClusterCoordinator {
    /// Runs an automatic failover election after `failed_primary` is
    /// confirmed dead.
    ///
    /// A round can fail when voters have not yet seen the failure
    /// themselves, so it retries while the primary stays down and this node
    /// is still a replica. Each round uses a higher epoch, since a primary
    /// votes at most once per epoch.
    pub(super) async fn start_election(&self, failed_primary: NodeId) {
        if self.is_syncing() {
            warn!(
                "election: skipping automatic failover for {} while full resync is in progress",
                failed_primary.short()
            );
            return;
        }
        if self.electing.swap(true, Ordering::AcqRel) {
            debug!(
                "election: one is already running; ignoring the failure of {}",
                failed_primary.short()
            );
            return;
        }
        let _guard = ElectingGuard(&self.electing);

        let mut finished = false;
        for round in 1..=ELECTION_ROUNDS {
            if !self.election_round(failed_primary, round).await || !self.is_replica() {
                finished = true;
                break;
            }
        }
        if !finished {
            warn!(
                "election: gave up on failed primary {} after {ELECTION_ROUNDS} rounds",
                failed_primary.short()
            );
        }
    }

    /// Runs one election round. Waits a delay set by this replica's rank,
    /// sends a `VoteRequest` to every voter, and waits up to 5 seconds (or
    /// until notified of promotion) for a quorum of primaries to respond with
    /// `VoteGranted`. Returns `true` if the round timed out and another may
    /// follow.
    async fn election_round(&self, failed_primary: NodeId, round: u64) -> bool {
        let rank = self.lock_gossip().replica_rank(failed_primary) as u64;
        let delay =
            ELECTION_DELAY_MS + rank * ELECTION_RANK_MS + rand::random_range(0..ELECTION_JITTER_MS);
        debug!(
            "election: rank {rank} among the replicas of {}; waiting {delay} ms",
            failed_primary.short()
        );
        tokio::time::sleep(Duration::from_millis(delay)).await;

        if self.is_syncing() {
            warn!(
                "election: aborting round for {} because a full resync started",
                failed_primary.short()
            );
            return false;
        }
        // Reload offset in case incremental records were applied during sleep.
        let offset = self.repl_offset.load(Ordering::Acquire);

        // Re-read cluster state because the primary may have recovered during
        // our sleep, or another replica may already have taken over its slots.
        let (epoch, voters, still_failed) = {
            let state = self.read_state();
            let epoch = state.config_epoch.saturating_add(round);
            // every other primary votes, reachable or not. counting only
            // the ones this node can reach would let a replica cut off from
            // the cluster win with its own tiny view of it (split brain).
            let voters: HashSet<NodeId> = state
                .voting_primaries()
                .filter(|n| n.id != failed_primary)
                .map(|n| n.id)
                .collect();
            let still_failed = state
                .nodes
                .get(&failed_primary)
                .is_none_or(|n| n.flags.fail)
                && !state.slot_map.slots_for_node(failed_primary).is_empty();
            (epoch, voters, still_failed)
        };

        if !still_failed {
            debug!(
                "election: primary {} recovered or was replaced before the election",
                failed_primary.short()
            );
            return false;
        }

        // the quorum is a majority of all primaries, the failed one
        // included, as in Redis Cluster. a replica cut off with fewer than
        // half of them can't win, so the failed primary, which may still be
        // serving on the other side of a partition, keeps its slots.
        let total_primaries = voters.len() + 1;
        let quorum = Election::quorum(total_primaries);
        if voters.len() < quorum {
            warn!(
                "election: automatic failover of {} needs {quorum} votes but \
                 only {} other primaries exist; add primaries for automatic failover",
                failed_primary.short(),
                voters.len()
            );
            return false;
        }

        // ask every voter directly
        let requests: Vec<_> = {
            let gossip = self.lock_gossip();
            voters
                .iter()
                .filter_map(|&voter| gossip.vote_request(voter, failed_primary, epoch, offset))
                .collect()
        };

        // Initialize the election and register our wakeup before sending
        // requests so a fast promotion never misses the notification.
        let notified = self.election_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let mut guard = self.lock_election();
            *guard = Some(ElectionAttempt {
                inner: Election::new(epoch),
                voters,
            });
        }

        info!("election: starting for epoch {epoch} ({quorum} votes needed)");

        self.send_direct(requests).await;

        // Wait for promotion or timeout.
        let _ = tokio::time::timeout(Duration::from_secs(ELECTION_TIMEOUT_SECS), notified).await;

        // Timed out without quorum; clear election state.
        let mut guard = self.lock_election();
        match *guard {
            Some(ref e) if e.inner.epoch == epoch && !e.inner.is_promoted() => {
                warn!("election: timed out for epoch {epoch} without reaching quorum");
                *guard = None;
                true
            }
            _ => false,
        }
    }

    /// Handles an incoming `VoteRequested` gossip event.
    ///
    /// If this node is a voting primary and hasn't voted in the given epoch,
    /// it persists `last_vote_epoch` to `nodes.conf` and sends `VoteGranted`
    /// directly to the candidate. If persisting the vote fails, the vote is
    /// withheld so a restart cannot double-vote in the same epoch.
    pub(super) async fn handle_vote_request(
        &self,
        candidate: NodeId,
        failed_primary: NodeId,
        epoch: u64,
        offset: u64,
    ) {
        // Only primaries vote, and only when this node also sees the
        // primary being replaced as failing and still owning slots. Otherwise
        // a replica that merely lost its own link to a healthy primary, or a
        // second replica after a peer already claimed the slots, could split-brain.
        //
        // As in Redis Cluster, once a primary votes for a replica to
        // replace a failed primary, it votes for no other replica of it for
        // at least two failure timeouts and strictly longer than the total
        // election duration. Otherwise a second replica of the same primary
        // could win a later round and both would serve its slots.
        let election_window = Duration::from_secs((ELECTION_ROUNDS + 1) * ELECTION_TIMEOUT_SECS);
        let (cooldown, better_live_replica) = {
            let gossip = self.lock_gossip();
            let cooldown = (2 * gossip.failure_timeout()).max(election_window);
            let better_live_replica = offset == 0
                && gossip.members().any(|m| {
                    m.id != candidate
                        && m.state != MemberStatus::Dead
                        && m.role.replicates() == Some(failed_primary)
                        && m.repl_offset > 0
                });
            (cooldown, better_live_replica)
        };
        if better_live_replica {
            debug!(
                "election: declining vote for zero-offset candidate {} to replace {}; \
                 another live replica has a higher replication offset",
                candidate.short(),
                failed_primary.short()
            );
            return;
        }

        if !self.try_record_vote(candidate, failed_primary, epoch, cooldown) {
            return;
        }

        // The vote must reach disk before it is granted, so a restart can't
        // lead to a second vote in the same epoch.
        if let Err(e) = self.save_config().await {
            error!(
                "election: refusing to grant vote to {} for epoch {epoch}: failed to persist nodes.conf: {e}",
                candidate.short()
            );
            return;
        }

        info!(
            "election: granting vote to candidate {} for epoch {epoch}",
            candidate.short()
        );

        let grant = self.lock_gossip().vote_granted(candidate, epoch);
        self.send_direct(grant).await;
    }

    /// Validates voter eligibility and records a vote in memory under the
    /// `failover_votes -> state` lock order. Returns `true` if the vote was
    /// recorded and should be persisted before granting.
    fn try_record_vote(
        &self,
        candidate: NodeId,
        failed_primary: NodeId,
        epoch: u64,
        cooldown: Duration,
    ) -> bool {
        let mut votes = self.lock_failover_votes();
        if let Some((chosen, at)) = votes.get(&failed_primary) {
            if *chosen != candidate && at.elapsed() < cooldown {
                debug!(
                    "election: voted for {} to replace {}; not voting for {}",
                    chosen.short(),
                    failed_primary.short(),
                    candidate.short()
                );
                return false;
            }
        }

        let mut state = self.write_state();
        // As in Redis Cluster, only a primary serving slots votes, only for a
        // known replica of the failed primary, and only while that primary is
        // still a failed primary owning at least one slot.
        let is_voter = state.voting_primaries().any(|n| n.id == self.local_id);
        let primary_failed = state.nodes.get(&failed_primary).is_some_and(|primary| {
            primary.flags.fail
                && primary.role == NodeRole::Primary
                && !state.slot_map.slots_for_node(failed_primary).is_empty()
        });
        let replicates_failed = state
            .nodes
            .get(&candidate)
            .is_some_and(|c| c.replicates == Some(failed_primary));
        if !(is_voter && primary_failed && replicates_failed) {
            debug!(
                "election: not voting for {}; this node doesn't vote, or the \
                 candidate isn't a replica of {}, which isn't a failed slot-owning primary",
                candidate.short(),
                failed_primary.short()
            );
            return false;
        }
        // A request far ahead of every epoch seen here would use up the
        // epochs that later elections need.
        if epoch > state.config_epoch.saturating_add(MAX_VOTE_EPOCH_AHEAD) {
            debug!(
                "election: not voting in epoch {epoch}, far past the current {}",
                state.config_epoch
            );
            return false;
        }
        // One vote per epoch.
        if epoch <= state.last_vote_epoch {
            debug!(
                "election: already voted in epoch {} (requested {epoch}); ignoring",
                state.last_vote_epoch
            );
            return false;
        }

        state.last_vote_epoch = epoch;
        drop(state);
        votes.insert(failed_primary, (candidate, Instant::now()));
        true
    }

    /// Handles an incoming `VoteGranted` gossip event.
    ///
    /// If this node is the intended candidate and has an in-progress election,
    /// records the vote. Triggers promotion when quorum is reached.
    pub(super) async fn handle_vote_granted(&self, voter: NodeId, candidate: NodeId, epoch: u64) {
        if candidate != self.local_id {
            return; // not meant for us
        }

        let should_promote = {
            let mut guard = self.lock_election();
            match guard.as_mut() {
                Some(attempt)
                    if attempt.inner.epoch == epoch && attempt.voters.contains(&voter) =>
                {
                    // the failed primary counts toward the total, though it
                    // can't vote
                    attempt.inner.record_vote(voter, attempt.voters.len() + 1)
                }
                _ => false,
            }
        };

        if should_promote {
            info!("election: quorum reached for epoch {epoch}; promoting self");
            if let Err(e) = self.promote_self(Some(epoch)).await {
                warn!("election: won epoch {epoch} but could not promote: {e}");
            }
            self.election_notify.notify_waiters();
        }
    }

    /// CLUSTER FAILOVER [FORCE|TAKEOVER]
    ///
    /// Promotes this replica to primary. Must be run on a replica node.
    pub async fn cluster_failover(&self, mode: FailoverMode) -> Frame {
        // verify we are a replica with a configured primary
        let primary_id = {
            let state = self.read_state();
            let Some(local) = state.local_node() else {
                return Frame::Error("ERR local node not found in cluster state".into());
            };
            if local.role != NodeRole::Replica {
                return Frame::Error("ERR You should send CLUSTER FAILOVER to a replica".into());
            }
            match local.replicates {
                Some(id) => id,
                None => return Frame::Error("ERR No primary configured for this replica".into()),
            }
        };

        // Reject non-TAKEOVER failover while a full resync is in progress or
        // ended mid-way so an empty/partial replica cannot be promoted unless
        // the operator explicitly requests TAKEOVER.
        if mode != FailoverMode::Takeover && self.is_syncing() {
            return Frame::Error(
                "ERR Cannot failover while replica is syncing; use TAKEOVER to force".into(),
            );
        }

        if mode == FailoverMode::Default {
            // Give the replication stream a brief window to deliver any
            // in-flight records before cutting over.
            tokio::time::sleep(Duration::from_millis(FAILOVER_GRACE_MS)).await;
            if self.is_syncing() {
                return Frame::Error(
                    "ERR Cannot failover while replica is syncing; use TAKEOVER to force".into(),
                );
            }
        }

        if let Err(e) = self.promote_self(None).await {
            return Frame::Error(format!("ERR {e}"));
        }

        let label = match mode {
            FailoverMode::Default => "default",
            FailoverMode::Force => "FORCE",
            FailoverMode::Takeover => "TAKEOVER",
        };
        info!(
            local_id = %self.local_id.short(),
            primary_id = %primary_id.short(),
            mode = label,
            "promoted to primary"
        );
        Frame::Simple("OK".into())
    }

    /// Promotes this replica in the local state, then finishes the
    /// promotion. `epoch` is the epoch an election was won in; `None`, for
    /// CLUSTER FAILOVER, takes the next epoch.
    async fn promote_self(&self, epoch: Option<u64>) -> Result<(), String> {
        if let Some(requested) = epoch {
            let state = self.read_state();
            if requested <= state.config_epoch || requested > MAX_CONFIG_EPOCH {
                warn!(
                    requested,
                    current = state.config_epoch,
                    "election: aborting promotion because election epoch is stale or out of range"
                );
                return Err(ClusterError::InvalidEpoch {
                    requested,
                    current: state.config_epoch,
                }
                .to_string());
            }
        }

        // Stop and await the replication client BEFORE modifying cluster state
        // so no in-flight FlushDb or snapshot batch can race with primary writes.
        self.stop_replication_client().await;

        let promoted = {
            let mut state = self.write_state();
            match epoch {
                Some(epoch) => state.promote_replica_at(self.local_id, epoch),
                None => state.promote_replica(self.local_id),
            }
        };
        if let Err(err) = promoted {
            if let ClusterError::InvalidEpoch { requested, current } = err {
                warn!(
                    requested,
                    current, "election: aborting promotion because election epoch became stale"
                );
            }
            if let Some(primary_id) = self.replicates() {
                self.start_replication_client(primary_id);
            }
            return Err(err.to_string());
        }

        self.finish_promotion().await;
        Ok(())
    }

    /// Completes a promotion that has already updated the local state:
    /// announces the new role and slots, and saves the config.
    async fn finish_promotion(&self) {
        self.announce_promotion().await;
        if let Err(e) = self.save_config().await {
            warn!("promotion: failed to persist nodes.conf after promotion: {e}");
        }
    }

    /// Tells the cluster this node is now a primary and which slots it owns.
    ///
    /// The incarnation is bumped first: peers had already seen the current
    /// one on this node's earlier role update and would ignore a new update
    /// that reused it. The slots go straight to every peer as well, so no
    /// peer keeps routing them to the old primary.
    async fn announce_promotion(&self) {
        let (slots, epoch) = {
            let state = self.read_state();
            (
                state.slot_map.slots_for_node(self.local_id),
                state.local_epoch(),
            )
        };
        {
            let mut gossip = self.lock_gossip();
            let incarnation = gossip.bump_incarnation();
            gossip.queue_role_update(self.local_id, incarnation, PeerRole::Primary);
        }
        self.broadcast_local_slots(slots, epoch).await;
    }
}
