//! Blocking list (`BLPOP` / `BRPOP`) and sorted set (`BZPOPMIN` / `BZPOPMAX`)
//! operations and waiter management.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use ember_persistence::aof::AofRecord;
use tokio::sync::mpsc;

use crate::keyspace::{Keyspace, ListSide, PopIfOutcome, WrongType, ZPopIfOutcome};

use super::request::ScoreSide;
use super::{aof, ReplySender, ShardResponse, ShardState, AOF_REJECTING_WRITES, AOF_WRITE_FAILED};

/// Delivered `(key, value)` pair from a blocking list pop.
pub type PopDelivery = (String, Bytes);

/// Delivered `(key, member, score)` tuple from a blocking sorted set pop.
pub type ZPopDelivery = (String, String, f64);

/// Maximum total waiter entries retained per shard per waiter map.
pub(super) const MAX_SHARD_WAITERS: usize = 65_536;

/// Trait for checking whether a registered blocking waiter is still live.
pub(super) trait WaiterHandle {
    fn waiting(&self) -> bool;
}

/// Unified per-key FIFO waiter queues with an O(1) tracked entry total so
/// per-shard memory stays bounded.
pub(super) struct WaiterQueues<S, W> {
    queues: HashMap<String, VecDeque<(S, W)>>,
    total: usize,
}

impl<S, W> Default for WaiterQueues<S, W> {
    fn default() -> Self {
        Self {
            queues: HashMap::new(),
            total: 0,
        }
    }
}

pub(super) type WaiterMap = WaiterQueues<ListSide, PopWaiter>;
pub(super) type ZSetWaiterMap = WaiterQueues<ScoreSide, ZPopWaiter>;

impl<S, W: WaiterHandle> WaiterQueues<S, W> {
    pub(super) fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.queues.is_empty()
    }

    #[inline]
    pub(super) fn contains_key(&self, key: &str) -> bool {
        self.queues.contains_key(key)
    }

    pub(super) fn clear(&mut self) {
        self.queues.clear();
        self.queues.shrink_to(0);
        self.total = 0;
    }

    /// Registers a waiter on `key`. Returns `false` if the shard waiter cap
    /// (`MAX_SHARD_WAITERS`) is still reached even after pruning dead waiters.
    /// Already-claimed or closed waiters are ignored and return `true`.
    pub(super) fn push(&mut self, key: String, side: S, waiter: W) -> bool {
        if !waiter.waiting() {
            return true;
        }
        if self.total >= MAX_SHARD_WAITERS {
            self.prune();
            if self.total >= MAX_SHARD_WAITERS {
                return false;
            }
        }
        self.queues
            .entry(key)
            .or_default()
            .push_back((side, waiter));
        self.total += 1;
        true
    }

    pub(super) fn take_queue(&mut self, key: &str) -> Option<VecDeque<(S, W)>> {
        let queue = self.queues.remove(key)?;
        self.total = self.total.saturating_sub(queue.len());
        Some(queue)
    }

    pub(super) fn put_queue(&mut self, key: String, mut queue: VecDeque<(S, W)>) {
        if queue.is_empty() {
            return;
        }
        shrink_queue_if_sparse(&mut queue);
        self.total += queue.len();
        self.queues.insert(key, queue);
    }

    /// Drops waiters whose clients stopped waiting, removes keys left with
    /// none, and shrinks backing map/queue capacity when empty or sparse.
    pub(super) fn prune(&mut self) {
        let mut live_total = 0usize;
        self.queues.retain(|_, queue| {
            queue.retain(|(_, waiter)| waiter.waiting());
            if queue.is_empty() {
                false
            } else {
                shrink_queue_if_sparse(queue);
                live_total += queue.len();
                true
            }
        });
        self.total = live_total;
        if self.queues.is_empty() {
            if self.queues.capacity() > 0 {
                self.queues.shrink_to(0);
            }
        } else if self.queues.capacity() > 64 && self.queues.len() * 4 < self.queues.capacity() {
            let target = self.queues.len().max(16);
            self.queues.shrink_to(target);
        }
    }
}

#[inline]
fn shrink_queue_if_sparse<T>(queue: &mut VecDeque<T>) {
    let cap = queue.capacity();
    let len = queue.len();
    if cap > 64 && len * 4 < cap {
        queue.shrink_to(len.max(16));
    }
}

/// A client blocked in `BLPOP` or `BRPOP`, shared across every shard it waits on.
///
/// The client takes at most one element in total. A shard claims the client
/// before popping, and the client claims itself when it stops waiting (timeout
/// or error). Whoever claims first wins, so an element is never popped for a
/// client that has stopped waiting.
///
/// The channel carries `Option<PopDelivery>`: `Some((key, data))` on commit,
/// or `None` if a claimed delivery is rolled back (e.g. AOF write failure) so
/// a client that already observed `claim() == false` and entered `rx.recv().await`
/// wakes immediately instead of hanging forever.
#[derive(Clone, Debug)]
pub struct PopWaiter {
    tx: mpsc::Sender<Option<PopDelivery>>,
    claimed: Arc<AtomicBool>,
}

impl PopWaiter {
    /// Creates a waiter and the receiver its element (or cancellation `None`)
    /// arrives on.
    pub fn new() -> (Self, mpsc::Receiver<Option<PopDelivery>>) {
        let (tx, rx) = mpsc::channel(1);
        let waiter = Self {
            tx,
            claimed: Arc::new(AtomicBool::new(false)),
        };
        (waiter, rx)
    }

    /// Claims the client. Returns `true` for the first caller only.
    pub fn claim(&self) -> bool {
        self.claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Whether the client is still waiting for an element.
    fn waiting(&self) -> bool {
        !self.claimed.load(Ordering::Acquire) && !self.tx.is_closed()
    }
}

impl WaiterHandle for PopWaiter {
    fn waiting(&self) -> bool {
        PopWaiter::waiting(self)
    }
}

/// A client blocked in `BZPOPMIN` or `BZPOPMAX`, shared across every shard it waits on.
///
/// Follows the same atomic claim-before-pop protocol as [`PopWaiter`].
#[derive(Clone, Debug)]
pub struct ZPopWaiter {
    tx: mpsc::Sender<Option<ZPopDelivery>>,
    claimed: Arc<AtomicBool>,
}

impl ZPopWaiter {
    /// Creates a waiter and the receiver its `(key, member, score)` tuple
    /// (or cancellation `None`) arrives on.
    pub fn new() -> (Self, mpsc::Receiver<Option<ZPopDelivery>>) {
        let (tx, rx) = mpsc::channel(1);
        let waiter = Self {
            tx,
            claimed: Arc::new(AtomicBool::new(false)),
        };
        (waiter, rx)
    }

    /// Claims the client. Returns `true` for the first caller only.
    pub fn claim(&self) -> bool {
        self.claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Whether the client is still waiting for an element.
    fn waiting(&self) -> bool {
        !self.claimed.load(Ordering::Acquire) && !self.tx.is_closed()
    }
}

impl WaiterHandle for ZPopWaiter {
    fn waiting(&self) -> bool {
        ZPopWaiter::waiting(self)
    }
}

enum HeldDeliveryKind {
    List {
        permit: mpsc::OwnedPermit<Option<PopDelivery>>,
        data: Bytes,
        side: ListSide,
    },
    ZSet {
        permit: mpsc::OwnedPermit<Option<ZPopDelivery>>,
        member: String,
        score: f64,
    },
}

/// A blocking-pop delivery held until the burst's AOF flush reaches the OS.
pub(super) struct HeldDelivery {
    key: String,
    expires_at_ms: u64,
    kind: HeldDeliveryKind,
    /// Index of the pop's record in `bg_save.post_snapshot_aof`, if a background
    /// snapshot was active when the pop ran (removed if the burst flush fails).
    pub(super) bg_aof_index: Option<usize>,
}

impl HeldDelivery {
    fn list(
        permit: mpsc::OwnedPermit<Option<PopDelivery>>,
        key: String,
        data: Bytes,
        side: ListSide,
        expires_at_ms: u64,
        bg_aof_index: Option<usize>,
    ) -> Self {
        Self {
            key,
            expires_at_ms,
            kind: HeldDeliveryKind::List { permit, data, side },
            bg_aof_index,
        }
    }

    fn zset(
        permit: mpsc::OwnedPermit<Option<ZPopDelivery>>,
        key: String,
        member: String,
        score: f64,
        expires_at_ms: u64,
        bg_aof_index: Option<usize>,
    ) -> Self {
        Self {
            key,
            expires_at_ms,
            kind: HeldDeliveryKind::ZSet {
                permit,
                member,
                score,
            },
            bg_aof_index,
        }
    }

    /// Sends the popped element to the waiting client.
    pub(super) fn deliver(self) {
        match self.kind {
            HeldDeliveryKind::List { permit, data, .. } => {
                let _ = permit.send(Some((self.key, data)));
            }
            HeldDeliveryKind::ZSet {
                permit,
                member,
                score,
            } => {
                let _ = permit.send(Some((self.key, member, score)));
            }
        }
    }

    /// Cancels delivery when the AOF flush failed: restores the popped element
    /// to `keyspace` and sends `None` so any client awaiting `rx.recv()` wakes
    /// cleanly instead of deadlocking.
    pub(super) fn cancel(self, keyspace: &mut Keyspace) {
        match self.kind {
            HeldDeliveryKind::List { permit, data, side } => {
                keyspace.rollback_list_pop(&self.key, side, data, self.expires_at_ms);
                let _ = permit.send(None);
            }
            HeldDeliveryKind::ZSet {
                permit,
                member,
                score,
            } => {
                keyspace.rollback_zset_pop(&self.key, member, score, self.expires_at_ms);
                let _ = permit.send(None);
            }
        }
    }
}

struct PopLogOutcome {
    logged: bool,
    aof_ok: bool,
}

/// Handles a `BLPOP` or `BRPOP` request.
///
/// Pops immediately if the list has an element and replies `Ok` (or an AOF
/// error if logging fails). If the list is empty or missing, registers the
/// waiter for a later push to wake and drops `reply`. A key holding another
/// type replies `WrongType`.
pub(super) fn handle_blocking_pop(
    key: String,
    waiter: PopWaiter,
    side: ListSide,
    reply: ReplySender,
    state: &mut ShardState,
) {
    if state
        .aof
        .as_ref()
        .is_some_and(aof::AofLog::is_rejecting_writes)
    {
        state.respond(reply, ShardResponse::Err(AOF_REJECTING_WRITES.into()));
        return;
    }

    let mut permit = None;
    let outcome = state.keyspace.pop_list_if(&key, side, || {
        let Ok(p) = waiter.tx.clone().try_reserve_owned() else {
            return false;
        };
        if !waiter.claim() {
            return false;
        }
        permit = Some(p);
        true
    });

    match outcome {
        Err(WrongType) => state.respond(reply, ShardResponse::WrongType),
        Ok(PopIfOutcome::Empty) => {
            if !waiter.waiting() {
                state.respond(reply, ShardResponse::Ok);
            } else if !state.waiters.push(key, side, waiter) {
                state.respond(
                    reply,
                    ShardResponse::Err("ERR max number of blocked clients reached".into()),
                );
            } else {
                drop(reply);
            }
        }
        Ok(PopIfOutcome::Skipped) => {
            // Another shard served the client, or it disconnected.
            state.respond(reply, ShardResponse::Ok);
        }
        Ok(PopIfOutcome::Popped {
            data,
            expires_at_ms,
        }) => {
            let Some(permit) = permit else {
                state.respond(reply, ShardResponse::Ok);
                return;
            };
            let log = finish_pop(key, data, side, expires_at_ms, permit, state);
            if log.aof_ok {
                state.respond_logged(reply, ShardResponse::Ok, log.logged);
            } else {
                state.respond(reply, ShardResponse::Err(AOF_WRITE_FAILED.into()));
            }
        }
    }
}

/// Wakes blocked `BLPOP`/`BRPOP` waiters on `key` in strict FIFO order until
/// either no live waiters remain, the list is empty, or the AOF fails.
pub(super) fn wake_blocked_waiters(key: &str, state: &mut ShardState) {
    if state
        .aof
        .as_ref()
        .is_some_and(aof::AofLog::is_rejecting_writes)
    {
        return;
    }

    let Some(mut queue) = state.waiters.take_queue(key) else {
        return;
    };

    while let Some((side, waiter)) = queue.pop_front() {
        if !waiter.waiting() {
            continue;
        }
        if state
            .aof
            .as_ref()
            .is_some_and(aof::AofLog::is_rejecting_writes)
        {
            queue.push_front((side, waiter));
            break;
        }
        let mut permit = None;
        let outcome = state.keyspace.pop_list_if(key, side, || {
            let Ok(p) = waiter.tx.clone().try_reserve_owned() else {
                return false;
            };
            if !waiter.claim() {
                return false;
            }
            permit = Some(p);
            true
        });

        match outcome {
            Ok(PopIfOutcome::Popped {
                data,
                expires_at_ms,
            }) => {
                let Some(permit) = permit else {
                    continue;
                };
                let log = finish_pop(key.to_owned(), data, side, expires_at_ms, permit, state);
                if !log.aof_ok {
                    break;
                }
            }
            Ok(PopIfOutcome::Skipped) => continue,
            Ok(PopIfOutcome::Empty) | Err(WrongType) => {
                queue.push_front((side, waiter));
                break;
            }
        }
    }

    state.waiters.put_queue(key.to_owned(), queue);
}

/// Logs a popped element to the AOF and replication stream (when configured)
/// and either delivers it immediately or holds it until the burst's AOF flush.
fn finish_pop(
    key: String,
    data: Bytes,
    side: ListSide,
    expires_at_ms: u64,
    permit: mpsc::OwnedPermit<Option<PopDelivery>>,
    state: &mut ShardState,
) -> PopLogOutcome {
    if state.aof.is_none() && state.replication.is_none() {
        let _ = permit.send(Some((key, data)));
        return PopLogOutcome {
            logged: false,
            aof_ok: true,
        };
    }

    let record = match side {
        ListSide::Left => AofRecord::LPop { key: key.clone() },
        ListSide::Right => AofRecord::RPop { key: key.clone() },
    };

    let mut logged = false;
    let mut aof_ok = true;
    if let Some(ref mut aof) = state.aof {
        logged = true;
        aof_ok = aof.append(std::slice::from_ref(&record));
    }

    if !aof_ok {
        state
            .keyspace
            .rollback_list_pop(&key, side, data, expires_at_ms);
        let _ = permit.send(None);
        return PopLogOutcome {
            logged,
            aof_ok: false,
        };
    }

    let bg_aof_index = if logged {
        if let Some(ref mut bg) = state.bg_save {
            let idx = if state.replication.is_some() {
                bg.push_post_aof_record(record.clone())
            } else {
                // Only clone when replication is active; otherwise move below.
                let idx = bg.push_post_aof_record(record);
                if state.hold_replies() {
                    state.hold_delivery(HeldDelivery::list(
                        permit,
                        key,
                        data,
                        side,
                        expires_at_ms,
                        Some(idx),
                    ));
                } else {
                    let _ = permit.send(Some((key, data)));
                }
                return PopLogOutcome {
                    logged,
                    aof_ok: true,
                };
            };
            Some(idx)
        } else {
            None
        }
    } else {
        None
    };

    if let Some(ref mut replication) = state.replication {
        replication.push([record]);
    }

    if state.hold_replies() {
        state.hold_delivery(HeldDelivery::list(
            permit,
            key,
            data,
            side,
            expires_at_ms,
            bg_aof_index,
        ));
    } else {
        let _ = permit.send(Some((key, data)));
    }
    PopLogOutcome {
        logged,
        aof_ok: true,
    }
}

/// Handles a `BZPOPMIN` or `BZPOPMAX` request.
///
/// Pops immediately if the sorted set has an element and replies `Ok` (or an AOF
/// error if logging fails). If the sorted set is empty or missing, registers the
/// waiter for a later write to wake and drops `reply`. A key holding another
/// type replies `WrongType`.
pub(super) fn handle_blocking_zpop(
    key: String,
    waiter: ZPopWaiter,
    side: ScoreSide,
    reply: ReplySender,
    state: &mut ShardState,
) {
    if state
        .aof
        .as_ref()
        .is_some_and(aof::AofLog::is_rejecting_writes)
    {
        state.respond(reply, ShardResponse::Err(AOF_REJECTING_WRITES.into()));
        return;
    }

    let min = matches!(side, ScoreSide::Min);
    let mut permit = None;
    let outcome = state.keyspace.pop_zset_if(&key, min, || {
        let Ok(p) = waiter.tx.clone().try_reserve_owned() else {
            return false;
        };
        if !waiter.claim() {
            return false;
        }
        permit = Some(p);
        true
    });

    match outcome {
        Err(WrongType) => state.respond(reply, ShardResponse::WrongType),
        Ok(ZPopIfOutcome::Empty) => {
            if !waiter.waiting() {
                state.respond(reply, ShardResponse::Ok);
            } else if !state.zset_waiters.push(key, side, waiter) {
                state.respond(
                    reply,
                    ShardResponse::Err("ERR max number of blocked clients reached".into()),
                );
            } else {
                drop(reply);
            }
        }
        Ok(ZPopIfOutcome::Skipped) => {
            state.respond(reply, ShardResponse::Ok);
        }
        Ok(ZPopIfOutcome::Popped {
            member,
            score,
            expires_at_ms,
        }) => {
            let Some(permit) = permit else {
                state.respond(reply, ShardResponse::Ok);
                return;
            };
            let log = finish_zpop(key, member, score, expires_at_ms, permit, state);
            if log.aof_ok {
                state.respond_logged(reply, ShardResponse::Ok, log.logged);
            } else {
                state.respond(reply, ShardResponse::Err(AOF_WRITE_FAILED.into()));
            }
        }
    }
}

/// Wakes blocked `BZPOPMIN`/`BZPOPMAX` waiters on `key` in strict FIFO order
/// until either no live waiters remain, the sorted set is empty, or AOF fails.
pub(super) fn wake_blocked_zset_waiters(key: &str, state: &mut ShardState) {
    if state
        .aof
        .as_ref()
        .is_some_and(aof::AofLog::is_rejecting_writes)
    {
        return;
    }

    let Some(mut queue) = state.zset_waiters.take_queue(key) else {
        return;
    };

    while let Some((side, waiter)) = queue.pop_front() {
        if !waiter.waiting() {
            continue;
        }
        if state
            .aof
            .as_ref()
            .is_some_and(aof::AofLog::is_rejecting_writes)
        {
            queue.push_front((side, waiter));
            break;
        }
        let min = matches!(side, ScoreSide::Min);
        let mut permit = None;
        let outcome = state.keyspace.pop_zset_if(key, min, || {
            let Ok(p) = waiter.tx.clone().try_reserve_owned() else {
                return false;
            };
            if !waiter.claim() {
                return false;
            }
            permit = Some(p);
            true
        });

        match outcome {
            Ok(ZPopIfOutcome::Popped {
                member,
                score,
                expires_at_ms,
            }) => {
                let Some(permit) = permit else {
                    continue;
                };
                let log = finish_zpop(key.to_owned(), member, score, expires_at_ms, permit, state);
                if !log.aof_ok {
                    break;
                }
            }
            Ok(ZPopIfOutcome::Skipped) => continue,
            Ok(ZPopIfOutcome::Empty) | Err(WrongType) => {
                queue.push_front((side, waiter));
                break;
            }
        }
    }

    state.zset_waiters.put_queue(key.to_owned(), queue);
}

fn finish_zpop(
    key: String,
    member: String,
    score: f64,
    expires_at_ms: u64,
    permit: mpsc::OwnedPermit<Option<ZPopDelivery>>,
    state: &mut ShardState,
) -> PopLogOutcome {
    if state.aof.is_none() && state.replication.is_none() {
        let _ = permit.send(Some((key, member, score)));
        return PopLogOutcome {
            logged: false,
            aof_ok: true,
        };
    }

    let record = AofRecord::ZRem {
        key: key.clone(),
        members: vec![member.clone()],
    };

    let mut logged = false;
    let mut aof_ok = true;
    if let Some(ref mut aof) = state.aof {
        logged = true;
        aof_ok = aof.append(std::slice::from_ref(&record));
    }

    if !aof_ok {
        state
            .keyspace
            .rollback_zset_pop(&key, member, score, expires_at_ms);
        let _ = permit.send(None);
        return PopLogOutcome {
            logged,
            aof_ok: false,
        };
    }

    let bg_aof_index = if logged {
        if let Some(ref mut bg) = state.bg_save {
            let idx = if state.replication.is_some() {
                bg.push_post_aof_record(record.clone())
            } else {
                let idx = bg.push_post_aof_record(record);
                if state.hold_replies() {
                    state.hold_delivery(HeldDelivery::zset(
                        permit,
                        key,
                        member,
                        score,
                        expires_at_ms,
                        Some(idx),
                    ));
                } else {
                    let _ = permit.send(Some((key, member, score)));
                }
                return PopLogOutcome {
                    logged,
                    aof_ok: true,
                };
            };
            Some(idx)
        } else {
            None
        }
    } else {
        None
    };

    if let Some(ref mut replication) = state.replication {
        replication.push([record]);
    }

    if state.hold_replies() {
        state.hold_delivery(HeldDelivery::zset(
            permit,
            key,
            member,
            score,
            expires_at_ms,
            bg_aof_index,
        ));
    } else {
        let _ = permit.send(Some((key, member, score)));
    }
    PopLogOutcome {
        logged,
        aof_ok: true,
    }
}

/// Drops waiters whose clients stopped waiting, and removes keys left with none.
pub(super) fn prune_waiters<S, W: WaiterHandle>(waiters: &mut WaiterQueues<S, W>) {
    waiters.prune();
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ember_persistence::aof::FsyncPolicy;

    use super::*;
    use crate::keyspace::{SetCondition, ShardConfig};
    use crate::shard::{
        prepare_shard, run_prepared, spawn_shard, ShardHandle, ShardInit, ShardPersistenceConfig,
        ShardRequest,
    };

    fn test_shard() -> ShardHandle {
        spawn_shard(ShardInit::for_test(16, ShardConfig::default()))
    }

    #[test]
    fn prune_waiters_drops_closed_clients_and_empty_keys() {
        let mut waiters = WaiterMap::new();
        let (live, _live_rx) = PopWaiter::new();
        let (gone, gone_rx) = PopWaiter::new();
        assert!(waiters.push("kept".into(), ListSide::Left, live));
        assert!(waiters.push("kept".into(), ListSide::Right, gone.clone()));
        assert!(waiters.push("dropped".into(), ListSide::Left, gone));
        drop(gone_rx);

        prune_waiters(&mut waiters);
        assert_eq!(waiters.queues.len(), 1);
        assert_eq!(waiters.queues["kept"].len(), 1);
        assert_eq!(waiters.total, 1);
    }

    #[test]
    fn waiter_map_skips_dead_waiters_and_shrinks_when_empty() {
        let mut waiters = WaiterMap::new();
        let (dead, dead_rx) = PopWaiter::new();
        drop(dead_rx);
        assert!(waiters.push("k".into(), ListSide::Left, dead));
        assert!(waiters.is_empty());
        assert_eq!(waiters.total, 0);

        let mut receivers = Vec::new();
        for i in 0..200 {
            let (w, rx) = PopWaiter::new();
            assert!(waiters.push(format!("k{i}"), ListSide::Left, w));
            receivers.push(rx);
        }
        assert!(waiters.queues.capacity() >= 200);
        drop(receivers);
        prune_waiters(&mut waiters);
        assert!(waiters.is_empty());
        assert_eq!(waiters.total, 0);
        assert_eq!(waiters.queues.capacity(), 0);
    }

    #[tokio::test]
    async fn held_delivery_cancel_rolls_back_list_and_wakes_receiver_with_none() {
        let mut ks = Keyspace::new();
        ks.rpush("q", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        ks.expire("q", 60);

        let (waiter, mut rx) = PopWaiter::new();
        // Hold another clone (as a second shard would) so dropping the permit
        // without sending would hang `rx.recv().await` forever.
        let _other_shard_clone = waiter.clone();

        let permit = waiter.tx.clone().try_reserve_owned().unwrap();
        assert!(waiter.claim());
        let PopIfOutcome::Popped {
            data,
            expires_at_ms,
        } = ks.pop_list_if("q", ListSide::Left, || true).unwrap()
        else {
            panic!("expected Popped");
        };
        assert_eq!(data, Bytes::from("a"));
        assert_eq!(ks.lrange("q", 0, -1).unwrap(), vec![Bytes::from("b")]);

        // Client timeout observes claim() == false, then enters rx.recv().await.
        assert!(!waiter.claim());

        let delivery = HeldDelivery::list(
            permit,
            "q".into(),
            data,
            ListSide::Left,
            expires_at_ms,
            None,
        );
        delivery.cancel(&mut ks);

        // Element restored at head in original order, TTL intact.
        assert_eq!(
            ks.lrange("q", 0, -1).unwrap(),
            vec![Bytes::from("a"), Bytes::from("b")]
        );
        assert!(matches!(
            ks.ttl("q"),
            crate::keyspace::TtlResult::Seconds(_)
        ));
        // Receiver wakes immediately with `Some(None)` rather than hanging.
        let received = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("cancel must wake receiver without deadlock");
        assert_eq!(received, Some(None));
    }

    #[tokio::test]
    async fn blpop_immediate_when_list_has_data() {
        let handle = test_shard();

        let resp = handle
            .send(ShardRequest::LPush {
                key: "mylist".into(),
                values: vec![Bytes::from("hello")],
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Len(1)));

        let (waiter, mut rx) = PopWaiter::new();
        let reply = handle
            .dispatch(ShardRequest::BLPop {
                key: "mylist".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(matches!(reply.await.unwrap(), ShardResponse::Ok));

        let (key, data) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for BLPop")
            .unwrap()
            .unwrap();
        assert_eq!(key, "mylist");
        assert_eq!(data, Bytes::from("hello"));
    }

    #[tokio::test]
    async fn blpop_on_two_full_lists_takes_one_element() {
        let handle = test_shard();
        for key in ["a", "b"] {
            handle
                .send(ShardRequest::LPush {
                    key: key.into(),
                    values: vec![Bytes::from("v")],
                })
                .await
                .unwrap();
        }

        let (waiter, mut rx) = PopWaiter::new();
        for key in ["a", "b"] {
            let _ = handle
                .dispatch(ShardRequest::BLPop {
                    key: key.into(),
                    waiter: waiter.clone(),
                })
                .await;
        }
        let (key, _) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for BLPop")
            .unwrap()
            .unwrap();
        assert_eq!(key, "a");

        let resp = handle
            .send(ShardRequest::LLen { key: "b".into() })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Len(1)), "{resp:?}");
    }

    #[tokio::test]
    async fn lmove_into_a_waited_key_wakes_the_client() {
        let handle = test_shard();
        let (waiter, mut rx) = PopWaiter::new();
        let reg = handle
            .dispatch(ShardRequest::BLPop {
                key: "dst".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(reg.await.is_err());

        handle
            .send(ShardRequest::RPush {
                key: "src".into(),
                values: vec![Bytes::from("job")],
            })
            .await
            .unwrap();
        handle
            .send(ShardRequest::LMove {
                source: "src".into(),
                destination: "dst".into(),
                src_side: ListSide::Left,
                dst_side: ListSide::Right,
            })
            .await
            .unwrap();

        let (key, data) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("LMOVE did not wake the blocked client")
            .unwrap()
            .unwrap();
        assert_eq!((key.as_str(), data), ("dst", Bytes::from("job")));
    }

    #[tokio::test]
    async fn a_claimed_waiter_leaves_pushed_elements_in_the_list() {
        let handle = test_shard();
        let (waiter, rx) = PopWaiter::new();
        let reply = handle
            .dispatch(ShardRequest::BLPop {
                key: "q".into(),
                waiter: waiter.clone(),
            })
            .await
            .unwrap();
        assert!(reply.await.is_err(), "the waiter was registered");

        assert!(waiter.claim());
        handle
            .send(ShardRequest::LPush {
                key: "q".into(),
                values: vec![Bytes::from("kept")],
            })
            .await
            .unwrap();
        let len = handle
            .send(ShardRequest::LLen { key: "q".into() })
            .await
            .unwrap();
        assert!(matches!(len, ShardResponse::Len(1)), "{len:?}");
        assert!(rx.is_empty());
    }

    #[tokio::test]
    async fn rename_into_a_waited_key_wakes_the_client() {
        let handle = test_shard();
        let (waiter, mut rx) = PopWaiter::new();
        let reg = handle
            .dispatch(ShardRequest::BLPop {
                key: "q".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(reg.await.is_err());

        handle
            .send(ShardRequest::RPush {
                key: "src".into(),
                values: vec![Bytes::from("x")],
            })
            .await
            .unwrap();
        let resp = handle
            .send(ShardRequest::Rename {
                key: "src".into(),
                newkey: "q".into(),
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Ok), "{resp:?}");
        let (key, data) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("not woken")
            .unwrap()
            .unwrap();
        assert_eq!((key.as_str(), &data[..]), ("q", &b"x"[..]));
    }

    #[tokio::test]
    async fn dropped_waiters_leave_pushes_in_the_list() {
        let handle = test_shard();
        let (waiter, rx) = PopWaiter::new();
        let reg = handle
            .dispatch(ShardRequest::BLPop {
                key: "q".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(reg.await.is_err());

        handle.send(ShardRequest::DropBlockedWaiters).await.unwrap();
        handle
            .send(ShardRequest::LPush {
                key: "q".into(),
                values: vec![Bytes::from("kept")],
            })
            .await
            .unwrap();
        let len = handle
            .send(ShardRequest::LLen { key: "q".into() })
            .await
            .unwrap();
        assert!(matches!(len, ShardResponse::Len(1)), "{len:?}");
        assert!(rx.is_empty());
    }

    #[tokio::test]
    async fn blpop_on_another_type_replies_wrongtype() {
        let handle = test_shard();
        handle
            .send(ShardRequest::Set {
                key: "s".into(),
                value: Bytes::from("v"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        let (waiter, _rx) = PopWaiter::new();
        let reply = handle
            .send(ShardRequest::BLPop {
                key: "s".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(matches!(reply, ShardResponse::WrongType));
    }

    #[tokio::test]
    async fn blpop_blocks_then_wakes_on_push() {
        let handle = test_shard();

        let (waiter, mut rx) = PopWaiter::new();
        let reg = handle
            .dispatch(ShardRequest::BLPop {
                key: "q".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(reg.await.is_err());
        assert!(rx.try_recv().is_err());

        let resp = handle
            .send(ShardRequest::LPush {
                key: "q".into(),
                values: vec![Bytes::from("task1")],
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Len(1)));

        let (key, data) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("timed out waiting for BLPop")
            .unwrap()
            .unwrap();
        assert_eq!(key, "q");
        assert_eq!(data, Bytes::from("task1"));
    }

    #[tokio::test]
    async fn brpop_immediate_when_list_has_data() {
        let handle = test_shard();

        handle
            .send(ShardRequest::RPush {
                key: "mylist".into(),
                values: vec![Bytes::from("a"), Bytes::from("b")],
            })
            .await
            .unwrap();

        let (waiter, mut rx) = PopWaiter::new();
        let reply = handle
            .dispatch(ShardRequest::BRPop {
                key: "mylist".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(matches!(reply.await.unwrap(), ShardResponse::Ok));

        let (key, data) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for BRPop")
            .unwrap()
            .unwrap();
        assert_eq!(key, "mylist");
        assert_eq!(data, Bytes::from("b"));
    }

    #[tokio::test]
    async fn blpop_waiter_dropped_on_timeout() {
        let handle = test_shard();

        let (waiter, rx) = PopWaiter::new();
        let reg = handle
            .dispatch(ShardRequest::BLPop {
                key: "q".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(reg.await.is_err());
        drop(rx);

        let resp = handle
            .send(ShardRequest::LPush {
                key: "q".into(),
                values: vec![Bytes::from("data")],
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Len(1)));
    }

    #[tokio::test]
    async fn blpop_and_brpop_share_fifo_order() {
        let handle = test_shard();

        // Register BRPOP first, then BLPOP on the same key.
        let (br_waiter, mut br_rx) = PopWaiter::new();
        let br_reg = handle
            .dispatch(ShardRequest::BRPop {
                key: "q".into(),
                waiter: br_waiter,
            })
            .await
            .unwrap();
        assert!(br_reg.await.is_err());

        let (bl_waiter, mut bl_rx) = PopWaiter::new();
        let bl_reg = handle
            .dispatch(ShardRequest::BLPop {
                key: "q".into(),
                waiter: bl_waiter,
            })
            .await
            .unwrap();
        assert!(bl_reg.await.is_err());

        // Push a single item: BRPOP arrived first so it must be woken first.
        handle
            .send(ShardRequest::RPush {
                key: "q".into(),
                values: vec![Bytes::from("first")],
            })
            .await
            .unwrap();

        let (_, data) = tokio::time::timeout(Duration::from_secs(5), br_rx.recv())
            .await
            .expect("BRPOP should wake first")
            .unwrap()
            .unwrap();
        assert_eq!(data, Bytes::from("first"));
        assert!(bl_rx.try_recv().is_err(), "BLPOP should still be waiting");

        // Push a second item: now BLPOP wakes.
        handle
            .send(ShardRequest::RPush {
                key: "q".into(),
                values: vec![Bytes::from("second")],
            })
            .await
            .unwrap();

        let (_, data) = tokio::time::timeout(Duration::from_secs(5), bl_rx.recv())
            .await
            .expect("BLPOP should wake second")
            .unwrap()
            .unwrap();
        assert_eq!(data, Bytes::from("second"));
    }

    #[tokio::test]
    async fn held_delivery_under_everysec_delivers_before_ok_and_persists() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::EverySec,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let mut init = ShardInit::for_test(16, ShardConfig::default());
        init.persistence = Some(pcfg.clone());
        let (handle, prepared) = prepare_shard(init);
        let task = tokio::spawn(run_prepared(prepared));

        handle
            .send(ShardRequest::RPush {
                key: "q".into(),
                values: vec![Bytes::from("item")],
            })
            .await
            .unwrap();

        // Immediate BLPOP under EverySec holds delivery until flush, then delivers
        // BEFORE sending ShardResponse::Ok so rx is already ready.
        let (waiter, mut rx) = PopWaiter::new();
        let reply = handle
            .send(ShardRequest::BLPop {
                key: "q".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(matches!(reply, ShardResponse::Ok));
        assert!(!rx.is_empty(), "item must be delivered before Ok reply");
        assert_eq!(
            rx.try_recv().unwrap(),
            Some(("q".into(), Bytes::from("item")))
        );

        drop(handle);
        task.await.unwrap();

        // Restart and verify the pop persisted to the AOF.
        let mut init2 = ShardInit::for_test(16, ShardConfig::default());
        init2.persistence = Some(pcfg);
        let (handle2, prepared2) = prepare_shard(init2);
        let task2 = tokio::spawn(run_prepared(prepared2));
        let len = handle2
            .send(ShardRequest::LLen { key: "q".into() })
            .await
            .unwrap();
        assert!(matches!(len, ShardResponse::Len(0)));
        drop(handle2);
        task2.await.unwrap();
    }

    #[tokio::test]
    async fn bzpopmin_and_bzpopmax_immediate_and_blocking() {
        use crate::types::sorted_set::ZAddFlags;

        let handle = test_shard();

        // Block on empty zset, then wake via ZADD.
        let (waiter, mut rx) = ZPopWaiter::new();
        let reg = handle
            .dispatch(ShardRequest::BZPopMin {
                key: "zs".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(reg.await.is_err());

        handle
            .send(ShardRequest::ZAdd {
                key: "zs".into(),
                members: vec![(10.0, "b".into()), (2.5, "a".into())],
                flags: ZAddFlags::default(),
            })
            .await
            .unwrap();

        let (k, member, score) = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("timed out waiting for BZPOPMIN")
            .unwrap()
            .unwrap();
        assert_eq!((k.as_str(), member.as_str(), score), ("zs", "a", 2.5));

        // Immediate BZPOPMAX pops remaining element.
        let (waiter2, mut rx2) = ZPopWaiter::new();
        let resp = handle
            .send(ShardRequest::BZPopMax {
                key: "zs".into(),
                waiter: waiter2,
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Ok));
        let (k2, m2, s2) = rx2.recv().await.unwrap().unwrap();
        assert_eq!((k2.as_str(), m2.as_str(), s2), ("zs", "b", 10.0));
    }

    #[tokio::test]
    async fn bzpop_wrongtype_and_rollback() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "only".into())],
            &crate::types::sorted_set::ZAddFlags::default(),
        )
        .unwrap();
        ks.expire("z", 60);

        let (waiter, mut rx) = ZPopWaiter::new();
        let _other = waiter.clone();
        let permit = waiter.tx.clone().try_reserve_owned().unwrap();
        assert!(waiter.claim());
        let ZPopIfOutcome::Popped {
            member,
            score,
            expires_at_ms,
        } = ks.pop_zset_if("z", true, || true).unwrap()
        else {
            panic!("expected Popped");
        };
        assert!(!ks.exists("z"));

        let delivery = HeldDelivery::zset(permit, "z".into(), member, score, expires_at_ms, None);
        delivery.cancel(&mut ks);

        assert_eq!(ks.zscore("z", "only").unwrap(), Some(1.0));
        assert!(matches!(
            ks.ttl("z"),
            crate::keyspace::TtlResult::Seconds(_)
        ));
        assert_eq!(rx.recv().await, Some(None));

        // WrongType on shard
        let handle = test_shard();
        handle
            .send(ShardRequest::Set {
                key: "str".into(),
                value: Bytes::from("v"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        let (w, _rx) = ZPopWaiter::new();
        let resp = handle
            .send(ShardRequest::BZPopMin {
                key: "str".into(),
                waiter: w,
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::WrongType));
    }

    #[tokio::test]
    async fn dropped_zset_waiters_leave_added_members_in_zset() {
        use crate::types::sorted_set::ZAddFlags;

        let handle = test_shard();
        let (waiter, rx) = ZPopWaiter::new();
        let reg = handle
            .dispatch(ShardRequest::BZPopMin {
                key: "z".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(reg.await.is_err());

        handle.send(ShardRequest::DropBlockedWaiters).await.unwrap();
        handle
            .send(ShardRequest::ZAdd {
                key: "z".into(),
                members: vec![(1.0, "kept".into())],
                flags: ZAddFlags::default(),
            })
            .await
            .unwrap();
        let card = handle
            .send(ShardRequest::ZCard { key: "z".into() })
            .await
            .unwrap();
        assert!(matches!(card, ShardResponse::Len(1)), "{card:?}");
        assert!(rx.is_empty());
    }
}
