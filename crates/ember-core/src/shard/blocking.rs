//! Blocking list operations (`BLPOP` / `BRPOP`) and waiter management.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use ember_persistence::aof::AofRecord;
use tokio::sync::mpsc;

use crate::keyspace::{ListSide, PopIfOutcome, WrongType};

use super::{ReplySender, ShardResponse, ShardState, AOF_WRITE_FAILED};

/// Unified per-key FIFO waiter queue shared by `BLPOP` and `BRPOP`.
pub(super) type WaiterMap = HashMap<String, VecDeque<(ListSide, PopWaiter)>>;

/// A client blocked in `BLPOP` or `BRPOP`, shared across every shard it waits on.
///
/// The client takes at most one element in total. A shard claims the client
/// before popping, and the client claims itself when it stops waiting (timeout
/// or error). Whoever claims first wins, so an element is never popped for a
/// client that has stopped waiting.
#[derive(Clone, Debug)]
pub struct PopWaiter {
    tx: mpsc::Sender<(String, Bytes)>,
    claimed: Arc<AtomicBool>,
}

impl PopWaiter {
    /// Creates a waiter and the receiver its element arrives on.
    pub fn new() -> (Self, mpsc::Receiver<(String, Bytes)>) {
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

    /// Releases a claim when an AOF failure prevents delivering the popped item,
    /// so the client's timeout path can exit cleanly without hanging.
    fn unclaim(&self) {
        self.claimed.store(false, Ordering::Release);
    }

    /// Whether the client is still waiting for an element.
    fn waiting(&self) -> bool {
        !self.claimed.load(Ordering::Acquire) && !self.tx.is_closed()
    }
}

/// A blocking-pop delivery held until the burst's AOF flush reaches the OS.
pub(super) struct HeldDelivery {
    permit: mpsc::OwnedPermit<(String, Bytes)>,
    waiter: PopWaiter,
    key: String,
    data: Bytes,
}

impl HeldDelivery {
    /// Sends the popped element to the waiting client.
    pub(super) fn deliver(self) {
        let _ = self.permit.send((self.key, self.data));
    }

    /// Cancels delivery when the AOF flush failed so the client never sees an
    /// unpersisted pop.
    pub(super) fn cancel(self) {
        self.waiter.unclaim();
        drop(self.permit);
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
            state
                .waiters
                .entry(key)
                .or_default()
                .push_back((side, waiter));
            drop(reply);
        }
        Ok(PopIfOutcome::Skipped) => {
            // Another shard served the client, or it disconnected.
            state.respond(reply, ShardResponse::Ok);
        }
        Ok(PopIfOutcome::Popped(data)) => {
            let Some(permit) = permit else {
                state.respond(reply, ShardResponse::Ok);
                return;
            };
            let log = finish_pop(key, data, side, permit, waiter, state);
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
    let Some(mut queue) = state.waiters.remove(key) else {
        return;
    };

    while let Some((side, waiter)) = queue.pop_front() {
        if !waiter.waiting() {
            continue;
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
            Ok(PopIfOutcome::Popped(data)) => {
                let Some(permit) = permit else {
                    continue;
                };
                let log = finish_pop(key.to_owned(), data, side, permit, waiter, state);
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

    if !queue.is_empty() {
        state.waiters.insert(key.to_owned(), queue);
    }
}

/// Logs a popped element to the AOF and replication stream (when configured)
/// and either delivers it immediately or holds it until the burst's AOF flush.
fn finish_pop(
    key: String,
    data: Bytes,
    side: ListSide,
    permit: mpsc::OwnedPermit<(String, Bytes)>,
    waiter: PopWaiter,
    state: &mut ShardState,
) -> PopLogOutcome {
    if state.aof.is_none() && state.replication.is_none() {
        let _ = permit.send((key, data));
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
    if let Some(ref mut replication) = state.replication {
        replication.push([record]);
    }

    if !aof_ok {
        waiter.unclaim();
        drop(permit);
        return PopLogOutcome {
            logged,
            aof_ok: false,
        };
    }

    if state.hold_replies() {
        state.hold_delivery(HeldDelivery {
            permit,
            waiter,
            key,
            data,
        });
    } else {
        let _ = permit.send((key, data));
    }
    PopLogOutcome {
        logged,
        aof_ok: true,
    }
}

/// Drops waiters whose clients stopped waiting, and removes keys left with none.
pub(super) fn prune_waiters(waiters: &mut WaiterMap) {
    waiters.retain(|_, queue| {
        queue.retain(|(_, waiter)| waiter.waiting());
        !queue.is_empty()
    });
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
        drop(gone_rx);
        waiters
            .entry("kept".into())
            .or_default()
            .extend([(ListSide::Left, live), (ListSide::Right, gone.clone())]);
        waiters
            .entry("dropped".into())
            .or_default()
            .push_back((ListSide::Left, gone));

        prune_waiters(&mut waiters);
        assert_eq!(waiters.len(), 1);
        assert_eq!(waiters["kept"].len(), 1);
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
        assert_eq!(rx.try_recv().unwrap(), ("q".into(), Bytes::from("item")));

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
}
