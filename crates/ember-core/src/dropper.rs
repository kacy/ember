//! Background value dropper for lazy free.
//!
//! Expensive destructor work (dropping large lists, hashes, sorted sets)
//! is offloaded to a dedicated OS thread so shard loops stay responsive.
//! This is the same strategy Redis uses with its `lazyfree` threads.
//!
//! The dropper runs as a plain `std::thread` rather than a tokio task
//! because dropping data structures is CPU-bound work that would starve
//! the async executor.

use std::sync::mpsc::{self, SyncSender};

use crate::keyspace::EntryMap;
use crate::memory::is_large_value;
use crate::types::Value;

/// Bounded channel capacity. Large enough to absorb bursts without
/// meaningful memory overhead (~4096 pointers).
const DROP_CHANNEL_CAPACITY: usize = 4096;

/// Items that can be sent to the background drop thread.
///
/// The fields are never explicitly read — the whole point is that the
/// drop thread receives them and lets their destructors run.
#[allow(dead_code)]
enum Droppable {
    /// A single value removed from the keyspace (e.g. DEL, UNLINK, eviction).
    Value(Value),
    /// All entries from a FLUSHDB ASYNC — dropped in bulk.
    Entries(EntryMap),
}

/// A cloneable handle for deferring expensive drops to the background thread.
///
/// When all handles are dropped, the background thread's channel closes
/// and it exits cleanly.
#[derive(Debug, Clone)]
pub struct DropHandle {
    tx: SyncSender<Droppable>,
}

impl DropHandle {
    /// Spawns the background drop thread and returns a handle.
    ///
    /// If the thread fails to spawn (resource exhaustion), logs a warning
    /// and returns a handle that drops everything inline. The channel
    /// disconnects immediately since the receiver is never started, and
    /// `try_send` gracefully falls back to inline dropping.
    pub fn spawn() -> Self {
        let (tx, rx) = mpsc::sync_channel::<Droppable>(DROP_CHANNEL_CAPACITY);

        if let Err(e) = std::thread::Builder::new()
            .name("ember-drop".into())
            .spawn(move || {
                // Drain the channel — dropping each item frees its memory.
                while rx.recv().is_ok() {}
            })
        {
            tracing::warn!("failed to spawn drop thread, large values will be freed inline: {e}");
        }

        Self { tx }
    }

    /// Defers dropping a value to the background thread if it's large enough
    /// to be worth the channel overhead. Small values are dropped inline.
    ///
    /// If the channel is full or disconnected, the returned `Err` drops the
    /// value inline — never blocks.
    pub fn defer_value(&self, value: Value) {
        if !is_large_value(&value) {
            return;
        }
        let _ = self.tx.try_send(Droppable::Value(value));
    }

    /// Defers dropping a value to the background thread regardless of size
    /// (used by `UNLINK`). Falls back to inline drop if the channel is full
    /// or disconnected.
    pub(crate) fn defer_value_always(&self, value: Value) {
        let _ = self.tx.try_send(Droppable::Value(value));
    }

    /// Defers dropping all entries from a flush operation. Always deferred
    /// since a full keyspace is always worth offloading.
    pub(crate) fn defer_entries(&self, entries: EntryMap) {
        if entries.is_empty() {
            return;
        }
        let _ = self.tx.try_send(Droppable::Entries(entries));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread::ThreadId;
    use std::time::{Duration, Instant};

    /// Byte owner that records when and on which thread it was dropped.
    struct TrackedPayload {
        bytes: Vec<u8>,
        dropped_count: Arc<AtomicUsize>,
        dropped_thread: Arc<Mutex<Option<ThreadId>>>,
    }

    impl AsRef<[u8]> for TrackedPayload {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    impl Drop for TrackedPayload {
        fn drop(&mut self) {
            *self.dropped_thread.lock().unwrap() = Some(std::thread::current().id());
            self.dropped_count.fetch_add(1, Ordering::Release);
        }
    }

    fn tracked_bytes(
        data: &[u8],
        dropped_count: &Arc<AtomicUsize>,
        dropped_thread: &Arc<Mutex<Option<ThreadId>>>,
    ) -> Bytes {
        Bytes::from_owner(TrackedPayload {
            bytes: data.to_vec(),
            dropped_count: Arc::clone(dropped_count),
            dropped_thread: Arc::clone(dropped_thread),
        })
    }

    fn wait_for_drops(count: &AtomicUsize, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while count.load(Ordering::Acquire) < expected {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {expected} drops (got {})",
                count.load(Ordering::Acquire)
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn defer_small_value_drops_inline() {
        let handle = DropHandle::spawn();
        let drops = Arc::new(AtomicUsize::new(0));
        let thread_id = Arc::new(Mutex::new(None));
        let val = Value::String(tracked_bytes(b"hello", &drops, &thread_id));

        handle.defer_value(val);
        assert_eq!(drops.load(Ordering::Acquire), 1);
        assert_eq!(
            *thread_id.lock().unwrap(),
            Some(std::thread::current().id())
        );
    }

    #[test]
    fn defer_value_always_runs_on_background_thread() {
        let handle = DropHandle::spawn();
        let drops = Arc::new(AtomicUsize::new(0));
        let thread_id = Arc::new(Mutex::new(None));
        let val = Value::String(tracked_bytes(b"small", &drops, &thread_id));

        handle.defer_value_always(val);
        wait_for_drops(&drops, 1);
        assert_ne!(
            *thread_id.lock().unwrap(),
            Some(std::thread::current().id())
        );
    }

    #[test]
    fn defer_large_list_drops_on_background_thread() {
        let handle = DropHandle::spawn();
        let drops = Arc::new(AtomicUsize::new(0));
        let thread_id = Arc::new(Mutex::new(None));
        let items: Vec<Bytes> = (0..100)
            .map(|i| tracked_bytes(format!("item-{i}").as_bytes(), &drops, &thread_id))
            .collect();

        handle.defer_value(Value::List(items.into_iter().collect()));
        wait_for_drops(&drops, 100);
        assert_ne!(
            *thread_id.lock().unwrap(),
            Some(std::thread::current().id())
        );
    }

    #[test]
    fn defer_entries_from_flush_drops_on_background_thread() {
        let handle = DropHandle::spawn();
        let drops = Arc::new(AtomicUsize::new(0));
        let thread_id = Arc::new(Mutex::new(None));
        let mut entries = EntryMap::default();
        for i in 0..10 {
            let bytes = tracked_bytes(format!("val-{i}").as_bytes(), &drops, &thread_id);
            entries.insert(
                compact_str::CompactString::from(format!("key-{i}").as_str()),
                crate::keyspace::Entry::with_parts(Value::String(bytes), crate::time::NO_EXPIRY, 0),
            );
        }

        handle.defer_entries(entries);
        wait_for_drops(&drops, 10);
        assert_ne!(
            *thread_id.lock().unwrap(),
            Some(std::thread::current().id())
        );
    }

    #[test]
    fn empty_entries_skipped() {
        let handle = DropHandle::spawn();
        handle.defer_entries(EntryMap::default());
    }
}
