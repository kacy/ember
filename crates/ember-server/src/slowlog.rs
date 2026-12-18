//! Slow command log.
//!
//! Records commands that exceed a configurable latency threshold into
//! a fixed-size ring buffer. The buffer is protected by a `Mutex`,
//! but contention is negligible since only slow commands (rare by
//! definition) ever acquire it.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

/// A single slow log entry.
#[derive(Debug, Clone)]
pub struct SlowLogEntry {
    /// Monotonically increasing entry id.
    pub id: u64,
    /// Wall clock time when the command was executed.
    pub timestamp: SystemTime,
    /// How long the command took.
    pub duration: Duration,
    /// Truncated command summary (e.g. "SET key value").
    pub command: String,
}

/// Configuration for the slow log.
#[derive(Debug, Clone, Copy)]
pub struct SlowLogConfig {
    /// Commands slower than this are logged. `Some(Duration::ZERO)` logs every
    /// command; `None` disables the slow log (matching Redis `-1`).
    pub slower_than: Option<Duration>,
    /// Maximum number of entries to keep. Oldest are evicted when full.
    pub max_len: usize,
}

impl Default for SlowLogConfig {
    fn default() -> Self {
        Self {
            slower_than: Some(Duration::from_micros(10_000)), // 10ms, matches Redis
            max_len: 128,
        }
    }
}

/// Thread-safe slow command log backed by a ring buffer.
///
/// The threshold and max_len are stored as atomics so they can be
/// updated at runtime via CONFIG SET without adding mutex overhead
/// to the fast path.
pub struct SlowLog {
    /// Threshold in microseconds. Negative means disabled, 0 logs everything.
    threshold_us: AtomicI64,
    /// Maximum ring buffer size.
    max_len: AtomicUsize,
    inner: Mutex<SlowLogInner>,
}

struct SlowLogInner {
    entries: VecDeque<SlowLogEntry>,
    next_id: u64,
}

impl SlowLog {
    /// Creates a new slow log with the given configuration.
    pub fn new(config: SlowLogConfig) -> Self {
        let threshold_us = match config.slower_than {
            Some(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
            None => -1,
        };
        Self {
            threshold_us: AtomicI64::new(threshold_us),
            max_len: AtomicUsize::new(config.max_len),
            inner: Mutex::new(SlowLogInner {
                entries: VecDeque::with_capacity(config.max_len),
                next_id: 0,
            }),
        }
    }

    /// Returns whether the slow log is enabled.
    ///
    /// Used by the connection handler to skip timing overhead entirely
    /// when both metrics and slowlog are disabled.
    pub fn is_enabled(&self) -> bool {
        self.threshold_us.load(Ordering::Relaxed) >= 0
    }

    /// Updates the threshold at runtime (via CONFIG SET).
    ///
    /// Negative values disable the slow log. Zero logs every command.
    pub fn update_threshold(&self, microseconds: i64) {
        self.threshold_us.store(microseconds, Ordering::Relaxed);
    }

    /// Updates the maximum ring buffer size at runtime (via CONFIG SET).
    ///
    /// If the new limit is smaller than the current number of entries,
    /// the oldest entries are discarded immediately.
    pub fn update_max_len(&self, len: usize) {
        self.max_len.store(len, Ordering::Relaxed);
        let mut inner = self.lock_or_clear();
        while inner.entries.len() > len {
            inner.entries.pop_front();
        }
    }

    /// Records a command if it exceeded the threshold.
    ///
    /// Called from the connection handler after each command completes.
    /// The mutex is effectively uncontended since slow commands are rare.
    /// If the lock is poisoned (another thread panicked while holding it),
    /// we recover by clearing the entries rather than propagating the panic.
    pub fn maybe_record(&self, duration: Duration, command: &str) {
        let threshold_us = self.threshold_us.load(Ordering::Relaxed);
        if threshold_us < 0 {
            return;
        }
        let threshold = Duration::from_micros(threshold_us as u64);
        if duration < threshold {
            return;
        }

        // a length of 0 keeps nothing, as in Redis
        let max_len = self.max_len.load(Ordering::Relaxed);
        if max_len == 0 {
            return;
        }
        let mut inner = self.lock_or_clear();

        let id = inner.next_id;
        inner.next_id += 1;

        if inner.entries.len() >= max_len {
            inner.entries.pop_front();
        }

        inner.entries.push_back(SlowLogEntry {
            id,
            timestamp: SystemTime::now(),
            duration,
            command: command.to_owned(),
        });
    }

    /// Returns the most recent entries, newest first.
    ///
    /// If `count` is `None`, returns all entries.
    pub fn get(&self, count: Option<usize>) -> Vec<SlowLogEntry> {
        let inner = self.lock_inner();
        let n = count
            .unwrap_or(inner.entries.len())
            .min(inner.entries.len());
        inner.entries.iter().rev().take(n).cloned().collect()
    }

    /// Returns the number of entries currently in the log.
    pub fn len(&self) -> usize {
        self.lock_inner().entries.len()
    }

    /// Returns `true` if the log currently contains no entries.
    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clears all entries from the log.
    pub fn reset(&self) {
        self.lock_inner().entries.clear();
    }

    /// Acquires the lock, clearing entries on poison. Used by writes
    /// where we'd rather start fresh than propagate a panic.
    fn lock_or_clear(&self) -> std::sync::MutexGuard<'_, SlowLogInner> {
        match self.inner.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                let mut guard = poisoned.into_inner();
                guard.entries.clear();
                guard
            }
        }
    }

    /// Acquires the lock, recovering silently on poison. Used by reads
    /// and non-critical writes (reset, len).
    fn lock_inner(&self) -> std::sync::MutexGuard<'_, SlowLogInner> {
        match self.inner.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_slow_command() {
        let log = SlowLog::new(SlowLogConfig {
            slower_than: Some(Duration::from_millis(1)),
            max_len: 10,
        });

        assert!(log.is_empty());

        // fast command — should not be recorded
        log.maybe_record(Duration::from_micros(500), "GET fast");
        assert!(log.is_empty());

        // slow command — should be recorded
        log.maybe_record(Duration::from_millis(5), "SET slow value");
        assert!(!log.is_empty());
        assert_eq!(log.len(), 1);

        let entries = log.get(None);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].command, "SET slow value");
        assert_eq!(entries[0].id, 0);
    }

    #[test]
    fn a_max_len_of_zero_keeps_nothing() {
        let log = SlowLog::new(SlowLogConfig {
            slower_than: Some(Duration::ZERO),
            max_len: 0,
        });
        log.maybe_record(Duration::from_millis(5), "get");
        assert!(log.is_empty());
    }

    #[test]
    fn ring_buffer_evicts_oldest() {
        let log = SlowLog::new(SlowLogConfig {
            slower_than: Some(Duration::ZERO),
            max_len: 3,
        });

        for i in 0..5 {
            log.maybe_record(Duration::from_millis(1), &format!("CMD {i}"));
        }

        assert_eq!(log.len(), 3);
        let entries = log.get(None);
        // newest first
        assert_eq!(entries[0].command, "CMD 4");
        assert_eq!(entries[1].command, "CMD 3");
        assert_eq!(entries[2].command, "CMD 2");
    }

    #[test]
    fn get_with_count() {
        let log = SlowLog::new(SlowLogConfig {
            slower_than: Some(Duration::ZERO),
            max_len: 10,
        });

        for i in 0..5 {
            log.maybe_record(Duration::from_millis(1), &format!("CMD {i}"));
        }

        let entries = log.get(Some(2));
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].command, "CMD 4");
        assert_eq!(entries[1].command, "CMD 3");
    }

    #[test]
    fn reset_clears_entries() {
        let log = SlowLog::new(SlowLogConfig {
            slower_than: Some(Duration::ZERO),
            max_len: 10,
        });

        log.maybe_record(Duration::from_millis(1), "CMD 1");
        assert_eq!(log.len(), 1);

        log.reset();
        assert!(log.is_empty());
    }

    #[test]
    fn disabled_log_records_nothing() {
        let log = SlowLog::new(SlowLogConfig {
            slower_than: None,
            max_len: 10,
        });

        assert!(!log.is_enabled());
        log.maybe_record(Duration::from_millis(100), "SLOW CMD");
        assert!(log.is_empty());
    }

    #[test]
    fn saturates_huge_duration_threshold() {
        let log = SlowLog::new(SlowLogConfig {
            slower_than: Some(Duration::MAX),
            max_len: 10,
        });
        assert!(log.is_enabled());
        log.maybe_record(Duration::from_secs(60), "GET k");
        assert!(log.is_empty());
    }
}
