//! The engine: coordinator for the sharded keyspace.
//!
//! Routes single-key operations to the owning shard based on a deterministic
//! hash of the key. Each shard is an independent tokio task with no locks on
//! the hot path.

use std::sync::Arc;

use tokio::sync::{broadcast, oneshot};

use crate::dropper::DropHandle;
use crate::error::{BroadcastError, ShardError};
use crate::keyspace::ShardConfig;
use crate::shard::{
    self, PreparedShard, ReplicationEvent, ShardHandle, ShardInit, ShardPersistenceConfig,
    ShardRequest, ShardResponse,
};

/// Default mpsc channel buffer size per shard.
///
/// With batch dispatch, a pipeline of 16 commands targeting 8 shards consumes
/// ~8 channel slots (one batch per shard) instead of 16. 4096 slots gives ample
/// headroom under skewed key distributions at ~400 KB per shard on 64-bit.
pub const DEFAULT_SHARD_BUFFER: usize = 4096;

/// Configuration for the engine, passed down to each shard.
#[derive(Debug, Clone, Default)]
pub struct EngineConfig {
    /// Per-shard configuration (memory limits, eviction policy).
    pub shard: ShardConfig,
    /// Optional persistence configuration. When set, each shard gets its own
    /// AOF and snapshot files under this directory.
    pub persistence: Option<ShardPersistenceConfig>,
    /// Optional broadcast sender for replication events.
    ///
    /// When set, every successful mutation is published as a
    /// [`ReplicationEvent`] so replication clients can stream it to replicas.
    pub replication_tx: Option<broadcast::Sender<ReplicationEvent>>,
    /// Optional channel to receive expired key names for keyspace notifications.
    pub expired_tx: Option<broadcast::Sender<String>>,
    /// Optional schema registry for protobuf value validation (`PROTO.*` commands).
    #[cfg(feature = "protobuf")]
    pub schema_registry: Option<crate::schema::SharedSchemaRegistry>,
    /// Channel buffer size per shard. `0` uses [`DEFAULT_SHARD_BUFFER`] (4096).
    pub shard_channel_buffer: usize,
}

/// Completion receiver for one shard's background snapshot task.
pub type BgSaveReceiver = oneshot::Receiver<Result<(), String>>;

/// The sharded engine. Owns handles to all shard tasks and routes requests by
/// key hash.
///
/// `Clone` is O(1) because the shard handle table is shared behind an `Arc`.
#[derive(Debug, Clone)]
pub struct Engine {
    shards: Arc<[ShardHandle]>,
    replication_tx: Option<broadcast::Sender<ReplicationEvent>>,
    expired_tx: Option<broadcast::Sender<String>>,
    #[cfg(feature = "protobuf")]
    schema_registry: Option<crate::schema::SharedSchemaRegistry>,
}

impl Engine {
    /// Creates an engine with `shard_count` shards using default config.
    ///
    /// Each shard is spawned as a tokio task immediately.
    ///
    /// # Panics
    ///
    /// Panics if `shard_count` is `0` or exceeds `u16::MAX as usize`.
    pub fn new(shard_count: usize) -> Self {
        Self::with_config(shard_count, EngineConfig::default())
    }

    /// Creates an engine with `shard_count` shards and the given config.
    ///
    /// Spawns a single background drop thread shared by all shards for
    /// lazy-freeing large values, then spawns every shard task on the current
    /// tokio runtime.
    ///
    /// # Panics
    ///
    /// Panics if `shard_count` is `0` or exceeds `u16::MAX as usize`.
    pub fn with_config(shard_count: usize, config: EngineConfig) -> Self {
        let (engine, prepared) = Self::prepare(shard_count, config);
        for shard in prepared {
            tokio::spawn(shard::run_prepared(shard));
        }
        engine
    }

    /// Creates the engine and prepared shards without spawning any tasks.
    ///
    /// The caller is responsible for driving each [`PreparedShard`] via
    /// [`shard::run_prepared`] on the desired runtime (e.g. one single-threaded
    /// runtime per OS thread in thread-per-core mode).
    ///
    /// # Panics
    ///
    /// Panics if `shard_count` is `0` or exceeds `u16::MAX as usize`.
    pub fn prepare(shard_count: usize, config: EngineConfig) -> (Self, Vec<PreparedShard>) {
        assert!(shard_count > 0, "shard count must be at least 1");
        assert!(
            shard_count <= u16::MAX as usize,
            "shard count must fit in u16"
        );

        let drop_handle = DropHandle::spawn();
        let buffer = if config.shard_channel_buffer == 0 {
            DEFAULT_SHARD_BUFFER
        } else {
            config.shard_channel_buffer
        };

        let mut handles = Vec::with_capacity(shard_count);
        let mut prepared = Vec::with_capacity(shard_count);

        for i in 0..shard_count {
            let mut shard_config = config.shard.clone();
            shard_config.shard_id = i as u16;
            let (handle, shard) = shard::prepare_shard(ShardInit {
                buffer,
                config: shard_config,
                persistence: config.persistence.clone(),
                drop_handle: Some(drop_handle.clone()),
                replication_tx: config.replication_tx.clone(),
                expired_tx: config.expired_tx.clone(),
                #[cfg(feature = "protobuf")]
                schema_registry: config.schema_registry.clone(),
            });
            handles.push(handle);
            prepared.push(shard);
        }

        let engine = Self {
            shards: handles.into(),
            replication_tx: config.replication_tx,
            expired_tx: config.expired_tx,
            #[cfg(feature = "protobuf")]
            schema_registry: config.schema_registry,
        };

        (engine, prepared)
    }

    /// Creates an engine with one shard per available CPU core.
    ///
    /// Falls back to a single shard if the core count can't be determined.
    pub fn with_available_cores() -> Self {
        Self::with_available_cores_config(EngineConfig::default())
    }

    /// Creates an engine with one shard per available CPU core and the given config.
    pub fn with_available_cores_config(config: EngineConfig) -> Self {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        Self::with_config(cores, config)
    }

    /// Returns a reference to the schema registry, if protobuf is enabled.
    #[cfg(feature = "protobuf")]
    pub fn schema_registry(&self) -> Option<&crate::schema::SharedSchemaRegistry> {
        self.schema_registry.as_ref()
    }

    /// Returns the number of shards.
    #[inline]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Returns each shard's replication offset, indexed by shard id.
    pub fn replication_offsets(&self) -> Vec<u64> {
        self.shards
            .iter()
            .map(ShardHandle::replication_offset)
            .collect()
    }

    /// Creates a new broadcast receiver for replication events, or `None` if
    /// replication is not configured.
    pub fn subscribe_replication(&self) -> Option<broadcast::Receiver<ReplicationEvent>> {
        self.replication_tx
            .as_ref()
            .map(broadcast::Sender::subscribe)
    }

    /// Creates a new broadcast receiver for expired key names, or `None` if
    /// keyspace expiration notifications are not configured.
    pub fn subscribe_expired(&self) -> Option<broadcast::Receiver<String>> {
        self.expired_tx.as_ref().map(broadcast::Sender::subscribe)
    }

    /// Waits until every shard has finished recovery and is serving requests.
    ///
    /// Returns [`ShardError::Unavailable`] if any shard failed to start.
    pub async fn wait_ready(&self) -> Result<(), ShardError> {
        self.broadcast(|| ShardRequest::DbSize).await.map(drop)
    }

    #[inline]
    fn shard(&self, shard_idx: usize) -> Result<&ShardHandle, ShardError> {
        self.shards.get(shard_idx).ok_or(ShardError::Unavailable)
    }

    /// Sends a request to a specific shard by index.
    pub async fn send_to_shard(
        &self,
        shard_idx: usize,
        request: ShardRequest,
    ) -> Result<ShardResponse, ShardError> {
        self.shard(shard_idx)?.send(request).await
    }

    /// Routes a request to the shard that owns `key`.
    pub async fn route(
        &self,
        key: &str,
        request: ShardRequest,
    ) -> Result<ShardResponse, ShardError> {
        let idx = self.shard_for_key(key);
        self.shards[idx].send(request).await
    }

    /// Sends a request to every shard and returns the first transport or
    /// command error encountered.
    pub async fn broadcast_ok<F>(&self, make_req: F) -> Result<(), BroadcastError>
    where
        F: FnMut() -> ShardRequest,
    {
        let responses = self.broadcast(make_req).await?;
        for resp in responses {
            if let Some(err) = response_error(resp) {
                return Err(err);
            }
        }
        Ok(())
    }

    /// Starts a non-blocking point-in-time background snapshot on every shard.
    ///
    /// Returns a completion receiver for each shard once all shards have
    /// captured their point-in-time key set and spawned their background writer
    /// tasks. If any shard rejects the request (for example because persistence
    /// is not configured or a background save is already active), returns the
    /// first error alongside completion receivers for any shards that already
    /// started so the caller can wait for them before starting another save.
    pub async fn start_background_snapshot(
        &self,
    ) -> Result<Vec<BgSaveReceiver>, (BroadcastError, Vec<BgSaveReceiver>)> {
        self.start_background_persistence(false).await
    }

    /// Starts a non-blocking point-in-time background AOF rewrite (`BGREWRITEAOF`)
    /// on every shard.
    ///
    /// Unlike [`start_background_snapshot`](Self::start_background_snapshot),
    /// each shard reports an error on its completion receiver if AOF compaction
    /// had to be skipped due to post-snapshot or tail AOF delta memory caps, so
    /// `INFO persistence` never falsely reports `aof_last_bgrewrite_status:ok`.
    pub async fn start_background_aof_rewrite(
        &self,
    ) -> Result<Vec<BgSaveReceiver>, (BroadcastError, Vec<BgSaveReceiver>)> {
        self.start_background_persistence(true).await
    }

    async fn start_background_persistence(
        &self,
        require_aof_compaction: bool,
    ) -> Result<Vec<BgSaveReceiver>, (BroadcastError, Vec<BgSaveReceiver>)> {
        let shard_count = self.shards.len();
        let mut reply_rxs = Vec::with_capacity(shard_count);
        let mut done_rxs = Vec::with_capacity(shard_count);
        let mut first_err = None;

        for shard in self.shards.iter() {
            let (done_tx, done_rx) = oneshot::channel();
            let req = if require_aof_compaction {
                ShardRequest::StartBackgroundAofRewrite {
                    done: Some(done_tx),
                }
            } else {
                ShardRequest::StartBackgroundSnapshot {
                    done: Some(done_tx),
                }
            };
            match shard.dispatch(req).await {
                Ok(reply_rx) => {
                    reply_rxs.push(reply_rx);
                    done_rxs.push(done_rx);
                }
                Err(e) => {
                    first_err = Some(BroadcastError::Shard(e));
                    break;
                }
            }
        }

        let mut started = Vec::with_capacity(reply_rxs.len());
        for (rx, done_rx) in reply_rxs.into_iter().zip(done_rxs) {
            match rx.await {
                Ok(resp) => {
                    if let Some(err) = response_error(resp) {
                        first_err.get_or_insert(err);
                    } else {
                        started.push(done_rx);
                    }
                }
                Err(_) => {
                    first_err.get_or_insert(BroadcastError::Shard(ShardError::Unavailable));
                }
            }
        }

        match first_err {
            None => Ok(started),
            Some(err) => Err((err, started)),
        }
    }

    /// Awaits all per-shard completion receivers returned by
    /// [`start_background_snapshot`](Self::start_background_snapshot).
    ///
    /// Always waits for every shard to finish (never short-circuiting on the
    /// first error) so callers can safely clear in-progress state once this
    /// future resolves.
    pub async fn wait_background_snapshots(receivers: Vec<BgSaveReceiver>) -> Result<(), String> {
        let mut first_err = None;
        for rx in receivers {
            match rx.await {
                Ok(Ok(())) => {}
                Ok(Err(msg)) => {
                    first_err.get_or_insert(msg);
                }
                Err(_) => {
                    first_err.get_or_insert_with(|| {
                        "ERR shard unavailable during background snapshot".into()
                    });
                }
            }
        }
        match first_err {
            None => Ok(()),
            Some(err) => Err(err),
        }
    }

    /// Sends a request to every shard in parallel and collects all responses.
    pub async fn broadcast<F>(&self, mut make_req: F) -> Result<Vec<ShardResponse>, ShardError>
    where
        F: FnMut() -> ShardRequest,
    {
        let mut receivers = Vec::with_capacity(self.shards.len());
        for shard in self.shards.iter() {
            receivers.push(shard.dispatch(make_req()).await?);
        }

        let mut results = Vec::with_capacity(receivers.len());
        for rx in receivers {
            results.push(rx.await.map_err(|_| ShardError::Unavailable)?);
        }
        Ok(results)
    }

    /// Routes requests for multiple keys concurrently and collects responses
    /// in key order.
    pub async fn route_multi<F>(
        &self,
        keys: &[String],
        mut make_req: F,
    ) -> Result<Vec<ShardResponse>, ShardError>
    where
        F: FnMut(String) -> ShardRequest,
    {
        let mut receivers = Vec::with_capacity(keys.len());
        for key in keys {
            let idx = self.shard_for_key(key);
            receivers.push(self.shards[idx].dispatch(make_req(key.clone())).await?);
        }

        let mut results = Vec::with_capacity(receivers.len());
        for rx in receivers {
            results.push(rx.await.map_err(|_| ShardError::Unavailable)?);
        }
        Ok(results)
    }

    /// Returns `true` if both keys are owned by the same shard.
    #[inline]
    pub fn same_shard(&self, key1: &str, key2: &str) -> bool {
        self.shard_for_key(key1) == self.shard_for_key(key2)
    }

    /// Determines which shard owns `key`.
    #[inline]
    pub fn shard_for_key(&self, key: &str) -> usize {
        shard_index(key, self.shards.len())
    }

    /// Sends a request to a shard and returns the reply receiver without
    /// awaiting the response.
    pub async fn dispatch_to_shard(
        &self,
        shard_idx: usize,
        request: ShardRequest,
    ) -> Result<tokio::sync::oneshot::Receiver<ShardResponse>, ShardError> {
        self.shard(shard_idx)?.dispatch(request).await
    }

    /// Sends a request to a shard using a caller-owned reusable `mpsc` reply
    /// channel, avoiding per-command `oneshot` allocation on the P=1 path.
    pub async fn dispatch_reusable_to_shard(
        &self,
        shard_idx: usize,
        request: ShardRequest,
        reply: tokio::sync::mpsc::Sender<ShardResponse>,
    ) -> Result<(), ShardError> {
        self.shard(shard_idx)?
            .dispatch_reusable(request, reply)
            .await
    }

    /// Sends a batch of requests to a single shard as one channel message,
    /// returning one receiver per request in order.
    pub async fn dispatch_batch_to_shard(
        &self,
        shard_idx: usize,
        requests: Vec<ShardRequest>,
    ) -> Result<Vec<tokio::sync::oneshot::Receiver<ShardResponse>>, ShardError> {
        self.shard(shard_idx)?.dispatch_batch(requests).await
    }
}

/// Maps `key` deterministically to a shard index in `0..shard_count`.
///
/// Uses 64-bit FNV-1a over the key's cluster hash tag so keys with matching
/// `{tag}` land on the same shard and survive restarts identically for
/// AOF/snapshot recovery. Uses a bitmask fast path for power-of-two shard
/// counts and 64-bit modulo otherwise for cross-architecture portability.
#[inline]
fn shard_index(key: &str, shard_count: usize) -> usize {
    const FNV_OFFSET: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;

    let mut hash = FNV_OFFSET;
    for &byte in ember_protocol::slots::extract_hash_tag(key.as_bytes()) {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    if shard_count.is_power_of_two() {
        (hash as usize) & (shard_count - 1)
    } else {
        (hash % shard_count as u64) as usize
    }
}

fn response_error(resp: ShardResponse) -> Option<BroadcastError> {
    match resp {
        ShardResponse::Err(e) => Some(BroadcastError::Command(e)),
        ShardResponse::OutOfMemory => Some(BroadcastError::OutOfMemory),
        ShardResponse::WrongType => Some(BroadcastError::WrongType),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::keyspace::SetCondition;
    use crate::types::Value;

    #[test]
    fn same_key_same_shard() {
        assert_eq!(shard_index("foo", 8), shard_index("foo", 8));
    }

    #[test]
    fn keys_spread_across_shards() {
        let mut seen = std::collections::HashSet::new();
        for i in 0..100 {
            seen.insert(shard_index(&format!("key:{i}"), 4));
        }
        assert!(seen.len() > 1, "expected keys to spread across shards");
    }

    #[test]
    fn single_shard_always_zero() {
        assert_eq!(shard_index("anything", 1), 0);
        assert_eq!(shard_index("other", 1), 0);
    }

    #[test]
    fn shard_index_power_of_two_matches_modulo() {
        for shard_count in [1, 2, 4, 8, 16, 64] {
            for i in 0..200 {
                let key = format!("k:{i}");
                let mut hash: u64 = 0xcbf29ce484222325;
                for &b in key.as_bytes() {
                    hash ^= b as u64;
                    hash = hash.wrapping_mul(0x100000001b3);
                }
                assert_eq!(
                    shard_index(&key, shard_count),
                    (hash % shard_count as u64) as usize
                );
            }
        }
    }

    #[test]
    fn keys_with_the_same_hash_tag_share_a_shard() {
        for shards in [2, 7, 32] {
            let shard = shard_index("{user:1}:name", shards);
            assert_eq!(shard_index("{user:1}:email", shards), shard);
            assert_eq!(shard_index("x{user:1}", shards), shard);
        }
    }

    #[tokio::test]
    async fn engine_round_trip() {
        let engine = Engine::new(4);

        let resp = engine
            .route(
                "greeting",
                ShardRequest::Set {
                    key: "greeting".into(),
                    value: Bytes::from("hello"),
                    expire: None,
                    condition: SetCondition::Always,
                },
            )
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Ok));

        let resp = engine
            .route(
                "greeting",
                ShardRequest::Get {
                    key: "greeting".into(),
                },
            )
            .await
            .unwrap();
        match resp {
            ShardResponse::Value(Some(Value::String(data))) => {
                assert_eq!(data, Bytes::from("hello"));
            }
            other => panic!("expected Value(Some(String)), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn multi_shard_del() {
        let engine = Engine::new(4);

        for key in &["a", "b", "c", "d"] {
            engine
                .route(
                    key,
                    ShardRequest::Set {
                        key: (*key).to_owned(),
                        value: Bytes::from("v"),
                        expire: None,
                        condition: SetCondition::Always,
                    },
                )
                .await
                .unwrap();
        }

        let mut count = 0i64;
        for key in &["a", "b", "c", "d", "missing"] {
            let resp = engine
                .route(
                    key,
                    ShardRequest::Del {
                        key: (*key).to_owned(),
                    },
                )
                .await
                .unwrap();
            if let ShardResponse::Bool(true) = resp {
                count += 1;
            }
        }
        assert_eq!(count, 4);
    }

    #[tokio::test]
    async fn broadcast_ok_reports_command_wrongtype_and_shard_errors() {
        let engine = Engine::new(2);

        // Snapshot without persistence returns BroadcastError::Command.
        let err = engine
            .broadcast_ok(|| ShardRequest::Snapshot)
            .await
            .unwrap_err();
        assert!(matches!(err, BroadcastError::Command(ref msg) if msg.starts_with("ERR ")));

        // WrongType must not be silently ignored.
        engine
            .route(
                "s",
                ShardRequest::Set {
                    key: "s".into(),
                    value: Bytes::from("v"),
                    expire: None,
                    condition: SetCondition::Always,
                },
            )
            .await
            .unwrap();
        let err = engine
            .broadcast_ok(|| ShardRequest::LLen { key: "s".into() })
            .await
            .unwrap_err();
        assert!(matches!(err, BroadcastError::WrongType));

        // Stopped shard returns BroadcastError::Shard(ShardError::Unavailable).
        let (dead_engine, prepared) = Engine::prepare(1, EngineConfig::default());
        drop(prepared);
        let err = dead_engine
            .broadcast_ok(|| ShardRequest::FlushDb)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            BroadcastError::Shard(ShardError::Unavailable)
        ));
    }

    #[tokio::test]
    async fn start_background_snapshot_across_shards_and_without_persistence() {
        // Without persistence, returns BroadcastError::Command and no started shards.
        let mem_engine = Engine::new(2);
        let (err, started) = mem_engine.start_background_snapshot().await.unwrap_err();
        assert!(matches!(err, BroadcastError::Command(ref m) if m.contains("persistence")));
        assert!(started.is_empty());

        // With persistence across 4 shards, concurrent writes during background
        // snapshots survive a full restart without losing any write.
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: ember_persistence::aof::FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let make_cfg = || EngineConfig {
            persistence: Some(pcfg.clone()),
            ..EngineConfig::default()
        };

        {
            let engine = Engine::with_config(4, make_cfg());
            engine.wait_ready().await.unwrap();

            for i in 0..200 {
                let key = format!("k:{i}");
                engine
                    .route(
                        &key,
                        ShardRequest::Set {
                            key: key.clone(),
                            value: Bytes::from(format!("before:{i}")),
                            expire: None,
                            condition: SetCondition::Always,
                        },
                    )
                    .await
                    .unwrap();
            }

            let done_rxs = engine.start_background_snapshot().await.unwrap();
            assert_eq!(done_rxs.len(), 4);

            // Mutate concurrently across all shards while background snapshots run.
            for i in 0..100 {
                let key = format!("k:{i}");
                engine
                    .route(
                        &key,
                        ShardRequest::Set {
                            key: key.clone(),
                            value: Bytes::from(format!("after:{i}")),
                            expire: None,
                            condition: SetCondition::Always,
                        },
                    )
                    .await
                    .unwrap();
            }
            for i in 200..300 {
                let key = format!("k:{i}");
                engine
                    .route(
                        &key,
                        ShardRequest::Set {
                            key: key.clone(),
                            value: Bytes::from(format!("new:{i}")),
                            expire: None,
                            condition: SetCondition::Always,
                        },
                    )
                    .await
                    .unwrap();
            }

            Engine::wait_background_snapshots(done_rxs).await.unwrap();
        }

        // Recover into a fresh engine and verify every single key.
        let engine = Engine::with_config(4, make_cfg());
        engine.wait_ready().await.unwrap();
        for i in 0..300 {
            let key = format!("k:{i}");
            let expected = if i < 100 {
                format!("after:{i}")
            } else if i < 200 {
                format!("before:{i}")
            } else {
                format!("new:{i}")
            };
            let resp = engine
                .route(&key, ShardRequest::Get { key: key.clone() })
                .await
                .unwrap();
            assert!(
                matches!(resp, ShardResponse::Value(Some(Value::String(ref v))) if v == expected.as_bytes()),
                "mismatch for {key}: expected {expected}, got {resp:?}"
            );
        }
    }

    #[test]
    #[should_panic(expected = "shard count must be at least 1")]
    fn zero_shards_panics() {
        Engine::new(0);
    }
}
