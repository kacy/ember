//! ember-core: the storage engine.
//!
//! Owns the keyspace, data types, expiration, and memory management.
//! Designed around a thread-per-core, shared-nothing architecture
//! where each shard independently manages a partition of keys.

pub(crate) mod dropper;
pub mod engine;
pub mod error;
pub(crate) mod expiry;
pub mod glob;
pub mod keyspace;
pub mod memory;
pub mod shard;
pub(crate) mod time;
pub mod types;

#[cfg(feature = "protobuf")]
pub mod schema;

pub use engine::{BgSaveReceiver, Engine, EngineConfig, DEFAULT_SHARD_BUFFER};
pub use error::{BroadcastError, ShardError};
pub use glob::{glob_match, glob_match_nocase};
pub use keyspace::{
    AppendError, CopyError, EvictionPolicy, ExpiryUpdate, IncrError, IncrFloatError,
    InsertPosition, Keyspace, KeyspaceStats, ListSide, LsetError, PfRegistersError,
    RandomSampleError, RenameError, SetCondition, ShardConfig, SortError, TtlResult, WriteError,
    WrongType, ZAddError, ZAddResult,
};
#[cfg(feature = "vector")]
pub use keyspace::{VAddResult, VectorSearchError, VectorWriteError};
pub use shard::{
    from_aof_record, run_prepared, BlockingWaiter, LInsertRequest, PopDelivery, PopWaiter,
    PreparedShard, ReplicationEvent, ScoreSide, ShardHandle, ShardPersistenceConfig, ShardRequest,
    ShardResponse, ZLexCountRequest, ZPopDelivery, ZPopWaiter, ZRangeByLexRequest,
};
#[cfg(feature = "protobuf")]
pub use shard::{ProtoFindRequest, ProtoSetRequest};
#[cfg(feature = "vector")]
pub use shard::{VAddBatchRequest, VAddRequest};
pub use types::hyperloglog::{HllError, HyperLogLog, HLL_DENSE_SIZE};
pub use types::sorted_set::ZAddFlags;
pub use types::{Value, ValueCloneError};
