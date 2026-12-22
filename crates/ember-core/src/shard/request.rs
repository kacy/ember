//! Requests executed by a shard and the responses it returns.

use std::time::Duration;

use bytes::Bytes;
use ember_protocol::command::{BitOpKind, BitRange};
use tokio::sync::{mpsc, oneshot};

use crate::keyspace::{
    EvictionPolicy, ExpiryUpdate, InsertPosition, KeyspaceStats, ListSide, SetCondition, TtlResult,
};
use crate::types::sorted_set::{LexBound, ScoreBound, ZAddFlags};
use crate::types::Value;

use super::{PopWaiter, ZPopWaiter};

/// End of a sorted set to pop from in `ZMPOP`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScoreSide {
    /// Pop lowest-scoring elements (`MIN`).
    Min,
    /// Pop highest-scoring elements (`MAX`).
    Max,
}

/// Boxed payload for [`ShardRequest::LInsert`].
#[derive(Debug)]
pub struct LInsertRequest {
    pub key: String,
    pub position: InsertPosition,
    pub pivot: Bytes,
    pub value: Bytes,
}

/// Boxed payload for [`ShardRequest::ZRangeByLex`].
#[derive(Debug)]
pub struct ZRangeByLexRequest {
    pub key: String,
    pub min: LexBound,
    pub max: LexBound,
    pub offset: usize,
    pub count: Option<usize>,
}

/// Boxed payload for [`ShardRequest::ZLexCount`].
#[derive(Debug)]
pub struct ZLexCountRequest {
    pub key: String,
    pub min: LexBound,
    pub max: LexBound,
}

/// Boxed payload for [`ShardRequest::VAdd`].
#[cfg(feature = "vector")]
#[derive(Debug)]
pub struct VAddRequest {
    pub key: String,
    pub element: String,
    pub vector: Vec<f32>,
    pub metric: u8,
    pub quantization: u8,
    pub connectivity: u32,
    pub expansion_add: u32,
}

/// Boxed payload for [`ShardRequest::VAddBatch`].
#[cfg(feature = "vector")]
#[derive(Debug)]
pub struct VAddBatchRequest {
    pub key: String,
    pub entries: Vec<(String, Vec<f32>)>,
    pub metric: u8,
    pub quantization: u8,
    pub connectivity: u32,
    pub expansion_add: u32,
}

/// Boxed payload for [`ShardRequest::ProtoSet`].
#[cfg(feature = "protobuf")]
#[derive(Debug)]
pub struct ProtoSetRequest {
    pub key: String,
    pub type_name: String,
    pub data: Bytes,
    pub expire: Option<Duration>,
    pub condition: SetCondition,
}

/// Boxed payload for [`ShardRequest::ProtoFind`].
#[cfg(feature = "protobuf")]
#[derive(Debug)]
pub struct ProtoFindRequest {
    pub cursor: u64,
    pub count: usize,
    pub pattern: Option<String>,
    pub type_name: Option<String>,
    pub field_path: String,
    pub field_value: String,
}

/// Generates [`ShardRequest`] and its `is_write()` classifier from explicit
/// `read`, `admin`, and `write` groupings so adding a new command requires
/// placing it in the right category.
macro_rules! shard_request {
    (
        read {
            $( $(#[$rmeta:meta])* $rvar:ident $( ( $($rtup:ty),* $(,)? ) )? $({ $( $(#[$rfmeta:meta])* $rfield:ident : $rty:ty ),* $(,)? })? ),* $(,)?
        }
        admin {
            $( $(#[$ameta:meta])* $avar:ident $( ( $($atup:ty),* $(,)? ) )? $({ $( $(#[$afmeta:meta])* $afield:ident : $aty:ty ),* $(,)? })? ),* $(,)?
        }
        write {
            $( $(#[$wmeta:meta])* $wvar:ident $( ( $($wtup:ty),* $(,)? ) )? $({ $( $(#[$wfmeta:meta])* $wfield:ident : $wty:ty ),* $(,)? })? ),* $(,)?
        }
    ) => {
        /// A protocol-agnostic command sent to a shard.
        #[derive(Debug)]
        pub enum ShardRequest {
            $( $(#[$rmeta])* $rvar $( ( $($rtup),* ) )? $({ $( $(#[$rfmeta])* $rfield : $rty ),* })?, )*
            $( $(#[$ameta])* $avar $( ( $($atup),* ) )? $({ $( $(#[$afmeta])* $afield : $aty ),* })?, )*
            $( $(#[$wmeta])* $wvar $( ( $($wtup),* ) )? $({ $( $(#[$wfmeta])* $wfield : $wty ),* })?, )*
        }

        impl ShardRequest {
            /// Returns `true` if this request mutates the keyspace and must be
            /// rejected when the AOF cannot be written. Read-only and admin
            /// commands always proceed.
            pub(super) fn is_write(&self) -> bool {
                #[allow(unreachable_patterns, unused_doc_comments)]
                match self {
                    $( $(#[$wmeta])* Self::$wvar { .. } => true, )*
                    _ => false,
                }
            }
        }
    };
}

shard_request! {
    read {
        Get { key: String },
        Strlen { key: String },
        GetRange { key: String, start: i64, end: i64 },
        /// GETBIT key offset. Returns the bit at `offset` (0 or 1), big-endian.
        GetBit { key: String, offset: u64 },
        /// BITCOUNT key [range]. Counts set bits, optionally within a range.
        BitCount { key: String, range: Option<BitRange> },
        /// BITPOS key bit [range]. Finds the first set or clear bit position.
        BitPos { key: String, bit: u8, range: Option<BitRange> },

        /// Returns all keys matching a glob pattern in this shard.
        Keys { pattern: String },
        /// Returns the internal encoding name for the value at `key`.
        ObjectEncoding { key: String },
        Exists { key: String },
        /// Returns a random key from the shard's keyspace.
        RandomKey,
        /// Updates last access time for `key`. Returns whether it existed.
        Touch { key: String },
        /// Sorts elements from a list, set, or sorted set in this shard.
        Sort { key: String, desc: bool, alpha: bool, limit: Option<(i64, i64)> },
        Ttl { key: String },
        /// MEMORY USAGE. Returns the estimated memory footprint of `key` in bytes.
        MemoryUsage { key: String },
        Pttl { key: String },
        Type { key: String },
        /// EXPIRETIME — absolute expiry timestamp in seconds (-1 or -2 for missing/no-expiry).
        Expiretime { key: String },
        /// PEXPIRETIME — absolute expiry timestamp in milliseconds (-1 or -2 for missing/no-expiry).
        Pexpiretime { key: String },

        LRange { key: String, start: i64, stop: i64 },
        LLen { key: String },
        LIndex { key: String, index: i64 },
        LPos { key: String, element: Bytes, rank: i64, count: usize, maxlen: usize },

        ZScore { key: String, member: String },
        ZMScore { key: String, members: Vec<String> },
        ZRank { key: String, member: String },
        ZRevRank { key: String, member: String },
        ZCard { key: String },
        ZRange { key: String, start: i64, stop: i64 },
        ZRevRange { key: String, start: i64, stop: i64 },
        ZCount { key: String, min: ScoreBound, max: ScoreBound },
        ZRangeByScore { key: String, min: ScoreBound, max: ScoreBound, offset: usize, count: Option<usize> },
        ZRevRangeByScore { key: String, min: ScoreBound, max: ScoreBound, offset: usize, count: Option<usize> },
        ZRangeByLex(Box<ZRangeByLexRequest>),
        ZLexCount(Box<ZLexCountRequest>),
        /// ZDIFF: returns members in the first sorted set not in the others.
        ZDiff { keys: Vec<String> },
        /// ZINTER: returns members present in all sorted sets, scores summed.
        ZInter { keys: Vec<String> },
        /// ZUNION: returns the union of all sorted sets, scores summed.
        ZUnion { keys: Vec<String> },
        /// ZRANDMEMBER — returns random member(s) from a sorted set.
        ZRandMember { key: String, count: Option<i64>, with_scores: bool },

        HGet { key: String, field: String },
        HGetAll { key: String },
        HExists { key: String, field: String },
        HLen { key: String },
        HKeys { key: String },
        HVals { key: String },
        HMGet { key: String, fields: Vec<String> },
        /// HRANDFIELD — returns random field(s) from a hash.
        HRandField { key: String, count: Option<i64>, with_values: bool },

        SMembers { key: String },
        SIsMember { key: String, member: String },
        SCard { key: String },
        SUnion { keys: Vec<String> },
        SInter { keys: Vec<String> },
        SDiff { keys: Vec<String> },
        SRandMember { key: String, count: i64 },
        SMisMember { key: String, members: Vec<String> },
        /// SINTERCARD — returns cardinality of set intersection, capped at `limit` (0 = no limit).
        SInterCard { keys: Vec<String>, limit: usize },

        /// PFCOUNT single-key fast path.
        PfCount { key: String },
        /// PFCOUNT over multiple keys residing on this shard.
        PfCountMulti { keys: Vec<String> },
        /// Reads and merges one or more HyperLogLogs on this shard (for cross-shard PFCOUNT/PFMERGE).
        PfMergeRead { keys: Vec<String> },

        /// Returns the key count for this shard.
        DbSize,
        /// Returns keyspace stats for this shard.
        Stats,
        /// Returns the current WATCH version of `key`, starting to track it if untracked.
        KeyVersion { key: String },

        /// Scans keys in the keyspace.
        Scan { cursor: u64, count: usize, pattern: Option<String> },
        /// Incrementally iterates set members.
        SScan { key: String, cursor: u64, count: usize, pattern: Option<String> },
        /// Incrementally iterates hash fields.
        HScan { key: String, cursor: u64, count: usize, pattern: Option<String> },
        /// Incrementally iterates sorted set members.
        ZScan { key: String, cursor: u64, count: usize, pattern: Option<String> },

        /// Counts keys in this shard that hash to `slot`.
        CountKeysInSlot { slot: u16 },
        /// Returns up to `count` keys that hash to `slot`.
        GetKeysInSlot { slot: u16, count: usize },
        /// Dumps a key's value as serialized bytes for MIGRATE/DUMP.
        DumpKey { key: String },

        /// Searches for nearest neighbors in a vector set.
        #[cfg(feature = "vector")]
        VSim { key: String, query: Vec<f32>, count: usize, ef_search: usize },
        /// Gets the stored vector for an element.
        #[cfg(feature = "vector")]
        VGet { key: String, element: String },
        /// Returns the number of elements in a vector set.
        #[cfg(feature = "vector")]
        VCard { key: String },
        /// Returns the dimensionality of a vector set.
        #[cfg(feature = "vector")]
        VDim { key: String },
        /// Returns metadata about a vector set.
        #[cfg(feature = "vector")]
        VInfo { key: String },

        /// Retrieves a protobuf value.
        #[cfg(feature = "protobuf")]
        ProtoGet { key: String },
        /// Returns the protobuf message type name for `key`.
        #[cfg(feature = "protobuf")]
        ProtoType { key: String },
        /// Cursor-based scan over proto keys, optionally filtered by type name.
        #[cfg(feature = "protobuf")]
        ProtoScan { cursor: u64, count: usize, pattern: Option<String>, type_name: Option<String> },
        /// Cursor-based scan over proto keys where a field equals a target value.
        #[cfg(feature = "protobuf")]
        ProtoFind(Box<ProtoFindRequest>),
    }

    admin {
        /// Applies a live memory configuration update to this shard.
        UpdateMemoryConfig { max_memory: Option<usize>, eviction_policy: EvictionPolicy },
        /// Triggers a synchronous snapshot write (and AOF truncation when AOF is enabled).
        Snapshot,
        /// Starts a non-blocking point-in-time background snapshot on this shard.
        ///
        /// Replies `ShardResponse::Ok` immediately once the point-in-time key set
        /// is captured and the background writer task is spawned, or `ShardResponse::Err`
        /// if persistence is not configured or a background save is already in progress.
        /// When the background snapshot (and any AOF reset) finishes, its final
        /// result is sent on `done` if provided.
        StartBackgroundSnapshot {
            done: Option<oneshot::Sender<Result<(), String>>>,
        },
        /// Like [`StartBackgroundSnapshot`](Self::StartBackgroundSnapshot), but
        /// requires AOF compaction to complete rather than skipping it when the
        /// post-snapshot delta buffer hits its memory cap (`BGREWRITEAOF`).
        StartBackgroundAofRewrite {
            done: Option<oneshot::Sender<Result<(), String>>>,
        },
        /// Serializes the current shard state to bytes in memory for replication.
        SerializeSnapshot,
        /// Starts a cooperative point-in-time CoW snapshot stream for full
        /// replication sync, replying with [`ShardResponse::SnapshotStream`].
        StreamSnapshot,
        /// Enables or disables temporary expiration suppression on this shard
        /// (used by replicas while catching up after a full sync so post-T0
        /// `PERSIST`/`EXPIRE` records do not race with expired snapshot keys).
        /// Clearing `hold` to `false` immediately purges any remaining expired keys.
        SetExpiryHold { hold: bool },
        /// Triggers a synchronous AOF rewrite (snapshot + truncate AOF).
        RewriteAof,
        /// Forgets clients blocked in BLPOP/BRPOP (used when becoming a replica).
        DropBlockedWaiters,
    }

    write {
        Set { key: String, value: Bytes, expire: Option<Duration>, condition: SetCondition },
        Incr { key: String },
        Decr { key: String },
        IncrBy { key: String, delta: i64 },
        DecrBy { key: String, delta: i64 },
        IncrByFloat { key: String, delta: f64 },
        Append { key: String, value: Bytes },
        SetRange { key: String, offset: usize, value: Bytes },
        /// SETBIT key offset value. Sets the bit at `offset` to 0 or 1; returns old bit.
        SetBit { key: String, offset: u64, value: u8 },
        /// BITOP op destkey key [key ...]. Bitwise operation across strings.
        BitOp { op: BitOpKind, dest: String, keys: Vec<String> },

        /// Renames a key within this shard.
        Rename { key: String, newkey: String },
        /// Renames a key within this shard only if `newkey` does not exist.
        RenameNx { key: String, newkey: String },
        /// Copies the value at `source` to `destination` within this shard.
        Copy { source: String, destination: String, replace: bool },
        Del { key: String },
        /// Deletes `key` only if its tracked WATCH version still equals `version`.
        DelIfVersion { key: String, version: u64 },
        /// Like DEL, but defers value deallocation to the background drop thread.
        Unlink { key: String },
        Expire { key: String, seconds: u64 },
        Persist { key: String },
        Pexpire { key: String, milliseconds: u64 },
        /// EXPIREAT: set expiry at an absolute Unix timestamp in seconds.
        Expireat { key: String, timestamp: u64 },
        /// PEXPIREAT: set expiry at an absolute Unix timestamp in milliseconds.
        Pexpireat { key: String, timestamp_ms: u64 },
        /// GETDEL: returns the value at `key` and deletes it.
        GetDel { key: String },
        /// GETSET: atomically sets `key` to `value` and returns the old value.
        GetSet { key: String, value: Bytes },
        /// GETEX: returns the value at `key` and optionally updates its TTL.
        GetEx { key: String, expire: ExpiryUpdate },
        /// MSETNX: sets multiple keys atomically only if none already exist.
        MSetNx { pairs: Vec<(String, Bytes)> },
        /// Clears all keys from the keyspace synchronously.
        FlushDb,
        /// Clears all keys, deferring deallocation to the background drop thread.
        FlushDbAsync,
        /// Restores a key from serialized bytes (received via MIGRATE/RESTORE).
        RestoreKey { key: String, ttl_ms: u64, data: Bytes, replace: bool },
        /// Restores a key from replication (full-sync snapshot or replicated
        /// `RESTORE`), replacing any existing value and bypassing `max_memory`
        /// and LRU eviction so replicas with the same memory cap as their
        /// primary never OOM-loop during sync.
        ReplicateRestoreKey { key: String, ttl: Option<Duration>, data: Bytes },

        LPush { key: String, values: Vec<Bytes> },
        LPushX { key: String, values: Vec<Bytes> },
        RPush { key: String, values: Vec<Bytes> },
        RPushX { key: String, values: Vec<Bytes> },
        LPop { key: String },
        RPop { key: String },
        /// LPOP key count — pops up to `count` elements from the list head.
        LPopCount { key: String, count: usize },
        /// RPOP key count — pops up to `count` elements from the list tail.
        RPopCount { key: String, count: usize },
        /// Blocking left-pop. Pops immediately if non-empty, otherwise registers `waiter`.
        BLPop { key: String, waiter: PopWaiter },
        /// Blocking right-pop. Same semantics as [`Self::BLPop`] from the tail.
        BRPop { key: String, waiter: PopWaiter },
        LSet { key: String, index: i64, value: Bytes },
        LTrim { key: String, start: i64, stop: i64 },
        LInsert(Box<LInsertRequest>),
        LRem { key: String, count: i64, value: Bytes },
        /// LMPOP single-key sub-request: pops up to `count` items from one end of a list.
        LmpopSingle { key: String, side: ListSide, count: usize },
        /// LMOVE: atomically pops from `source` and pushes to `destination`.
        LMove { source: String, destination: String, src_side: ListSide, dst_side: ListSide },

        ZAdd { key: String, members: Vec<(f64, String)>, flags: ZAddFlags },
        ZRem { key: String, members: Vec<String> },
        ZIncrBy { key: String, increment: f64, member: String },
        ZPopMin { key: String, count: usize },
        ZPopMax { key: String, count: usize },
        /// Blocking pop of the lowest-scoring member from a sorted set.
        BZPopMin { key: String, waiter: ZPopWaiter },
        /// Blocking pop of the highest-scoring member from a sorted set.
        BZPopMax { key: String, waiter: ZPopWaiter },
        /// ZMPOP single-key sub-request: pops up to `count` items from one end of a sorted set.
        ZmpopSingle { key: String, side: ScoreSide, count: usize },
        /// ZDIFFSTORE destkey numkeys key [key ...] — stores diff result in `dest`.
        ZDiffStore { dest: String, keys: Vec<String> },
        /// ZINTERSTORE destkey numkeys key [key ...] — stores intersection in `dest`.
        ZInterStore { dest: String, keys: Vec<String> },
        /// ZUNIONSTORE destkey numkeys key [key ...] — stores union in `dest`.
        ZUnionStore { dest: String, keys: Vec<String> },

        HSet { key: String, fields: Vec<(String, Bytes)> },
        HDel { key: String, fields: Vec<String> },
        HIncrBy { key: String, field: String, delta: i64 },
        HIncrByFloat { key: String, field: String, delta: f64 },

        SAdd { key: String, members: Vec<String> },
        SRem { key: String, members: Vec<String> },
        SPop { key: String, count: usize },
        SUnionStore { dest: String, keys: Vec<String> },
        SInterStore { dest: String, keys: Vec<String> },
        SDiffStore { dest: String, keys: Vec<String> },
        /// SMOVE — atomically moves `member` between two sets on the same shard.
        SMove { source: String, destination: String, member: String },

        /// PFADD key [element ...].
        PfAdd { key: String, elements: Vec<Bytes> },
        /// Same-shard PFMERGE destkey [sourcekey ...].
        PfMerge { dest: String, sources: Vec<String> },
        /// Merges packed dense HLL registers into `key` on `key`'s shard (cross-shard PFMERGE write step).
        PfMergeRegisters { key: String, registers: Bytes },
        /// Replaces `key`'s HLL registers with packed dense bytes (AOF replay / replication of PFMERGE).
        PfSetRegisters { key: String, registers: Bytes },

        /// Adds a vector to a vector set.
        #[cfg(feature = "vector")]
        VAdd(Box<VAddRequest>),
        /// Adds multiple vectors to a vector set in a single command.
        #[cfg(feature = "vector")]
        VAddBatch(Box<VAddBatchRequest>),
        /// Removes an element from a vector set.
        #[cfg(feature = "vector")]
        VRem { key: String, element: String },

        /// Stores a validated protobuf value.
        #[cfg(feature = "protobuf")]
        ProtoSet(Box<ProtoSetRequest>),
        /// Logs a `ProtoRegister` AOF record (and restores the schema on replay/replicas).
        #[cfg(feature = "protobuf")]
        ProtoRegisterAof { name: String, descriptor: Bytes },
        /// Atomically reads a proto value, sets a field, and writes it back.
        #[cfg(feature = "protobuf")]
        ProtoSetField { key: String, field_path: String, value: String },
        /// Atomically reads a proto value, clears a field, and writes it back.
        #[cfg(feature = "protobuf")]
        ProtoDelField { key: String, field_path: String },
    }
}

/// The shard's response to a [`ShardRequest`].
#[derive(Debug)]
pub enum ShardResponse {
    /// A value (or `None` for a miss / blocked conditional write).
    Value(Option<Value>),
    /// Simple acknowledgement (e.g. `SET`, `RENAME`, `PROTO.SETFIELD`).
    Ok,
    /// Signed integer result (e.g. `INCR`, `DECR`, `BITOP`).
    Integer(i64),
    /// Boolean result (e.g. `DEL`, `EXISTS`, `EXPIRE`, `VADD`).
    Bool(bool),
    /// TTL query result.
    Ttl(TtlResult),
    /// Memory limit reached and eviction policy is `NoEviction`.
    OutOfMemory,
    /// Full stats for a shard (`INFO`), boxed to keep `ShardResponse` small.
    Stats(Box<KeyspaceStats>),
    /// Unsigned length or count result (e.g. `DBSIZE`, `LPUSH`, `ZADD`, `HDEL`, `VADD_BATCH`).
    Len(usize),
    /// Array of bulk values (e.g. `LRANGE`, `SORT`).
    Array(Vec<Bytes>),
    /// The type name of a stored value.
    TypeName(&'static str),
    /// The encoding name of a stored value, or `None` if the key doesn't exist.
    EncodingName(Option<&'static str>),
    /// Float score result (`ZSCORE`, `ZINCRBY`).
    Score(Option<f64>),
    /// Rank result (`ZRANK`, `ZREVRANK`).
    Rank(Option<usize>),
    /// Optional unsigned integer (`MEMORY USAGE`).
    OptionalInt(Option<usize>),
    /// Optional string (`RANDOMKEY`, `PROTO.TYPE`).
    OptionalString(Option<String>),
    /// Scored array of `(member, score)` pairs (`ZRANGE`, `ZPOPMIN`, `ZMPOP`, etc.).
    ScoredArray(Vec<(String, f64)>),
    /// Formatted bulk string result (`INCRBYFLOAT`, `HINCRBYFLOAT`).
    BulkString(String),
    /// Command used against a key holding the wrong kind of value.
    WrongType,
    /// An `"ERR ..."` error message.
    Err(String),
    /// Scan result: next cursor and matching keys.
    Scan { cursor: u64, keys: Vec<String> },
    /// `SSCAN`/`HSCAN`/`ZSCAN` result: next cursor and pre-flattened items.
    CollectionScan { cursor: u64, items: Vec<Bytes> },
    /// `HGETALL` result: all field-value pairs.
    HashFields(Vec<(String, Bytes)>),
    /// `HRANDFIELD` result: field names with optional values.
    HRandFieldResult(Vec<(String, Option<Bytes>)>),
    /// `ZRANDMEMBER` result: member names with optional scores.
    ZRandMemberResult(Vec<(String, Option<f64>)>),
    /// Array of strings (e.g. `HKEYS`, `SMEMBERS`, `SPOP`).
    StringArray(Vec<String>),
    /// Array of integer positions (e.g. `LPOS`).
    IntegerArray(Vec<i64>),
    /// Array of booleans (e.g. `SMISMEMBER`).
    BoolArray(Vec<bool>),
    /// Serialized key dump with remaining TTL and WATCH version (`MIGRATE`/`DUMP`).
    KeyDump {
        data: Vec<u8>,
        ttl_ms: i64,
        version: u64,
    },
    /// In-memory snapshot of the full shard state (for replication).
    ///
    /// `offset` is the shard's replication offset when the snapshot was taken:
    /// the snapshot holds every event up to and including it.
    SnapshotData {
        shard_id: u16,
        offset: u64,
        data: Vec<u8>,
    },
    /// Cooperative point-in-time CoW snapshot stream for chunked full
    /// replication sync.
    ///
    /// `offset` is the shard's settled replication offset at T0; `rx` yields
    /// `Ok(Some(batch))` for entry batches, `Ok(None)` as an explicit clean
    /// end-of-stream sentinel, or `Err(msg)` on abort. Seeing channel closure
    /// before `Ok(None)` also indicates an aborted/truncated stream.
    SnapshotStream {
        shard_id: u16,
        offset: u64,
        rx: mpsc::Receiver<Result<Option<Vec<ember_persistence::snapshot::SnapEntry>>, String>>,
    },
    /// `HMGET` result: array of optional values.
    OptionalArray(Vec<Option<Bytes>>),
    /// `ZMSCORE` result: array of optional scores.
    OptionalScores(Vec<Option<f64>>),
    /// `VSIM` result: nearest neighbors with distances.
    #[cfg(feature = "vector")]
    VSimResult(Vec<(String, f32)>),
    /// `VGET` result: stored vector or `None`.
    #[cfg(feature = "vector")]
    VectorData(Option<Vec<f32>>),
    /// `VINFO` result: vector set metadata.
    #[cfg(feature = "vector")]
    VectorInfo(Option<Vec<(String, String)>>),
    /// `PROTO.GET` result: boxed `(type_name, data, remaining_ttl)` or `None`.
    #[cfg(feature = "protobuf")]
    ProtoValue(Option<Box<(String, Bytes, Option<Duration>)>>),
    /// Key version for `WATCH` optimistic locking.
    Version(u64),
}

/// Internal channel message delivered to a shard task.
///
/// `Batch` bundles pipelined commands targeting the same shard into one slot.
/// `SingleReusable` avoids per-command `oneshot` allocation on the P=1 path.
#[derive(Debug)]
pub(super) enum ShardMessage {
    /// A single request with a one-shot reply channel.
    Single {
        request: ShardRequest,
        reply: oneshot::Sender<ShardResponse>,
    },
    /// A single request using a caller-owned reusable mpsc reply channel.
    SingleReusable {
        request: ShardRequest,
        reply: mpsc::Sender<ShardResponse>,
    },
    /// Multiple requests batched into a single channel send.
    Batch(Vec<(ShardRequest, oneshot::Sender<ShardResponse>)>),
}
