//! Command attribute methods — name, write classification, ACL categories.
//!
//! Separated from the enum definition for readability. Each method is a
//! simple match over all variants.

use std::collections::HashSet;
use std::sync::OnceLock;

use bytes::Bytes;

use super::Command;

/// ACL category bits, as returned by [`Command::acl_categories`].
pub mod category {
    pub const READ: u64 = 1 << 0;
    pub const WRITE: u64 = 1 << 1;
    pub const STRING: u64 = 1 << 2;
    pub const LIST: u64 = 1 << 3;
    pub const SET: u64 = 1 << 4;
    pub const SORTEDSET: u64 = 1 << 5;
    pub const HASH: u64 = 1 << 6;
    pub const KEYSPACE: u64 = 1 << 7;
    pub const SERVER: u64 = 1 << 8;
    pub const CONNECTION: u64 = 1 << 9;
    pub const TRANSACTION: u64 = 1 << 10;
    pub const PUBSUB: u64 = 1 << 11;
    pub const FAST: u64 = 1 << 12;
    pub const SLOW: u64 = 1 << 13;
    pub const ADMIN: u64 = 1 << 14;
    pub const DANGEROUS: u64 = 1 << 15;
    pub const CLUSTER: u64 = 1 << 16;
    pub const HYPERLOGLOG: u64 = 1 << 17;
}

impl Command {
    /// Returns the lowercase command name as a static string.
    ///
    /// Used for metrics labels and slow log entries. Zero allocation —
    /// returns a `&'static str` for every known variant.
    ///
    /// The match is explicit rather than derive-generated: a proc macro would
    /// obscure the string mappings, which are the thing most worth seeing at
    /// a glance when auditing command names.
    pub fn command_name(&self) -> &'static str {
        match self {
            // connection
            Command::Ping(_) => "ping",
            Command::Echo(_) => "echo",
            Command::Auth { .. } => "auth",
            Command::Quit => "quit",
            Command::Monitor => "monitor",
            Command::ClientId => "client",
            Command::ClientSetName { .. } => "client",
            Command::ClientGetName => "client",
            Command::ClientList => "client",
            Command::ClientKill { .. } => "client",

            // strings
            Command::Get { .. } => "get",
            Command::Set { .. } => "set",
            Command::MGet { .. } => "mget",
            Command::MSet { .. } => "mset",
            Command::MSetNx { .. } => "msetnx",
            Command::GetSet { .. } => "getset",
            Command::GetDel { .. } => "getdel",
            Command::GetEx { .. } => "getex",
            Command::Incr { .. } => "incr",
            Command::Decr { .. } => "decr",
            Command::IncrBy { .. } => "incrby",
            Command::DecrBy { .. } => "decrby",
            Command::IncrByFloat { .. } => "incrbyfloat",
            Command::Append { .. } => "append",
            Command::Strlen { .. } => "strlen",
            Command::GetRange { .. } => "getrange",
            Command::SetRange { .. } => "setrange",

            // bitmaps
            Command::GetBit { .. } => "getbit",
            Command::SetBit { .. } => "setbit",
            Command::BitCount { .. } => "bitcount",
            Command::BitPos { .. } => "bitpos",
            Command::BitOp { .. } => "bitop",

            // key lifecycle
            Command::Del { .. } => "del",
            Command::Unlink { .. } => "unlink",
            Command::Exists { .. } => "exists",
            Command::Rename { .. } => "rename",
            Command::RenameNx { .. } => "renamenx",
            Command::Copy { .. } => "copy",
            Command::ObjectEncoding { .. } => "object",
            Command::ObjectRefcount { .. } => "object",
            Command::Keys { .. } => "keys",
            Command::RandomKey => "randomkey",
            Command::Touch { .. } => "touch",
            Command::Sort { .. } => "sort",
            Command::Scan { .. } => "scan",
            Command::SScan { .. } => "sscan",
            Command::HScan { .. } => "hscan",
            Command::ZScan { .. } => "zscan",
            Command::Type { .. } => "type",
            Command::Expire { .. } => "expire",
            Command::Expireat { .. } => "expireat",
            Command::Ttl { .. } => "ttl",
            Command::Persist { .. } => "persist",
            Command::Pttl { .. } => "pttl",
            Command::Pexpire { .. } => "pexpire",
            Command::Pexpireat { .. } => "pexpireat",
            Command::Expiretime { .. } => "expiretime",
            Command::Pexpiretime { .. } => "pexpiretime",

            // server
            Command::DbSize => "dbsize",
            Command::Info { .. } => "info",
            Command::Time => "time",
            Command::LastSave => "lastsave",
            Command::Role => "role",
            Command::Wait { .. } => "wait",
            Command::BgSave => "bgsave",
            Command::BgRewriteAof => "bgrewriteaof",
            Command::FlushDb { .. } => "flushdb",
            Command::FlushAll { .. } => "flushall",
            Command::MemoryUsage { .. } => "memory",
            Command::ConfigGet { .. } => "config",
            Command::ConfigSet { .. } => "config",
            Command::ConfigRewrite => "config",
            Command::Command { .. } => "command",
            Command::Multi => "multi",
            Command::Exec => "exec",
            Command::Discard => "discard",
            Command::Watch { .. } => "watch",
            Command::Unwatch => "unwatch",

            // list
            Command::LPush { .. } => "lpush",
            Command::LPushX { .. } => "lpushx",
            Command::RPush { .. } => "rpush",
            Command::RPushX { .. } => "rpushx",
            Command::LPop { .. } => "lpop",
            Command::RPop { .. } => "rpop",
            Command::LRange { .. } => "lrange",
            Command::LLen { .. } => "llen",
            Command::BLPop { .. } => "blpop",
            Command::BRPop { .. } => "brpop",
            Command::LIndex { .. } => "lindex",
            Command::LSet { .. } => "lset",
            Command::LTrim { .. } => "ltrim",
            Command::LInsert { .. } => "linsert",
            Command::LRem { .. } => "lrem",
            Command::LPos { .. } => "lpos",
            Command::LMove { .. } => "lmove",
            Command::Lmpop { .. } => "lmpop",

            // sorted set
            Command::ZAdd { .. } => "zadd",
            Command::ZRem { .. } => "zrem",
            Command::ZScore { .. } => "zscore",
            Command::ZMScore { .. } => "zmscore",
            Command::ZRank { .. } => "zrank",
            Command::ZRevRank { .. } => "zrevrank",
            Command::ZCard { .. } => "zcard",
            Command::ZRange { .. } => "zrange",
            Command::ZRevRange { .. } => "zrevrange",
            Command::ZCount { .. } => "zcount",
            Command::ZIncrBy { .. } => "zincrby",
            Command::ZRangeByScore { .. } => "zrangebyscore",
            Command::ZRevRangeByScore { .. } => "zrevrangebyscore",
            Command::ZRangeByLex { .. } => "zrangebylex",
            Command::ZLexCount { .. } => "zlexcount",
            Command::ZPopMin { .. } => "zpopmin",
            Command::ZPopMax { .. } => "zpopmax",
            Command::BZPopMin { .. } => "bzpopmin",
            Command::BZPopMax { .. } => "bzpopmax",
            Command::Zmpop { .. } => "zmpop",
            Command::ZDiff { .. } => "zdiff",
            Command::ZInter { .. } => "zinter",
            Command::ZUnion { .. } => "zunion",
            Command::ZDiffStore { .. } => "zdiffstore",
            Command::ZInterStore { .. } => "zinterstore",
            Command::ZUnionStore { .. } => "zunionstore",
            Command::ZRandMember { .. } => "zrandmember",

            // hash
            Command::HSet { .. } => "hset",
            Command::HMSet { .. } => "hmset",
            Command::HGet { .. } => "hget",
            Command::HGetAll { .. } => "hgetall",
            Command::HDel { .. } => "hdel",
            Command::HExists { .. } => "hexists",
            Command::HLen { .. } => "hlen",
            Command::HIncrBy { .. } => "hincrby",
            Command::HIncrByFloat { .. } => "hincrbyfloat",
            Command::HKeys { .. } => "hkeys",
            Command::HVals { .. } => "hvals",
            Command::HMGet { .. } => "hmget",
            Command::HRandField { .. } => "hrandfield",

            // set
            Command::SAdd { .. } => "sadd",
            Command::SRem { .. } => "srem",
            Command::SMembers { .. } => "smembers",
            Command::SIsMember { .. } => "sismember",
            Command::SCard { .. } => "scard",
            Command::SUnion { .. } => "sunion",
            Command::SInter { .. } => "sinter",
            Command::SDiff { .. } => "sdiff",
            Command::SUnionStore { .. } => "sunionstore",
            Command::SInterStore { .. } => "sinterstore",
            Command::SDiffStore { .. } => "sdiffstore",
            Command::SRandMember { .. } => "srandmember",
            Command::SPop { .. } => "spop",
            Command::SMisMember { .. } => "smismember",
            Command::SMove { .. } => "smove",
            Command::SInterCard { .. } => "sintercard",

            // hyperloglog
            Command::PfAdd { .. } => "pfadd",
            Command::PfCount { .. } => "pfcount",
            Command::PfMerge { .. } => "pfmerge",

            // cluster
            Command::ClusterInfo => "cluster_info",
            Command::ClusterNodes => "cluster_nodes",
            Command::ClusterSlots => "cluster_slots",
            Command::ClusterKeySlot { .. } => "cluster_keyslot",
            Command::ClusterMyId => "cluster_myid",
            Command::ClusterSetSlotImporting { .. } => "cluster_setslot",
            Command::ClusterSetSlotMigrating { .. } => "cluster_setslot",
            Command::ClusterSetSlotNode { .. } => "cluster_setslot",
            Command::ClusterSetSlotStable { .. } => "cluster_setslot",
            Command::ClusterMeet { .. } => "cluster_meet",
            Command::ClusterAddSlots { .. } => "cluster_addslots",
            Command::ClusterAddSlotsRange { .. } => "cluster_addslotsrange",
            Command::ClusterDelSlots { .. } => "cluster_delslots",
            Command::ClusterForget { .. } => "cluster_forget",
            Command::ClusterReplicate { .. } => "cluster_replicate",
            Command::ClusterReplicas { .. } => "cluster_replicas",
            Command::ClusterFailover { .. } => "cluster_failover",
            Command::ClusterCountKeysInSlot { .. } => "cluster_countkeysinslot",
            Command::ClusterGetKeysInSlot { .. } => "cluster_getkeysinslot",
            Command::Migrate { .. } => "migrate",
            Command::Restore { .. } => "restore",
            Command::Asking => "asking",

            // slow log
            Command::SlowLogGet { .. } => "slowlog",
            Command::SlowLogLen => "slowlog",
            Command::SlowLogReset => "slowlog",

            // pub/sub
            Command::Subscribe { .. } => "subscribe",
            Command::Unsubscribe { .. } => "unsubscribe",
            Command::PSubscribe { .. } => "psubscribe",
            Command::PUnsubscribe { .. } => "punsubscribe",
            Command::Publish { .. } => "publish",
            Command::PubSubChannels { .. } => "pubsub",
            Command::PubSubNumSub { .. } => "pubsub",
            Command::PubSubNumPat => "pubsub",

            // vector
            Command::VAdd { .. } => "vadd",
            Command::VAddBatch { .. } => "vadd_batch",
            Command::VSim { .. } => "vsim",
            Command::VRem { .. } => "vrem",
            Command::VGet { .. } => "vget",
            Command::VCard { .. } => "vcard",
            Command::VDim { .. } => "vdim",
            Command::VInfo { .. } => "vinfo",

            // protobuf
            Command::ProtoRegister { .. } => "proto.register",
            Command::ProtoSet { .. } => "proto.set",
            Command::ProtoGet { .. } => "proto.get",
            Command::ProtoType { .. } => "proto.type",
            Command::ProtoSchemas => "proto.schemas",
            Command::ProtoDescribe { .. } => "proto.describe",
            Command::ProtoGetField { .. } => "proto.getfield",
            Command::ProtoSetField { .. } => "proto.setfield",
            Command::ProtoDelField { .. } => "proto.delfield",
            Command::ProtoScan { .. } => "proto.scan",
            Command::ProtoFind { .. } => "proto.find",

            // acl
            Command::AclWhoAmI
            | Command::AclList
            | Command::AclUsers
            | Command::AclGetUser { .. }
            | Command::AclDelUser { .. }
            | Command::AclSetUser { .. }
            | Command::AclCat { .. }
            | Command::AclLog { .. }
            | Command::AclSave
            | Command::AclLoad => "acl",

            Command::Unknown(_) => "unknown",
        }
    }

    /// Returns the canonical lowercase ACL command name, using Redis's
    /// `command|subcommand` form for subcommand variants.
    ///
    /// Top-level commands delegate to [`Self::command_name`]. Unlike
    /// [`Self::command_name`] (which groups subcommands under their parent for
    /// metrics and slowlog labels, or uses `cluster_*` underscores), this
    /// distinguishes individual subcommands for ACL enforcement.
    pub fn acl_name(&self) -> &'static str {
        match self {
            // acl
            Command::AclWhoAmI => "acl|whoami",
            Command::AclList => "acl|list",
            Command::AclUsers => "acl|users",
            Command::AclGetUser { .. } => "acl|getuser",
            Command::AclSetUser { .. } => "acl|setuser",
            Command::AclDelUser { .. } => "acl|deluser",
            Command::AclCat { .. } => "acl|cat",
            Command::AclLog { .. } => "acl|log",
            Command::AclSave => "acl|save",
            Command::AclLoad => "acl|load",

            // config
            Command::ConfigGet { .. } => "config|get",
            Command::ConfigSet { .. } => "config|set",
            Command::ConfigRewrite => "config|rewrite",

            // client
            Command::ClientId => "client|id",
            Command::ClientGetName => "client|getname",
            Command::ClientSetName { .. } => "client|setname",
            Command::ClientList => "client|list",
            Command::ClientKill { .. } => "client|kill",

            // slowlog
            Command::SlowLogGet { .. } => "slowlog|get",
            Command::SlowLogLen => "slowlog|len",
            Command::SlowLogReset => "slowlog|reset",

            // cluster
            Command::ClusterInfo => "cluster|info",
            Command::ClusterNodes => "cluster|nodes",
            Command::ClusterSlots => "cluster|slots",
            Command::ClusterKeySlot { .. } => "cluster|keyslot",
            Command::ClusterMyId => "cluster|myid",
            Command::ClusterMeet { .. } => "cluster|meet",
            Command::ClusterAddSlots { .. } => "cluster|addslots",
            Command::ClusterAddSlotsRange { .. } => "cluster|addslotsrange",
            Command::ClusterDelSlots { .. } => "cluster|delslots",
            Command::ClusterForget { .. } => "cluster|forget",
            Command::ClusterSetSlotImporting { .. }
            | Command::ClusterSetSlotMigrating { .. }
            | Command::ClusterSetSlotNode { .. }
            | Command::ClusterSetSlotStable { .. } => "cluster|setslot",
            Command::ClusterReplicate { .. } => "cluster|replicate",
            Command::ClusterReplicas { .. } => "cluster|replicas",
            Command::ClusterFailover { .. } => "cluster|failover",
            Command::ClusterCountKeysInSlot { .. } => "cluster|countkeysinslot",
            Command::ClusterGetKeysInSlot { .. } => "cluster|getkeysinslot",

            // pub/sub
            Command::PubSubChannels { .. } => "pubsub|channels",
            Command::PubSubNumSub { .. } => "pubsub|numsub",
            Command::PubSubNumPat => "pubsub|numpat",

            // object
            Command::ObjectEncoding { .. } => "object|encoding",
            Command::ObjectRefcount { .. } => "object|refcount",

            // memory
            Command::MemoryUsage { .. } => "memory|usage",

            // command
            Command::Command { subcommand, .. } => match subcommand.as_deref() {
                Some(sub) if sub.eq_ignore_ascii_case("COUNT") => "command|count",
                Some(sub) if sub.eq_ignore_ascii_case("INFO") => "command|info",
                Some(sub) if sub.eq_ignore_ascii_case("DOCS") => "command|docs",
                Some(sub) if sub.eq_ignore_ascii_case("LIST") => "command|list",
                Some(sub) if sub.eq_ignore_ascii_case("GETKEYS") => "command|getkeys",
                _ => "command",
            },

            // top-level commands
            _ => self.command_name(),
        }
    }

    /// Returns `true` if this command writes to the keyspace.
    ///
    /// A command is a write when its ACL categories include `write`.
    /// Replicas redirect these to the primary with MOVED, and a failover
    /// pause rejects them. SORT is a write only with STORE. EXEC counts as a
    /// write so that a pause rejects the whole transaction rather than only
    /// the writes inside it.
    pub fn is_write(&self) -> bool {
        match self {
            Command::Sort { store, .. } => store.is_some(),
            Command::Exec => true,
            _ => self.acl_categories() & category::WRITE != 0,
        }
    }

    /// Returns the ACL category bitmask for this command.
    ///
    /// Each bit is one of the constants in [`category`]. The permission check
    /// compares this mask with the categories a user may run. As in Redis,
    /// every admin command is also dangerous.
    pub fn acl_categories(&self) -> u64 {
        use category::{
            ADMIN, CLUSTER, CONNECTION, DANGEROUS, FAST, HASH, HYPERLOGLOG, KEYSPACE, LIST, PUBSUB,
            READ, SERVER, SET, SLOW, SORTEDSET, STRING, TRANSACTION, WRITE,
        };

        let categories = match self {
            // connection
            Command::Ping(_)
            | Command::Echo(_)
            | Command::Auth { .. }
            | Command::Quit
            | Command::AclWhoAmI => CONNECTION | FAST,
            Command::ClientId | Command::ClientGetName | Command::ClientSetName { .. } => {
                CONNECTION | SLOW
            }
            Command::ClientList | Command::ClientKill { .. } | Command::Monitor => {
                CONNECTION | ADMIN | SLOW
            }

            // string — reads
            Command::Get { .. }
            | Command::MGet { .. }
            | Command::Strlen { .. }
            | Command::GetRange { .. }
            | Command::GetBit { .. }
            | Command::BitCount { .. }
            | Command::BitPos { .. } => READ | STRING | FAST,

            // string — writes
            Command::Set { .. }
            | Command::MSet { .. }
            | Command::MSetNx { .. }
            | Command::GetSet { .. }
            | Command::Append { .. }
            | Command::SetRange { .. }
            | Command::SetBit { .. }
            | Command::BitOp { .. } => WRITE | STRING | SLOW,
            Command::Incr { .. }
            | Command::Decr { .. }
            | Command::IncrBy { .. }
            | Command::DecrBy { .. }
            | Command::IncrByFloat { .. }
            | Command::GetDel { .. }
            | Command::GetEx { .. } => WRITE | STRING | FAST,

            // keyspace — reads
            Command::Exists { .. }
            | Command::Type { .. }
            | Command::Touch { .. }
            | Command::RandomKey
            | Command::Ttl { .. }
            | Command::Pttl { .. }
            | Command::Expiretime { .. }
            | Command::Pexpiretime { .. }
            | Command::ObjectEncoding { .. }
            | Command::ObjectRefcount { .. } => READ | KEYSPACE | FAST,
            Command::Keys { .. } => READ | KEYSPACE | DANGEROUS | SLOW,
            Command::Sort { .. } => WRITE | SET | SORTEDSET | LIST | SLOW,
            Command::Scan { .. }
            | Command::SScan { .. }
            | Command::HScan { .. }
            | Command::ZScan { .. }
            | Command::MemoryUsage { .. } => READ | KEYSPACE | SLOW,

            // keyspace — writes
            Command::Del { .. }
            | Command::Unlink { .. }
            | Command::Expire { .. }
            | Command::Expireat { .. }
            | Command::Pexpire { .. }
            | Command::Pexpireat { .. }
            | Command::Persist { .. } => WRITE | KEYSPACE | FAST,
            Command::Rename { .. } | Command::RenameNx { .. } | Command::Copy { .. } => {
                WRITE | KEYSPACE | SLOW
            }

            // list — reads
            Command::LRange { .. } | Command::LLen { .. } | Command::LPos { .. } => {
                READ | LIST | SLOW
            }
            Command::LIndex { .. } => READ | LIST | FAST,

            // list — writes
            Command::LPush { .. }
            | Command::LPushX { .. }
            | Command::RPush { .. }
            | Command::RPushX { .. }
            | Command::LPop { .. }
            | Command::RPop { .. }
            | Command::LSet { .. }
            | Command::LMove { .. } => WRITE | LIST | FAST,
            Command::LTrim { .. }
            | Command::LInsert { .. }
            | Command::LRem { .. }
            | Command::BLPop { .. }
            | Command::BRPop { .. }
            | Command::Lmpop { .. } => WRITE | LIST | SLOW,

            // sorted set — reads
            Command::ZScore { .. }
            | Command::ZMScore { .. }
            | Command::ZRank { .. }
            | Command::ZRevRank { .. }
            | Command::ZCard { .. }
            | Command::ZCount { .. }
            | Command::ZLexCount { .. } => READ | SORTEDSET | FAST,
            Command::ZRange { .. }
            | Command::ZRevRange { .. }
            | Command::ZRangeByScore { .. }
            | Command::ZRevRangeByScore { .. }
            | Command::ZRangeByLex { .. }
            | Command::ZDiff { .. }
            | Command::ZInter { .. }
            | Command::ZUnion { .. }
            | Command::ZRandMember { .. } => READ | SORTEDSET | SLOW,

            // sorted set — writes
            Command::ZAdd { .. }
            | Command::ZRem { .. }
            | Command::ZIncrBy { .. }
            | Command::ZPopMin { .. }
            | Command::ZPopMax { .. }
            | Command::BZPopMin { .. }
            | Command::BZPopMax { .. }
            | Command::Zmpop { .. }
            | Command::ZDiffStore { .. }
            | Command::ZInterStore { .. }
            | Command::ZUnionStore { .. } => WRITE | SORTEDSET | SLOW,

            // hash — reads
            Command::HGet { .. } | Command::HExists { .. } | Command::HLen { .. } => {
                READ | HASH | FAST
            }
            Command::HGetAll { .. }
            | Command::HKeys { .. }
            | Command::HVals { .. }
            | Command::HMGet { .. }
            | Command::HRandField { .. } => READ | HASH | SLOW,

            // hash — writes
            Command::HSet { .. }
            | Command::HMSet { .. }
            | Command::HDel { .. }
            | Command::HIncrBy { .. }
            | Command::HIncrByFloat { .. } => WRITE | HASH | FAST,

            // set — reads
            Command::SIsMember { .. } | Command::SCard { .. } | Command::SMisMember { .. } => {
                READ | SET | FAST
            }
            Command::SMembers { .. }
            | Command::SRandMember { .. }
            | Command::SUnion { .. }
            | Command::SInter { .. }
            | Command::SDiff { .. }
            | Command::SInterCard { .. } => READ | SET | SLOW,

            // set — writes
            Command::SAdd { .. }
            | Command::SRem { .. }
            | Command::SPop { .. }
            | Command::SMove { .. } => WRITE | SET | FAST,
            Command::SUnionStore { .. }
            | Command::SInterStore { .. }
            | Command::SDiffStore { .. } => WRITE | SET | SLOW,

            // hyperloglog
            Command::PfAdd { .. } => WRITE | HYPERLOGLOG | FAST,
            Command::PfCount { .. } => READ | HYPERLOGLOG | SLOW,
            Command::PfMerge { .. } => WRITE | HYPERLOGLOG | SLOW,

            // server & ACL
            Command::DbSize => SERVER | KEYSPACE | READ | FAST,
            Command::Info { .. } | Command::AclCat { .. } | Command::Command { .. } => {
                SERVER | SLOW
            }
            Command::Time | Command::LastSave | Command::Role | Command::Wait { .. } => {
                SERVER | FAST
            }
            Command::BgSave
            | Command::BgRewriteAof
            | Command::ConfigGet { .. }
            | Command::ConfigSet { .. }
            | Command::ConfigRewrite
            | Command::SlowLogGet { .. }
            | Command::SlowLogLen
            | Command::SlowLogReset
            | Command::AclList
            | Command::AclUsers
            | Command::AclGetUser { .. }
            | Command::AclSetUser { .. }
            | Command::AclDelUser { .. }
            | Command::AclLog { .. }
            | Command::AclSave
            | Command::AclLoad => SERVER | ADMIN | SLOW,
            Command::FlushDb { .. } | Command::FlushAll { .. } => KEYSPACE | WRITE | ADMIN | SLOW,

            // transactions
            Command::Multi
            | Command::Exec
            | Command::Discard
            | Command::Watch { .. }
            | Command::Unwatch => TRANSACTION | FAST,

            // cluster
            Command::ClusterInfo
            | Command::ClusterNodes
            | Command::ClusterSlots
            | Command::ClusterKeySlot { .. }
            | Command::ClusterMyId
            | Command::ClusterReplicas { .. } => CLUSTER | SLOW,
            Command::ClusterSetSlotImporting { .. }
            | Command::ClusterSetSlotMigrating { .. }
            | Command::ClusterSetSlotNode { .. }
            | Command::ClusterSetSlotStable { .. }
            | Command::ClusterMeet { .. }
            | Command::ClusterAddSlots { .. }
            | Command::ClusterAddSlotsRange { .. }
            | Command::ClusterDelSlots { .. }
            | Command::ClusterForget { .. }
            | Command::ClusterReplicate { .. }
            | Command::ClusterFailover { .. }
            | Command::ClusterCountKeysInSlot { .. }
            | Command::ClusterGetKeysInSlot { .. } => CLUSTER | ADMIN | SLOW,
            Command::Migrate { .. } | Command::Restore { .. } => {
                CLUSTER | KEYSPACE | WRITE | ADMIN | SLOW
            }
            Command::Asking => CLUSTER | FAST,

            // pub/sub
            Command::Subscribe { .. }
            | Command::Unsubscribe { .. }
            | Command::PSubscribe { .. }
            | Command::PUnsubscribe { .. }
            | Command::PubSubChannels { .. }
            | Command::PubSubNumSub { .. }
            | Command::PubSubNumPat => PUBSUB | SLOW,
            Command::Publish { .. } => PUBSUB | FAST,

            // vector
            Command::VAdd { .. } | Command::VAddBatch { .. } | Command::VRem { .. } => WRITE | SLOW,
            Command::VSim { .. }
            | Command::VGet { .. }
            | Command::VCard { .. }
            | Command::VDim { .. }
            | Command::VInfo { .. } => READ | SLOW,

            // protobuf
            Command::ProtoRegister { .. } => WRITE | ADMIN | SERVER | SLOW,
            Command::ProtoSet { .. }
            | Command::ProtoSetField { .. }
            | Command::ProtoDelField { .. } => WRITE | STRING | SLOW,
            Command::ProtoGet { .. }
            | Command::ProtoType { .. }
            | Command::ProtoSchemas
            | Command::ProtoDescribe { .. }
            | Command::ProtoGetField { .. }
            | Command::ProtoScan { .. }
            | Command::ProtoFind { .. } => READ | STRING | SLOW,

            Command::Unknown(_) => 0,
        };
        if categories & ADMIN != 0 {
            categories | DANGEROUS
        } else {
            categories
        }
    }

    /// Returns every key this command reads or writes, in argument order.
    ///
    /// ACL key patterns and cluster slot checks both use this list. The
    /// match has no wildcard arm, so a new command does not compile until
    /// its keys are listed here.
    pub fn keys(&self) -> CommandKeys<'_> {
        match self {
            Command::Get { key, .. }
            | Command::Set { key, .. }
            | Command::Incr { key, .. }
            | Command::Decr { key, .. }
            | Command::IncrBy { key, .. }
            | Command::DecrBy { key, .. }
            | Command::IncrByFloat { key, .. }
            | Command::Append { key, .. }
            | Command::Strlen { key, .. }
            | Command::GetRange { key, .. }
            | Command::SetRange { key, .. }
            | Command::GetBit { key, .. }
            | Command::SetBit { key, .. }
            | Command::BitCount { key, .. }
            | Command::BitPos { key, .. }
            | Command::GetSet { key, .. }
            | Command::Expire { key, .. }
            | Command::Expireat { key, .. }
            | Command::Ttl { key, .. }
            | Command::Persist { key, .. }
            | Command::Pttl { key, .. }
            | Command::Pexpire { key, .. }
            | Command::Pexpireat { key, .. }
            | Command::MemoryUsage { key, .. }
            | Command::SScan { key, .. }
            | Command::HScan { key, .. }
            | Command::ZScan { key, .. }
            | Command::LPush { key, .. }
            | Command::LPushX { key, .. }
            | Command::RPush { key, .. }
            | Command::RPushX { key, .. }
            | Command::LPop { key, .. }
            | Command::RPop { key, .. }
            | Command::LRange { key, .. }
            | Command::LLen { key, .. }
            | Command::LIndex { key, .. }
            | Command::LSet { key, .. }
            | Command::LTrim { key, .. }
            | Command::LInsert { key, .. }
            | Command::LRem { key, .. }
            | Command::LPos { key, .. }
            | Command::GetDel { key, .. }
            | Command::GetEx { key, .. }
            | Command::Type { key, .. }
            | Command::ZAdd { key, .. }
            | Command::ZRem { key, .. }
            | Command::ZScore { key, .. }
            | Command::ZMScore { key, .. }
            | Command::ZRank { key, .. }
            | Command::ZCard { key, .. }
            | Command::ZRange { key, .. }
            | Command::ZRevRange { key, .. }
            | Command::ZRevRank { key, .. }
            | Command::ZCount { key, .. }
            | Command::ZIncrBy { key, .. }
            | Command::ZRangeByScore { key, .. }
            | Command::ZRevRangeByScore { key, .. }
            | Command::ZRangeByLex { key, .. }
            | Command::ZLexCount { key, .. }
            | Command::ZPopMin { key, .. }
            | Command::ZPopMax { key, .. }
            | Command::HSet { key, .. }
            | Command::HMSet { key, .. }
            | Command::HGet { key, .. }
            | Command::HGetAll { key, .. }
            | Command::HDel { key, .. }
            | Command::HExists { key, .. }
            | Command::HLen { key, .. }
            | Command::HIncrBy { key, .. }
            | Command::HKeys { key, .. }
            | Command::HVals { key, .. }
            | Command::HMGet { key, .. }
            | Command::HRandField { key, .. }
            | Command::SAdd { key, .. }
            | Command::SRem { key, .. }
            | Command::SMembers { key, .. }
            | Command::SIsMember { key, .. }
            | Command::SCard { key, .. }
            | Command::SRandMember { key, .. }
            | Command::ZRandMember { key, .. }
            | Command::SPop { key, .. }
            | Command::SMisMember { key, .. }
            | Command::Expiretime { key, .. }
            | Command::Pexpiretime { key, .. }
            | Command::Migrate { key, .. }
            | Command::Restore { key, .. }
            | Command::VAdd { key, .. }
            | Command::VAddBatch { key, .. }
            | Command::VSim { key, .. }
            | Command::VRem { key, .. }
            | Command::VGet { key, .. }
            | Command::VCard { key, .. }
            | Command::VDim { key, .. }
            | Command::VInfo { key, .. }
            | Command::ProtoSet { key, .. }
            | Command::ProtoGet { key, .. }
            | Command::ProtoType { key, .. }
            | Command::ProtoGetField { key, .. }
            | Command::ProtoSetField { key, .. }
            | Command::ProtoDelField { key, .. }
            | Command::ObjectEncoding { key, .. }
            | Command::ObjectRefcount { key, .. }
            | Command::HIncrByFloat { key, .. }
            | Command::PfAdd { key, .. } => CommandKeys::one(key),
            Command::Del { keys, .. }
            | Command::Unlink { keys, .. }
            | Command::Exists { keys, .. }
            | Command::MGet { keys, .. }
            | Command::BLPop { keys, .. }
            | Command::BRPop { keys, .. }
            | Command::BZPopMin { keys, .. }
            | Command::BZPopMax { keys, .. }
            | Command::ZDiff { keys, .. }
            | Command::ZInter { keys, .. }
            | Command::ZUnion { keys, .. }
            | Command::Lmpop { keys, .. }
            | Command::Zmpop { keys, .. }
            | Command::SUnion { keys, .. }
            | Command::SInter { keys, .. }
            | Command::SDiff { keys, .. }
            | Command::SInterCard { keys, .. }
            | Command::Watch { keys, .. }
            | Command::Touch { keys, .. }
            | Command::PfCount { keys, .. } => CommandKeys::list(keys),
            Command::BitOp { dest, keys, .. }
            | Command::ZDiffStore { dest, keys, .. }
            | Command::ZInterStore { dest, keys, .. }
            | Command::ZUnionStore { dest, keys, .. }
            | Command::SUnionStore { dest, keys, .. }
            | Command::SInterStore { dest, keys, .. }
            | Command::SDiffStore { dest, keys, .. } => CommandKeys::dest_and(dest, keys),
            Command::PfMerge { dest, sources } => CommandKeys::dest_and(dest, sources),
            Command::MSet { pairs } | Command::MSetNx { pairs } => CommandKeys::pairs(pairs),
            Command::Rename { key, newkey } | Command::RenameNx { key, newkey } => {
                CommandKeys::two(key, newkey)
            }
            Command::LMove {
                source,
                destination,
                ..
            }
            | Command::SMove {
                source,
                destination,
                ..
            }
            | Command::Copy {
                source,
                destination,
                ..
            } => CommandKeys::two(source, destination),
            Command::Sort { key, store, .. } => CommandKeys {
                first: Some(key),
                last: store.as_deref(),
                ..CommandKeys::default()
            },
            Command::Ping(_)
            | Command::Echo(_)
            | Command::Keys { .. }
            | Command::DbSize
            | Command::Info { .. }
            | Command::BgSave
            | Command::BgRewriteAof
            | Command::FlushDb { .. }
            | Command::FlushAll { .. }
            | Command::ConfigGet { .. }
            | Command::ConfigSet { .. }
            | Command::ConfigRewrite
            | Command::Multi
            | Command::Exec
            | Command::Discard
            | Command::Scan { .. }
            | Command::ClusterInfo
            | Command::ClusterNodes
            | Command::ClusterSlots
            | Command::ClusterKeySlot { .. }
            | Command::ClusterMyId
            | Command::ClusterSetSlotImporting { .. }
            | Command::ClusterSetSlotMigrating { .. }
            | Command::ClusterSetSlotNode { .. }
            | Command::ClusterSetSlotStable { .. }
            | Command::ClusterMeet { .. }
            | Command::ClusterAddSlots { .. }
            | Command::ClusterAddSlotsRange { .. }
            | Command::ClusterDelSlots { .. }
            | Command::ClusterForget { .. }
            | Command::ClusterReplicate { .. }
            | Command::ClusterReplicas { .. }
            | Command::ClusterFailover { .. }
            | Command::ClusterCountKeysInSlot { .. }
            | Command::ClusterGetKeysInSlot { .. }
            | Command::Asking
            | Command::SlowLogGet { .. }
            | Command::SlowLogLen
            | Command::SlowLogReset
            | Command::Subscribe { .. }
            | Command::Unsubscribe { .. }
            | Command::PSubscribe { .. }
            | Command::PUnsubscribe { .. }
            | Command::Publish { .. }
            | Command::PubSubChannels { .. }
            | Command::PubSubNumSub { .. }
            | Command::PubSubNumPat
            | Command::ProtoRegister { .. }
            | Command::ProtoSchemas
            | Command::ProtoDescribe { .. }
            | Command::ProtoScan { .. }
            | Command::ProtoFind { .. }
            | Command::ClientId
            | Command::ClientSetName { .. }
            | Command::ClientGetName
            | Command::ClientList
            | Command::ClientKill { .. }
            | Command::Auth { .. }
            | Command::AclWhoAmI
            | Command::AclList
            | Command::AclUsers
            | Command::AclGetUser { .. }
            | Command::AclDelUser { .. }
            | Command::AclSetUser { .. }
            | Command::AclCat { .. }
            | Command::AclLog { .. }
            | Command::AclSave
            | Command::AclLoad
            | Command::Unwatch
            | Command::Time
            | Command::LastSave
            | Command::Role
            | Command::Wait { .. }
            | Command::Quit
            | Command::Monitor
            | Command::RandomKey
            | Command::Command { .. }
            | Command::Unknown(_) => CommandKeys::default(),
        }
    }

    /// Returns the first key of this command, if it has any.
    ///
    /// Used to calculate the hash slot for MOVED redirects on replicas.
    pub fn primary_key(&self) -> Option<&str> {
        self.keys().iter().next()
    }
}

/// The keys of a [`Command`], borrowed from its fields.
///
/// Every command's keys fit this shape: an optional key, a list of keys,
/// a list of key/value pairs, and an optional trailing key. Keeping the
/// parts separate lets [`Command::keys`] avoid allocating.
#[derive(Debug, Clone, Copy, Default)]
pub struct CommandKeys<'a> {
    first: Option<&'a str>,
    list: &'a [String],
    pairs: &'a [(String, Bytes)],
    last: Option<&'a str>,
}

impl<'a> CommandKeys<'a> {
    fn one(key: &'a str) -> Self {
        Self {
            first: Some(key),
            ..Self::default()
        }
    }

    fn two(first: &'a str, second: &'a str) -> Self {
        Self {
            first: Some(first),
            last: Some(second),
            ..Self::default()
        }
    }

    fn list(keys: &'a [String]) -> Self {
        Self {
            list: keys,
            ..Self::default()
        }
    }

    fn dest_and(dest: &'a str, keys: &'a [String]) -> Self {
        Self {
            first: Some(dest),
            list: keys,
            ..Self::default()
        }
    }

    fn pairs(pairs: &'a [(String, Bytes)]) -> Self {
        Self {
            pairs,
            ..Self::default()
        }
    }

    /// Iterates over the keys in argument order.
    pub fn iter(self) -> impl Iterator<Item = &'a str> {
        self.first
            .into_iter()
            .chain(self.list.iter().map(String::as_str))
            .chain(self.pairs.iter().map(|(key, _)| key.as_str()))
            .chain(self.last)
    }

    pub fn is_empty(self) -> bool {
        self.first.is_none() && self.list.is_empty() && self.pairs.is_empty() && self.last.is_none()
    }
}

/// Parent container names for subcommand families, accepted in ACL rules
/// (e.g. `+config`, `-cluster`) to refer to the entire family.
const ACL_PARENT_CONTAINERS: &[&str] = &[
    "acl", "client", "cluster", "command", "config", "memory", "object", "pubsub", "slowlog",
];

/// Cached set of every valid canonical ACL command name (all `Command::acl_name`
/// values produced by the command table plus parent container names).
static VALID_ACL_COMMAND_NAMES: OnceLock<HashSet<&'static str>> = OnceLock::new();

fn valid_acl_command_names() -> &'static HashSet<&'static str> {
    VALID_ACL_COMMAND_NAMES.get_or_init(|| {
        let mut names: HashSet<&'static str> = super::table::examples()
            .filter_map(|example| super::table::parse_example(example).ok())
            .map(|cmd| cmd.acl_name())
            .collect();
        names.extend(ACL_PARENT_CONTAINERS.iter().copied());
        names
    })
}

/// Normalizes and validates a command name from an ACL rule (such as `+cmd` or `-cmd`).
///
/// Accepts case-insensitive command names, canonical `cmd|subcmd` names, parent
/// container names (`acl`, `client`, `cluster`, `command`, `config`, `memory`,
/// `object`, `pubsub`, `slowlog`), command aliases parsed into other variants
/// (`setex`, `psetex`, `setnx` -> `"set"`; `substr` -> `"getrange"`), and legacy
/// underscore cluster names (`cluster_info` -> `"cluster|info"`, etc.).
///
/// Returns `None` for unknown command names so ACL parsers can reject invalid rules.
pub fn normalize_acl_command_name(name: &str) -> Option<&'static str> {
    const MAX_ACL_NAME_LEN: usize = 64;
    if name.is_empty() || name.len() > MAX_ACL_NAME_LEN || !name.is_ascii() {
        return None;
    }

    let mut buf = [0u8; MAX_ACL_NAME_LEN];
    let len = name.len();
    buf[..len].copy_from_slice(name.as_bytes());
    buf[..len].make_ascii_lowercase();
    // Safe because we verified `name.is_ascii()` above and ASCII lowercasing preserves UTF-8.
    let lower = std::str::from_utf8(&buf[..len]).ok()?;

    // Aliases parsed into another canonical Command variant, and legacy
    // underscore cluster names from `Command::command_name()`.
    let canonical = match lower {
        "setex" | "psetex" | "setnx" => return Some("set"),
        "substr" => return Some("getrange"),
        "cluster_info" => return Some("cluster|info"),
        "cluster_nodes" => return Some("cluster|nodes"),
        "cluster_slots" => return Some("cluster|slots"),
        "cluster_keyslot" => return Some("cluster|keyslot"),
        "cluster_myid" => return Some("cluster|myid"),
        "cluster_setslot" => return Some("cluster|setslot"),
        "cluster_meet" => return Some("cluster|meet"),
        "cluster_addslots" => return Some("cluster|addslots"),
        "cluster_addslotsrange" => return Some("cluster|addslotsrange"),
        "cluster_delslots" => return Some("cluster|delslots"),
        "cluster_forget" => return Some("cluster|forget"),
        "cluster_replicate" => return Some("cluster|replicate"),
        "cluster_replicas" => return Some("cluster|replicas"),
        "cluster_failover" => return Some("cluster|failover"),
        "cluster_countkeysinslot" => return Some("cluster|countkeysinslot"),
        "cluster_getkeysinslot" => return Some("cluster|getkeysinslot"),
        other => other,
    };

    valid_acl_command_names().get(canonical).copied()
}
