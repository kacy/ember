//! The command table: every command name the server accepts, with its
//! parser, the metadata the COMMAND command reports, and example calls.
//!
//! `Command::from_frame` looks names up here, so a command can't be parsed
//! without an entry. The tests check each entry's flags and key positions
//! against the `Command` methods.

use std::borrow::Cow;

use bytes::Bytes;

use crate::command::{Command, SetExpire};
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{
    cluster, extract_string, extract_strings, hashes, hyperloglog, keys, lists,
    parse_key_and_bytes, parse_key_and_count, parse_key_and_i64, parse_key_and_strings,
    parse_key_and_u64, parse_key_only, parse_key_range, parse_key_scan, parse_keys_nonempty,
    parse_no_args, parse_rand_member_args, parse_scan, parse_two_strings, proto, pubsub, server,
    sets, sorted_sets, strings, vector,
};

/// Returns `s` as an uppercase ASCII `Cow`, borrowing without allocation when
/// `s` is already uppercase (the common case when called via `parse_command_cmd`).
fn uppercase_cow(s: &str) -> Cow<'_, str> {
    if s.bytes().any(|b| b.is_ascii_lowercase()) {
        Cow::Owned(s.to_ascii_uppercase())
    } else {
        Cow::Borrowed(s)
    }
}

/// Handles COMMAND [COUNT | INFO name... | DOCS name... | LIST].
///
/// Provides static command metadata for client library discovery.
/// The format matches Redis 7 conventions so clients can probe capabilities
/// without falling back to error-handling paths.
pub fn handle_command_cmd(subcommand: Option<&str>, args: &[String]) -> Frame {
    match (subcommand, args) {
        (None | Some("LIST"), _) | (Some("INFO"), []) => {
            Frame::Array(COMMAND_TABLE.iter().map(command_entry).collect())
        }
        (Some("COUNT"), _) => Frame::Integer(COMMAND_TABLE.len() as i64),
        (Some("INFO"), names) => {
            let frames = names
                .iter()
                .map(|name| {
                    let upper = uppercase_cow(name);
                    match COMMAND_TABLE.binary_search_by_key(&upper.as_ref(), |e| e.name) {
                        Ok(idx) => command_entry(&COMMAND_TABLE[idx]),
                        Err(_) => Frame::Null,
                    }
                })
                .collect();
            Frame::Array(frames)
        }
        (Some("DOCS"), names) => {
            // Return empty docs: clients use this for documentation display,
            // not capability detection. An empty array per command is valid.
            if names.is_empty() {
                return Frame::Array(vec![]);
            }
            let mut frames = Vec::with_capacity(names.len() * 2);
            for name in names {
                let upper = uppercase_cow(name);
                frames.push(Frame::Bulk(Bytes::copy_from_slice(upper.as_bytes())));
                frames.push(Frame::Array(vec![]));
            }
            Frame::Array(frames)
        }
        (Some("GETKEYS"), _) => Frame::Array(vec![]),
        (Some(other), _) => Frame::Error(format!("ERR unknown COMMAND subcommand '{other}'")),
    }
}

/// Builds a COMMAND entry array for a single command.
///
/// Format: [name, arity, [flags], first_key, last_key, step]
fn command_entry(e: &CommandEntry) -> Frame {
    Frame::Array(vec![
        Frame::Bulk(Bytes::from(e.name.to_ascii_lowercase())),
        Frame::Integer(e.arity),
        Frame::Array(e.flags.iter().map(|f| Frame::Simple((*f).into())).collect()),
        Frame::Integer(e.first_key),
        Frame::Integer(e.last_key),
        Frame::Integer(e.step),
    ])
}

/// One command the server accepts: the metadata COMMAND reports for it and
/// example calls.
struct CommandEntry {
    name: &'static str,
    arity: i64,
    flags: &'static [&'static str],
    first_key: i64,
    last_key: i64,
    step: i64,
    /// Calls that parse, one per subcommand where the command has them.
    /// ACL CAT and the table tests build commands from these.
    examples: &'static [&'static str],
}

/// Returns the example call of every entry, such as `"GET k"`.
pub fn examples() -> impl Iterator<Item = &'static str> {
    COMMAND_TABLE
        .iter()
        .flat_map(|e| e.examples.iter().copied())
}

/// Parses an example call into a command.
pub fn parse_example(example: &str) -> Result<Command, ProtocolError> {
    let args = example
        .split(' ')
        .map(|word| Frame::Bulk(Bytes::copy_from_slice(word.as_bytes())))
        .collect();
    Command::from_frame(Frame::Array(args))
}

/// Builds [`COMMAND_TABLE`] and [`parse_named`] from one list, so every
/// name the parser accepts has an entry. `parse_named` is a `match` rather
/// than a table lookup because the compiled match is about twice as fast.
macro_rules! command_table {
    ($((
        $name:literal, $parse:expr, $arity:expr, [$($flag:literal),* $(,)?],
        $first:expr, $last:expr, $step:expr, [$($example:literal),+ $(,)?] $(,)?
    )),+ $(,)?) => {
        /// Every command the server accepts, sorted by name. Arity counts
        /// the command name: positive is exact, negative is a minimum.
        /// `movablekeys` marks commands whose keys aren't all at the fixed
        /// positions.
        static COMMAND_TABLE: &[CommandEntry] = &[$(CommandEntry {
            name: $name,
            arity: $arity,
            flags: &[$($flag),*],
            first_key: $first,
            last_key: $last,
            step: $step,
            examples: &[$($example),+],
        }),+];

        /// Parses a command whose uppercase name is `name`. `frames` holds
        /// the name and then the arguments. A name not in the table parses
        /// as [`Command::Unknown`].
        pub(super) fn parse_named(
            name: &str,
            frames: &[Frame],
        ) -> Result<Command, ProtocolError> {
            let args = &frames[1..];
            match name {
                $($name => ($parse)(args),)+
                _ => Ok(Command::Unknown(extract_string(&frames[0])?)),
            }
        }
    };
}

command_table! {
    ("ACL", server::parse_acl, -2, ["admin", "noscript", "loading"], 0, 0, 0,
        ["ACL WHOAMI", "ACL LIST", "ACL USERS", "ACL GETUSER u", "ACL DELUSER u",
         "ACL SETUSER u", "ACL CAT", "ACL LOG", "ACL SAVE", "ACL LOAD"]),
    ("APPEND", |a| parse_key_and_bytes("APPEND", a, |key, value| Command::Append { key, value }),
        3, ["write", "denyoom", "fast"], 1, 1, 1, ["APPEND k v"]),
    ("ASKING", |a| parse_no_args("ASKING", a, Command::Asking), 1, ["fast"], 0, 0, 0, ["ASKING"]),
    ("AUTH", server::parse_auth, -2, ["noscript", "loading", "fast", "no_auth"], 0, 0, 0,
        ["AUTH pw"]),
    ("BGREWRITEAOF", |a| parse_no_args("BGREWRITEAOF", a, Command::BgRewriteAof), 1, ["admin"],
        0, 0, 0, ["BGREWRITEAOF"]),
    ("BGSAVE", |a| parse_no_args("BGSAVE", a, Command::BgSave), 1, ["admin"], 0, 0, 0, ["BGSAVE"]),
    ("BITCOUNT", strings::parse_bitcount, -2, ["readonly"], 1, 1, 1, ["BITCOUNT k"]),
    ("BITOP", strings::parse_bitop, -4, ["write", "denyoom"], 2, -1, 1, ["BITOP AND d a b"]),
    ("BITPOS", strings::parse_bitpos, -3, ["readonly"], 1, 1, 1, ["BITPOS k 1"]),
    ("BLPOP", |a| lists::parse_bpop(a, "BLPOP", |keys, timeout_secs| Command::BLPop { keys, timeout_secs }),
        -3, ["write", "noscript"], 1, -2, 1, ["BLPOP a b 0.01"]),
    ("BRPOP", |a| lists::parse_bpop(a, "BRPOP", |keys, timeout_secs| Command::BRPop { keys, timeout_secs }),
        -3, ["write", "noscript"], 1, -2, 1, ["BRPOP a b 0.01"]),
    ("BZPOPMAX", |a| lists::parse_bpop(a, "BZPOPMAX", |keys, timeout_secs| Command::BZPopMax { keys, timeout_secs }),
        -3, ["write", "noscript", "fast"], 1, -2, 1, ["BZPOPMAX a b 0.01"]),
    ("BZPOPMIN", |a| lists::parse_bpop(a, "BZPOPMIN", |keys, timeout_secs| Command::BZPopMin { keys, timeout_secs }),
        -3, ["write", "noscript", "fast"], 1, -2, 1, ["BZPOPMIN a b 0.01"]),
    ("CLIENT", server::parse_client, -2, ["admin", "noscript", "loading", "fast"], 0, 0, 0,
        ["CLIENT ID", "CLIENT GETNAME", "CLIENT SETNAME n", "CLIENT LIST",
         "CLIENT KILL 127.0.0.1:1", "CLIENT KILL ID 1"]),
    ("CLUSTER", cluster::parse_cluster, -2, ["admin"], 0, 0, 0,
        ["CLUSTER INFO", "CLUSTER NODES", "CLUSTER SLOTS", "CLUSTER KEYSLOT k",
         "CLUSTER MYID", "CLUSTER SETSLOT 1 IMPORTING id", "CLUSTER SETSLOT 1 MIGRATING id",
         "CLUSTER SETSLOT 1 NODE id", "CLUSTER SETSLOT 1 STABLE",
         "CLUSTER MEET 127.0.0.1 1", "CLUSTER ADDSLOTS 1", "CLUSTER ADDSLOTSRANGE 1 2",
         "CLUSTER DELSLOTS 1", "CLUSTER FORGET id", "CLUSTER REPLICATE id",
         "CLUSTER REPLICAS id", "CLUSTER FAILOVER", "CLUSTER COUNTKEYSINSLOT 1",
         "CLUSTER GETKEYSINSLOT 1 10"]),
    ("COMMAND", server::parse_command_cmd, -1, ["loading", "fast"], 0, 0, 0,
        ["COMMAND", "COMMAND COUNT", "COMMAND INFO GET", "COMMAND DOCS GET",
         "COMMAND LIST", "COMMAND GETKEYS"]),
    ("CONFIG", server::parse_config, -2, ["admin", "loading", "noscript"], 0, 0, 0,
        ["CONFIG GET maxmemory", "CONFIG SET slowlog-log-slower-than 10000", "CONFIG REWRITE"]),
    ("COPY", keys::parse_copy, -3, ["write"], 1, 2, 1, ["COPY a b"]),
    ("DBSIZE", |a| parse_no_args("DBSIZE", a, Command::DbSize), 1, ["readonly", "fast"],
        0, 0, 0, ["DBSIZE"]),
    ("DECR", |a| parse_key_only("DECR", a, |key| Command::Decr { key }), 2,
        ["write", "denyoom", "fast"], 1, 1, 1, ["DECR k"]),
    ("DECRBY", |a| parse_key_and_i64("DECRBY", a, |key, delta| Command::DecrBy { key, delta }),
        3, ["write", "denyoom", "fast"], 1, 1, 1, ["DECRBY k 1"]),
    ("DEL", |a| parse_keys_nonempty("DEL", a, |keys| Command::Del { keys }), -2, ["write"],
        1, -1, 1, ["DEL a b"]),
    ("DISCARD", |a| parse_no_args("DISCARD", a, Command::Discard), 1,
        ["noscript", "loading", "fast"], 0, 0, 0, ["DISCARD"]),
    ("ECHO", server::parse_echo, 2, ["fast"], 0, 0, 0, ["ECHO hi"]),
    ("EXEC", |a| parse_no_args("EXEC", a, Command::Exec), 1, ["noscript", "loading"],
        0, 0, 0, ["EXEC"]),
    ("EXISTS", |a| parse_keys_nonempty("EXISTS", a, |keys| Command::Exists { keys }), -2,
        ["readonly", "fast"], 1, -1, 1, ["EXISTS a b"]),
    ("EXPIRE", |a| keys::parse_expire(a, "EXPIRE", |key, seconds| Command::Expire { key, seconds }),
        3, ["write", "fast"], 1, 1, 1, ["EXPIRE k 10"]),
    ("EXPIREAT", |a| parse_key_and_u64("EXPIREAT", a, |key, timestamp| Command::Expireat { key, timestamp }),
        3, ["write", "fast"], 1, 1, 1, ["EXPIREAT k 1"]),
    ("EXPIRETIME", |a| parse_key_only("EXPIRETIME", a, |key| Command::Expiretime { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["EXPIRETIME k"]),
    ("FLUSHALL", |a| server::parse_flush(a, "FLUSHALL", |async_mode| Command::FlushAll { async_mode }),
        -1, ["write"], 0, 0, 0, ["FLUSHALL"]),
    ("FLUSHDB", |a| server::parse_flush(a, "FLUSHDB", |async_mode| Command::FlushDb { async_mode }),
        -1, ["write"], 0, 0, 0, ["FLUSHDB"]),
    ("GET", |a| parse_key_only("GET", a, |key| Command::Get { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["GET k"]),
    ("GETBIT", |a| parse_key_and_u64("GETBIT", a, |key, offset| Command::GetBit { key, offset }),
        3, ["readonly", "fast"], 1, 1, 1, ["GETBIT k 0"]),
    ("GETDEL", |a| parse_key_only("GETDEL", a, |key| Command::GetDel { key }), 2,
        ["write", "fast"], 1, 1, 1, ["GETDEL k"]),
    ("GETEX", strings::parse_getex, -2, ["write", "fast"], 1, 1, 1, ["GETEX k"]),
    ("GETRANGE", |a| parse_key_range("GETRANGE", a, |key, start, end| Command::GetRange { key, start, end }),
        4, ["readonly"], 1, 1, 1, ["GETRANGE k 0 1"]),
    ("GETSET", |a| parse_key_and_bytes("GETSET", a, |key, value| Command::GetSet { key, value }),
        3, ["write", "denyoom", "fast"], 1, 1, 1, ["GETSET k v"]),
    ("HDEL", |a| parse_key_and_strings("HDEL", a, |key, fields| Command::HDel { key, fields }),
        -3, ["write", "fast"], 1, 1, 1, ["HDEL h f"]),
    ("HEXISTS", |a| parse_two_strings("HEXISTS", a, |key, field| Command::HExists { key, field }),
        3, ["readonly", "fast"], 1, 1, 1, ["HEXISTS h f"]),
    ("HGET", |a| parse_two_strings("HGET", a, |key, field| Command::HGet { key, field }), 3,
        ["readonly", "fast"], 1, 1, 1, ["HGET h f"]),
    ("HGETALL", |a| parse_key_only("HGETALL", a, |key| Command::HGetAll { key }), 2,
        ["readonly", "random"], 1, 1, 1, ["HGETALL h"]),
    ("HINCRBY", hashes::parse_hincrby, 4, ["write", "denyoom", "fast"], 1, 1, 1, ["HINCRBY h f 1"]),
    ("HINCRBYFLOAT", hashes::parse_hincrbyfloat, 4, ["write", "denyoom", "fast"], 1, 1, 1,
        ["HINCRBYFLOAT h f 1.5"]),
    ("HKEYS", |a| parse_key_only("HKEYS", a, |key| Command::HKeys { key }), 2,
        ["readonly", "sort_for_script"], 1, 1, 1, ["HKEYS h"]),
    ("HLEN", |a| parse_key_only("HLEN", a, |key| Command::HLen { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["HLEN h"]),
    ("HMGET", |a| parse_key_and_strings("HMGET", a, |key, fields| Command::HMGet { key, fields }),
        -3, ["readonly", "fast"], 1, 1, 1, ["HMGET h f"]),
    ("HMSET", hashes::parse_hmset, -4, ["write", "denyoom", "fast"], 1, 1, 1, ["HMSET h f v"]),
    ("HRANDFIELD", |a| parse_rand_member_args(a, "HRANDFIELD", "WITHVALUES").map(
        |(key, count, with_values)| Command::HRandField { key, count, with_values }),
        -2, ["readonly", "random"], 1, 1, 1, ["HRANDFIELD h"]),
    ("HSCAN", |a| parse_key_scan(a, "HSCAN", |key, cursor, pattern, count| Command::HScan { key, cursor, pattern, count }),
        -3, ["readonly", "random"], 1, 1, 1, ["HSCAN h 0"]),
    ("HSET", hashes::parse_hset, -4, ["write", "denyoom", "fast"], 1, 1, 1, ["HSET h f v"]),
    ("HVALS", |a| parse_key_only("HVALS", a, |key| Command::HVals { key }), 2,
        ["readonly", "sort_for_script"], 1, 1, 1, ["HVALS h"]),
    ("INCR", |a| parse_key_only("INCR", a, |key| Command::Incr { key }), 2,
        ["write", "denyoom", "fast"], 1, 1, 1, ["INCR k"]),
    ("INCRBY", |a| parse_key_and_i64("INCRBY", a, |key, delta| Command::IncrBy { key, delta }),
        3, ["write", "denyoom", "fast"], 1, 1, 1, ["INCRBY k 1"]),
    ("INCRBYFLOAT", strings::parse_incrbyfloat, 3, ["write", "denyoom", "fast"], 1, 1, 1,
        ["INCRBYFLOAT k 1.5"]),
    ("INFO", server::parse_info, -1, ["loading", "fast"], 0, 0, 0, ["INFO"]),
    ("KEYS", |a| parse_key_only("KEYS", a, |pattern| Command::Keys { pattern }), 2,
        ["readonly", "sort_for_script"], 0, 0, 0, ["KEYS *"]),
    ("LASTSAVE", |a| parse_no_args("LASTSAVE", a, Command::LastSave), 1,
        ["random", "loading", "fast"], 0, 0, 0, ["LASTSAVE"]),
    ("LINDEX", |a| parse_key_and_i64("LINDEX", a, |key, index| Command::LIndex { key, index }),
        3, ["readonly"], 1, 1, 1, ["LINDEX l 0"]),
    ("LINSERT", lists::parse_linsert, 5, ["write", "denyoom"], 1, 1, 1, ["LINSERT l BEFORE p v"]),
    ("LLEN", |a| parse_key_only("LLEN", a, |key| Command::LLen { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["LLEN l"]),
    ("LMOVE", lists::parse_lmove, 5, ["write", "denyoom"], 1, 2, 1, ["LMOVE a b LEFT RIGHT"]),
    ("LMPOP", lists::parse_lmpop, -4, ["write", "movablekeys"], 0, 0, 0, ["LMPOP 2 a b LEFT"]),
    ("LPOP", |a| lists::parse_pop(a, "LPOP", |key, count| Command::LPop { key, count }), -2,
        ["write", "fast"], 1, 1, 1, ["LPOP l"]),
    ("LPOS", lists::parse_lpos, -3, ["readonly"], 1, 1, 1, ["LPOS l v"]),
    ("LPUSH", |a| lists::parse_push(a, "LPUSH", |key, values| Command::LPush { key, values }),
        -3, ["write", "denyoom", "fast"], 1, 1, 1, ["LPUSH l v"]),
    ("LPUSHX", |a| lists::parse_push(a, "LPUSHX", |key, values| Command::LPushX { key, values }),
        -3, ["write", "denyoom", "fast"], 1, 1, 1, ["LPUSHX l v"]),
    ("LRANGE", |a| parse_key_range("LRANGE", a, |key, start, stop| Command::LRange { key, start, stop }),
        4, ["readonly"], 1, 1, 1, ["LRANGE l 0 -1"]),
    ("LREM", lists::parse_lrem, 4, ["write"], 1, 1, 1, ["LREM l 0 v"]),
    ("LSET", lists::parse_lset, 4, ["write", "denyoom"], 1, 1, 1, ["LSET l 0 v"]),
    ("LTRIM", |a| parse_key_range("LTRIM", a, |key, start, stop| Command::LTrim { key, start, stop }),
        4, ["write"], 1, 1, 1, ["LTRIM l 0 1"]),
    ("MEMORY", server::parse_memory_cmd, -2, ["readonly"], 2, 2, 1, ["MEMORY USAGE k"]),
    ("MGET", |a| parse_keys_nonempty("MGET", a, |keys| Command::MGet { keys }), -2,
        ["readonly", "fast"], 1, -1, 1, ["MGET a b"]),
    ("MIGRATE", cluster::parse_migrate, -6, ["write", "movablekeys"], 3, 3, 1,
        ["MIGRATE 127.0.0.1 1 k 0 100"]),
    ("MONITOR", |a| parse_no_args("MONITOR", a, Command::Monitor), 1, ["admin", "loading"],
        0, 0, 0, ["MONITOR"]),
    ("MSET", |a| strings::parse_mset(a, "MSET", |pairs| Command::MSet { pairs }), -3,
        ["write", "denyoom"], 1, -1, 2, ["MSET a 1 b 2"]),
    ("MSETNX", |a| strings::parse_mset(a, "MSETNX", |pairs| Command::MSetNx { pairs }), -3,
        ["write", "denyoom"], 1, -1, 2, ["MSETNX a 1 b 2"]),
    ("MULTI", |a| parse_no_args("MULTI", a, Command::Multi), 1,
        ["noscript", "loading", "fast"], 0, 0, 0, ["MULTI"]),
    ("OBJECT", keys::parse_object, -2, ["readonly"], 2, 2, 1,
        ["OBJECT ENCODING k", "OBJECT REFCOUNT k"]),
    ("PERSIST", |a| parse_key_only("PERSIST", a, |key| Command::Persist { key }), 2,
        ["write", "fast"], 1, 1, 1, ["PERSIST k"]),
    ("PEXPIRE", |a| keys::parse_expire(a, "PEXPIRE", |key, milliseconds| Command::Pexpire { key, milliseconds }),
        3, ["write", "fast"], 1, 1, 1, ["PEXPIRE k 100"]),
    ("PEXPIREAT", |a| parse_key_and_u64("PEXPIREAT", a, |key, timestamp_ms| Command::Pexpireat { key, timestamp_ms }),
        3, ["write", "fast"], 1, 1, 1, ["PEXPIREAT k 1"]),
    ("PEXPIRETIME", |a| parse_key_only("PEXPIRETIME", a, |key| Command::Pexpiretime { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["PEXPIRETIME k"]),
    ("PFADD", hyperloglog::parse_pfadd, -2, ["write", "denyoom", "fast"], 1, 1, 1,
        ["PFADD hll a b", "PFADD hll"]),
    ("PFCOUNT", |a| parse_keys_nonempty("PFCOUNT", a, |keys| Command::PfCount { keys }), -2,
        ["readonly"], 1, -1, 1, ["PFCOUNT hll", "PFCOUNT a b"]),
    ("PFMERGE", hyperloglog::parse_pfmerge, -2, ["write", "denyoom"], 1, -1, 1,
        ["PFMERGE d a b", "PFMERGE d"]),
    ("PING", server::parse_ping, -1, ["fast", "loading"], 0, 0, 0, ["PING"]),
    ("PROTO.DELFIELD", |a| parse_two_strings("PROTO.DELFIELD", a, |key, field_path| Command::ProtoDelField { key, field_path }),
        3, ["write"], 1, 1, 1, ["PROTO.DELFIELD k f"]),
    ("PROTO.DESCRIBE", |a| parse_key_only("PROTO.DESCRIBE", a, |name| Command::ProtoDescribe { name }),
        2, ["readonly"], 0, 0, 0, ["PROTO.DESCRIBE n"]),
    ("PROTO.FIND", proto::parse_proto_find, -4, ["readonly"], 0, 0, 0, ["PROTO.FIND 0 f v"]),
    ("PROTO.GET", |a| parse_key_only("PROTO.GET", a, |key| Command::ProtoGet { key }), 2,
        ["readonly"], 1, 1, 1, ["PROTO.GET k"]),
    ("PROTO.GETFIELD", |a| parse_two_strings("PROTO.GETFIELD", a, |key, field_path| Command::ProtoGetField { key, field_path }),
        3, ["readonly"], 1, 1, 1, ["PROTO.GETFIELD k f"]),
    ("PROTO.REGISTER", |a| parse_key_and_bytes("PROTO.REGISTER", a, |name, descriptor| Command::ProtoRegister { name, descriptor }),
        3, ["write", "denyoom"], 0, 0, 0, ["PROTO.REGISTER n d"]),
    ("PROTO.SCAN", proto::parse_proto_scan, -2, ["readonly"], 0, 0, 0, ["PROTO.SCAN 0"]),
    ("PROTO.SCHEMAS", |a| parse_no_args("PROTO.SCHEMAS", a, Command::ProtoSchemas), 1,
        ["readonly"], 0, 0, 0, ["PROTO.SCHEMAS"]),
    ("PROTO.SET", proto::parse_proto_set, -4, ["write", "denyoom"], 1, 1, 1, ["PROTO.SET k T d"]),
    ("PROTO.SETFIELD", proto::parse_proto_setfield, 4, ["write", "denyoom"], 1, 1, 1,
        ["PROTO.SETFIELD k f v"]),
    ("PROTO.TYPE", |a| parse_key_only("PROTO.TYPE", a, |key| Command::ProtoType { key }), 2,
        ["readonly"], 1, 1, 1, ["PROTO.TYPE k"]),
    ("PSETEX", |a| strings::parse_setex(a, "PSETEX", SetExpire::Px), 4, ["write", "denyoom"],
        1, 1, 1, ["PSETEX k 100 v"]),
    ("PSUBSCRIBE", |a| parse_keys_nonempty("PSUBSCRIBE", a, |patterns| Command::PSubscribe { patterns }),
        -2, ["pubsub", "loading", "fast"], 0, 0, 0, ["PSUBSCRIBE p*"]),
    ("PTTL", |a| parse_key_only("PTTL", a, |key| Command::Pttl { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["PTTL k"]),
    ("PUBLISH", |a| parse_key_and_bytes("PUBLISH", a, |channel, message| Command::Publish { channel, message }),
        3, ["pubsub", "fast"], 0, 0, 0, ["PUBLISH c m"]),
    ("PUBSUB", pubsub::parse_pubsub, -2, ["pubsub", "random", "loading", "fast"], 0, 0, 0,
        ["PUBSUB CHANNELS", "PUBSUB NUMSUB c", "PUBSUB NUMPAT"]),
    ("PUNSUBSCRIBE", |a| Ok(Command::PUnsubscribe { patterns: extract_strings(a)? }), -1,
        ["pubsub", "loading", "fast"], 0, 0, 0, ["PUNSUBSCRIBE"]),
    ("QUIT", |a| parse_no_args("QUIT", a, Command::Quit), 1, ["fast", "loading"], 0, 0, 0,
        ["QUIT"]),
    ("RANDOMKEY", |a| parse_no_args("RANDOMKEY", a, Command::RandomKey), 1,
        ["readonly", "random"], 0, 0, 0, ["RANDOMKEY"]),
    ("RENAME", |a| parse_two_strings("RENAME", a, |key, newkey| Command::Rename { key, newkey }),
        3, ["write"], 1, 2, 1, ["RENAME a b"]),
    ("RENAMENX", |a| parse_two_strings("RENAMENX", a, |key, newkey| Command::RenameNx { key, newkey }),
        3, ["write", "fast"], 1, 2, 1, ["RENAMENX a b"]),
    ("RESTORE", keys::parse_restore, -4, ["write", "denyoom"], 1, 1, 1, ["RESTORE k 0 d"]),
    ("ROLE", |a| parse_no_args("ROLE", a, Command::Role), 1,
        ["noscript", "loading", "fast"], 0, 0, 0, ["ROLE"]),
    ("RPOP", |a| lists::parse_pop(a, "RPOP", |key, count| Command::RPop { key, count }), -2,
        ["write", "fast"], 1, 1, 1, ["RPOP l"]),
    ("RPUSH", |a| lists::parse_push(a, "RPUSH", |key, values| Command::RPush { key, values }),
        -3, ["write", "denyoom", "fast"], 1, 1, 1, ["RPUSH l v"]),
    ("RPUSHX", |a| lists::parse_push(a, "RPUSHX", |key, values| Command::RPushX { key, values }),
        -3, ["write", "denyoom", "fast"], 1, 1, 1, ["RPUSHX l v"]),
    ("SADD", |a| parse_key_and_strings("SADD", a, |key, members| Command::SAdd { key, members }),
        -3, ["write", "denyoom", "fast"], 1, 1, 1, ["SADD s m"]),
    ("SCAN", parse_scan, -2, ["readonly"], 0, 0, 0, ["SCAN 0"]),
    ("SCARD", |a| parse_key_only("SCARD", a, |key| Command::SCard { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["SCARD s"]),
    ("SDIFF", |a| parse_keys_nonempty("SDIFF", a, |keys| Command::SDiff { keys }), -2,
        ["readonly", "sort_for_script"], 1, -1, 1, ["SDIFF a b"]),
    ("SDIFFSTORE", |a| parse_key_and_strings("SDIFFSTORE", a, |dest, keys| Command::SDiffStore { dest, keys }),
        -3, ["write", "denyoom"], 1, -1, 1, ["SDIFFSTORE d a b"]),
    ("SET", strings::parse_set, -3, ["write", "denyoom"], 1, 1, 1, ["SET k v"]),
    ("SETBIT", strings::parse_setbit, 4, ["write", "denyoom"], 1, 1, 1, ["SETBIT k 0 1"]),
    ("SETEX", |a| strings::parse_setex(a, "SETEX", SetExpire::Ex), 4, ["write", "denyoom"],
        1, 1, 1, ["SETEX k 10 v"]),
    ("SETNX", |a| parse_key_and_bytes("SETNX", a, |key, value| Command::Set {
        key, value, expire: None, nx: true, xx: false,
    }), 3, ["write", "denyoom", "fast"], 1, 1, 1, ["SETNX k v"]),
    ("SETRANGE", strings::parse_setrange, 4, ["write", "denyoom"], 1, 1, 1, ["SETRANGE k 0 v"]),
    ("SINTER", |a| parse_keys_nonempty("SINTER", a, |keys| Command::SInter { keys }), -2,
        ["readonly", "sort_for_script"], 1, -1, 1, ["SINTER a b"]),
    ("SINTERCARD", sets::parse_sintercard, -3, ["readonly", "movablekeys"], 0, 0, 0,
        ["SINTERCARD 2 a b"]),
    ("SINTERSTORE", |a| parse_key_and_strings("SINTERSTORE", a, |dest, keys| Command::SInterStore { dest, keys }),
        -3, ["write", "denyoom"], 1, -1, 1, ["SINTERSTORE d a b"]),
    ("SISMEMBER", |a| parse_two_strings("SISMEMBER", a, |key, member| Command::SIsMember { key, member }),
        3, ["readonly", "fast"], 1, 1, 1, ["SISMEMBER s m"]),
    ("SLOWLOG", server::parse_slowlog, -2, ["admin", "loading", "fast"], 0, 0, 0,
        ["SLOWLOG GET", "SLOWLOG LEN", "SLOWLOG RESET"]),
    ("SMEMBERS", |a| parse_key_only("SMEMBERS", a, |key| Command::SMembers { key }), 2,
        ["readonly", "sort_for_script"], 1, 1, 1, ["SMEMBERS s"]),
    ("SMISMEMBER", |a| parse_key_and_strings("SMISMEMBER", a, |key, members| Command::SMisMember { key, members }),
        -3, ["readonly", "fast"], 1, 1, 1, ["SMISMEMBER s m"]),
    ("SMOVE", sets::parse_smove, 4, ["write", "fast"], 1, 2, 1, ["SMOVE a b m"]),
    ("SORT", keys::parse_sort, -2, ["write", "denyoom", "movablekeys"], 1, 1, 1,
        ["SORT k", "SORT k STORE d"]),
    ("SPOP", |a| parse_key_and_count(a, "SPOP", |key, count| Command::SPop { key, count }),
        -2, ["write", "random", "fast"], 1, 1, 1, ["SPOP s"]),
    ("SRANDMEMBER", sets::parse_srandmember, -2, ["readonly", "random"], 1, 1, 1,
        ["SRANDMEMBER s"]),
    ("SREM", |a| parse_key_and_strings("SREM", a, |key, members| Command::SRem { key, members }),
        -3, ["write", "fast"], 1, 1, 1, ["SREM s m"]),
    ("SSCAN", |a| parse_key_scan(a, "SSCAN", |key, cursor, pattern, count| Command::SScan { key, cursor, pattern, count }),
        -3, ["readonly", "random"], 1, 1, 1, ["SSCAN s 0"]),
    ("STRLEN", |a| parse_key_only("STRLEN", a, |key| Command::Strlen { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["STRLEN k"]),
    ("SUBSCRIBE", |a| parse_keys_nonempty("SUBSCRIBE", a, |channels| Command::Subscribe { channels }),
        -2, ["pubsub", "loading", "fast"], 0, 0, 0, ["SUBSCRIBE c"]),
    ("SUBSTR", |a| parse_key_range("GETRANGE", a, |key, start, end| Command::GetRange { key, start, end }),
        4, ["readonly"], 1, 1, 1, ["SUBSTR k 0 1"]),
    ("SUNION", |a| parse_keys_nonempty("SUNION", a, |keys| Command::SUnion { keys }), -2,
        ["readonly", "sort_for_script"], 1, -1, 1, ["SUNION a b"]),
    ("SUNIONSTORE", |a| parse_key_and_strings("SUNIONSTORE", a, |dest, keys| Command::SUnionStore { dest, keys }),
        -3, ["write", "denyoom"], 1, -1, 1, ["SUNIONSTORE d a b"]),
    ("TIME", |a| parse_no_args("TIME", a, Command::Time), 1,
        ["random", "loading", "fast"], 0, 0, 0, ["TIME"]),
    ("TOUCH", |a| parse_keys_nonempty("TOUCH", a, |keys| Command::Touch { keys }), -2,
        ["readonly", "fast"], 1, -1, 1, ["TOUCH a b"]),
    ("TTL", |a| parse_key_only("TTL", a, |key| Command::Ttl { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["TTL k"]),
    ("TYPE", |a| parse_key_only("TYPE", a, |key| Command::Type { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["TYPE k"]),
    ("UNLINK", |a| parse_keys_nonempty("UNLINK", a, |keys| Command::Unlink { keys }), -2,
        ["write", "fast"], 1, -1, 1, ["UNLINK a b"]),
    ("UNSUBSCRIBE", |a| Ok(Command::Unsubscribe { channels: extract_strings(a)? }), -1,
        ["pubsub", "loading", "fast"], 0, 0, 0, ["UNSUBSCRIBE"]),
    ("UNWATCH", |a| parse_no_args("UNWATCH", a, Command::Unwatch), 1,
        ["noscript", "loading", "fast"], 0, 0, 0, ["UNWATCH"]),
    ("VADD", vector::parse_vadd, -4, ["write", "denyoom"], 1, 1, 1, ["VADD v e 1 2"]),
    ("VADD_BATCH", vector::parse_vadd_batch, -4, ["write", "denyoom"], 1, 1, 1,
        ["VADD_BATCH v DIM 2 e 1 2"]),
    ("VCARD", |a| parse_key_only("VCARD", a, |key| Command::VCard { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["VCARD v"]),
    ("VDIM", |a| parse_key_only("VDIM", a, |key| Command::VDim { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["VDIM v"]),
    ("VGET", |a| parse_two_strings("VGET", a, |key, element| Command::VGet { key, element }), 3,
        ["readonly"], 1, 1, 1, ["VGET v e"]),
    ("VINFO", |a| parse_key_only("VINFO", a, |key| Command::VInfo { key }), 2,
        ["readonly"], 1, 1, 1, ["VINFO v"]),
    ("VREM", |a| parse_two_strings("VREM", a, |key, element| Command::VRem { key, element }), 3,
        ["write"], 1, 1, 1, ["VREM v e"]),
    ("VSIM", vector::parse_vsim, -5, ["readonly"], 1, 1, 1, ["VSIM v 1 2 COUNT 1"]),
    ("WAIT", server::parse_wait, 3, ["noscript"], 0, 0, 0, ["WAIT 0 0"]),
    ("WATCH", |a| parse_keys_nonempty("WATCH", a, |keys| Command::Watch { keys }), -2,
        ["noscript", "loading", "fast"], 1, -1, 1, ["WATCH a b"]),
    ("ZADD", sorted_sets::parse_zadd, -4, ["write", "denyoom", "fast"], 1, 1, 1, ["ZADD z 1 m"]),
    ("ZCARD", |a| parse_key_only("ZCARD", a, |key| Command::ZCard { key }), 2,
        ["readonly", "fast"], 1, 1, 1, ["ZCARD z"]),
    ("ZCOUNT", sorted_sets::parse_zcount, 4, ["readonly", "fast"], 1, 1, 1, ["ZCOUNT z 0 1"]),
    ("ZDIFF", |a| sorted_sets::parse_zset_multi(a, "ZDIFF", |keys, with_scores| Command::ZDiff { keys, with_scores }),
        -3, ["readonly", "sort_for_script", "movablekeys"], 0, 0, 0, ["ZDIFF 2 a b"]),
    ("ZDIFFSTORE", |a| sorted_sets::parse_zset_store(a, "ZDIFFSTORE", |dest, keys| Command::ZDiffStore { dest, keys }),
        -4, ["write", "denyoom", "movablekeys"], 1, 1, 1, ["ZDIFFSTORE d 2 a b"]),
    ("ZINCRBY", sorted_sets::parse_zincrby, 4, ["write", "denyoom", "fast"], 1, 1, 1,
        ["ZINCRBY z 1 m"]),
    ("ZINTER", |a| sorted_sets::parse_zset_multi(a, "ZINTER", |keys, with_scores| Command::ZInter { keys, with_scores }),
        -3, ["readonly", "sort_for_script", "movablekeys"], 0, 0, 0, ["ZINTER 2 a b"]),
    ("ZINTERSTORE", |a| sorted_sets::parse_zset_store(a, "ZINTERSTORE", |dest, keys| Command::ZInterStore { dest, keys }),
        -4, ["write", "denyoom", "movablekeys"], 1, 1, 1, ["ZINTERSTORE d 2 a b"]),
    ("ZLEXCOUNT", sorted_sets::parse_zlexcount, 4, ["readonly", "fast"], 1, 1, 1,
        ["ZLEXCOUNT z - +"]),
    ("ZMPOP", sorted_sets::parse_zmpop, -4, ["write", "movablekeys"], 0, 0, 0,
        ["ZMPOP 2 a b MIN"]),
    ("ZMSCORE", |a| parse_key_and_strings("ZMSCORE", a, |key, members| Command::ZMScore { key, members }),
        -3, ["readonly", "fast"], 1, 1, 1, ["ZMSCORE z m"]),
    ("ZPOPMAX", |a| parse_key_and_count(a, "ZPOPMAX", |key, count| Command::ZPopMax { key, count }),
        -2, ["write", "fast"], 1, 1, 1, ["ZPOPMAX z"]),
    ("ZPOPMIN", |a| parse_key_and_count(a, "ZPOPMIN", |key, count| Command::ZPopMin { key, count }),
        -2, ["write", "fast"], 1, 1, 1, ["ZPOPMIN z"]),
    ("ZRANDMEMBER", |a| parse_rand_member_args(a, "ZRANDMEMBER", "WITHSCORES").map(
        |(key, count, with_scores)| Command::ZRandMember { key, count, with_scores }),
        -2, ["readonly", "random"], 1, 1, 1, ["ZRANDMEMBER z"]),
    ("ZRANGE", |a| sorted_sets::parse_zrange(a, "ZRANGE", |key, start, stop, with_scores| Command::ZRange { key, start, stop, with_scores }),
        -4, ["readonly"], 1, 1, 1, ["ZRANGE z 0 -1"]),
    ("ZRANGEBYLEX", sorted_sets::parse_zrangebylex, -4, ["readonly"], 1, 1, 1,
        ["ZRANGEBYLEX z - +"]),
    ("ZRANGEBYSCORE", |a| sorted_sets::parse_zrangebyscore(a, "ZRANGEBYSCORE", false), -4,
        ["readonly"], 1, 1, 1, ["ZRANGEBYSCORE z 0 1"]),
    ("ZRANK", |a| parse_two_strings("ZRANK", a, |key, member| Command::ZRank { key, member }), 3,
        ["readonly", "fast"], 1, 1, 1, ["ZRANK z m"]),
    ("ZREM", |a| parse_key_and_strings("ZREM", a, |key, members| Command::ZRem { key, members }),
        -3, ["write", "fast"], 1, 1, 1, ["ZREM z m"]),
    ("ZREVRANGE", |a| sorted_sets::parse_zrange(a, "ZREVRANGE", |key, start, stop, with_scores| Command::ZRevRange { key, start, stop, with_scores }),
        -4, ["readonly"], 1, 1, 1, ["ZREVRANGE z 0 -1"]),
    ("ZREVRANGEBYSCORE", |a| sorted_sets::parse_zrangebyscore(a, "ZREVRANGEBYSCORE", true), -4,
        ["readonly"], 1, 1, 1, ["ZREVRANGEBYSCORE z 1 0"]),
    ("ZREVRANK", |a| parse_two_strings("ZREVRANK", a, |key, member| Command::ZRevRank { key, member }),
        3, ["readonly", "fast"], 1, 1, 1, ["ZREVRANK z m"]),
    ("ZSCAN", |a| parse_key_scan(a, "ZSCAN", |key, cursor, pattern, count| Command::ZScan { key, cursor, pattern, count }),
        -3, ["readonly", "random"], 1, 1, 1, ["ZSCAN z 0"]),
    ("ZSCORE", |a| parse_two_strings("ZSCORE", a, |key, member| Command::ZScore { key, member }),
        3, ["readonly", "fast"], 1, 1, 1, ["ZSCORE z m"]),
    ("ZUNION", |a| sorted_sets::parse_zset_multi(a, "ZUNION", |keys, with_scores| Command::ZUnion { keys, with_scores }),
        -3, ["readonly", "sort_for_script", "movablekeys"], 0, 0, 0, ["ZUNION 2 a b"]),
    ("ZUNIONSTORE", |a| sorted_sets::parse_zset_store(a, "ZUNIONSTORE", |dest, keys| Command::ZUnionStore { dest, keys }),
        -4, ["write", "denyoom", "movablekeys"], 1, 1, 1, ["ZUNIONSTORE d 2 a b"]),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::attributes::category;

    fn parsed(example: &str) -> Command {
        match parse_example(example) {
            Ok(Command::Unknown(name)) => panic!("{example}: unknown command {name}"),
            Ok(cmd) => cmd,
            Err(e) => panic!("{example}: {e}"),
        }
    }

    #[test]
    fn names_are_sorted_uppercase_and_unique() {
        for pair in COMMAND_TABLE.windows(2) {
            assert!(
                pair[0].name < pair[1].name,
                "{} before {}",
                pair[0].name,
                pair[1].name
            );
        }
        for e in COMMAND_TABLE {
            assert_eq!(e.name, e.name.to_ascii_uppercase());
        }
    }

    #[test]
    fn examples_parse_and_fit_the_arity() {
        for e in COMMAND_TABLE {
            for example in e.examples {
                parsed(example);
                let argc = example.split(' ').count() as i64;
                assert_eq!(example.split(' ').next(), Some(e.name), "{example}");
                if e.arity >= 0 {
                    assert_eq!(argc, e.arity, "{example}: arity");
                } else {
                    assert!(argc >= -e.arity, "{example}: arity");
                }
            }
        }
    }

    #[test]
    fn write_and_readonly_flags_match_the_command() {
        for e in COMMAND_TABLE {
            let cmds: Vec<Command> = e.examples.iter().map(|x| parsed(x)).collect();
            let writes = cmds
                .iter()
                .any(|c| c.acl_categories() & category::WRITE != 0);
            assert_eq!(e.flags.contains(&"write"), writes, "{}: write flag", e.name);

            let reads = cmds.iter().all(|c| {
                let cats = c.acl_categories();
                cats & category::READ != 0 && cats & category::WRITE == 0
            });
            assert_eq!(
                e.flags.contains(&"readonly"),
                reads,
                "{}: readonly flag",
                e.name
            );
        }
    }

    #[test]
    fn key_positions_match_the_command() {
        for e in COMMAND_TABLE {
            for example in e.examples {
                let args: Vec<&str> = example.split(' ').collect();
                let mut positional = Vec::new();
                if e.first_key > 0 {
                    let last = if e.last_key < 0 {
                        args.len() as i64 + e.last_key
                    } else {
                        e.last_key
                    };
                    let mut i = e.first_key;
                    while i <= last {
                        positional.push(args[i as usize]);
                        i += e.step;
                    }
                }
                let cmd = parsed(example);
                let keys: Vec<&str> = cmd.keys().iter().collect();
                if e.flags.contains(&"movablekeys") {
                    assert!(
                        positional.iter().all(|k| keys.contains(k)),
                        "{example}: {positional:?} not all in {keys:?}"
                    );
                } else {
                    assert_eq!(positional, keys, "{example}: key positions");
                }
            }
        }
    }
}
