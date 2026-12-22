//! Dynamic command catalog for REPL autocomplete, syntax highlighting, hints,
//! and inline help.
//!
//! Command and subcommand names are derived directly from
//! [`ember_protocol::command::table`] so REPL completions never go stale when
//! commands are added to the protocol. Curated docs below enrich each command
//! with argument synopses, functional groups, and one-line summaries; any
//! newly added protocol command without a curated entry falls back to its
//! protocol example and ACL category automatically.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use ember_protocol::command::{category, table, Command};

/// Metadata for a single ember/redis command.
pub(crate) struct CommandInfo {
    /// Uppercase command name (e.g. `"SET"`).
    pub(crate) name: &'static str,
    /// Argument synopsis (e.g. `"key value [EX seconds] [NX|XX]"`).
    pub(crate) args: &'static str,
    /// Functional group for help display.
    pub(crate) group: &'static str,
    /// One-line summary.
    pub(crate) summary: &'static str,
}

const fn doc(
    name: &'static str,
    args: &'static str,
    group: &'static str,
    summary: &'static str,
) -> CommandInfo {
    CommandInfo {
        name,
        args,
        group,
        summary,
    }
}

/// Curated metadata for a specific multi-word subcommand (e.g. `CLIENT KILL`).
pub(crate) struct SubcommandInfo {
    /// Uppercase parent command name (e.g. `"CLIENT"`).
    pub(crate) parent: &'static str,
    /// Uppercase subcommand name (e.g. `"KILL"`).
    pub(crate) name: &'static str,
    /// Argument synopsis for the subcommand.
    pub(crate) args: &'static str,
    /// One-line summary.
    pub(crate) summary: &'static str,
}

const fn subdoc(
    parent: &'static str,
    name: &'static str,
    args: &'static str,
    summary: &'static str,
) -> SubcommandInfo {
    SubcommandInfo {
        parent,
        name,
        args,
        summary,
    }
}

/// Curated help metadata for multi-word subcommands.
static SUBCOMMAND_DOCS: &[SubcommandInfo] = &[
    subdoc(
        "CLIENT",
        "KILL",
        "ip:port | [ID id] [ADDR ip:port] [TYPE type] [SKIPME yes|no]",
        "close client connections matching the given filter",
    ),
    subdoc(
        "ACL",
        "LOAD",
        "",
        "reload ACL rules from the configured aclfile",
    ),
    subdoc(
        "ACL",
        "LOG",
        "[count | RESET]",
        "inspect or reset the ACL security event log",
    ),
    subdoc(
        "ACL",
        "SAVE",
        "",
        "persist the current ACL rules to the configured aclfile",
    ),
];

/// Curated help metadata (argument synopses, groups, summaries) overlaid onto
/// the authoritative command list derived from `ember_protocol::command::table`.
static COMMAND_DOCS: &[CommandInfo] = &[
    // --- connection ---
    doc("AUTH", "[username] password", "connection", "authenticate to the server"),
    doc("CLIENT", "ID | GETNAME | KILL ... | LIST | SETNAME name", "connection", "manage client connections"),
    doc("COMMAND", "[COUNT | DOCS name [...] | GETKEYS | INFO name [...] | LIST]", "connection", "get an array of server command metadata"),
    doc("ECHO", "message", "connection", "echo the given string"),
    doc("PING", "[message]", "connection", "ping the server"),
    doc("QUIT", "", "connection", "close the connection"),
    // --- string ---
    doc("APPEND", "key value", "string", "append a value to a key"),
    doc("DECR", "key", "string", "decrement the integer value of a key by one"),
    doc("DECRBY", "key decrement", "string", "decrement the integer value of a key by the given number"),
    doc("GET", "key", "string", "get the value of a key"),
    doc("GETDEL", "key", "string", "get the value of a key and delete it"),
    doc("GETEX", "key [EX s | PX ms | EXAT ts | PXAT ts-ms | PERSIST]", "string", "get the value of a key and optionally set its expiration"),
    doc("GETRANGE", "key start end", "string", "get a substring of the string stored at a key"),
    doc("GETSET", "key value", "string", "set a key's value and return its old value"),
    doc("INCR", "key", "string", "increment the integer value of a key by one"),
    doc("INCRBY", "key increment", "string", "increment the integer value of a key by the given amount"),
    doc("INCRBYFLOAT", "key increment", "string", "increment the float value of a key by the given amount"),
    doc("MGET", "key [key ...]", "string", "get the values of all the given keys"),
    doc("MSET", "key value [key value ...]", "string", "set multiple keys to multiple values"),
    doc("MSETNX", "key value [key value ...]", "string", "set multiple keys only if none of them exist"),
    doc("PSETEX", "key milliseconds value", "string", "set the value and expiration in milliseconds of a key"),
    doc("SET", "key value [EX seconds | PX milliseconds] [NX|XX]", "string", "set the string value of a key"),
    doc("SETEX", "key seconds value", "string", "set the value and expiration of a key"),
    doc("SETNX", "key value", "string", "set the value of a key, only if the key does not exist"),
    doc("SETRANGE", "key offset value", "string", "overwrite part of a string at key starting at the specified offset"),
    doc("STRLEN", "key", "string", "get the length of the value stored at a key"),
    doc("SUBSTR", "key start end", "string", "get a substring of the string stored at a key (alias for GETRANGE)"),
    // --- bitmap ---
    doc("BITCOUNT", "key [start end [BYTE|BIT]]", "bitmap", "count set bits in a string"),
    doc("BITOP", "AND|OR|XOR|NOT destkey key [key ...]", "bitmap", "perform bitwise operations between strings"),
    doc("BITPOS", "key bit [start [end [BYTE|BIT]]]", "bitmap", "find first set or clear bit in a string"),
    doc("GETBIT", "key offset", "bitmap", "return the bit value at offset in the string"),
    doc("SETBIT", "key offset value", "bitmap", "set or clear the bit at offset in the string"),
    // --- generic ---
    doc("COPY", "source destination [REPLACE]", "generic", "copy the value of a key to a new key"),
    doc("DEL", "key [key ...]", "generic", "delete one or more keys"),
    doc("EXISTS", "key [key ...]", "generic", "determine if a key exists"),
    doc("EXPIRE", "key seconds", "generic", "set a key's time to live in seconds"),
    doc("EXPIREAT", "key timestamp", "generic", "set expiry at an absolute unix timestamp (seconds)"),
    doc("EXPIRETIME", "key", "generic", "get the absolute unix expiry timestamp of a key in seconds"),
    doc("KEYS", "pattern", "generic", "find all keys matching the given pattern"),
    doc("OBJECT", "ENCODING key | REFCOUNT key", "generic", "inspect the internal encoding of a value"),
    doc("PERSIST", "key", "generic", "remove the expiration from a key"),
    doc("PEXPIRE", "key milliseconds", "generic", "set a key's time to live in milliseconds"),
    doc("PEXPIREAT", "key timestamp-ms", "generic", "set expiry at an absolute unix timestamp (milliseconds)"),
    doc("PEXPIRETIME", "key", "generic", "get the absolute unix expiry timestamp of a key in milliseconds"),
    doc("PTTL", "key", "generic", "get the time to live for a key in milliseconds"),
    doc("RANDOMKEY", "", "generic", "return a random key from the keyspace"),
    doc("RENAME", "key newkey", "generic", "rename a key"),
    doc("SCAN", "cursor [MATCH pattern] [COUNT count]", "generic", "incrementally iterate the keys space"),
    doc("SORT", "key [ASC|DESC] [ALPHA] [LIMIT offset count] [STORE destination]", "generic", "sort the elements in a list, set, or sorted set"),
    doc("TOUCH", "key [key ...]", "generic", "alter the last access time of a key, returning count of existing keys"),
    doc("TTL", "key", "generic", "get the time to live for a key in seconds"),
    doc("TYPE", "key", "generic", "determine the type stored at key"),
    doc("UNLINK", "key [key ...]", "generic", "delete keys asynchronously"),
    // --- list ---
    doc("BLPOP", "key [key ...] timeout", "list", "remove and return the first element, or block until one is available"),
    doc("BRPOP", "key [key ...] timeout", "list", "remove and return the last element, or block until one is available"),
    doc("LINDEX", "key index", "list", "get an element from a list by its index"),
    doc("LINSERT", "key BEFORE|AFTER pivot element", "list", "insert an element before or after another element in a list"),
    doc("LLEN", "key", "list", "get the length of a list"),
    doc("LMOVE", "source destination LEFT|RIGHT LEFT|RIGHT", "list", "pop an element from one list and push it to another"),
    doc("LMPOP", "numkeys key [key ...] LEFT|RIGHT [COUNT n]", "list", "pop elements from the first non-empty list"),
    doc("LPOP", "key [count]", "list", "remove and return the first element of a list"),
    doc("LPOS", "key element [RANK rank] [COUNT count] [MAXLEN maxlen]", "list", "return the index of matching elements in a list"),
    doc("LPUSH", "key value [value ...]", "list", "prepend one or more values to a list"),
    doc("LRANGE", "key start stop", "list", "get a range of elements from a list"),
    doc("LREM", "key count element", "list", "remove elements from a list"),
    doc("LSET", "key index element", "list", "set the value of an element in a list by its index"),
    doc("LTRIM", "key start stop", "list", "trim a list to the specified range"),
    doc("RPOP", "key [count]", "list", "remove and return the last element of a list"),
    doc("RPUSH", "key value [value ...]", "list", "append one or more values to a list"),
    // --- hash ---
    doc("HDEL", "key field [field ...]", "hash", "delete one or more hash fields"),
    doc("HEXISTS", "key field", "hash", "determine if a hash field exists"),
    doc("HGET", "key field", "hash", "get the value of a hash field"),
    doc("HGETALL", "key", "hash", "get all fields and values in a hash"),
    doc("HINCRBY", "key field increment", "hash", "increment the integer value of a hash field"),
    doc("HINCRBYFLOAT", "key field increment", "hash", "increment the float value of a hash field"),
    doc("HKEYS", "key", "hash", "get all field names in a hash"),
    doc("HLEN", "key", "hash", "get the number of fields in a hash"),
    doc("HMGET", "key field [field ...]", "hash", "get the values of multiple hash fields"),
    doc("HRANDFIELD", "key [count [WITHVALUES]]", "hash", "get one or more random fields from a hash"),
    doc("HSCAN", "key cursor [MATCH pattern] [COUNT count]", "hash", "incrementally iterate hash fields"),
    doc("HSET", "key field value [field value ...]", "hash", "set the value of a hash field"),
    doc("HVALS", "key", "hash", "get all values in a hash"),
    // --- set ---
    doc("SADD", "key member [member ...]", "set", "add one or more members to a set"),
    doc("SCARD", "key", "set", "get the number of members in a set"),
    doc("SDIFF", "key [key ...]", "set", "subtract multiple sets"),
    doc("SDIFFSTORE", "destination key [key ...]", "set", "subtract multiple sets and store the result in a key"),
    doc("SINTER", "key [key ...]", "set", "intersect multiple sets"),
    doc("SINTERCARD", "numkeys key [key ...] [LIMIT count]", "set", "intersect multiple sets and return the cardinality"),
    doc("SINTERSTORE", "destination key [key ...]", "set", "intersect multiple sets and store the result in a key"),
    doc("SISMEMBER", "key member", "set", "determine if a value is a member of a set"),
    doc("SMEMBERS", "key", "set", "get all members in a set"),
    doc("SMISMEMBER", "key member [member ...]", "set", "determine whether multiple values are members of a set"),
    doc("SMOVE", "source destination member", "set", "move a member from one set to another"),
    doc("SPOP", "key [count]", "set", "remove and return one or more random members from a set"),
    doc("SRANDMEMBER", "key [count]", "set", "get one or more random members from a set"),
    doc("SREM", "key member [member ...]", "set", "remove one or more members from a set"),
    doc("SSCAN", "key cursor [MATCH pattern] [COUNT count]", "set", "incrementally iterate set members"),
    doc("SUNION", "key [key ...]", "set", "add multiple sets"),
    doc("SUNIONSTORE", "destination key [key ...]", "set", "add multiple sets and store the result in a key"),
    // --- sorted set ---
    doc("ZADD", "key [NX|XX] [GT|LT] [CH] score member [score member ...]", "sorted_set", "add one or more members to a sorted set"),
    doc("ZCARD", "key", "sorted_set", "get the number of members in a sorted set"),
    doc("ZCOUNT", "key min max", "sorted_set", "count members in a sorted set with scores in the given range"),
    doc("ZDIFF", "numkeys key [key ...] [WITHSCORES]", "sorted_set", "subtract multiple sorted sets"),
    doc("ZDIFFSTORE", "destkey numkeys key [key ...]", "sorted_set", "subtract multiple sorted sets and store the result in a new key"),
    doc("ZINCRBY", "key increment member", "sorted_set", "increment the score of a member in a sorted set"),
    doc("ZINTER", "numkeys key [key ...] [WITHSCORES]", "sorted_set", "intersect multiple sorted sets"),
    doc("ZINTERSTORE", "destkey numkeys key [key ...]", "sorted_set", "intersect multiple sorted sets and store the result in a new key"),
    doc("ZMPOP", "numkeys key [key ...] MIN|MAX [COUNT n]", "sorted_set", "pop elements from the first non-empty sorted set"),
    doc("ZPOPMAX", "key [count]", "sorted_set", "remove and return members with the highest scores"),
    doc("ZPOPMIN", "key [count]", "sorted_set", "remove and return members with the lowest scores"),
    doc("ZRANDMEMBER", "key [count [WITHSCORES]]", "sorted_set", "get one or more random members from a sorted set"),
    doc("ZRANGE", "key start stop [WITHSCORES]", "sorted_set", "return a range of members by index"),
    doc("ZRANGEBYSCORE", "key min max [WITHSCORES] [LIMIT offset count]", "sorted_set", "return members with scores between min and max"),
    doc("ZRANK", "key member", "sorted_set", "determine the index of a member in a sorted set"),
    doc("ZREM", "key member [member ...]", "sorted_set", "remove one or more members from a sorted set"),
    doc("ZREVRANGE", "key start stop [WITHSCORES]", "sorted_set", "return a range of members by index, from high to low score"),
    doc("ZREVRANGEBYSCORE", "key max min [WITHSCORES] [LIMIT offset count]", "sorted_set", "return members with scores between max and min, descending"),
    doc("ZREVRANK", "key member", "sorted_set", "determine the index of a member in a sorted set, high to low"),
    doc("ZSCAN", "key cursor [MATCH pattern] [COUNT count]", "sorted_set", "incrementally iterate sorted set members"),
    doc("ZSCORE", "key member", "sorted_set", "get the score of a member in a sorted set"),
    doc("ZUNION", "numkeys key [key ...] [WITHSCORES]", "sorted_set", "add multiple sorted sets"),
    doc("ZUNIONSTORE", "destkey numkeys key [key ...]", "sorted_set", "add multiple sorted sets and store the result in a new key"),
    // --- server ---
    doc("ACL", "CAT [category] | DELUSER username [...] | GETUSER username | LIST | LOAD | LOG [count | RESET] | SAVE | SETUSER username [rule ...] | USERS | WHOAMI", "server", "manage access control lists"),
    doc("BGREWRITEAOF", "", "server", "asynchronously rewrite the append-only file"),
    doc("BGSAVE", "", "server", "asynchronously save the dataset to disk"),
    doc("CONFIG", "GET pattern | SET param value | REWRITE", "server", "get, set, or rewrite server configuration"),
    doc("DBSIZE", "", "server", "return the number of keys in the database"),
    doc("FLUSHALL", "[ASYNC]", "server", "remove all keys from all databases (alias for FLUSHDB in ember)"),
    doc("FLUSHDB", "[ASYNC]", "server", "remove all keys from the current database"),
    doc("INFO", "[section]", "server", "get information and statistics about the server"),
    doc("LASTSAVE", "", "server", "return the unix timestamp of the last successful save"),
    doc("MEMORY", "USAGE key [SAMPLES count]", "server", "inspect server and key memory usage"),
    doc("MONITOR", "", "server", "stream all commands processed by the server"),
    doc("ROLE", "", "server", "return the role of the server in replication"),
    doc("SLOWLOG", "GET [count] | LEN | RESET", "server", "manage the slow log"),
    doc("TIME", "", "server", "return the current server time"),
    doc("WAIT", "numreplicas timeout", "server", "wait for synchronous replication of previous writes"),
    // --- pubsub ---
    doc("PSUBSCRIBE", "pattern [pattern ...]", "pubsub", "listen for messages published to channels matching patterns"),
    doc("PUBLISH", "channel message", "pubsub", "post a message to a channel"),
    doc("PUBSUB", "CHANNELS [pattern] | NUMSUB [channel ...] | NUMPAT", "pubsub", "inspect the pub/sub subsystem"),
    doc("PUNSUBSCRIBE", "[pattern [pattern ...]]", "pubsub", "stop listening for messages matching patterns"),
    doc("SUBSCRIBE", "channel [channel ...]", "pubsub", "listen for messages published to channels"),
    doc("UNSUBSCRIBE", "[channel [channel ...]]", "pubsub", "stop listening for messages on channels"),
    // --- cluster ---
    doc("ASKING", "", "cluster", "signal that the next command is for a migrating slot"),
    doc("CLUSTER", "subcommand [args...]", "cluster", "cluster management commands"),
    doc("MIGRATE", "host port key db timeout [COPY] [REPLACE] [AUTH pw | AUTH2 user pw]", "cluster", "atomically transfer a key to another server"),
    doc("RESTORE", "key ttl serialized-value [REPLACE]", "cluster", "create a key from a serialized value"),
    // --- transactions ---
    doc("DISCARD", "", "transactions", "discard all commands issued after MULTI"),
    doc("EXEC", "", "transactions", "execute all commands issued after MULTI"),
    doc("MULTI", "", "transactions", "mark the start of a transaction block"),
    doc("UNWATCH", "", "transactions", "forget about all watched keys"),
    doc("WATCH", "key [key ...]", "transactions", "watch keys for optimistic locking before MULTI/EXEC"),
    // --- hyperloglog ---
    doc("PFADD", "key [element [element ...]]", "hyperloglog", "add elements to a HyperLogLog"),
    doc("PFCOUNT", "key [key ...]", "hyperloglog", "return the approximated cardinality of one or more HyperLogLogs"),
    doc("PFMERGE", "destkey [sourcekey ...]", "hyperloglog", "merge multiple HyperLogLogs into a destination key"),
    // --- vector ---
    doc("VADD", "key element f32 [f32 ...] [METRIC COSINE|L2|IP] [QUANT F32|F16|I8] [M n] [EF n]", "vector", "add a vector element to a vector set"),
    doc("VADD_BATCH", "key DIM n [BINARY] element f32... [element f32...] [METRIC ...] [QUANT ...]", "vector", "add multiple vector elements in a single command"),
    doc("VCARD", "key", "vector", "return the number of elements in a vector set"),
    doc("VDIM", "key", "vector", "return the dimensionality of a vector set"),
    doc("VGET", "key element", "vector", "retrieve the stored vector for an element"),
    doc("VINFO", "key", "vector", "return metadata about a vector set"),
    doc("VREM", "key element", "vector", "remove an element from a vector set"),
    doc("VSIM", "key f32 [f32 ...] COUNT k [EF n] [WITHSCORES]", "vector", "search for the k nearest neighbors of a query vector"),
    // --- protobuf ---
    doc("PROTO.DELFIELD", "key field_path", "protobuf", "clear a field in a stored protobuf message to its default value"),
    doc("PROTO.DESCRIBE", "name", "protobuf", "list message types defined in a registered protobuf schema"),
    doc("PROTO.FIND", "cursor field_path value [MATCH pattern] [TYPE typename] [COUNT count]", "protobuf", "scan protobuf keys matching a field value"),
    doc("PROTO.GET", "key", "protobuf", "get the type name and raw bytes of a protobuf key"),
    doc("PROTO.GETFIELD", "key field_path", "protobuf", "read a single field from a stored protobuf value"),
    doc("PROTO.REGISTER", "name descriptor_bytes", "protobuf", "register a compiled protobuf FileDescriptorSet schema"),
    doc("PROTO.SCAN", "cursor [MATCH pattern] [COUNT count] [TYPE typename]", "protobuf", "incrementally iterate protobuf keys"),
    doc("PROTO.SCHEMAS", "", "protobuf", "list all registered protobuf schema names"),
    doc("PROTO.SET", "key type_name data [EX seconds | PX ms] [NX|XX]", "protobuf", "validate and store a protobuf message"),
    doc("PROTO.SETFIELD", "key field_path value", "protobuf", "update a single scalar field in a stored protobuf message"),
    doc("PROTO.TYPE", "key", "protobuf", "return the protobuf message type name stored at a key"),
];

struct CommandCatalog {
    /// All commands from `ember_protocol::command::table`, sorted by name.
    commands: Vec<CommandInfo>,
    /// Multi-word parent -> sorted unique subcommand names, derived from `table::examples()`.
    subcommands: Vec<(&'static str, Vec<&'static str>)>,
}

fn catalog() -> &'static CommandCatalog {
    static CATALOG: OnceLock<CommandCatalog> = OnceLock::new();
    CATALOG.get_or_init(build_catalog)
}

fn build_catalog() -> CommandCatalog {
    // Track each unique command from `ember_protocol::command::table::examples()`
    // alongside its first example and any derived subcommands.
    let mut first_example: BTreeMap<&'static str, &'static str> = BTreeMap::new();
    let mut sub_map: BTreeMap<&'static str, BTreeSet<&'static str>> = BTreeMap::new();

    for example in table::examples() {
        let mut tokens = example.split(' ');
        let Some(name) = tokens.next() else {
            continue;
        };
        first_example.entry(name).or_insert(example);

        if let Ok(parsed) = table::parse_example(example) {
            if parsed.acl_name().contains('|') {
                if let Some(sub) = tokens.next() {
                    sub_map.entry(name).or_default().insert(sub);
                }
            }
        }
    }

    let mut commands = Vec::with_capacity(first_example.len());
    for (name, example) in first_example {
        if let Some(curated) = COMMAND_DOCS.iter().find(|d| d.name == name) {
            commands.push(CommandInfo {
                name,
                args: curated.args,
                group: curated.group,
                summary: curated.summary,
            });
        } else {
            // Fallback for any newly added protocol command not yet in COMMAND_DOCS.
            let args = example.split_once(' ').map_or("", |(_, rest)| rest);
            let group = table::parse_example(example)
                .ok()
                .map_or("other", infer_group);
            commands.push(CommandInfo {
                name,
                args,
                group,
                summary: "ember protocol command",
            });
        }
    }

    let subcommands = sub_map
        .into_iter()
        .map(|(parent, subs)| (parent, subs.into_iter().collect()))
        .collect();

    CommandCatalog {
        commands,
        subcommands,
    }
}

const CATEGORY_GROUPS: &[(u64, &str)] = &[
    (category::STRING, "string"),
    (category::LIST, "list"),
    (category::HASH, "hash"),
    (category::SET, "set"),
    (category::SORTEDSET, "sorted_set"),
    (category::HYPERLOGLOG, "hyperloglog"),
    (category::PUBSUB, "pubsub"),
    (category::CLUSTER, "cluster"),
    (category::TRANSACTION, "transactions"),
    (category::CONNECTION, "connection"),
    (category::KEYSPACE, "generic"),
    (category::SERVER, "server"),
];

/// Maps a parsed protocol command's ACL categories to a CLI help group when no
/// curated entry exists in `COMMAND_DOCS`.
fn infer_group(cmd: Command) -> &'static str {
    let cats = cmd.acl_categories();
    CATEGORY_GROUPS
        .iter()
        .find_map(|&(mask, group)| (cats & mask != 0).then_some(group))
        .unwrap_or("other")
}

/// Looks up a command by name (ASCII case-insensitive).
pub(crate) fn find_command(name: &str) -> Option<&'static CommandInfo> {
    catalog()
        .commands
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(name))
}

/// Returns an iterator over all known command names for autocomplete.
pub(crate) fn command_names() -> impl Iterator<Item = &'static str> {
    catalog().commands.iter().map(|c| c.name)
}

/// Looks up curated help metadata for a specific multi-word subcommand
/// (ASCII case-insensitive).
pub(crate) fn find_subcommand_doc(parent: &str, sub: &str) -> Option<&'static SubcommandInfo> {
    SUBCOMMAND_DOCS
        .iter()
        .find(|d| d.parent.eq_ignore_ascii_case(parent) && d.name.eq_ignore_ascii_case(sub))
}

/// Returns subcommand names for multi-word commands (ASCII case-insensitive).
pub(crate) fn subcommands(parent: &str) -> &'static [&'static str] {
    catalog()
        .subcommands
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(parent))
        .map_or(&[], |(_, subs)| subs.as_slice())
}

/// Groups commands by their functional group for help display.
pub(crate) fn commands_by_group() -> BTreeMap<&'static str, Vec<&'static CommandInfo>> {
    let mut groups = BTreeMap::new();
    for cmd in &catalog().commands {
        groups.entry(cmd.group).or_insert_with(Vec::new).push(cmd);
    }
    groups
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use ember_protocol::command::table;

    use super::{
        catalog, command_names, commands_by_group, find_command, find_subcommand_doc, infer_group,
        subcommands, COMMAND_DOCS, SUBCOMMAND_DOCS,
    };

    #[test]
    fn find_command_case_insensitive() {
        assert_eq!(find_command("set").map(|c| c.name), Some("SET"));
        assert_eq!(find_command("SET").map(|c| c.name), Some("SET"));
        assert_eq!(find_command("Set").map(|c| c.name), Some("SET"));
        assert_eq!(find_command("memory").map(|c| c.name), Some("MEMORY"));
        assert_eq!(find_command("getdel").map(|c| c.name), Some("GETDEL"));
        assert_eq!(find_command("getex").map(|c| c.name), Some("GETEX"));
        assert_eq!(find_command("proto.set").map(|c| c.name), Some("PROTO.SET"));
        assert_eq!(find_command("vsim").map(|c| c.name), Some("VSIM"));
    }

    #[test]
    fn find_unknown_command() {
        assert!(find_command("NOTACOMMAND").is_none());
    }

    #[test]
    fn command_names_match_protocol_command_table_exactly() {
        let protocol_names: HashSet<&'static str> = table::examples()
            .filter_map(|ex| ex.split(' ').next())
            .collect();
        let cli_names: HashSet<&'static str> = command_names().collect();

        assert_eq!(cli_names, protocol_names);
        assert!(cli_names.contains("PROTO.SET"));
        assert!(cli_names.contains("PROTO.REGISTER"));
        assert!(cli_names.contains("VADD"));
        assert!(cli_names.contains("VSIM"));
    }

    #[test]
    fn every_curated_doc_matches_a_real_protocol_command() {
        let cli_names: HashSet<&'static str> = command_names().collect();
        let mut seen = HashSet::new();
        for doc in COMMAND_DOCS {
            assert!(
                seen.insert(doc.name),
                "duplicate COMMAND_DOCS entry '{}'",
                doc.name
            );
            assert!(
                cli_names.contains(doc.name),
                "stale COMMAND_DOCS entry '{}' is not in protocol COMMAND_TABLE",
                doc.name
            );
        }
    }

    #[test]
    fn command_names_unique_and_single_token() {
        let mut seen = HashSet::new();
        for name in command_names() {
            assert!(
                !name.contains(char::is_whitespace),
                "command name '{name}' must be a single token"
            );
            assert!(seen.insert(name), "duplicate command name '{name}'");
        }
        assert!(seen.contains("GET"));
        assert!(seen.contains("SET"));
        assert!(seen.contains("MEMORY"));
    }

    #[test]
    fn groups_cover_all_commands() {
        let groups = commands_by_group();
        let total: usize = groups.values().map(Vec::len).sum();
        assert_eq!(total, catalog().commands.len());
    }

    #[test]
    fn commands_sorted_within_groups() {
        for (group_name, cmds) in commands_by_group() {
            for pair in cmds.windows(2) {
                assert!(
                    pair[0].name < pair[1].name,
                    "commands in group '{group_name}' not strictly sorted: {} >= {}",
                    pair[0].name,
                    pair[1].name,
                );
            }
        }
    }

    #[test]
    fn subcommands_match_derived_table() {
        for (parent, _) in &catalog().subcommands {
            assert!(!subcommands(parent).is_empty());
            assert!(!subcommands(&parent.to_lowercase()).is_empty());
            assert!(
                find_command(parent).is_some(),
                "subcommand parent '{parent}' missing from commands"
            );
        }
        assert!(subcommands("SET").is_empty());
        assert!(subcommands("GET").is_empty());
        assert!(subcommands("BITOP").is_empty());
    }

    #[test]
    fn subcommands_cluster_and_command_include_all_protocol_entries() {
        let cluster_subs = subcommands("CLUSTER");
        assert!(cluster_subs.contains(&"ADDSLOTSRANGE"));
        assert!(cluster_subs.contains(&"INFO"));
        assert!(cluster_subs.contains(&"NODES"));
        assert!(cluster_subs.contains(&"SETSLOT"));

        let command_subs = subcommands("COMMAND");
        assert_eq!(command_subs, &["COUNT", "DOCS", "GETKEYS", "INFO", "LIST"]);
    }

    #[test]
    fn subcommands_memory_slowlog_and_pubsub() {
        assert_eq!(subcommands("MEMORY"), &["USAGE"]);
        assert_eq!(subcommands("memory"), &["USAGE"]);
        assert_eq!(subcommands("SLOWLOG"), &["GET", "LEN", "RESET"]);
        assert_eq!(subcommands("PUBSUB"), &["CHANNELS", "NUMPAT", "NUMSUB"]);
        assert!(subcommands("SET").is_empty());
    }

    #[test]
    fn subcommands_sorted() {
        for (parent, subs) in &catalog().subcommands {
            assert!(!subs.is_empty(), "{parent} has empty subcommand list");
            for pair in subs.windows(2) {
                assert!(
                    pair[0] < pair[1],
                    "{parent} subcommands not strictly sorted: {} >= {}",
                    pair[0],
                    pair[1],
                );
            }
        }
    }

    #[test]
    fn curated_subcommand_docs_match_protocol_and_cover_client_kill_and_acl_ops() {
        for doc in SUBCOMMAND_DOCS {
            assert!(
                subcommands(doc.parent).contains(&doc.name),
                "stale SUBCOMMAND_DOCS entry '{} {}' not in protocol subcommands",
                doc.parent,
                doc.name
            );
        }

        assert!(find_subcommand_doc("client", "kill").is_some());
        assert!(find_subcommand_doc("acl", "load").is_some());
        assert!(find_subcommand_doc("acl", "log").is_some());
        assert!(find_subcommand_doc("acl", "save").is_some());

        let client = find_command("CLIENT").unwrap();
        assert!(client.args.contains("KILL"), "{}", client.args);
        let acl = find_command("ACL").unwrap();
        assert!(acl.args.contains("LOAD"), "{}", acl.args);
        assert!(acl.args.contains("LOG"), "{}", acl.args);
        assert!(acl.args.contains("SAVE"), "{}", acl.args);
    }

    #[test]
    fn hyperloglog_commands_map_to_hyperloglog_group() {
        for (name, example) in [
            ("PFADD", "PFADD hll a"),
            ("PFCOUNT", "PFCOUNT hll"),
            ("PFMERGE", "PFMERGE dst src"),
        ] {
            let parsed = table::parse_example(example).unwrap();
            assert_eq!(infer_group(parsed), "hyperloglog");
            assert_eq!(find_command(name).unwrap().group, "hyperloglog");
        }
    }
}
