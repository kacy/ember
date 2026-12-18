//! Static command metadata for autocomplete and inline help.
//!
//! This is a thin client — we never validate commands locally.
//! This table only drives tab-completion, syntax highlighting, hints,
//! and the `help` display.

use std::collections::BTreeMap;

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

const fn cmd(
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

/// All known commands, grouped by category and sorted alphabetically within
/// each group.
///
/// Kept as a flat static slice for zero initialization cost and fast linear
/// scanning during interactive autocomplete and highlighting.
pub(crate) static COMMANDS: &[CommandInfo] = &[
    // --- connection ---
    cmd("AUTH", "[username] password", "connection", "authenticate to the server"),
    cmd("CLIENT", "ID | GETNAME | LIST | SETNAME name", "connection", "manage client connections"),
    cmd("COMMAND", "[COUNT | INFO name [name ...] | DOCS name [name ...]]", "connection", "get an array of server command metadata"),
    cmd("ECHO", "message", "connection", "echo the given string"),
    cmd("PING", "[message]", "connection", "ping the server"),
    cmd("QUIT", "", "connection", "close the connection"),
    // --- string ---
    cmd("APPEND", "key value", "string", "append a value to a key"),
    cmd("DECR", "key", "string", "decrement the integer value of a key by one"),
    cmd("DECRBY", "key decrement", "string", "decrement the integer value of a key by the given number"),
    cmd("GET", "key", "string", "get the value of a key"),
    cmd("GETDEL", "key", "string", "get the value of a key and delete it"),
    cmd("GETEX", "key [EX s | PX ms | EXAT ts | PXAT ts-ms | PERSIST]", "string", "get the value of a key and optionally set its expiration"),
    cmd("GETRANGE", "key start end", "string", "get a substring of the string stored at a key"),
    cmd("GETSET", "key value", "string", "set a key's value and return its old value"),
    cmd("INCR", "key", "string", "increment the integer value of a key by one"),
    cmd("INCRBY", "key increment", "string", "increment the integer value of a key by the given amount"),
    cmd("INCRBYFLOAT", "key increment", "string", "increment the float value of a key by the given amount"),
    cmd("MGET", "key [key ...]", "string", "get the values of all the given keys"),
    cmd("MSET", "key value [key value ...]", "string", "set multiple keys to multiple values"),
    cmd("MSETNX", "key value [key value ...]", "string", "set multiple keys only if none of them exist"),
    cmd("PSETEX", "key milliseconds value", "string", "set the value and expiration in milliseconds of a key"),
    cmd("SET", "key value [EX seconds | PX milliseconds] [NX|XX]", "string", "set the string value of a key"),
    cmd("SETEX", "key seconds value", "string", "set the value and expiration of a key"),
    cmd("SETNX", "key value", "string", "set the value of a key, only if the key does not exist"),
    cmd("SETRANGE", "key offset value", "string", "overwrite part of a string at key starting at the specified offset"),
    cmd("STRLEN", "key", "string", "get the length of the value stored at a key"),
    cmd("SUBSTR", "key start end", "string", "get a substring of the string stored at a key (alias for GETRANGE)"),
    // --- bitmap ---
    cmd("BITCOUNT", "key [start end [BYTE|BIT]]", "bitmap", "count set bits in a string"),
    cmd("BITOP", "AND|OR|XOR|NOT destkey key [key ...]", "bitmap", "perform bitwise operations between strings"),
    cmd("BITPOS", "key bit [start [end [BYTE|BIT]]]", "bitmap", "find first set or clear bit in a string"),
    cmd("GETBIT", "key offset", "bitmap", "return the bit value at offset in the string"),
    cmd("SETBIT", "key offset value", "bitmap", "set or clear the bit at offset in the string"),
    // --- generic ---
    cmd("COPY", "source destination [REPLACE]", "generic", "copy the value of a key to a new key"),
    cmd("DEL", "key [key ...]", "generic", "delete one or more keys"),
    cmd("EXISTS", "key [key ...]", "generic", "determine if a key exists"),
    cmd("EXPIRE", "key seconds", "generic", "set a key's time to live in seconds"),
    cmd("EXPIREAT", "key timestamp", "generic", "set expiry at an absolute unix timestamp (seconds)"),
    cmd("EXPIRETIME", "key", "generic", "get the absolute unix expiry timestamp of a key in seconds"),
    cmd("KEYS", "pattern", "generic", "find all keys matching the given pattern"),
    cmd("OBJECT", "ENCODING key | REFCOUNT key", "generic", "inspect the internal encoding of a value"),
    cmd("PERSIST", "key", "generic", "remove the expiration from a key"),
    cmd("PEXPIRE", "key milliseconds", "generic", "set a key's time to live in milliseconds"),
    cmd("PEXPIREAT", "key timestamp-ms", "generic", "set expiry at an absolute unix timestamp (milliseconds)"),
    cmd("PEXPIRETIME", "key", "generic", "get the absolute unix expiry timestamp of a key in milliseconds"),
    cmd("PTTL", "key", "generic", "get the time to live for a key in milliseconds"),
    cmd("RANDOMKEY", "", "generic", "return a random key from the keyspace"),
    cmd("RENAME", "key newkey", "generic", "rename a key"),
    cmd("SCAN", "cursor [MATCH pattern] [COUNT count]", "generic", "incrementally iterate the keys space"),
    cmd("SORT", "key [ASC|DESC] [ALPHA] [LIMIT offset count] [STORE destination]", "generic", "sort the elements in a list, set, or sorted set"),
    cmd("TOUCH", "key [key ...]", "generic", "alter the last access time of a key, returning count of existing keys"),
    cmd("TTL", "key", "generic", "get the time to live for a key in seconds"),
    cmd("TYPE", "key", "generic", "determine the type stored at key"),
    cmd("UNLINK", "key [key ...]", "generic", "delete keys asynchronously"),
    // --- list ---
    cmd("BLPOP", "key [key ...] timeout", "list", "remove and return the first element, or block until one is available"),
    cmd("BRPOP", "key [key ...] timeout", "list", "remove and return the last element, or block until one is available"),
    cmd("LINDEX", "key index", "list", "get an element from a list by its index"),
    cmd("LINSERT", "key BEFORE|AFTER pivot element", "list", "insert an element before or after another element in a list"),
    cmd("LLEN", "key", "list", "get the length of a list"),
    cmd("LMOVE", "source destination LEFT|RIGHT LEFT|RIGHT", "list", "pop an element from one list and push it to another"),
    cmd("LMPOP", "numkeys key [key ...] LEFT|RIGHT [COUNT n]", "list", "pop elements from the first non-empty list"),
    cmd("LPOP", "key [count]", "list", "remove and return the first element of a list"),
    cmd("LPOS", "key element [RANK rank] [COUNT count] [MAXLEN maxlen]", "list", "return the index of matching elements in a list"),
    cmd("LPUSH", "key value [value ...]", "list", "prepend one or more values to a list"),
    cmd("LRANGE", "key start stop", "list", "get a range of elements from a list"),
    cmd("LREM", "key count element", "list", "remove elements from a list"),
    cmd("LSET", "key index element", "list", "set the value of an element in a list by its index"),
    cmd("LTRIM", "key start stop", "list", "trim a list to the specified range"),
    cmd("RPOP", "key [count]", "list", "remove and return the last element of a list"),
    cmd("RPUSH", "key value [value ...]", "list", "append one or more values to a list"),
    // --- hash ---
    cmd("HDEL", "key field [field ...]", "hash", "delete one or more hash fields"),
    cmd("HEXISTS", "key field", "hash", "determine if a hash field exists"),
    cmd("HGET", "key field", "hash", "get the value of a hash field"),
    cmd("HGETALL", "key", "hash", "get all fields and values in a hash"),
    cmd("HINCRBY", "key field increment", "hash", "increment the integer value of a hash field"),
    cmd("HINCRBYFLOAT", "key field increment", "hash", "increment the float value of a hash field"),
    cmd("HKEYS", "key", "hash", "get all field names in a hash"),
    cmd("HLEN", "key", "hash", "get the number of fields in a hash"),
    cmd("HMGET", "key field [field ...]", "hash", "get the values of multiple hash fields"),
    cmd("HRANDFIELD", "key [count [WITHVALUES]]", "hash", "get one or more random fields from a hash"),
    cmd("HSCAN", "key cursor [MATCH pattern] [COUNT count]", "hash", "incrementally iterate hash fields"),
    cmd("HSET", "key field value [field value ...]", "hash", "set the value of a hash field"),
    cmd("HVALS", "key", "hash", "get all values in a hash"),
    // --- set ---
    cmd("SADD", "key member [member ...]", "set", "add one or more members to a set"),
    cmd("SCARD", "key", "set", "get the number of members in a set"),
    cmd("SDIFF", "key [key ...]", "set", "subtract multiple sets"),
    cmd("SDIFFSTORE", "destination key [key ...]", "set", "subtract multiple sets and store the result in a key"),
    cmd("SINTER", "key [key ...]", "set", "intersect multiple sets"),
    cmd("SINTERCARD", "numkeys key [key ...] [LIMIT count]", "set", "intersect multiple sets and return the cardinality"),
    cmd("SINTERSTORE", "destination key [key ...]", "set", "intersect multiple sets and store the result in a key"),
    cmd("SISMEMBER", "key member", "set", "determine if a value is a member of a set"),
    cmd("SMEMBERS", "key", "set", "get all members in a set"),
    cmd("SMISMEMBER", "key member [member ...]", "set", "determine whether multiple values are members of a set"),
    cmd("SMOVE", "source destination member", "set", "move a member from one set to another"),
    cmd("SPOP", "key [count]", "set", "remove and return one or more random members from a set"),
    cmd("SRANDMEMBER", "key [count]", "set", "get one or more random members from a set"),
    cmd("SREM", "key member [member ...]", "set", "remove one or more members from a set"),
    cmd("SSCAN", "key cursor [MATCH pattern] [COUNT count]", "set", "incrementally iterate set members"),
    cmd("SUNION", "key [key ...]", "set", "add multiple sets"),
    cmd("SUNIONSTORE", "destination key [key ...]", "set", "add multiple sets and store the result in a key"),
    // --- sorted set ---
    cmd("ZADD", "key [NX|XX] [GT|LT] [CH] score member [score member ...]", "sorted_set", "add one or more members to a sorted set"),
    cmd("ZCARD", "key", "sorted_set", "get the number of members in a sorted set"),
    cmd("ZCOUNT", "key min max", "sorted_set", "count members in a sorted set with scores in the given range"),
    cmd("ZDIFF", "numkeys key [key ...] [WITHSCORES]", "sorted_set", "subtract multiple sorted sets"),
    cmd("ZDIFFSTORE", "destkey numkeys key [key ...]", "sorted_set", "subtract multiple sorted sets and store the result in a new key"),
    cmd("ZINCRBY", "key increment member", "sorted_set", "increment the score of a member in a sorted set"),
    cmd("ZINTER", "numkeys key [key ...] [WITHSCORES]", "sorted_set", "intersect multiple sorted sets"),
    cmd("ZINTERSTORE", "destkey numkeys key [key ...]", "sorted_set", "intersect multiple sorted sets and store the result in a new key"),
    cmd("ZMPOP", "numkeys key [key ...] MIN|MAX [COUNT n]", "sorted_set", "pop elements from the first non-empty sorted set"),
    cmd("ZPOPMAX", "key [count]", "sorted_set", "remove and return members with the highest scores"),
    cmd("ZPOPMIN", "key [count]", "sorted_set", "remove and return members with the lowest scores"),
    cmd("ZRANDMEMBER", "key [count [WITHSCORES]]", "sorted_set", "get one or more random members from a sorted set"),
    cmd("ZRANGE", "key start stop [WITHSCORES]", "sorted_set", "return a range of members by index"),
    cmd("ZRANGEBYSCORE", "key min max [WITHSCORES] [LIMIT offset count]", "sorted_set", "return members with scores between min and max"),
    cmd("ZRANK", "key member", "sorted_set", "determine the index of a member in a sorted set"),
    cmd("ZREM", "key member [member ...]", "sorted_set", "remove one or more members from a sorted set"),
    cmd("ZREVRANGE", "key start stop [WITHSCORES]", "sorted_set", "return a range of members by index, from high to low score"),
    cmd("ZREVRANGEBYSCORE", "key max min [WITHSCORES] [LIMIT offset count]", "sorted_set", "return members with scores between max and min, descending"),
    cmd("ZREVRANK", "key member", "sorted_set", "determine the index of a member in a sorted set, high to low"),
    cmd("ZSCAN", "key cursor [MATCH pattern] [COUNT count]", "sorted_set", "incrementally iterate sorted set members"),
    cmd("ZSCORE", "key member", "sorted_set", "get the score of a member in a sorted set"),
    cmd("ZUNION", "numkeys key [key ...] [WITHSCORES]", "sorted_set", "add multiple sorted sets"),
    cmd("ZUNIONSTORE", "destkey numkeys key [key ...]", "sorted_set", "add multiple sorted sets and store the result in a new key"),
    // --- server ---
    cmd("ACL", "CAT [category] | DELUSER username [...] | GETUSER username | LIST | SETUSER username [rule ...] | USERS | WHOAMI", "server", "manage access control lists"),
    cmd("BGREWRITEAOF", "", "server", "asynchronously rewrite the append-only file"),
    cmd("BGSAVE", "", "server", "asynchronously save the dataset to disk"),
    cmd("CONFIG", "GET pattern | SET param value | REWRITE", "server", "get, set, or rewrite server configuration"),
    cmd("DBSIZE", "", "server", "return the number of keys in the database"),
    cmd("FLUSHALL", "[ASYNC]", "server", "remove all keys from all databases (alias for FLUSHDB in ember)"),
    cmd("FLUSHDB", "[ASYNC]", "server", "remove all keys from the current database"),
    cmd("INFO", "[section]", "server", "get information and statistics about the server"),
    cmd("LASTSAVE", "", "server", "return the unix timestamp of the last successful save"),
    cmd("MEMORY", "USAGE key [SAMPLES count]", "server", "inspect server and key memory usage"),
    cmd("MONITOR", "", "server", "stream all commands processed by the server"),
    cmd("ROLE", "", "server", "return the role of the server in replication"),
    cmd("SLOWLOG", "GET [count] | LEN | RESET", "server", "manage the slow log"),
    cmd("TIME", "", "server", "return the current server time"),
    cmd("WAIT", "numreplicas timeout", "server", "wait for synchronous replication of previous writes"),
    // --- pubsub ---
    cmd("PSUBSCRIBE", "pattern [pattern ...]", "pubsub", "listen for messages published to channels matching patterns"),
    cmd("PUBLISH", "channel message", "pubsub", "post a message to a channel"),
    cmd("PUBSUB", "CHANNELS [pattern] | NUMSUB [channel ...] | NUMPAT", "pubsub", "inspect the pub/sub subsystem"),
    cmd("PUNSUBSCRIBE", "[pattern [pattern ...]]", "pubsub", "stop listening for messages matching patterns"),
    cmd("SUBSCRIBE", "channel [channel ...]", "pubsub", "listen for messages published to channels"),
    cmd("UNSUBSCRIBE", "[channel [channel ...]]", "pubsub", "stop listening for messages on channels"),
    // --- cluster ---
    cmd("ASKING", "", "cluster", "signal that the next command is for a migrating slot"),
    cmd("CLUSTER", "subcommand [args...]", "cluster", "cluster management commands"),
    cmd("MIGRATE", "host port key db timeout [COPY] [REPLACE]", "cluster", "atomically transfer a key to another server"),
    cmd("RESTORE", "key ttl serialized-value [REPLACE]", "cluster", "create a key from a serialized value"),
    // --- transactions ---
    cmd("DISCARD", "", "transactions", "discard all commands issued after MULTI"),
    cmd("EXEC", "", "transactions", "execute all commands issued after MULTI"),
    cmd("MULTI", "", "transactions", "mark the start of a transaction block"),
    cmd("UNWATCH", "", "transactions", "forget about all watched keys"),
    cmd("WATCH", "key [key ...]", "transactions", "watch keys for optimistic locking before MULTI/EXEC"),
];

/// Subcommand lists for multi-word commands, each sorted alphabetically.
const SUBCOMMANDS: &[(&str, &[&str])] = &[
    (
        "ACL",
        &[
            "CAT", "DELUSER", "GETUSER", "LIST", "SETUSER", "USERS", "WHOAMI",
        ],
    ),
    ("CLIENT", &["GETNAME", "ID", "LIST", "SETNAME"]),
    (
        "CLUSTER",
        &[
            "ADDSLOTS",
            "ADDSLOTSRANGE",
            "COUNTKEYSINSLOT",
            "DELSLOTS",
            "FAILOVER",
            "FORGET",
            "GETKEYSINSLOT",
            "INFO",
            "KEYSLOT",
            "MEET",
            "MYID",
            "NODES",
            "REPLICATE",
            "SETSLOT",
            "SLOTS",
        ],
    ),
    ("COMMAND", &["COUNT", "DOCS", "INFO"]),
    ("CONFIG", &["GET", "REWRITE", "SET"]),
    ("MEMORY", &["USAGE"]),
    ("OBJECT", &["ENCODING", "REFCOUNT"]),
    ("PUBSUB", &["CHANNELS", "NUMPAT", "NUMSUB"]),
    ("SLOWLOG", &["GET", "LEN", "RESET"]),
];

/// Looks up a command by name (ASCII case-insensitive, zero allocation).
pub(crate) fn find_command(name: &str) -> Option<&'static CommandInfo> {
    COMMANDS.iter().find(|c| c.name.eq_ignore_ascii_case(name))
}

/// Returns an iterator over all known command names for autocomplete.
pub(crate) fn command_names() -> impl Iterator<Item = &'static str> {
    COMMANDS.iter().map(|c| c.name)
}

/// Returns subcommand names for multi-word commands (ASCII case-insensitive,
/// zero allocation).
pub(crate) fn subcommands(parent: &str) -> &'static [&'static str] {
    SUBCOMMANDS
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(parent))
        .map_or(&[], |(_, subs)| *subs)
}

/// Returns `true` if the command name has registered subcommands.
pub(crate) fn has_subcommands(name: &str) -> bool {
    !subcommands(name).is_empty()
}

/// Groups commands by their functional group for help display.
pub(crate) fn commands_by_group() -> BTreeMap<&'static str, Vec<&'static CommandInfo>> {
    let mut groups = BTreeMap::new();
    for cmd in COMMANDS {
        groups.entry(cmd.group).or_insert_with(Vec::new).push(cmd);
    }
    groups
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{
        command_names, commands_by_group, find_command, has_subcommands, subcommands, COMMANDS,
        SUBCOMMANDS,
    };

    #[test]
    fn find_command_case_insensitive() {
        assert_eq!(find_command("set").map(|c| c.name), Some("SET"));
        assert_eq!(find_command("SET").map(|c| c.name), Some("SET"));
        assert_eq!(find_command("Set").map(|c| c.name), Some("SET"));
        assert_eq!(find_command("memory").map(|c| c.name), Some("MEMORY"));
        assert_eq!(find_command("getdel").map(|c| c.name), Some("GETDEL"));
        assert_eq!(find_command("getex").map(|c| c.name), Some("GETEX"));
    }

    #[test]
    fn find_unknown_command() {
        assert!(find_command("NOTACOMMAND").is_none());
    }

    #[test]
    fn command_names_unique_and_single_token() {
        let mut seen = HashSet::new();
        for name in command_names() {
            assert!(
                !name.contains(char::is_whitespace),
                "command name '{name}' must be a single token (put subcommands in SUBCOMMANDS)"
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
        assert_eq!(total, COMMANDS.len());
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
    fn has_subcommands_matches_table() {
        for &(parent, _) in SUBCOMMANDS {
            assert!(has_subcommands(parent));
            assert!(has_subcommands(&parent.to_lowercase()));
            assert!(
                find_command(parent).is_some(),
                "subcommand parent '{parent}' missing from COMMANDS"
            );
        }
        assert!(!has_subcommands("SET"));
        assert!(!has_subcommands("GET"));
    }

    #[test]
    fn subcommands_cluster_includes_addslotsrange() {
        let subs = subcommands("CLUSTER");
        assert!(subs.contains(&"ADDSLOTSRANGE"));
        assert!(subs.contains(&"INFO"));
        assert!(subs.contains(&"NODES"));
        assert!(subs.contains(&"SETSLOT"));
    }

    #[test]
    fn subcommands_memory_usage() {
        assert_eq!(subcommands("MEMORY"), &["USAGE"]);
        assert_eq!(subcommands("memory"), &["USAGE"]);
    }

    #[test]
    fn subcommands_slowlog_and_pubsub() {
        assert_eq!(subcommands("SLOWLOG"), &["GET", "LEN", "RESET"]);
        assert_eq!(subcommands("PUBSUB"), &["CHANNELS", "NUMPAT", "NUMSUB"]);
        assert!(subcommands("SET").is_empty());
    }

    #[test]
    fn subcommands_sorted() {
        for &(parent, subs) in SUBCOMMANDS {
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
}
