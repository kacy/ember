//! Command pipeline builder.
//!
//! A [`Pipeline`] queues multiple commands and sends them in a single network
//! round-trip. This dramatically reduces latency when you need to issue many
//! independent commands in sequence.
//!
//! # Example
//!
//! ```no_run
//! use ember_client::{Client, Pipeline};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), ember_client::ClientError> {
//!     let mut client = Client::connect("127.0.0.1", 6379).await?;
//!
//!     let results = client.execute_pipeline(
//!         Pipeline::new()
//!             .set("greeting", "hello")
//!             .get("greeting")
//!             .incr("visits"),
//!     ).await?;
//!
//!     println!("{} responses", results.len());
//!     Ok(())
//! }
//! ```

use ember_protocol::types::Frame;

use crate::frame_builder::{self, Cmd};

/// A batch of commands to be sent in a single network round-trip.
///
/// Build the pipeline with the typed builder methods, then execute it
/// with [`Client::execute_pipeline`](crate::Client::execute_pipeline).
#[derive(Debug, Clone, Default)]
pub struct Pipeline {
    pub(crate) cmds: Vec<Frame>,
}

impl Pipeline {
    /// Creates an empty pipeline.
    pub fn new() -> Self {
        Self { cmds: Vec::new() }
    }

    /// Creates an empty pipeline with pre-allocated capacity for `capacity` commands.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            cmds: Vec::with_capacity(capacity),
        }
    }

    /// Returns the number of queued commands.
    pub fn len(&self) -> usize {
        self.cmds.len()
    }

    /// Returns `true` if no commands have been queued.
    pub fn is_empty(&self) -> bool {
        self.cmds.is_empty()
    }

    /// Removes all queued commands while keeping allocated capacity.
    pub fn clear(&mut self) {
        self.cmds.clear();
    }

    /// Queues a raw command from byte-convertible tokens (`&[&str]`, `&[&[u8]]`, etc.).
    ///
    /// Useful for commands not covered by the typed builders.
    pub fn send<S: AsRef<[u8]>>(self, args: &[S]) -> Self {
        self.push(frame_builder::cmd_raw(args))
    }

    /// Appends a raw command in place without consuming `self`.
    ///
    /// Convenient when building a pipeline inside a loop.
    pub fn push_cmd<S: AsRef<[u8]>>(&mut self, args: &[S]) -> &mut Self {
        self.cmds.push(frame_builder::cmd_raw(args));
        self
    }

    // --- strings ---

    /// Queues a `GET key` command.
    pub fn get(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"GET", key))
    }

    /// Queues a `SET key value` command.
    pub fn set(self, key: &str, value: impl AsRef<[u8]>) -> Self {
        self.push(frame_builder::cmd3(b"SET", key, value))
    }

    /// Queues a `SETEX key seconds value` command.
    pub fn set_ex(self, key: &str, value: impl AsRef<[u8]>, seconds: u64) -> Self {
        self.push(
            Cmd::with_capacity(b"SETEX", 3)
                .arg(key)
                .display_arg(seconds)
                .arg(value)
                .build(),
        )
    }

    /// Queues a `PSETEX key millis value` command.
    pub fn set_px(self, key: &str, value: impl AsRef<[u8]>, millis: u64) -> Self {
        self.push(
            Cmd::with_capacity(b"PSETEX", 3)
                .arg(key)
                .display_arg(millis)
                .arg(value)
                .build(),
        )
    }

    /// Queues a `SET key value NX` command.
    pub fn set_nx(self, key: &str, value: impl AsRef<[u8]>) -> Self {
        self.push(
            Cmd::with_capacity(b"SET", 3)
                .arg(key)
                .arg(value)
                .static_arg(b"NX")
                .build(),
        )
    }

    /// Queues a `GETDEL key` command.
    pub fn getdel(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"GETDEL", key))
    }

    /// Queues a `GETSET key value` command.
    pub fn getset(self, key: &str, value: impl AsRef<[u8]>) -> Self {
        self.push(frame_builder::cmd3(b"GETSET", key, value))
    }

    /// Queues an `APPEND key value` command.
    pub fn append(self, key: &str, value: impl AsRef<[u8]>) -> Self {
        self.push(frame_builder::cmd3(b"APPEND", key, value))
    }

    /// Queues a `STRLEN key` command.
    pub fn strlen(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"STRLEN", key))
    }

    /// Queues an `INCR key` command.
    pub fn incr(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"INCR", key))
    }

    /// Queues a `DECR key` command.
    pub fn decr(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"DECR", key))
    }

    /// Queues an `INCRBY key delta` command.
    pub fn incrby(self, key: &str, delta: i64) -> Self {
        self.push(
            Cmd::with_capacity(b"INCRBY", 2)
                .arg(key)
                .display_arg(delta)
                .build(),
        )
    }

    /// Queues a `DECRBY key delta` command.
    pub fn decrby(self, key: &str, delta: i64) -> Self {
        self.push(
            Cmd::with_capacity(b"DECRBY", 2)
                .arg(key)
                .display_arg(delta)
                .build(),
        )
    }

    /// Queues an `INCRBYFLOAT key delta` command.
    pub fn incr_by_float(self, key: &str, delta: f64) -> Self {
        self.push(
            Cmd::with_capacity(b"INCRBYFLOAT", 2)
                .arg(key)
                .display_arg(delta)
                .build(),
        )
    }

    /// Queues an `MGET key [key ...]` command.
    pub fn mget(self, keys: &[&str]) -> Self {
        self.push(frame_builder::cmd_args(b"MGET", keys))
    }

    /// Queues an `MSET key value [key value ...]` command.
    pub fn mset<V: AsRef<[u8]>>(self, pairs: &[(&str, V)]) -> Self {
        self.push(
            Cmd::with_capacity(b"MSET", pairs.len().saturating_mul(2))
                .kv_args(pairs)
                .build(),
        )
    }

    // --- keys ---

    /// Queues a `DEL key [key ...]` command.
    pub fn del(self, keys: &[&str]) -> Self {
        self.push(frame_builder::cmd_args(b"DEL", keys))
    }

    /// Queues an `UNLINK key [key ...]` command.
    pub fn unlink(self, keys: &[&str]) -> Self {
        self.push(frame_builder::cmd_args(b"UNLINK", keys))
    }

    /// Queues an `EXISTS key [key ...]` command.
    pub fn exists(self, keys: &[&str]) -> Self {
        self.push(frame_builder::cmd_args(b"EXISTS", keys))
    }

    /// Queues an `EXPIRE key seconds` command.
    pub fn expire(self, key: &str, seconds: u64) -> Self {
        self.push(
            Cmd::with_capacity(b"EXPIRE", 2)
                .arg(key)
                .display_arg(seconds)
                .build(),
        )
    }

    /// Queues a `PEXPIRE key millis` command.
    pub fn pexpire(self, key: &str, millis: u64) -> Self {
        self.push(
            Cmd::with_capacity(b"PEXPIRE", 2)
                .arg(key)
                .display_arg(millis)
                .build(),
        )
    }

    /// Queues a `TTL key` command.
    pub fn ttl(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"TTL", key))
    }

    /// Queues a `PTTL key` command.
    pub fn pttl(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"PTTL", key))
    }

    /// Queues a `PERSIST key` command.
    pub fn persist(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"PERSIST", key))
    }

    /// Queues a `TYPE key` command.
    pub fn key_type(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"TYPE", key))
    }

    /// Queues a `KEYS pattern` command.
    pub fn keys(self, pattern: &str) -> Self {
        self.push(frame_builder::cmd2(b"KEYS", pattern))
    }

    /// Queues a `RENAME key newkey` command.
    pub fn rename(self, key: &str, newkey: &str) -> Self {
        self.push(frame_builder::cmd3(b"RENAME", key, newkey))
    }

    /// Queues a `COPY source destination [REPLACE]` command.
    pub fn copy(self, source: &str, destination: &str, replace: bool) -> Self {
        let mut cmd = Cmd::with_capacity(b"COPY", 2 + usize::from(replace))
            .arg(source)
            .arg(destination);
        if replace {
            cmd = cmd.static_arg(b"REPLACE");
        }
        self.push(cmd.build())
    }

    /// Queues a `TOUCH key [key ...]` command.
    pub fn touch(self, keys: &[&str]) -> Self {
        self.push(frame_builder::cmd_args(b"TOUCH", keys))
    }

    // --- lists ---

    /// Queues an `LPUSH key value [value ...]` command.
    pub fn lpush<V: AsRef<[u8]>>(self, key: &str, values: &[V]) -> Self {
        self.push(frame_builder::cmd_key_args(b"LPUSH", key, values))
    }

    /// Queues an `RPUSH key value [value ...]` command.
    pub fn rpush<V: AsRef<[u8]>>(self, key: &str, values: &[V]) -> Self {
        self.push(frame_builder::cmd_key_args(b"RPUSH", key, values))
    }

    /// Queues an `LPOP key` command.
    pub fn lpop(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"LPOP", key))
    }

    /// Queues an `RPOP key` command.
    pub fn rpop(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"RPOP", key))
    }

    /// Queues an `LLEN key` command.
    pub fn llen(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"LLEN", key))
    }

    /// Queues an `LRANGE key start stop` command.
    pub fn lrange(self, key: &str, start: i64, stop: i64) -> Self {
        self.push(
            Cmd::with_capacity(b"LRANGE", 3)
                .arg(key)
                .display_arg(start)
                .display_arg(stop)
                .build(),
        )
    }

    /// Queues an `LINDEX key index` command.
    pub fn lindex(self, key: &str, index: i64) -> Self {
        self.push(
            Cmd::with_capacity(b"LINDEX", 2)
                .arg(key)
                .display_arg(index)
                .build(),
        )
    }

    /// Queues an `LTRIM key start stop` command.
    pub fn ltrim(self, key: &str, start: i64, stop: i64) -> Self {
        self.push(
            Cmd::with_capacity(b"LTRIM", 3)
                .arg(key)
                .display_arg(start)
                .display_arg(stop)
                .build(),
        )
    }

    // --- hashes ---

    /// Queues an `HGET key field` command.
    pub fn hget(self, key: &str, field: &str) -> Self {
        self.push(frame_builder::cmd3(b"HGET", key, field))
    }

    /// Queues an `HGETALL key` command.
    pub fn hgetall(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"HGETALL", key))
    }

    /// Queues an `HSET key field value [field value ...]` command.
    pub fn hset<V: AsRef<[u8]>>(self, key: &str, pairs: &[(&str, V)]) -> Self {
        self.push(
            Cmd::with_capacity(b"HSET", 1 + pairs.len().saturating_mul(2))
                .arg(key)
                .kv_args(pairs)
                .build(),
        )
    }

    /// Queues an `HDEL key field [field ...]` command.
    pub fn hdel(self, key: &str, fields: &[&str]) -> Self {
        self.push(frame_builder::cmd_key_args(b"HDEL", key, fields))
    }

    /// Queues an `HEXISTS key field` command.
    pub fn hexists(self, key: &str, field: &str) -> Self {
        self.push(frame_builder::cmd3(b"HEXISTS", key, field))
    }

    /// Queues an `HLEN key` command.
    pub fn hlen(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"HLEN", key))
    }

    /// Queues an `HKEYS key` command.
    pub fn hkeys(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"HKEYS", key))
    }

    /// Queues an `HVALS key` command.
    pub fn hvals(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"HVALS", key))
    }

    /// Queues an `HINCRBY key field delta` command.
    pub fn hincrby(self, key: &str, field: &str, delta: i64) -> Self {
        self.push(
            Cmd::with_capacity(b"HINCRBY", 3)
                .arg(key)
                .arg(field)
                .display_arg(delta)
                .build(),
        )
    }

    /// Queues an `HINCRBYFLOAT key field delta` command.
    pub fn hincrbyfloat(self, key: &str, field: &str, delta: f64) -> Self {
        self.push(
            Cmd::with_capacity(b"HINCRBYFLOAT", 3)
                .arg(key)
                .arg(field)
                .display_arg(delta)
                .build(),
        )
    }

    /// Queues an `HMGET key field [field ...]` command.
    pub fn hmget(self, key: &str, fields: &[&str]) -> Self {
        self.push(frame_builder::cmd_key_args(b"HMGET", key, fields))
    }

    // --- sets ---

    /// Queues an `SADD key member [member ...]` command.
    pub fn sadd(self, key: &str, members: &[&str]) -> Self {
        self.push(frame_builder::cmd_key_args(b"SADD", key, members))
    }

    /// Queues an `SREM key member [member ...]` command.
    pub fn srem(self, key: &str, members: &[&str]) -> Self {
        self.push(frame_builder::cmd_key_args(b"SREM", key, members))
    }

    /// Queues an `SMEMBERS key` command.
    pub fn smembers(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"SMEMBERS", key))
    }

    /// Queues an `SISMEMBER key member` command.
    pub fn sismember(self, key: &str, member: &str) -> Self {
        self.push(frame_builder::cmd3(b"SISMEMBER", key, member))
    }

    /// Queues an `SCARD key` command.
    pub fn scard(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"SCARD", key))
    }

    /// Queues an `SMOVE src dst member` command.
    pub fn smove(self, src: &str, dst: &str, member: &str) -> Self {
        self.push(frame_builder::cmd4(b"SMOVE", src, dst, member))
    }

    // --- sorted sets ---

    /// Queues a `ZADD key score member [score member ...]` command.
    pub fn zadd(self, key: &str, members: &[(f64, &str)]) -> Self {
        self.push(
            Cmd::with_capacity(b"ZADD", 1 + members.len().saturating_mul(2))
                .arg(key)
                .scored_members(members)
                .build(),
        )
    }

    /// Queues a `ZREM key member [member ...]` command.
    pub fn zrem(self, key: &str, members: &[&str]) -> Self {
        self.push(frame_builder::cmd_key_args(b"ZREM", key, members))
    }

    /// Queues a `ZCARD key` command.
    pub fn zcard(self, key: &str) -> Self {
        self.push(frame_builder::cmd2(b"ZCARD", key))
    }

    /// Queues a `ZSCORE key member` command.
    pub fn zscore(self, key: &str, member: &str) -> Self {
        self.push(frame_builder::cmd3(b"ZSCORE", key, member))
    }

    /// Queues a `ZRANK key member` command.
    pub fn zrank(self, key: &str, member: &str) -> Self {
        self.push(frame_builder::cmd3(b"ZRANK", key, member))
    }

    /// Queues a `ZREVRANK key member` command.
    pub fn zrevrank(self, key: &str, member: &str) -> Self {
        self.push(frame_builder::cmd3(b"ZREVRANK", key, member))
    }

    /// Queues a `ZRANGE key start stop` command.
    pub fn zrange(self, key: &str, start: i64, stop: i64) -> Self {
        self.push(
            Cmd::with_capacity(b"ZRANGE", 3)
                .arg(key)
                .display_arg(start)
                .display_arg(stop)
                .build(),
        )
    }

    /// Queues a `ZREVRANGE key start stop` command.
    pub fn zrevrange(self, key: &str, start: i64, stop: i64) -> Self {
        self.push(
            Cmd::with_capacity(b"ZREVRANGE", 3)
                .arg(key)
                .display_arg(start)
                .display_arg(stop)
                .build(),
        )
    }

    /// Queues a `ZCOUNT key min max` command.
    pub fn zcount(self, key: &str, min: &str, max: &str) -> Self {
        self.push(frame_builder::cmd4(b"ZCOUNT", key, min, max))
    }

    /// Queues a `ZINCRBY key increment member` command.
    pub fn zincrby(self, key: &str, increment: f64, member: &str) -> Self {
        self.push(
            Cmd::with_capacity(b"ZINCRBY", 3)
                .arg(key)
                .display_arg(increment)
                .arg(member)
                .build(),
        )
    }

    // --- server & pub/sub ---

    /// Queues a `PING` command.
    pub fn ping(self) -> Self {
        self.push(frame_builder::cmd1(b"PING"))
    }

    /// Queues an `ECHO message` command.
    pub fn echo(self, message: &str) -> Self {
        self.push(frame_builder::cmd2(b"ECHO", message))
    }

    /// Queues a `DBSIZE` command.
    pub fn dbsize(self) -> Self {
        self.push(frame_builder::cmd1(b"DBSIZE"))
    }

    /// Queues an `INFO [section]` command.
    pub fn info(self, section: Option<&str>) -> Self {
        let frame = match section {
            Some(s) => frame_builder::cmd2(b"INFO", s),
            None => frame_builder::cmd1(b"INFO"),
        };
        self.push(frame)
    }

    /// Queues a `LASTSAVE` command.
    pub fn lastsave(self) -> Self {
        self.push(frame_builder::cmd1(b"LASTSAVE"))
    }

    /// Queues a `PUBLISH channel message` command.
    pub fn publish(self, channel: &str, message: impl AsRef<[u8]>) -> Self {
        self.push(frame_builder::cmd3(b"PUBLISH", channel, message))
    }

    fn push(mut self, frame: Frame) -> Self {
        self.cmds.push(frame);
        self
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use ember_protocol::types::Frame;

    use super::Pipeline;

    fn bulk(b: &[u8]) -> Frame {
        Frame::Bulk(Bytes::copy_from_slice(b))
    }

    #[test]
    fn get_produces_correct_frame() {
        let pipe = Pipeline::new().get("mykey");
        assert_eq!(pipe.len(), 1);
        assert_eq!(
            pipe.cmds[0],
            Frame::Array(vec![bulk(b"GET"), bulk(b"mykey")])
        );
    }

    #[test]
    fn del_multiple_keys() {
        let pipe = Pipeline::new().del(&["a", "b"]);
        assert_eq!(pipe.len(), 1);
        assert_eq!(
            pipe.cmds[0],
            Frame::Array(vec![bulk(b"DEL"), bulk(b"a"), bulk(b"b")])
        );
    }

    #[test]
    fn chaining_and_in_place_push() {
        let mut pipe = Pipeline::with_capacity(5)
            .ping()
            .get("k1")
            .set("k2", "v2")
            .incr("counter");
        pipe.push_cmd(&["ECHO", "hi"]);
        assert_eq!(pipe.len(), 5);
        assert_eq!(pipe.clone().len(), 5);

        pipe.clear();
        assert!(pipe.is_empty());
    }

    #[test]
    fn hset_and_zadd_layouts() {
        let pipe = Pipeline::new()
            .hset("myhash", &[("field1", "val1"), ("field2", "val2")])
            .zadd("leaderboard", &[(1.5, "alice"), (2.0, "bob")]);

        assert_eq!(
            pipe.cmds[0],
            Frame::Array(vec![
                bulk(b"HSET"),
                bulk(b"myhash"),
                bulk(b"field1"),
                bulk(b"val1"),
                bulk(b"field2"),
                bulk(b"val2"),
            ])
        );
        assert_eq!(
            pipe.cmds[1],
            Frame::Array(vec![
                bulk(b"ZADD"),
                bulk(b"leaderboard"),
                bulk(b"1.5"),
                bulk(b"alice"),
                bulk(b"2"),
                bulk(b"bob"),
            ])
        );
    }

    #[test]
    fn extended_pipeline_builders_encode_expected_frames() {
        let pipe = Pipeline::new()
            .set_ex("k", "v", 30)
            .set_nx("k2", "v2")
            .copy("a", "b", true)
            .lrange("list", 0, -1)
            .hgetall("h")
            .smembers("s")
            .zincrby("z", 2.5, "m")
            .info(Some("server"));

        assert_eq!(pipe.len(), 8);
        assert_eq!(
            pipe.cmds[0],
            Frame::Array(vec![bulk(b"SETEX"), bulk(b"k"), bulk(b"30"), bulk(b"v")])
        );
        assert_eq!(
            pipe.cmds[1],
            Frame::Array(vec![bulk(b"SET"), bulk(b"k2"), bulk(b"v2"), bulk(b"NX")])
        );
        assert_eq!(
            pipe.cmds[2],
            Frame::Array(vec![
                bulk(b"COPY"),
                bulk(b"a"),
                bulk(b"b"),
                bulk(b"REPLACE")
            ])
        );
        assert_eq!(
            pipe.cmds[6],
            Frame::Array(vec![bulk(b"ZINCRBY"), bulk(b"z"), bulk(b"2.5"), bulk(b"m")])
        );
        assert_eq!(
            pipe.cmds[7],
            Frame::Array(vec![bulk(b"INFO"), bulk(b"server")])
        );
    }
}
