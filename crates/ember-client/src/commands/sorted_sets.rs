//! Sorted set commands (`ZADD`, `ZRANGE`, `ZSCORE`, `ZRANK`, `ZMPOP`, ...).

use bytes::Bytes;

use crate::commands::{key_scan_frame, PopOrder, ZScanPage};
use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};

impl Client {
    /// Adds `members` to the sorted set at `key`. Each entry is a
    /// `(score, name)` pair. Returns the number of new members added.
    pub async fn zadd(&mut self, key: &str, members: &[(f64, &str)]) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"ZADD", 1 + members.len().saturating_mul(2))
            .arg(key)
            .scored_members(members)
            .build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Returns members of the sorted set between rank `start` and `stop`
    /// (0-based, inclusive).
    pub async fn zrange(
        &mut self,
        key: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<Bytes>, ClientError> {
        let cmd = Cmd::with_capacity(b"ZRANGE", 3)
            .arg(key)
            .display_arg(start)
            .display_arg(stop)
            .build();
        decode::bytes_vec(self.send_frame(cmd).await?)
    }

    /// Like [`zrange`](Self::zrange), but also returns scores as
    /// `(member, score)` pairs.
    pub async fn zrange_withscores(
        &mut self,
        key: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<(Bytes, f64)>, ClientError> {
        let cmd = Cmd::with_capacity(b"ZRANGE", 4)
            .arg(key)
            .display_arg(start)
            .display_arg(stop)
            .static_arg(b"WITHSCORES")
            .build();
        decode::scored_members(self.send_frame(cmd).await?)
    }

    /// Returns the score of `member` in the sorted set, or `None` if absent.
    pub async fn zscore(&mut self, key: &str, member: &str) -> Result<Option<f64>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"ZSCORE", key, member))
            .await?;
        decode::optional_f64(frame)
    }

    /// Returns the rank of `member` in the sorted set (0-based, ascending
    /// score order), or `None` if absent.
    pub async fn zrank(&mut self, key: &str, member: &str) -> Result<Option<i64>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"ZRANK", key, member))
            .await?;
        decode::optional_integer(frame)
    }

    /// Removes `members` from the sorted set at `key`. Returns the number
    /// removed.
    pub async fn zrem(&mut self, key: &str, members: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"ZREM", key, members))
            .await?;
        decode::integer(frame)
    }

    /// Returns the number of members in the sorted set at `key`.
    pub async fn zcard(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"ZCARD", key)).await?;
        decode::integer(frame)
    }

    /// Pops elements from the first non-empty sorted set in `keys`.
    ///
    /// Pass `count: None` to pop a single member (server default), or
    /// `Some(n)` to pop up to `n` members. Returns `None` if all sorted sets
    /// are empty, or `Some((key, members))`.
    pub async fn zmpop(
        &mut self,
        keys: &[&str],
        order: PopOrder,
        count: Option<usize>,
    ) -> Result<Option<(String, Vec<(Bytes, f64)>)>, ClientError> {
        let extra = 2 + keys.len() + if count.is_some() { 2 } else { 0 };
        let mut cmd = Cmd::with_capacity(b"ZMPOP", extra)
            .display_arg(keys.len())
            .args(keys)
            .static_arg(order.as_bytes());
        if let Some(cnt) = count {
            cmd = cmd.static_arg(b"COUNT").display_arg(cnt);
        }
        let frame = self.send_frame(cmd.build()).await?;
        decode::mpop(frame, "ZMPOP", decode::scored_members)
    }

    /// Returns random member(s) from the sorted set at `key`.
    ///
    /// `count = None` returns a single member name (or empty if the key does
    /// not exist). Positive count returns distinct members; negative allows
    /// repeats.
    pub async fn zrandmember(
        &mut self,
        key: &str,
        count: Option<i64>,
    ) -> Result<Vec<Bytes>, ClientError> {
        let cmd = match count {
            Some(n) => Cmd::with_capacity(b"ZRANDMEMBER", 2)
                .arg(key)
                .display_arg(n)
                .build(),
            None => frame_builder::cmd2(b"ZRANDMEMBER", key),
        };
        decode::bytes_one_or_many(self.send_frame(cmd).await?, "ZRANDMEMBER")
    }

    /// Returns random `(member, score)` pairs from the sorted set at `key`.
    ///
    /// Positive `count` returns distinct pairs; negative allows repeats.
    pub async fn zrandmember_withscores(
        &mut self,
        key: &str,
        count: i64,
    ) -> Result<Vec<(Bytes, f64)>, ClientError> {
        let cmd = Cmd::with_capacity(b"ZRANDMEMBER", 3)
            .arg(key)
            .display_arg(count)
            .static_arg(b"WITHSCORES")
            .build();
        decode::scored_members(self.send_frame(cmd).await?)
    }

    /// Returns the reverse rank of `member` in the sorted set (0-based,
    /// descending score order), or `None` if absent (`ZREVRANK`).
    pub async fn zrevrank(&mut self, key: &str, member: &str) -> Result<Option<i64>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"ZREVRANK", key, member))
            .await?;
        decode::optional_integer(frame)
    }

    /// Returns members of the sorted set between rank `start` and `stop` in
    /// descending score order (`ZREVRANGE`).
    pub async fn zrevrange(
        &mut self,
        key: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<Bytes>, ClientError> {
        let cmd = Cmd::with_capacity(b"ZREVRANGE", 3)
            .arg(key)
            .display_arg(start)
            .display_arg(stop)
            .build();
        decode::bytes_vec(self.send_frame(cmd).await?)
    }

    /// Like [`zrevrange`](Self::zrevrange), but also returns scores as
    /// `(member, score)` pairs.
    pub async fn zrevrange_withscores(
        &mut self,
        key: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<(Bytes, f64)>, ClientError> {
        let cmd = Cmd::with_capacity(b"ZREVRANGE", 4)
            .arg(key)
            .display_arg(start)
            .display_arg(stop)
            .static_arg(b"WITHSCORES")
            .build();
        decode::scored_members(self.send_frame(cmd).await?)
    }

    /// Counts members in the sorted set at `key` with scores between `min` and
    /// `max` (`ZCOUNT`). Bounds follow Redis syntax (e.g. `"-inf"`, `"(1.0"`,
    /// `"10"`, `"+inf"`).
    pub async fn zcount(&mut self, key: &str, min: &str, max: &str) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd4(b"ZCOUNT", key, min, max))
            .await?;
        decode::integer(frame)
    }

    /// Increments the score of `member` in the sorted set at `key` by
    /// `increment` (`ZINCRBY`). Returns the new score.
    pub async fn zincrby(
        &mut self,
        key: &str,
        increment: f64,
        member: &str,
    ) -> Result<f64, ClientError> {
        let cmd = Cmd::with_capacity(b"ZINCRBY", 3)
            .arg(key)
            .display_arg(increment)
            .arg(member)
            .build();
        decode::float_f64(self.send_frame(cmd).await?)
    }

    /// Returns members with scores between `min` and `max` in ascending order
    /// (`ZRANGEBYSCORE`).
    pub async fn zrangebyscore(
        &mut self,
        key: &str,
        min: &str,
        max: &str,
    ) -> Result<Vec<Bytes>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd4(b"ZRANGEBYSCORE", key, min, max))
            .await?;
        decode::bytes_vec(frame)
    }

    /// Like [`zrangebyscore`](Self::zrangebyscore), returning `(member, score)`
    /// pairs (`ZRANGEBYSCORE ... WITHSCORES`).
    pub async fn zrangebyscore_withscores(
        &mut self,
        key: &str,
        min: &str,
        max: &str,
    ) -> Result<Vec<(Bytes, f64)>, ClientError> {
        let cmd = Cmd::with_capacity(b"ZRANGEBYSCORE", 4)
            .arg(key)
            .arg(min)
            .arg(max)
            .static_arg(b"WITHSCORES")
            .build();
        decode::scored_members(self.send_frame(cmd).await?)
    }

    /// Returns members with scores between `max` and `min` in descending order
    /// (`ZREVRANGEBYSCORE`).
    pub async fn zrevrangebyscore(
        &mut self,
        key: &str,
        max: &str,
        min: &str,
    ) -> Result<Vec<Bytes>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd4(b"ZREVRANGEBYSCORE", key, max, min))
            .await?;
        decode::bytes_vec(frame)
    }

    /// Like [`zrevrangebyscore`](Self::zrevrangebyscore), returning
    /// `(member, score)` pairs (`ZREVRANGEBYSCORE ... WITHSCORES`).
    pub async fn zrevrangebyscore_withscores(
        &mut self,
        key: &str,
        max: &str,
        min: &str,
    ) -> Result<Vec<(Bytes, f64)>, ClientError> {
        let cmd = Cmd::with_capacity(b"ZREVRANGEBYSCORE", 4)
            .arg(key)
            .arg(max)
            .arg(min)
            .static_arg(b"WITHSCORES")
            .build();
        decode::scored_members(self.send_frame(cmd).await?)
    }

    /// Removes and returns up to `count` lowest-scoring `(member, score)` pairs
    /// from the sorted set at `key` (`ZPOPMIN`).
    pub async fn zpopmin(
        &mut self,
        key: &str,
        count: Option<usize>,
    ) -> Result<Vec<(Bytes, f64)>, ClientError> {
        let cmd = match count {
            Some(n) => Cmd::with_capacity(b"ZPOPMIN", 2)
                .arg(key)
                .display_arg(n)
                .build(),
            None => frame_builder::cmd2(b"ZPOPMIN", key),
        };
        decode::scored_members(self.send_frame(cmd).await?)
    }

    /// Removes and returns up to `count` highest-scoring `(member, score)` pairs
    /// from the sorted set at `key` (`ZPOPMAX`).
    pub async fn zpopmax(
        &mut self,
        key: &str,
        count: Option<usize>,
    ) -> Result<Vec<(Bytes, f64)>, ClientError> {
        let cmd = match count {
            Some(n) => Cmd::with_capacity(b"ZPOPMAX", 2)
                .arg(key)
                .display_arg(n)
                .build(),
            None => frame_builder::cmd2(b"ZPOPMAX", key),
        };
        decode::scored_members(self.send_frame(cmd).await?)
    }

    /// Incrementally iterates `(member, score)` pairs in the sorted set at
    /// `key` (`ZSCAN`).
    ///
    /// Pass `cursor: 0` to start a new iteration and continue until the
    /// returned cursor is `0`.
    pub async fn zscan(
        &mut self,
        key: &str,
        cursor: u64,
        count: Option<u32>,
        pattern: Option<&str>,
    ) -> Result<ZScanPage, ClientError> {
        let frame = self
            .send_frame(key_scan_frame(b"ZSCAN", key, cursor, count, pattern))
            .await?;
        decode::zscan_page(frame)
    }
}
