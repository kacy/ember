//! Sorted set commands (`ZADD`, `ZRANGE`, `ZSCORE`, `ZRANK`, `ZMPOP`, ...).

use bytes::Bytes;

use crate::commands::PopOrder;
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
}
