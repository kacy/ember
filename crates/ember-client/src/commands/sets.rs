//! Set commands (`SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SMOVE`, `SINTERCARD`).

use bytes::Bytes;

use crate::commands::{key_scan_frame, SetScanPage};
use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};

impl Client {
    /// Adds `members` to the set at `key`. Returns the number added.
    pub async fn sadd(&mut self, key: &str, members: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"SADD", key, members))
            .await?;
        decode::integer(frame)
    }

    /// Removes `members` from the set at `key`. Returns the number removed.
    pub async fn srem(&mut self, key: &str, members: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"SREM", key, members))
            .await?;
        decode::integer(frame)
    }

    /// Returns all members of the set at `key`.
    pub async fn smembers(&mut self, key: &str) -> Result<Vec<Bytes>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd2(b"SMEMBERS", key))
            .await?;
        decode::bytes_vec(frame)
    }

    /// Returns `true` if `member` belongs to the set at `key`.
    pub async fn sismember(&mut self, key: &str, member: &str) -> Result<bool, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"SISMEMBER", key, member))
            .await?;
        decode::bool_flag(frame)
    }

    /// Returns the cardinality (number of members) of the set at `key`.
    pub async fn scard(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"SCARD", key)).await?;
        decode::integer(frame)
    }

    /// Atomically moves `member` from `src` to `dst`. Returns `true` if the
    /// move succeeded.
    pub async fn smove(&mut self, src: &str, dst: &str, member: &str) -> Result<bool, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd4(b"SMOVE", src, dst, member))
            .await?;
        decode::bool_flag(frame)
    }

    /// Returns the cardinality of the intersection of `keys`.
    ///
    /// Pass `limit: Some(n)` to stop counting once the intersection reaches
    /// `n`, or `None` for no limit.
    pub async fn sintercard(
        &mut self,
        keys: &[&str],
        limit: Option<usize>,
    ) -> Result<i64, ClientError> {
        let extra = 1 + keys.len() + if limit.is_some() { 2 } else { 0 };
        let mut cmd = Cmd::with_capacity(b"SINTERCARD", extra)
            .display_arg(keys.len())
            .args(keys);
        if let Some(lim) = limit {
            cmd = cmd.static_arg(b"LIMIT").display_arg(lim);
        }
        decode::integer(self.send_frame(cmd.build()).await?)
    }

    /// Checks whether each entry in `members` belongs to the set at `key`
    /// (`SMISMEMBER`).
    pub async fn smismember(
        &mut self,
        key: &str,
        members: &[&str],
    ) -> Result<Vec<bool>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"SMISMEMBER", key, members))
            .await?;
        decode::bool_vec(frame)
    }

    /// Removes and returns random member(s) from the set at `key` (`SPOP`).
    ///
    /// Pass `count: None` to pop one member, or `Some(n)` to pop up to `n`.
    pub async fn spop(
        &mut self,
        key: &str,
        count: Option<usize>,
    ) -> Result<Vec<Bytes>, ClientError> {
        let cmd = match count {
            Some(n) => Cmd::with_capacity(b"SPOP", 2)
                .arg(key)
                .display_arg(n)
                .build(),
            None => frame_builder::cmd2(b"SPOP", key),
        };
        decode::bytes_one_or_many(self.send_frame(cmd).await?, "SPOP")
    }

    /// Returns random member(s) from the set at `key` without removing them
    /// (`SRANDMEMBER`).
    pub async fn srandmember(
        &mut self,
        key: &str,
        count: Option<i64>,
    ) -> Result<Vec<Bytes>, ClientError> {
        let cmd = match count {
            Some(n) => Cmd::with_capacity(b"SRANDMEMBER", 2)
                .arg(key)
                .display_arg(n)
                .build(),
            None => frame_builder::cmd2(b"SRANDMEMBER", key),
        };
        decode::bytes_one_or_many(self.send_frame(cmd).await?, "SRANDMEMBER")
    }

    /// Returns the union of all sets at `keys` (`SUNION`).
    pub async fn sunion(&mut self, keys: &[&str]) -> Result<Vec<Bytes>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_args(b"SUNION", keys))
            .await?;
        decode::bytes_vec(frame)
    }

    /// Returns the intersection of all sets at `keys` (`SINTER`).
    pub async fn sinter(&mut self, keys: &[&str]) -> Result<Vec<Bytes>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_args(b"SINTER", keys))
            .await?;
        decode::bytes_vec(frame)
    }

    /// Returns members of the first set in `keys` that are not present in any
    /// subsequent set (`SDIFF`).
    pub async fn sdiff(&mut self, keys: &[&str]) -> Result<Vec<Bytes>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_args(b"SDIFF", keys))
            .await?;
        decode::bytes_vec(frame)
    }

    /// Stores the union of `keys` into `dest` (`SUNIONSTORE`). Returns the
    /// resulting cardinality.
    pub async fn sunionstore(&mut self, dest: &str, keys: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"SUNIONSTORE", dest, keys))
            .await?;
        decode::integer(frame)
    }

    /// Stores the intersection of `keys` into `dest` (`SINTERSTORE`). Returns
    /// the resulting cardinality.
    pub async fn sinterstore(&mut self, dest: &str, keys: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"SINTERSTORE", dest, keys))
            .await?;
        decode::integer(frame)
    }

    /// Stores the difference of `keys` into `dest` (`SDIFFSTORE`). Returns the
    /// resulting cardinality.
    pub async fn sdiffstore(&mut self, dest: &str, keys: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"SDIFFSTORE", dest, keys))
            .await?;
        decode::integer(frame)
    }

    /// Incrementally iterates members of the set at `key` (`SSCAN`).
    ///
    /// Pass `cursor: 0` to start a new iteration and continue until the
    /// returned cursor is `0`.
    pub async fn sscan(
        &mut self,
        key: &str,
        cursor: u64,
        count: Option<u32>,
        pattern: Option<&str>,
    ) -> Result<SetScanPage, ClientError> {
        let frame = self
            .send_frame(key_scan_frame(b"SSCAN", key, cursor, count, pattern))
            .await?;
        decode::set_scan_page(frame)
    }
}
