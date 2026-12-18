//! Set commands (`SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SMOVE`, `SINTERCARD`).

use bytes::Bytes;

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
}
