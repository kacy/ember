//! List commands (`LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LMPOP`).

use bytes::Bytes;

use crate::commands::ListDirection;
use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};

impl Client {
    /// Prepends `values` to the list at `key`. Returns the new list length.
    pub async fn lpush<V: AsRef<[u8]>>(
        &mut self,
        key: &str,
        values: &[V],
    ) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"LPUSH", key, values))
            .await?;
        decode::integer(frame)
    }

    /// Appends `values` to the list at `key`. Returns the new list length.
    pub async fn rpush<V: AsRef<[u8]>>(
        &mut self,
        key: &str,
        values: &[V],
    ) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"RPUSH", key, values))
            .await?;
        decode::integer(frame)
    }

    /// Removes and returns the first element of the list at `key`.
    pub async fn lpop(&mut self, key: &str) -> Result<Option<Bytes>, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"LPOP", key)).await?;
        decode::optional_bytes(frame)
    }

    /// Removes and returns the last element of the list at `key`.
    pub async fn rpop(&mut self, key: &str) -> Result<Option<Bytes>, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"RPOP", key)).await?;
        decode::optional_bytes(frame)
    }

    /// Returns the elements of the list between `start` and `stop` (inclusive).
    pub async fn lrange(
        &mut self,
        key: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<Bytes>, ClientError> {
        let cmd = Cmd::with_capacity(b"LRANGE", 3)
            .arg(key)
            .display_arg(start)
            .display_arg(stop)
            .build();
        decode::bytes_vec(self.send_frame(cmd).await?)
    }

    /// Returns the length of the list at `key`. Returns 0 for missing keys.
    pub async fn llen(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"LLEN", key)).await?;
        decode::integer(frame)
    }

    /// Pops elements from the first non-empty list in `keys`.
    ///
    /// Pass `count: None` to pop a single element (server default), or
    /// `Some(n)` to pop up to `n` elements. Returns `None` if all lists are
    /// empty, or `Some((key, elements))`.
    pub async fn lmpop(
        &mut self,
        keys: &[&str],
        direction: ListDirection,
        count: Option<usize>,
    ) -> Result<Option<(String, Vec<Bytes>)>, ClientError> {
        let extra = 2 + keys.len() + if count.is_some() { 2 } else { 0 };
        let mut cmd = Cmd::with_capacity(b"LMPOP", extra)
            .display_arg(keys.len())
            .args(keys)
            .static_arg(direction.as_bytes());
        if let Some(cnt) = count {
            cmd = cmd.static_arg(b"COUNT").display_arg(cnt);
        }
        let frame = self.send_frame(cmd.build()).await?;
        decode::mpop(frame, "LMPOP", decode::bytes_vec)
    }
}
