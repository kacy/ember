//! List commands (`LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LMPOP`).

use bytes::Bytes;

use crate::commands::{ListDirection, ListInsertPosition};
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

    /// Removes and returns up to `count` elements from the head of the list at
    /// `key` (`LPOP key count`). Returns an empty `Vec` if the key does not exist.
    pub async fn lpop_count(&mut self, key: &str, count: usize) -> Result<Vec<Bytes>, ClientError> {
        let cmd = Cmd::with_capacity(b"LPOP", 2)
            .arg(key)
            .display_arg(count)
            .build();
        decode::bytes_vec(self.send_frame(cmd).await?)
    }

    /// Removes and returns up to `count` elements from the tail of the list at
    /// `key` (`RPOP key count`). Returns an empty `Vec` if the key does not exist.
    pub async fn rpop_count(&mut self, key: &str, count: usize) -> Result<Vec<Bytes>, ClientError> {
        let cmd = Cmd::with_capacity(b"RPOP", 2)
            .arg(key)
            .display_arg(count)
            .build();
        decode::bytes_vec(self.send_frame(cmd).await?)
    }

    /// Returns the element at `index` in the list at `key` (negative indices
    /// count from the tail), or `None` if out of range or missing.
    pub async fn lindex(&mut self, key: &str, index: i64) -> Result<Option<Bytes>, ClientError> {
        let cmd = Cmd::with_capacity(b"LINDEX", 2)
            .arg(key)
            .display_arg(index)
            .build();
        decode::optional_bytes(self.send_frame(cmd).await?)
    }

    /// Replaces the element at `index` in the list at `key` with `value`.
    pub async fn lset(
        &mut self,
        key: &str,
        index: i64,
        value: impl AsRef<[u8]>,
    ) -> Result<(), ClientError> {
        let cmd = Cmd::with_capacity(b"LSET", 3)
            .arg(key)
            .display_arg(index)
            .arg(value)
            .build();
        decode::ok(self.send_frame(cmd).await?)
    }

    /// Trims the list at `key` so that it contains only elements between
    /// `start` and `stop` (inclusive).
    pub async fn ltrim(&mut self, key: &str, start: i64, stop: i64) -> Result<(), ClientError> {
        let cmd = Cmd::with_capacity(b"LTRIM", 3)
            .arg(key)
            .display_arg(start)
            .display_arg(stop)
            .build();
        decode::ok(self.send_frame(cmd).await?)
    }

    /// Removes occurrences of `value` from the list at `key`.
    ///
    /// Positive `count` removes from head to tail, negative from tail to head,
    /// and `0` removes all matching elements. Returns the number removed.
    pub async fn lrem(
        &mut self,
        key: &str,
        count: i64,
        value: impl AsRef<[u8]>,
    ) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"LREM", 3)
            .arg(key)
            .display_arg(count)
            .arg(value)
            .build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Returns the 0-based index of the first matching `element` in the list
    /// at `key`, or `None` if absent (`LPOS`).
    pub async fn lpos(
        &mut self,
        key: &str,
        element: impl AsRef<[u8]>,
    ) -> Result<Option<i64>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"LPOS", key, element))
            .await?;
        decode::optional_integer(frame)
    }

    /// Inserts `value` before or after `pivot` in the list at `key` (`LINSERT`).
    ///
    /// Returns the new length of the list, `-1` if `pivot` was not found, or
    /// `0` if `key` does not exist.
    pub async fn linsert(
        &mut self,
        key: &str,
        position: ListInsertPosition,
        pivot: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"LINSERT", 4)
            .arg(key)
            .static_arg(position.as_bytes())
            .arg(pivot)
            .arg(value)
            .build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Atomically pops an element from `source` (`src_dir`) and pushes it onto
    /// `destination` (`dst_dir`), returning the moved element or `None` if
    /// `source` is empty (`LMOVE`).
    pub async fn lmove(
        &mut self,
        source: &str,
        destination: &str,
        src_dir: ListDirection,
        dst_dir: ListDirection,
    ) -> Result<Option<Bytes>, ClientError> {
        let cmd = Cmd::with_capacity(b"LMOVE", 4)
            .arg(source)
            .arg(destination)
            .static_arg(src_dir.as_bytes())
            .static_arg(dst_dir.as_bytes())
            .build();
        decode::optional_bytes(self.send_frame(cmd).await?)
    }
}
