//! Hash commands (`HSET`, `HGET`, `HGETALL`, `HMGET`, `HINCRBY`, ...).

use bytes::Bytes;

use crate::commands::{key_scan_frame, HashScanPage};
use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};

impl Client {
    /// Sets `field`/`value` pairs on the hash at `key`. Returns the number of
    /// new fields added.
    pub async fn hset<V: AsRef<[u8]>>(
        &mut self,
        key: &str,
        pairs: &[(&str, V)],
    ) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"HSET", 1 + pairs.len().saturating_mul(2))
            .arg(key)
            .kv_args(pairs)
            .build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Returns the value at `field` in the hash at `key`, or `None` if either
    /// does not exist.
    pub async fn hget(&mut self, key: &str, field: &str) -> Result<Option<Bytes>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"HGET", key, field))
            .await?;
        decode::optional_bytes(frame)
    }

    /// Returns all field-value pairs in the hash at `key`.
    pub async fn hgetall(&mut self, key: &str) -> Result<Vec<(Bytes, Bytes)>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd2(b"HGETALL", key))
            .await?;
        decode::pairs(frame)
    }

    /// Returns values for multiple `fields` in the hash at `key`. Missing
    /// fields are `None`.
    pub async fn hmget(
        &mut self,
        key: &str,
        fields: &[&str],
    ) -> Result<Vec<Option<Bytes>>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"HMGET", key, fields))
            .await?;
        decode::optional_bytes_vec(frame)
    }

    /// Deletes `fields` from the hash at `key`. Returns the number removed.
    pub async fn hdel(&mut self, key: &str, fields: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"HDEL", key, fields))
            .await?;
        decode::integer(frame)
    }

    /// Returns `true` if `field` exists in the hash at `key`.
    pub async fn hexists(&mut self, key: &str, field: &str) -> Result<bool, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"HEXISTS", key, field))
            .await?;
        decode::bool_flag(frame)
    }

    /// Returns the number of fields in the hash at `key`.
    pub async fn hlen(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"HLEN", key)).await?;
        decode::integer(frame)
    }

    /// Increments the integer stored at `field` in the hash at `key` by
    /// `delta`. Returns the new value.
    pub async fn hincrby(
        &mut self,
        key: &str,
        field: &str,
        delta: i64,
    ) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"HINCRBY", 3)
            .arg(key)
            .arg(field)
            .display_arg(delta)
            .build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Returns all field names in the hash at `key`.
    pub async fn hkeys(&mut self, key: &str) -> Result<Vec<Bytes>, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"HKEYS", key)).await?;
        decode::bytes_vec(frame)
    }

    /// Returns all values in the hash at `key`.
    pub async fn hvals(&mut self, key: &str) -> Result<Vec<Bytes>, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"HVALS", key)).await?;
        decode::bytes_vec(frame)
    }

    /// Returns random field(s) from the hash at `key`.
    ///
    /// `count = None` returns a single field name as a one-element `Vec` (or
    /// empty if the key does not exist). Positive count returns distinct
    /// fields; negative allows repeats.
    pub async fn hrandfield(
        &mut self,
        key: &str,
        count: Option<i64>,
    ) -> Result<Vec<Bytes>, ClientError> {
        let cmd = match count {
            Some(n) => Cmd::with_capacity(b"HRANDFIELD", 2)
                .arg(key)
                .display_arg(n)
                .build(),
            None => frame_builder::cmd2(b"HRANDFIELD", key),
        };
        decode::bytes_one_or_many(self.send_frame(cmd).await?, "HRANDFIELD")
    }

    /// Returns random field-value pairs from the hash at `key`.
    ///
    /// Positive `count` returns distinct pairs; negative allows repeats.
    pub async fn hrandfield_withvalues(
        &mut self,
        key: &str,
        count: i64,
    ) -> Result<Vec<(Bytes, Bytes)>, ClientError> {
        let cmd = Cmd::with_capacity(b"HRANDFIELD", 3)
            .arg(key)
            .display_arg(count)
            .static_arg(b"WITHVALUES")
            .build();
        decode::pairs(self.send_frame(cmd).await?)
    }

    /// Increments the float stored at `field` in the hash at `key` by `delta`.
    /// Returns the new value.
    pub async fn hincrbyfloat(
        &mut self,
        key: &str,
        field: &str,
        delta: f64,
    ) -> Result<f64, ClientError> {
        let cmd = Cmd::with_capacity(b"HINCRBYFLOAT", 3)
            .arg(key)
            .arg(field)
            .display_arg(delta)
            .build();
        decode::float_f64(self.send_frame(cmd).await?)
    }

    /// Incrementally iterates field-value pairs in the hash at `key`.
    ///
    /// Pass `cursor: 0` to start a new iteration and continue until the
    /// returned cursor is `0`.
    pub async fn hscan(
        &mut self,
        key: &str,
        cursor: u64,
        count: Option<u32>,
        pattern: Option<&str>,
    ) -> Result<HashScanPage, ClientError> {
        let frame = self
            .send_frame(key_scan_frame(b"HSCAN", key, cursor, count, pattern))
            .await?;
        decode::hash_scan_page(frame)
    }
}
