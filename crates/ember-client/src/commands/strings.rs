//! String commands (`GET`, `SET`, `INCR`, `MGET`, `MSET`, ...).

use bytes::Bytes;

use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};

impl Client {
    /// Returns the value for `key`, or `None` if it does not exist.
    pub async fn get(&mut self, key: &str) -> Result<Option<Bytes>, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"GET", key)).await?;
        decode::optional_bytes(frame)
    }

    /// Sets `key` to `value` with no expiry.
    pub async fn set(&mut self, key: &str, value: impl AsRef<[u8]>) -> Result<(), ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"SET", key, value))
            .await?;
        decode::ok(frame)
    }

    /// Sets `key` to `value` with an expiry of `seconds`.
    pub async fn set_ex(
        &mut self,
        key: &str,
        value: impl AsRef<[u8]>,
        seconds: u64,
    ) -> Result<(), ClientError> {
        let cmd = Cmd::with_capacity(b"SETEX", 3)
            .arg(key)
            .display_arg(seconds)
            .arg(value)
            .build();
        decode::ok(self.send_frame(cmd).await?)
    }

    /// Returns the value of `key` and deletes it atomically. Returns `None`
    /// if the key does not exist.
    pub async fn getdel(&mut self, key: &str) -> Result<Option<Bytes>, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"GETDEL", key)).await?;
        decode::optional_bytes(frame)
    }

    /// Sets `key` to `value`, returning the old value (`None` if missing).
    pub async fn getset(
        &mut self,
        key: &str,
        value: impl AsRef<[u8]>,
    ) -> Result<Option<Bytes>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"GETSET", key, value))
            .await?;
        decode::optional_bytes(frame)
    }

    /// Appends `value` to the string at `key`. Returns the new length.
    pub async fn append(&mut self, key: &str, value: impl AsRef<[u8]>) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"APPEND", key, value))
            .await?;
        decode::integer(frame)
    }

    /// Returns the length of the string at `key`. Returns 0 for missing keys.
    pub async fn strlen(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"STRLEN", key)).await?;
        decode::integer(frame)
    }

    /// Increments the integer stored at `key` by 1. Returns the new value.
    pub async fn incr(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"INCR", key)).await?;
        decode::integer(frame)
    }

    /// Decrements the integer stored at `key` by 1. Returns the new value.
    pub async fn decr(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"DECR", key)).await?;
        decode::integer(frame)
    }

    /// Increments the integer stored at `key` by `delta`. Returns the new value.
    pub async fn incrby(&mut self, key: &str, delta: i64) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"INCRBY", 2)
            .arg(key)
            .display_arg(delta)
            .build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Decrements the integer stored at `key` by `delta`. Returns the new value.
    pub async fn decrby(&mut self, key: &str, delta: i64) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"DECRBY", 2)
            .arg(key)
            .display_arg(delta)
            .build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Increments the float stored at `key` by `delta`. Returns the new value.
    pub async fn incr_by_float(&mut self, key: &str, delta: f64) -> Result<f64, ClientError> {
        let cmd = Cmd::with_capacity(b"INCRBYFLOAT", 2)
            .arg(key)
            .display_arg(delta)
            .build();
        decode::float_f64(self.send_frame(cmd).await?)
    }

    /// Returns the values for multiple keys. Missing keys are `None`.
    pub async fn mget(&mut self, keys: &[&str]) -> Result<Vec<Option<Bytes>>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_args(b"MGET", keys))
            .await?;
        decode::optional_bytes_vec(frame)
    }

    /// Sets multiple key-value pairs atomically.
    pub async fn mset<V: AsRef<[u8]>>(&mut self, pairs: &[(&str, V)]) -> Result<(), ClientError> {
        let cmd = Cmd::with_capacity(b"MSET", pairs.len().saturating_mul(2))
            .kv_args(pairs)
            .build();
        decode::ok(self.send_frame(cmd).await?)
    }

    /// Sets multiple key-value pairs only if none of the keys already exist.
    /// Returns `true` if all keys were set, `false` if any key existed.
    pub async fn msetnx<V: AsRef<[u8]>>(
        &mut self,
        pairs: &[(&str, V)],
    ) -> Result<bool, ClientError> {
        let cmd = Cmd::with_capacity(b"MSETNX", pairs.len().saturating_mul(2))
            .kv_args(pairs)
            .build();
        decode::bool_flag(self.send_frame(cmd).await?)
    }
}
