//! Keyspace and expiry commands (`DEL`, `EXPIRE`, `TTL`, `SCAN`, ...).

use bytes::Bytes;

use crate::commands::ScanPage;
use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};

impl Client {
    /// Deletes one or more keys. Returns the number of keys that were removed.
    pub async fn del(&mut self, keys: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_args(b"DEL", keys))
            .await?;
        decode::integer(frame)
    }

    /// Deletes keys asynchronously. Behaves like `del` but frees memory in
    /// the background for large values. Returns the number of keys removed.
    pub async fn unlink(&mut self, keys: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_args(b"UNLINK", keys))
            .await?;
        decode::integer(frame)
    }

    /// Returns the number of supplied keys that exist.
    pub async fn exists(&mut self, keys: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_args(b"EXISTS", keys))
            .await?;
        decode::integer(frame)
    }

    /// Sets a timeout of `seconds` on `key`. Returns `true` if the timeout
    /// was set, `false` if the key does not exist.
    pub async fn expire(&mut self, key: &str, seconds: u64) -> Result<bool, ClientError> {
        let cmd = Cmd::with_capacity(b"EXPIRE", 2)
            .arg(key)
            .display_arg(seconds)
            .build();
        decode::bool_flag(self.send_frame(cmd).await?)
    }

    /// Sets a timeout of `millis` milliseconds on `key`. Returns `true` if
    /// the timeout was set, `false` if the key does not exist.
    pub async fn pexpire(&mut self, key: &str, millis: u64) -> Result<bool, ClientError> {
        let cmd = Cmd::with_capacity(b"PEXPIRE", 2)
            .arg(key)
            .display_arg(millis)
            .build();
        decode::bool_flag(self.send_frame(cmd).await?)
    }

    /// Sets expiry at an absolute unix timestamp (seconds). Returns `true` if
    /// the timeout was set.
    pub async fn expireat(&mut self, key: &str, timestamp: u64) -> Result<bool, ClientError> {
        let cmd = Cmd::with_capacity(b"EXPIREAT", 2)
            .arg(key)
            .display_arg(timestamp)
            .build();
        decode::bool_flag(self.send_frame(cmd).await?)
    }

    /// Sets expiry at an absolute unix timestamp (milliseconds). Returns `true`
    /// if the timeout was set.
    pub async fn pexpireat(&mut self, key: &str, timestamp_ms: u64) -> Result<bool, ClientError> {
        let cmd = Cmd::with_capacity(b"PEXPIREAT", 2)
            .arg(key)
            .display_arg(timestamp_ms)
            .build();
        decode::bool_flag(self.send_frame(cmd).await?)
    }

    /// Removes any existing timeout on `key`. Returns `true` if the timeout
    /// was removed, `false` if the key has no timeout or does not exist.
    pub async fn persist(&mut self, key: &str) -> Result<bool, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd2(b"PERSIST", key))
            .await?;
        decode::bool_flag(frame)
    }

    /// Returns the remaining TTL in seconds (`-2` if missing, `-1` if no expiry).
    pub async fn ttl(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"TTL", key)).await?;
        decode::integer(frame)
    }

    /// Returns the remaining TTL in milliseconds (`-2` if missing, `-1` if no expiry).
    pub async fn pttl(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"PTTL", key)).await?;
        decode::integer(frame)
    }

    /// Returns the absolute unix expiry timestamp in seconds (`-1` if no expiry,
    /// `-2` if key missing).
    pub async fn expiretime(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd2(b"EXPIRETIME", key))
            .await?;
        decode::integer(frame)
    }

    /// Returns the absolute unix expiry timestamp in milliseconds (`-1` if no
    /// expiry, `-2` if key missing).
    pub async fn pexpiretime(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd2(b"PEXPIRETIME", key))
            .await?;
        decode::integer(frame)
    }

    /// Returns the type of the value stored at `key` (`"string"`, `"list"`,
    /// `"set"`, `"zset"`, `"hash"`, or `"none"`).
    pub async fn key_type(&mut self, key: &str) -> Result<String, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"TYPE", key)).await?;
        decode::string_value(frame)
    }

    /// Returns all keys matching `pattern`.
    ///
    /// Use `"*"` to return every key. This is a blocking O(N) scan — prefer
    /// [`Client::scan`] in production.
    pub async fn keys(&mut self, pattern: &str) -> Result<Vec<Bytes>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd2(b"KEYS", pattern))
            .await?;
        decode::bytes_vec(frame)
    }

    /// Renames `key` to `newkey`. Returns an error if `key` does not exist.
    pub async fn rename(&mut self, key: &str, newkey: &str) -> Result<(), ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"RENAME", key, newkey))
            .await?;
        decode::ok(frame)
    }

    /// Copies the value at `source` to `destination`. When `replace` is `true`,
    /// overwrites an existing `destination` key. Returns `true` if copied.
    pub async fn copy(
        &mut self,
        source: &str,
        destination: &str,
        replace: bool,
    ) -> Result<bool, ClientError> {
        let mut cmd = Cmd::with_capacity(b"COPY", 2 + usize::from(replace))
            .arg(source)
            .arg(destination);
        if replace {
            cmd = cmd.static_arg(b"REPLACE");
        }
        decode::bool_flag(self.send_frame(cmd.build()).await?)
    }

    /// Alters the last-access timestamp of `keys`. Returns the number of
    /// supplied keys that exist.
    pub async fn touch(&mut self, keys: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_args(b"TOUCH", keys))
            .await?;
        decode::integer(frame)
    }

    /// Returns a random key from the current database, or `None` if empty.
    pub async fn randomkey(&mut self) -> Result<Option<Bytes>, ClientError> {
        let frame = self.send_frame(frame_builder::cmd1(b"RANDOMKEY")).await?;
        decode::optional_bytes(frame)
    }

    /// Returns the estimated memory usage in bytes for `key`, or `None` if
    /// the key does not exist (`MEMORY USAGE`).
    pub async fn memory_usage(&mut self, key: &str) -> Result<Option<i64>, ClientError> {
        let cmd = Cmd::with_capacity(b"MEMORY", 2)
            .static_arg(b"USAGE")
            .arg(key)
            .build();
        decode::optional_integer(self.send_frame(cmd).await?)
    }

    /// Returns the internal encoding name for `key`, or `None` if the key does
    /// not exist (`OBJECT ENCODING`).
    pub async fn object_encoding(&mut self, key: &str) -> Result<Option<String>, ClientError> {
        let cmd = Cmd::with_capacity(b"OBJECT", 2)
            .static_arg(b"ENCODING")
            .arg(key)
            .build();
        decode::optional_string(self.send_frame(cmd).await?)
    }

    /// Incrementally iterates keys in the keyspace.
    ///
    /// Pass `cursor: 0` to start a new iteration. Continue calling with the
    /// returned cursor until it is `0` again. An optional `pattern` filters by
    /// glob and `count` hints at the page size.
    pub async fn scan(
        &mut self,
        cursor: u64,
        count: Option<u32>,
        pattern: Option<&str>,
    ) -> Result<ScanPage, ClientError> {
        let extra = 1 + if pattern.is_some() { 2 } else { 0 } + if count.is_some() { 2 } else { 0 };
        let mut cmd = Cmd::with_capacity(b"SCAN", extra).display_arg(cursor);
        if let Some(pat) = pattern {
            cmd = cmd.static_arg(b"MATCH").arg(pat);
        }
        if let Some(n) = count {
            cmd = cmd.static_arg(b"COUNT").display_arg(n);
        }
        decode::scan_page(self.send_frame(cmd.build()).await?)
    }
}
