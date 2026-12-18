//! Server and slowlog commands (`PING`, `ECHO`, `INFO`, `SLOWLOG`, ...).

use bytes::Bytes;

use crate::commands::SlowlogEntry;
use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};

impl Client {
    /// Sends a `PING` and expects a `PONG` response.
    pub async fn ping(&mut self) -> Result<(), ClientError> {
        decode::pong(self.send_frame(frame_builder::cmd1(b"PING")).await?)
    }

    /// Echoes `message` back from the server. Useful for round-trip testing.
    pub async fn echo(&mut self, message: &str) -> Result<Bytes, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd2(b"ECHO", message))
            .await?;
        decode::bulk_bytes(frame, "ECHO")
    }

    /// Returns the number of keys in the current database.
    pub async fn dbsize(&mut self) -> Result<i64, ClientError> {
        decode::integer(self.send_frame(frame_builder::cmd1(b"DBSIZE")).await?)
    }

    /// Removes all keys from the current database.
    pub async fn flushdb(&mut self) -> Result<(), ClientError> {
        decode::ok(self.send_frame(frame_builder::cmd1(b"FLUSHDB")).await?)
    }

    /// Returns server information. Pass `Some("keyspace")` for a specific
    /// section, or `None` for all sections.
    pub async fn info(&mut self, section: Option<&str>) -> Result<String, ClientError> {
        let cmd = match section {
            Some(s) => frame_builder::cmd2(b"INFO", s),
            None => frame_builder::cmd1(b"INFO"),
        };
        decode::string_value(self.send_frame(cmd).await?)
    }

    /// Triggers a background snapshot (`BGSAVE`). Returns the server status
    /// message.
    pub async fn bgsave(&mut self) -> Result<String, ClientError> {
        decode::string_value(self.send_frame(frame_builder::cmd1(b"BGSAVE")).await?)
    }

    /// Triggers an AOF rewrite in the background (`BGREWRITEAOF`). Returns
    /// the server status message.
    pub async fn bgrewriteaof(&mut self) -> Result<String, ClientError> {
        decode::string_value(
            self.send_frame(frame_builder::cmd1(b"BGREWRITEAOF"))
                .await?,
        )
    }

    /// Returns up to `count` recent slow-log entries, or all entries if
    /// `count` is `None`.
    pub async fn slowlog_get(
        &mut self,
        count: Option<u32>,
    ) -> Result<Vec<SlowlogEntry>, ClientError> {
        let mut cmd =
            Cmd::with_capacity(b"SLOWLOG", 1 + usize::from(count.is_some())).static_arg(b"GET");
        if let Some(n) = count {
            cmd = cmd.display_arg(n);
        }
        decode::slowlog_entries(self.send_frame(cmd.build()).await?)
    }

    /// Returns the number of entries currently in the slow log.
    pub async fn slowlog_len(&mut self) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"SLOWLOG", 1).static_arg(b"LEN").build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Clears all entries from the slow log.
    pub async fn slowlog_reset(&mut self) -> Result<(), ClientError> {
        let cmd = Cmd::with_capacity(b"SLOWLOG", 1)
            .static_arg(b"RESET")
            .build();
        decode::ok(self.send_frame(cmd).await?)
    }
}
