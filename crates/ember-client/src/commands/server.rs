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

    /// Removes all keys from all databases (`FLUSHALL`).
    pub async fn flushall(&mut self) -> Result<(), ClientError> {
        decode::ok(self.send_frame(frame_builder::cmd1(b"FLUSHALL")).await?)
    }

    /// Returns the Unix timestamp (seconds) of the last successful save (`LASTSAVE`).
    pub async fn lastsave(&mut self) -> Result<i64, ClientError> {
        decode::integer(self.send_frame(frame_builder::cmd1(b"LASTSAVE")).await?)
    }

    /// Returns the current server time as `(unix_seconds, microseconds)` (`TIME`).
    pub async fn time(&mut self) -> Result<(u64, u64), ClientError> {
        decode::server_time(self.send_frame(frame_builder::cmd1(b"TIME")).await?)
    }

    /// Returns the authenticated username for the current connection (`ACL WHOAMI`).
    pub async fn acl_whoami(&mut self) -> Result<String, ClientError> {
        let cmd = Cmd::with_capacity(b"ACL", 1).static_arg(b"WHOAMI").build();
        decode::string_value(self.send_frame(cmd).await?)
    }

    /// Returns all ACL user definitions formatted as rule strings (`ACL LIST`).
    pub async fn acl_list(&mut self) -> Result<Vec<String>, ClientError> {
        let cmd = Cmd::with_capacity(b"ACL", 1).static_arg(b"LIST").build();
        decode::string_vec(self.send_frame(cmd).await?)
    }

    /// Returns the list of all configured ACL usernames (`ACL USERS`).
    pub async fn acl_users(&mut self) -> Result<Vec<String>, ClientError> {
        let cmd = Cmd::with_capacity(b"ACL", 1).static_arg(b"USERS").build();
        decode::string_vec(self.send_frame(cmd).await?)
    }

    /// Returns the unique server-assigned ID of the current connection (`CLIENT ID`).
    pub async fn client_id(&mut self) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"CLIENT", 1).static_arg(b"ID").build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Returns the name assigned to the current connection via
    /// [`client_setname`](Self::client_setname), or `None` if unset (`CLIENT GETNAME`).
    pub async fn client_getname(&mut self) -> Result<Option<String>, ClientError> {
        let cmd = Cmd::with_capacity(b"CLIENT", 1)
            .static_arg(b"GETNAME")
            .build();
        decode::optional_string(self.send_frame(cmd).await?)
    }

    /// Assigns a human-readable `name` to the current connection (`CLIENT SETNAME`).
    pub async fn client_setname(&mut self, name: &str) -> Result<(), ClientError> {
        let cmd = Cmd::with_capacity(b"CLIENT", 2)
            .static_arg(b"SETNAME")
            .arg(name)
            .build();
        decode::ok(self.send_frame(cmd).await?)
    }

    /// Fetches server configuration entries matching `pattern` (`CONFIG GET`).
    pub async fn config_get(
        &mut self,
        pattern: &str,
    ) -> Result<Vec<(String, String)>, ClientError> {
        let cmd = Cmd::with_capacity(b"CONFIG", 2)
            .static_arg(b"GET")
            .arg(pattern)
            .build();
        decode::string_pairs(self.send_frame(cmd).await?)
    }

    /// Updates a runtime server configuration parameter (`CONFIG SET`).
    pub async fn config_set(&mut self, param: &str, value: &str) -> Result<(), ClientError> {
        let cmd = Cmd::with_capacity(b"CONFIG", 3)
            .static_arg(b"SET")
            .arg(param)
            .arg(value)
            .build();
        decode::ok(self.send_frame(cmd).await?)
    }
}
