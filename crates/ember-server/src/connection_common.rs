//! Shared constants and utilities for connection handlers.
//!
//! The connection handler and the gRPC service use these defaults and
//! helpers. Runtime values come from `ctx.limits` (derived from
//! EmberConfig).

use std::sync::Arc;

use ember_protocol::types::Frame;
use ember_protocol::Command;

use ember_core::{Engine, ShardRequest};

use crate::acl::AclUser;
use crate::config::ConnectionLimits;
use crate::metrics::on_auth_failure;
use crate::server::ServerContext;
use crate::slowlog::SlowLog;

/// Maximum byte length allowed for a pub/sub channel name.
pub(crate) const MAX_CHANNEL_LEN: usize = 4096;

/// Maximum byte length retained for a single argument in a MONITOR event.
const MAX_MONITOR_ARG_BYTES: usize = 1024;

/// Maximum number of arguments retained in a single MONITOR event.
const MAX_MONITOR_ARGS: usize = 64;

/// Converts a remaining TTL to a reply integer. A TTL past `i64::MAX`
/// becomes `i64::MAX` instead of wrapping to a negative value, which a
/// client would read as "no expiry" or "missing key".
pub fn clamp_ttl(ttl: u64) -> i64 {
    i64::try_from(ttl).unwrap_or(i64::MAX)
}

#[cfg(test)]
/// Default max key length (512KB), used in unit tests.
pub const DEFAULT_MAX_KEY_LEN: usize = 512 * 1024;
#[cfg(test)]
/// Default max value length (512MB), used in unit tests.
pub const DEFAULT_MAX_VALUE_LEN: usize = 512 * 1024 * 1024;
#[cfg(test)]
/// Default max command memory (128MB total payload per command), used in unit tests.
pub const DEFAULT_MAX_COMMAND_MEMORY: usize = 128 * 1024 * 1024;

/// Checks if a raw frame is an AUTH command (before full parsing).
///
/// Peeks at the first bulk element to avoid a full `Command::from_frame`
/// round-trip on unauthenticated connections.
pub fn is_auth_frame(frame: &Frame) -> bool {
    is_command_frame(frame, &[b"AUTH"])
}

/// Checks whether a raw frame is one of the named commands, compared
/// without case. Lets the connection loop route special commands before
/// parsing the whole frame.
pub fn is_command_frame(frame: &Frame, names: &[&[u8]]) -> bool {
    let Frame::Array(parts) = frame else {
        return false;
    };
    let Some(Frame::Bulk(name)) = parts.first() else {
        return false;
    };
    names.iter().any(|n| name.eq_ignore_ascii_case(n))
}

/// Checks if a raw frame represents a command allowed before authentication.
///
/// Per Redis semantics, only AUTH, PING, ECHO, and QUIT are permitted
/// on unauthenticated connections.
pub fn is_allowed_before_auth(frame: &Frame) -> bool {
    is_command_frame(frame, &[b"AUTH", b"PING", b"ECHO", b"QUIT"])
}

/// Who a connection is authenticated as.
///
/// Holds a copy of the connection's ACL user so permission checks need no
/// lock. [`refresh`](Self::refresh) reloads that copy when ACL SETUSER or
/// DELUSER has changed the users since it was taken.
#[derive(Clone)]
pub struct Session {
    user: Option<Arc<AclUser>>,
    username: String,
    generation: u64,
    credential_epoch: u64,
    /// Set when `refresh` reloads the user. See
    /// [`users_changed_since_check`](Self::users_changed_since_check).
    users_changed: bool,
}

impl Session {
    /// Starts a session. The connection is authenticated as `default` from
    /// the start when that user is enabled and needs no password, which is
    /// the case when `requirepass` is unset.
    pub fn new(ctx: &ServerContext) -> Self {
        let generation = ctx.acl.generation();
        let user = ctx.acl.read().ok().and_then(|state| {
            state
                .get_user("default")
                .filter(|user| user.enabled && user.nopass)
                .cloned()
        });
        let credential_epoch = user.as_ref().map_or(0, |u| u.credential_epoch);
        let username = if user.is_some() { "default" } else { "" };
        Self {
            user: user.map(Arc::new),
            username: username.into(),
            generation,
            credential_epoch,
            users_changed: false,
        }
    }

    /// A session that is not logged in as anyone.
    #[cfg(feature = "grpc")]
    pub fn anonymous() -> Self {
        Self {
            user: None,
            username: String::new(),
            generation: 0,
            credential_epoch: 0,
            users_changed: false,
        }
    }

    /// Starts a session as `username`, checking the password the way AUTH
    /// does. gRPC calls this for each request.
    pub fn login(ctx: &ServerContext, username: &str, password: &str) -> Result<Self, String> {
        let generation = ctx.acl.generation();
        match crate::acl::authenticate(&ctx.acl, username, password) {
            Ok(user) => {
                let credential_epoch = user.credential_epoch;
                Ok(Self {
                    user: Some(Arc::new(user)),
                    username: username.into(),
                    generation,
                    credential_epoch,
                    users_changed: false,
                })
            }
            Err(msg) => {
                if msg.starts_with("WRONGPASS") {
                    on_auth_failure("wrongpass");
                }
                Err(msg)
            }
        }
    }

    pub fn is_authenticated(&self) -> bool {
        self.user.is_some()
    }

    pub fn username(&self) -> &str {
        &self.username
    }

    /// Handles an AUTH frame. On success the session switches to the user
    /// that authenticated, so AUTH on an authenticated connection changes
    /// its permissions. Returns the reply and whether AUTH succeeded.
    pub fn auth(&mut self, frame: Frame, ctx: &ServerContext) -> (Frame, bool) {
        let cmd = match Command::from_frame(frame) {
            Ok(cmd) => cmd,
            Err(e) => return (Frame::Error(format!("ERR {e}")), false),
        };
        let (username, password) = match cmd {
            Command::Auth { username, password } => {
                (username.unwrap_or_else(|| "default".into()), password)
            }
            _ => return (Frame::Error("ERR expected AUTH command".into()), false),
        };
        match Self::login(ctx, &username, &password) {
            Ok(session) => {
                *self = session;
                (Frame::Simple("OK".into()), true)
            }
            Err(msg) => (Frame::Error(msg), false),
        }
    }

    /// Reloads the user if the ACL users changed since it was loaded. A
    /// user that was deleted, switched off, or had its credentials rotated
    /// leaves the session unauthenticated, so its next command gets NOAUTH.
    pub fn refresh(&mut self, ctx: &ServerContext) {
        let generation = ctx.acl.generation();
        if generation == self.generation {
            return;
        }
        self.generation = generation;
        self.users_changed = true;
        if self.user.is_some() {
            self.user = ctx.acl.read().ok().and_then(|state| {
                state
                    .get_user(&self.username)
                    .filter(|user| user.enabled && user.credential_epoch == self.credential_epoch)
                    .cloned()
                    .map(Arc::new)
            });
        }
    }

    /// Returns whether this session's user has permission to access `key`.
    #[cfg_attr(not(feature = "protobuf"), allow(dead_code))]
    pub fn allows_key(&self, key: &str) -> bool {
        let Some(user) = self.user.as_ref() else {
            return false;
        };
        user.allkeys
            || user
                .key_patterns
                .iter()
                .any(|pat| ember_core::glob_match(pat, key))
    }

    /// Whether [`refresh`](Self::refresh) reloaded the user since this was
    /// last called. Subscriber mode uses it to recheck its subscriptions
    /// only when the ACL users changed.
    pub fn users_changed_since_check(&mut self) -> bool {
        std::mem::take(&mut self.users_changed)
    }

    /// Returns the error to send if this session's user may not run `cmd`.
    pub fn check(&self, cmd: &Command) -> Option<Frame> {
        let Some(user) = self.user.as_ref() else {
            // without a user, only what is allowed before AUTH may run
            return match cmd {
                Command::Ping(_) | Command::Echo(_) | Command::Quit | Command::Auth { .. } => None,
                _ => Some(Frame::Error("NOAUTH Authentication required.".into())),
            };
        };
        if user.allcommands && user.allkeys && user.allchannels {
            return None;
        }
        crate::acl::check_permission(user, cmd, cmd.acl_name(), cmd.acl_categories())
    }

    /// Reloads the user if the ACL users changed, then returns whether it
    /// may still run `cmd`. MONITOR and subscriber mode call this while
    /// they stream, and close the connection once it returns false, as
    /// Redis does for clients of a user that was changed or deleted.
    pub fn still_allowed(&mut self, ctx: &ServerContext, cmd: &Command) -> bool {
        self.refresh(ctx);
        self.check(cmd).is_none()
    }

    /// Parses `frame` and checks it with [`check`](Self::check), returning the
    /// parsed [`Command`] on success or an error [`Frame`] on parse/ACL failure.
    pub fn parse_and_check(&self, frame: Frame) -> Result<Command, Frame> {
        let cmd = Command::from_frame(frame).map_err(|e| Frame::Error(format!("ERR {e}")))?;
        if let Some(err) = self.check(&cmd) {
            return Err(err);
        }
        Ok(cmd)
    }

    /// Rechecks active pub/sub subscriptions only when the ACL users changed
    /// since the last check. Returns `false` if the user was revoked or lost
    /// permission on any subscribed channel or pattern.
    pub fn check_subscriptions(
        &mut self,
        ctx: &ServerContext,
        subs: &crate::pubsub::Subscriber,
    ) -> bool {
        self.refresh(ctx);
        if !self.users_changed_since_check() {
            return true;
        }
        if !self.is_authenticated() {
            return false;
        }
        if !subs.channels().is_empty() {
            let cmd = Command::Subscribe {
                channels: subs.channels().iter().cloned().collect(),
            };
            if self.check(&cmd).is_some() {
                return false;
            }
        }
        if !subs.patterns().is_empty() {
            let cmd = Command::PSubscribe {
                patterns: subs.patterns().iter().cloned().collect(),
            };
            if self.check(&cmd).is_some() {
                return false;
            }
        }
        true
    }
}

/// Handles CONFIG SET: stores the value, then applies it to the running server.
pub async fn config_set(
    param: &str,
    value: &str,
    ctx: &ServerContext,
    engine: &Engine,
    slow_log: &SlowLog,
) -> Frame {
    // each shard enforces its share of maxmemory, and a share of 0 bytes
    // would refuse every write
    if param.eq_ignore_ascii_case("maxmemory") {
        if let Ok(total) = crate::config::parse_byte_size(value) {
            if total > 0 && crate::config::per_shard_memory(total, engine.shard_count()) == 0 {
                return Frame::Error(format!(
                    "ERR maxmemory {value} is less than one byte per shard ({} shards)",
                    engine.shard_count()
                ));
            }
        }
    }
    if let Err(e) = ctx.config.set(param, value) {
        return Frame::Error(e);
    }
    // `set` has already validated the value, so these parses succeed
    match param.to_ascii_lowercase().as_str() {
        "slowlog-log-slower-than" => {
            if let Ok(us) = value.parse() {
                slow_log.update_threshold(us);
            }
        }
        "slowlog-max-len" => {
            if let Ok(len) = value.parse() {
                slow_log.update_max_len(len);
            }
        }
        "maxmemory" | "maxmemory-policy" => {
            let limit = ctx.config.memory_limit();
            let policy = ctx.config.eviction_policy();
            // each shard enforces its share of the total, as at startup
            let per_shard =
                limit.map(|total| crate::config::per_shard_memory(total, engine.shard_count()));
            // the value is already stored, so a failed broadcast is not fatal
            let _ = engine
                .broadcast(move || ShardRequest::UpdateMemoryConfig {
                    max_memory: per_shard,
                    eviction_policy: policy,
                })
                .await;
            ctx.max_memory_limit.store(
                limit.unwrap_or(0) as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        "notify-keyspace-events" => {
            let flags = crate::keyspace_notifications::parse_keyspace_event_flags(value);
            ctx.keyspace_event_flags
                .store(flags, std::sync::atomic::Ordering::Relaxed);
        }
        _ => {}
    }
    Frame::Simple("OK".into())
}

/// Validates key, pattern, channel, and value sizes for a parsed command.
///
/// Returns an error frame if any key exceeds `limits.max_key_len`, any glob
/// pattern exceeds `limits.max_pattern_len`, any pub/sub channel exceeds the
/// channel limit, any value or computed target size exceeds
/// `limits.max_value_len`, or the combined payload of a bulk command exceeds
/// `limits.max_command_memory`. Returns `None` when the command passes.
pub fn validate_command_sizes(cmd: &Command, limits: &ConnectionLimits) -> Option<Frame> {
    let max_key_len = limits.max_key_len;
    let max_value_len = limits.max_value_len;
    let max_command_memory = limits.max_command_memory;
    let max_pattern_len = limits.max_pattern_len;
    let max_channel_len = max_key_len.min(MAX_CHANNEL_LEN);

    for key in cmd.keys().iter() {
        if key.len() > max_key_len {
            return Some(Frame::Error(format!(
                "ERR key length {} exceeds limit of {max_key_len} bytes",
                key.len()
            )));
        }
    }

    let check_val = |len: usize| {
        (len > max_value_len).then(|| {
            Frame::Error(format!(
                "ERR value length {len} exceeds limit of {max_value_len} bytes"
            ))
        })
    };
    let check_total = |total: usize| {
        (total > max_command_memory).then(|| {
            Frame::Error(format!(
                "ERR command payload {total} bytes exceeds limit of {max_command_memory} bytes"
            ))
        })
    };
    let check_pattern = |pat: &str| {
        (pat.len() > max_pattern_len).then(|| {
            Frame::Error(format!(
                "ERR pattern length {} exceeds limit of {max_pattern_len} bytes",
                pat.len()
            ))
        })
    };
    let check_channel = |ch: &str| {
        (ch.len() > max_channel_len).then(|| {
            Frame::Error(format!(
                "ERR channel length {} exceeds limit of {max_channel_len} bytes",
                ch.len()
            ))
        })
    };

    // check glob patterns, channels, offsets, and payload sizes
    match cmd {
        Command::Keys { pattern } | Command::ConfigGet { pattern } => {
            if let Some(err) = check_pattern(pattern) {
                return Some(err);
            }
        }
        Command::Scan {
            pattern: Some(pat), ..
        }
        | Command::HScan {
            pattern: Some(pat), ..
        }
        | Command::SScan {
            pattern: Some(pat), ..
        }
        | Command::ZScan {
            pattern: Some(pat), ..
        }
        | Command::PubSubChannels { pattern: Some(pat) }
        | Command::ProtoScan {
            pattern: Some(pat), ..
        }
        | Command::ProtoFind {
            pattern: Some(pat), ..
        } => {
            if let Some(err) = check_pattern(pat) {
                return Some(err);
            }
        }
        Command::Publish { channel, message } => {
            if let Some(err) = check_channel(channel).or_else(|| check_val(message.len())) {
                return Some(err);
            }
        }
        Command::Subscribe { channels }
        | Command::Unsubscribe { channels }
        | Command::PubSubNumSub { channels } => {
            for ch in channels {
                if let Some(err) = check_channel(ch) {
                    return Some(err);
                }
            }
        }
        Command::PSubscribe { patterns } => {
            for pat in patterns {
                if let Some(err) = check_pattern(pat) {
                    return Some(err);
                }
            }
        }
        Command::PUnsubscribe { patterns } => {
            for pat in patterns {
                if let Some(err) = check_channel(pat) {
                    return Some(err);
                }
            }
        }
        Command::Set { value, .. }
        | Command::Append { value, .. }
        | Command::GetSet { value, .. }
        | Command::LSet { value, .. }
        | Command::Restore { data: value, .. }
        | Command::ProtoSet { data: value, .. } => {
            if let Some(err) = check_val(value.len()) {
                return Some(err);
            }
        }
        Command::SetRange { offset, value, .. } => {
            if let Some(err) = check_val(offset.saturating_add(value.len())) {
                return Some(err);
            }
        }
        Command::SetBit { offset, .. } => {
            if (*offset / 8) >= max_value_len as u64 {
                return Some(Frame::Error(format!(
                    "ERR bit offset {offset} exceeds value length limit of {max_value_len} bytes"
                )));
            }
        }
        Command::LInsert { pivot, value, .. } => {
            if let Some(err) = check_val(pivot.len()).or_else(|| check_val(value.len())) {
                return Some(err);
            }
        }
        Command::MSet { pairs } | Command::MSetNx { pairs } => {
            let mut total = 0usize;
            for (k, v) in pairs {
                if let Some(err) = check_val(v.len()) {
                    return Some(err);
                }
                total = total.saturating_add(k.len()).saturating_add(v.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::LPush { values, .. } | Command::RPush { values, .. } => {
            let mut total = 0usize;
            for v in values {
                if let Some(err) = check_val(v.len()) {
                    return Some(err);
                }
                total = total.saturating_add(v.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::HSet { fields, .. } => {
            let mut total = 0usize;
            for (f, v) in fields {
                if let Some(err) = check_val(v.len()) {
                    return Some(err);
                }
                total = total.saturating_add(f.len()).saturating_add(v.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::SAdd { members, .. } => {
            let mut total = 0usize;
            for m in members {
                if let Some(err) = check_val(m.len()) {
                    return Some(err);
                }
                total = total.saturating_add(m.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::ZAdd { members, .. } => {
            let mut total = 0usize;
            for (_, m) in members {
                if let Some(err) = check_val(m.len()) {
                    return Some(err);
                }
                total = total.saturating_add(m.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::VAdd {
            element, vector, ..
        } => {
            let vec_bytes = vector.len().saturating_mul(std::mem::size_of::<f32>());
            if let Some(err) = check_val(element.len())
                .or_else(|| check_val(vec_bytes))
                .or_else(|| check_total(element.len().saturating_add(vec_bytes)))
            {
                return Some(err);
            }
        }
        Command::VAddBatch { entries, .. } => {
            let mut total = 0usize;
            for (element, vector) in entries {
                let vec_bytes = vector.len().saturating_mul(std::mem::size_of::<f32>());
                if let Some(err) = check_val(element.len()).or_else(|| check_val(vec_bytes)) {
                    return Some(err);
                }
                total = total
                    .saturating_add(element.len())
                    .saturating_add(vec_bytes);
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::ProtoSetField {
            field_path, value, ..
        } => {
            if let Some(err) = check_val(field_path.len()).or_else(|| check_val(value.len())) {
                return Some(err);
            }
        }
        Command::ProtoRegister { name, descriptor } => {
            if name.len() > max_key_len {
                return Some(Frame::Error(format!(
                    "ERR key length {} exceeds limit of {max_key_len} bytes",
                    name.len()
                )));
            }
            if let Some(err) = check_val(descriptor.len()) {
                return Some(err);
            }
        }
        _ => {}
    }

    None
}

/// Checks if a raw frame is a MONITOR command.
pub fn is_monitor_frame(frame: &Frame) -> bool {
    is_command_frame(frame, &[b"MONITOR"])
}

/// Event broadcast to MONITOR subscribers.
#[derive(Clone, Debug)]
pub struct MonitorEvent {
    /// Unix timestamp with microsecond precision.
    pub timestamp: f64,
    /// Client address (e.g. "127.0.0.1:52431").
    pub client_addr: String,
    /// Raw command arguments as strings (e.g. ["SET", "key", "value"]).
    pub args: Vec<String>,
}

/// Formats a MONITOR event as a Redis-compatible status line.
///
/// Output matches Redis format:
///   +1234567890.123456 [127.0.0.1:52431] "SET" "key" "value"
pub fn format_monitor_event(event: &MonitorEvent) -> String {
    use std::fmt::Write;
    let mut out = format!("{:.6} [{}]", event.timestamp, event.client_addr);
    for arg in &event.args {
        write!(
            out,
            " \"{}\"",
            arg.replace('\\', "\\\\").replace('"', "\\\"")
        )
        .expect("write to string never fails");
    }
    out
}

/// Extracts command arguments from a raw frame as strings for MONITOR.
///
/// Returns an empty vec for non-array frames. Binary data is lossy-converted
/// to UTF-8 (matching Redis behavior for MONITOR output). Each argument is
/// truncated to [`MAX_MONITOR_ARG_BYTES`] bytes and at most
/// [`MAX_MONITOR_ARGS`] arguments are retained so MONITOR broadcasts stay
/// bounded in memory.
pub fn frame_to_monitor_args(frame: &Frame) -> Vec<String> {
    let Frame::Array(parts) = frame else {
        return Vec::new();
    };
    let mut args: Vec<String> = parts
        .iter()
        .take(MAX_MONITOR_ARGS)
        .map(|p| match p {
            Frame::Bulk(b) => {
                if b.len() > MAX_MONITOR_ARG_BYTES {
                    let mut s = String::from_utf8_lossy(&b[..MAX_MONITOR_ARG_BYTES]).into_owned();
                    s.push_str("...");
                    s
                } else {
                    String::from_utf8_lossy(b).into_owned()
                }
            }
            Frame::Simple(s) => {
                if s.len() > MAX_MONITOR_ARG_BYTES {
                    let mut end = MAX_MONITOR_ARG_BYTES;
                    while !s.is_char_boundary(end) {
                        end -= 1;
                    }
                    let mut out = s[..end].to_owned();
                    out.push_str("...");
                    out
                } else {
                    s.clone()
                }
            }
            Frame::Integer(n) => n.to_string(),
            _ => String::new(),
        })
        .collect();
    redact_secrets(&mut args);
    args
}

/// Replaces arguments that can carry passwords with `(redacted)`, as Redis
/// does, so MONITOR clients never see credentials.
fn redact_secrets(args: &mut [String]) {
    let is = |i: usize, word: &str| args.get(i).is_some_and(|a| a.eq_ignore_ascii_case(word));
    let from = if is(0, "AUTH") || is(0, "HELLO") {
        1
    } else if (is(0, "ACL") && is(1, "SETUSER")) || (is(0, "CONFIG") && is(1, "SET")) {
        2
    } else if is(0, "MIGRATE") {
        match (0..args.len()).find(|&i| is(i, "AUTH") || is(i, "AUTH2")) {
            Some(i) => i + 1,
            None => return,
        }
    } else {
        return;
    };
    for arg in args.iter_mut().skip(from) {
        *arg = "(redacted)".into();
    }
}

/// Per-connection transaction state for MULTI/EXEC/DISCARD.
///
/// When a client sends MULTI, subsequent commands are queued as raw frames
/// rather than dispatched. EXEC replays them in order and collects results
/// into a single Array response. DISCARD drops the queue.
pub enum TransactionState {
    /// Normal mode — commands are dispatched immediately.
    None,
    /// Queuing mode — frames accumulate until EXEC or DISCARD.
    Queuing {
        queue: Vec<Frame>,
        /// Bytes the queue and the watched keys hold, which may not pass
        /// `max_command_memory`: a transaction counts as one command.
        bytes: usize,
        /// Set when a command in the queue had a parse error, or the queue
        /// grew too large. EXEC returns EXECABORT instead of executing.
        error: bool,
    },
}

/// Formats a byte count as a human-readable string (e.g. "1.23M").
pub fn human_bytes(bytes: usize) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;

    let b = bytes as f64;
    if b >= GB {
        format!("{:.2}G", b / GB)
    } else if b >= MB {
        format!("{:.2}M", b / MB)
    } else if b >= KB {
        format!("{:.2}K", b / KB)
    } else {
        format!("{bytes}B")
    }
}

/// Returns the resident set size (RSS) of the current process in bytes.
///
/// Platform-specific:
/// - **macOS**: uses `proc_pidinfo` with `PROC_PIDTASKINFO`
/// - **Linux**: reads `/proc/self/statm` (field 1 × page size)
/// - **other**: returns `None`
pub fn get_rss_bytes() -> Option<usize> {
    #[cfg(target_os = "macos")]
    {
        get_rss_macos()
    }
    #[cfg(target_os = "linux")]
    {
        get_rss_linux()
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        None
    }
}

#[cfg(target_os = "macos")]
fn get_rss_macos() -> Option<usize> {
    use std::mem;
    // SAFETY: proc_pidinfo reads kernel info for our own PID.
    // We pass a correctly-sized buffer and check the return value.
    unsafe {
        let pid = libc::getpid();
        let mut info: libc::proc_taskinfo = mem::zeroed();
        let size = mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
        let ret = libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTASKINFO,
            0,
            &mut info as *mut _ as *mut libc::c_void,
            size,
        );
        if ret <= 0 {
            return None;
        }
        Some(info.pti_resident_size as usize)
    }
}

#[cfg(target_os = "linux")]
fn get_rss_linux() -> Option<usize> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let rss_pages: usize = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: sysconf reads a kernel constant — no side effects.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page_size <= 0 {
        return None;
    }
    Some(rss_pages * page_size as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn test_limits(
        max_key_len: usize,
        max_value_len: usize,
        max_command_memory: usize,
    ) -> ConnectionLimits {
        let mut limits = crate::config::EmberConfig::default()
            .connection_limits()
            .unwrap();
        limits.max_key_len = max_key_len;
        limits.max_value_len = max_value_len;
        limits.max_command_memory = max_command_memory;
        limits
    }

    fn default_limits() -> ConnectionLimits {
        test_limits(
            DEFAULT_MAX_KEY_LEN,
            DEFAULT_MAX_VALUE_LEN,
            DEFAULT_MAX_COMMAND_MEMORY,
        )
    }

    #[test]
    fn normal_set_passes_validation() {
        let cmd = Command::Set {
            key: "foo".into(),
            value: Bytes::from_static(b"bar"),
            expire: None,
            nx: false,
            xx: false,
        };
        assert!(validate_command_sizes(&cmd, &default_limits()).is_none());
    }

    #[test]
    fn oversized_key_rejected() {
        let big_key = "x".repeat(DEFAULT_MAX_KEY_LEN + 1);
        let cmd = Command::Get { key: big_key };
        let err = validate_command_sizes(&cmd, &default_limits()).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("key length")));
    }

    #[test]
    fn key_at_limit_passes() {
        let key = "k".repeat(DEFAULT_MAX_KEY_LEN);
        let cmd = Command::Get { key };
        assert!(validate_command_sizes(&cmd, &default_limits()).is_none());
    }

    #[test]
    fn oversized_value_in_set_rejected() {
        let max_val = 16;
        let big_val = Bytes::from(vec![0u8; max_val + 1]);
        let cmd = Command::Set {
            key: "k".into(),
            value: big_val,
            expire: None,
            nx: false,
            xx: false,
        };
        let limits = test_limits(DEFAULT_MAX_KEY_LEN, max_val, 1024);
        let err = validate_command_sizes(&cmd, &limits).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("value length")));
    }

    #[test]
    fn oversized_key_in_mset_rejected() {
        let big_key = "x".repeat(DEFAULT_MAX_KEY_LEN + 1);
        let cmd = Command::MSet {
            pairs: vec![(big_key, Bytes::from_static(b"v"))],
        };
        let err = validate_command_sizes(&cmd, &default_limits()).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("key length")));
    }

    #[test]
    fn oversized_value_in_lpush_rejected() {
        let max_val = 16;
        let big_val = Bytes::from(vec![0u8; max_val + 1]);
        let cmd = Command::LPush {
            key: "mylist".into(),
            values: vec![Bytes::from_static(b"ok"), big_val],
        };
        let limits = test_limits(DEFAULT_MAX_KEY_LEN, max_val, 1024);
        let err = validate_command_sizes(&cmd, &limits).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("value length")));
    }

    #[test]
    fn oversized_value_in_write_commands_rejected() {
        let max_val = 16;
        let big = Bytes::from(vec![b'a'; max_val + 1]);
        let big_str = "a".repeat(max_val + 1);
        let cmds = [
            Command::GetSet {
                key: "k".into(),
                value: big.clone(),
            },
            Command::SetRange {
                key: "k".into(),
                offset: 0,
                value: big.clone(),
            },
            Command::SetRange {
                key: "k".into(),
                offset: max_val,
                value: Bytes::from_static(b"x"),
            },
            Command::SetBit {
                key: "k".into(),
                offset: (max_val as u64) * 8,
                value: 1,
            },
            Command::Append {
                key: "k".into(),
                value: big.clone(),
            },
            Command::LSet {
                key: "k".into(),
                index: 0,
                value: big.clone(),
            },
            Command::LInsert {
                key: "k".into(),
                before: true,
                pivot: Bytes::from_static(b"p"),
                value: big.clone(),
            },
            Command::SAdd {
                key: "k".into(),
                members: vec![big_str.clone()],
            },
            Command::ZAdd {
                key: "k".into(),
                flags: Default::default(),
                members: vec![(1.0, big_str.clone())],
            },
            Command::VAdd {
                key: "k".into(),
                element: "e".into(),
                vector: vec![0.0; 5], // 20 bytes > 16
                metric: 0,
                quantization: 0,
                connectivity: 16,
                expansion_add: 64,
            },
            Command::VAddBatch {
                key: "k".into(),
                entries: vec![("e".into(), vec![0.0; 5])],
                dim: 5,
                metric: 0,
                quantization: 0,
                connectivity: 16,
                expansion_add: 64,
            },
            Command::ProtoSetField {
                key: "k".into(),
                field_path: "f".into(),
                value: big_str,
            },
            Command::ProtoRegister {
                name: "s".into(),
                descriptor: big.clone(),
            },
            Command::ProtoSet {
                key: "k".into(),
                type_name: "T".into(),
                data: big,
                expire: None,
                nx: false,
                xx: false,
            },
        ];
        let limits = test_limits(64, max_val, 1024);
        for cmd in &cmds {
            let err = validate_command_sizes(cmd, &limits);
            assert!(
                matches!(err, Some(Frame::Error(ref msg)) if msg.contains("value length")),
                "{}: {err:?}",
                cmd.command_name()
            );
        }
    }

    #[test]
    fn oversized_glob_patterns_rejected() {
        let limits = default_limits();
        let long_pat = "*".repeat(limits.max_pattern_len + 1);
        let cmds = [
            Command::Keys {
                pattern: long_pat.clone(),
            },
            Command::ConfigGet {
                pattern: long_pat.clone(),
            },
            Command::Scan {
                cursor: 0,
                pattern: Some(long_pat.clone()),
                count: None,
            },
            Command::HScan {
                key: "h".into(),
                cursor: 0,
                pattern: Some(long_pat.clone()),
                count: None,
            },
            Command::SScan {
                key: "s".into(),
                cursor: 0,
                pattern: Some(long_pat.clone()),
                count: None,
            },
            Command::ZScan {
                key: "z".into(),
                cursor: 0,
                pattern: Some(long_pat.clone()),
                count: None,
            },
            Command::PubSubChannels {
                pattern: Some(long_pat.clone()),
            },
            Command::PSubscribe {
                patterns: vec![long_pat],
            },
        ];
        for cmd in &cmds {
            let err = validate_command_sizes(cmd, &limits);
            assert!(
                matches!(err, Some(Frame::Error(ref msg)) if msg.contains("pattern length")),
                "{}: {err:?}",
                cmd.command_name()
            );
        }
    }

    #[test]
    fn oversized_pubsub_channels_rejected() {
        let limits = default_limits();
        let long_ch = "c".repeat(MAX_CHANNEL_LEN + 1);
        let cmds = [
            Command::Subscribe {
                channels: vec![long_ch.clone()],
            },
            Command::Unsubscribe {
                channels: vec![long_ch.clone()],
            },
            Command::PUnsubscribe {
                patterns: vec![long_ch.clone()],
            },
            Command::Publish {
                channel: long_ch,
                message: Bytes::from_static(b"hi"),
            },
        ];
        for cmd in &cmds {
            let err = validate_command_sizes(cmd, &limits);
            assert!(
                matches!(err, Some(Frame::Error(ref msg)) if msg.contains("channel length")),
                "{}: {err:?}",
                cmd.command_name()
            );
        }
    }

    #[test]
    fn oversized_key_in_del_rejected() {
        let big_key = "x".repeat(DEFAULT_MAX_KEY_LEN + 1);
        let cmd = Command::Del {
            keys: vec!["ok".into(), big_key],
        };
        let err = validate_command_sizes(&cmd, &default_limits()).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("key length")));
    }

    #[test]
    fn oversized_key_in_any_position_rejected() {
        let big_key = "x".repeat(DEFAULT_MAX_KEY_LEN + 1);
        let cmds = [
            Command::SUnionStore {
                dest: "d".into(),
                keys: vec!["a".into(), big_key.clone()],
            },
            Command::MSetNx {
                pairs: vec![("a".into(), Bytes::new()), (big_key.clone(), Bytes::new())],
            },
            Command::Rename {
                key: "a".into(),
                newkey: big_key,
            },
        ];
        let limits = default_limits();
        for cmd in &cmds {
            let err = validate_command_sizes(cmd, &limits);
            assert!(
                matches!(err, Some(Frame::Error(ref msg)) if msg.contains("key length")),
                "{}",
                cmd.command_name()
            );
        }
    }

    #[test]
    fn commands_without_keys_pass() {
        let limits = default_limits();
        assert!(validate_command_sizes(&Command::Ping(None), &limits).is_none());
        assert!(validate_command_sizes(&Command::DbSize, &limits).is_none());
    }

    #[test]
    fn is_monitor_frame_detects_monitor() {
        let frame = Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"MONITOR"))]);
        assert!(is_monitor_frame(&frame));

        let frame = Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"monitor"))]);
        assert!(is_monitor_frame(&frame));

        let frame = Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"GET"))]);
        assert!(!is_monitor_frame(&frame));
    }

    #[test]
    fn format_monitor_event_matches_redis_format() {
        let event = MonitorEvent {
            timestamp: 1234567890.123456,
            client_addr: "127.0.0.1:52431".into(),
            args: vec!["SET".into(), "key".into(), "value".into()],
        };
        let output = format_monitor_event(&event);
        assert_eq!(
            output,
            "1234567890.123456 [127.0.0.1:52431] \"SET\" \"key\" \"value\""
        );
    }

    #[test]
    fn format_monitor_event_escapes_quotes() {
        let event = MonitorEvent {
            timestamp: 1.0,
            client_addr: "127.0.0.1:1".into(),
            args: vec!["SET".into(), "key".into(), "val\"ue".into()],
        };
        let output = format_monitor_event(&event);
        assert!(output.contains("\"val\\\"ue\""));
    }

    #[test]
    fn frame_to_monitor_args_extracts_bulk_strings() {
        let frame = Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"SET")),
            Frame::Bulk(Bytes::from_static(b"mykey")),
            Frame::Bulk(Bytes::from_static(b"myvalue")),
        ]);
        let args = frame_to_monitor_args(&frame);
        assert_eq!(args, vec!["SET", "mykey", "myvalue"]);
    }

    #[test]
    fn frame_to_monitor_args_redacts_credentials() {
        let args = |parts: &[&str]| {
            let frame = Frame::Array(
                parts
                    .iter()
                    .map(|p| Frame::Bulk(Bytes::copy_from_slice(p.as_bytes())))
                    .collect(),
            );
            frame_to_monitor_args(&frame)
        };
        assert_eq!(
            args(&["auth", "admin", "pw"]),
            ["auth", "(redacted)", "(redacted)"]
        );
        assert_eq!(
            args(&["HELLO", "3", "AUTH", "u", "pw"])[1..],
            ["(redacted)"; 4]
        );
        assert_eq!(
            args(&["ACL", "SETUSER", "bob", ">pw"]),
            ["ACL", "SETUSER", "(redacted)", "(redacted)"]
        );
        assert_eq!(
            args(&["CONFIG", "SET", "requirepass", "pw"]),
            ["CONFIG", "SET", "(redacted)", "(redacted)"]
        );
        assert_eq!(
            args(&["MIGRATE", "h", "6379", "k", "0", "10", "AUTH", "pw"])[7],
            "(redacted)"
        );
        assert_eq!(
            args(&["CONFIG", "GET", "maxmemory"]),
            ["CONFIG", "GET", "maxmemory"]
        );
    }

    #[test]
    fn frame_to_monitor_args_non_array_is_empty() {
        let frame = Frame::Simple("OK".into());
        assert!(frame_to_monitor_args(&frame).is_empty());
    }

    #[test]
    fn frame_to_monitor_args_truncates_large_args_and_caps_count() {
        let huge = Bytes::from(vec![b'a'; MAX_MONITOR_ARG_BYTES + 500]);
        let mut parts = vec![Frame::Bulk(Bytes::from_static(b"MSET")), Frame::Bulk(huge)];
        for i in 0..100 {
            parts.push(Frame::Bulk(Bytes::from(format!("k{i}"))));
        }
        let args = frame_to_monitor_args(&Frame::Array(parts));
        assert_eq!(args.len(), MAX_MONITOR_ARGS);
        assert_eq!(args[1].len(), MAX_MONITOR_ARG_BYTES + 3);
        assert!(args[1].ends_with("..."));
    }

    #[test]
    fn session_allows_key_enforces_patterns_and_unauthenticated_denial() {
        let unauth = Session {
            user: None,
            username: String::new(),
            generation: 0,
            credential_epoch: 0,
            users_changed: false,
        };
        assert!(!unauth.allows_key("tenant:1"));

        let mut user = AclUser::unrestricted();
        crate::acl::apply_rule(&mut user, "resetkeys").unwrap();
        crate::acl::apply_rule(&mut user, "~tenant_a:*").unwrap();
        let scoped = Session {
            credential_epoch: user.credential_epoch,
            user: Some(Arc::new(user)),
            username: "a".into(),
            generation: 0,
            users_changed: false,
        };
        assert!(scoped.allows_key("tenant_a:profile:1"));
        assert!(!scoped.allows_key("tenant_b:profile:1"));

        let all = Session {
            user: Some(Arc::new(AclUser::unrestricted())),
            username: "default".into(),
            generation: 0,
            credential_epoch: 0,
            users_changed: false,
        };
        assert!(all.allows_key("anything"));
    }
}
