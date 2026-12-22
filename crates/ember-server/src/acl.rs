//! Per-user access control (ACL) for ember.
//!
//! Provides command, key, and pub/sub channel permissions per user. ACL is
//! always active: the `default` user takes its password from `requirepass`
//! (or has none), and `--aclfile` or ACL SETUSER add more users. A user with
//! access to every command, key, and channel skips the detailed checks
//! through three boolean flags (`allcommands`, `allkeys`, `allchannels`).

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LockResult, Mutex, RwLock, RwLockReadGuard};
use std::time::Instant;

use ember_core::glob_match;
use ember_protocol::command::category as cat;
use ember_protocol::types::Frame;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// Maximum number of entries retained in the ACL security event log ring buffer.
pub const ACL_LOG_MAX_ENTRIES: usize = 128;

/// Maximum byte length retained for `object`, `username`, and `client_info`
/// fields in each [`AclLogEntry`]. Caps worst-case ring-buffer memory across
/// [`ACL_LOG_MAX_ENTRIES`] entries to a few dozen KiB.
pub const ACL_LOG_MAX_FIELD_LEN: usize = 256;

/// Maximum byte length retained for the `context` field in each [`AclLogEntry`].
const ACL_LOG_MAX_CONTEXT_LEN: usize = 64;

/// Truncates `s` to at most `max_bytes` bytes on a valid UTF-8 character
/// boundary, reallocating when excess backing capacity would otherwise pin
/// memory in the ACL log ring buffer.
fn truncate_utf8(s: String, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        if s.capacity() > max_bytes {
            return s.as_str().to_owned();
        }
        return s;
    }
    let end = s.floor_char_boundary(max_bytes);
    s[..end].to_owned()
}

/// Category of security event recorded in `ACL LOG`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclDenialReason {
    /// Authentication failure (wrong password, unknown user, or disabled user).
    Auth,
    /// Authenticated user lacked permission for a command.
    Command,
    /// Authenticated user lacked permission for a key pattern.
    Key,
    /// Authenticated user lacked permission for a pub/sub channel or pattern.
    Channel,
}

impl AclDenialReason {
    /// Returns the Redis `ACL LOG` string for this denial reason.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auth => "auth",
            Self::Command => "command",
            Self::Key => "key",
            Self::Channel => "channel",
        }
    }
}

/// One entry in the bounded `ACL LOG` ring buffer.
#[derive(Debug, Clone)]
pub struct AclLogEntry {
    /// Number of coalesced matching denials.
    pub count: u64,
    /// Why access was denied (`auth`, `command`, `key`, `channel`).
    pub reason: AclDenialReason,
    /// Execution context (`toplevel`, `multi`, `pubsub`, `grpc`).
    pub context: String,
    /// Denied object: `"AUTH"`, command name, key name, or channel/pattern.
    pub object: String,
    /// Attempted or authenticated username.
    pub username: String,
    /// Timestamp of the most recent occurrence (for computing `age-seconds`).
    pub last_seen: Instant,
    /// Client metadata string (e.g. `id=... addr=... name=... user=...`).
    pub client_info: String,
}

/// Detailed ACL denial returned by [`check_permission_detail`].
#[derive(Debug)]
pub struct AclDenial {
    pub reason: AclDenialReason,
    pub object: String,
    pub frame: Frame,
}

/// All known category names, sorted alphabetically.
const CATEGORY_NAMES: &[(&str, u64)] = &[
    ("admin", cat::ADMIN),
    ("cluster", cat::CLUSTER),
    ("connection", cat::CONNECTION),
    ("dangerous", cat::DANGEROUS),
    ("fast", cat::FAST),
    ("hash", cat::HASH),
    ("hyperloglog", cat::HYPERLOGLOG),
    ("keyspace", cat::KEYSPACE),
    ("list", cat::LIST),
    ("pubsub", cat::PUBSUB),
    ("read", cat::READ),
    ("server", cat::SERVER),
    ("set", cat::SET),
    ("slow", cat::SLOW),
    ("sortedset", cat::SORTEDSET),
    ("string", cat::STRING),
    ("transaction", cat::TRANSACTION),
    ("write", cat::WRITE),
];

/// Computes the union of every category bit in [`CATEGORY_NAMES`] so adding a
/// category cannot silently drift out of sync with [`ALL_CATEGORIES`].
const fn all_categories() -> u64 {
    let mut mask = 0;
    let mut i = 0;
    while i < CATEGORY_NAMES.len() {
        mask |= CATEGORY_NAMES[i].1;
        i += 1;
    }
    mask
}

/// All category flags OR'd together.
const ALL_CATEGORIES: u64 = all_categories();

/// Resolves a category name (case-insensitive) to its bitmask.
pub fn category_from_name(name: &str) -> Option<u64> {
    CATEGORY_NAMES
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| *v)
}

/// Returns the display name for a single-bit category flag.
pub fn category_name(flag: u64) -> &'static str {
    for &(name, val) in CATEGORY_NAMES {
        if val == flag {
            return name;
        }
    }
    "unknown"
}

/// Returns all known category names.
pub fn all_category_names() -> Vec<&'static str> {
    CATEGORY_NAMES.iter().map(|(name, _)| *name).collect()
}

/// Global monotonic counter for [`AclUser::credential_epoch`].
///
/// Every credential change (password add/remove, `resetpass`, `nopass`,
/// enable/disable, `reset`, or user creation) assigns a strictly newer epoch
/// so open sessions detect rotation, lockout, and delete+recreate cycles
/// without ever colliding with an older epoch.
static NEXT_CREDENTIAL_EPOCH: AtomicU64 = AtomicU64::new(1);

fn next_credential_epoch() -> u64 {
    NEXT_CREDENTIAL_EPOCH.fetch_add(1, Ordering::Relaxed)
}

/// A single ACL user with command and key permissions.
#[derive(Debug, Clone)]
pub struct AclUser {
    /// Whether this user can authenticate.
    pub enabled: bool,
    /// SHA-256 hashed passwords. Multiple passwords supported for rotation.
    pub password_hashes: Vec<[u8; 32]>,
    /// When true, authentication succeeds without a password.
    pub nopass: bool,
    /// Command rules in the order they were given. The last rule that
    /// matches a command decides whether the user may run it, as in Redis.
    /// No rules means no commands.
    command_rules: Vec<CommandRule>,
    /// Key glob patterns. Empty means no keys allowed (unless `allkeys`).
    pub key_patterns: Vec<String>,
    /// Fast path: skip key pattern matching.
    pub allkeys: bool,
    /// Pub/sub channel glob patterns, from `&pattern` rules. Empty means
    /// no channels, unless `allchannels`.
    pub channel_patterns: Vec<String>,
    /// Fast path: skip channel pattern matching.
    pub allchannels: bool,
    /// Fast path: skip command/category checks.
    pub allcommands: bool,
    /// Monotonic epoch bumped on credential/lifecycle changes (passwords,
    /// `resetpass`, `nopass`, enable/disable, reset, or user creation).
    /// Open sessions compare this on refresh and revoke auth on mismatch.
    pub(crate) credential_epoch: u64,
}

impl AclUser {
    /// Creates a new disabled user with no permissions.
    fn new() -> Self {
        Self {
            enabled: false,
            password_hashes: Vec::new(),
            nopass: false,
            command_rules: Vec::new(),
            key_patterns: Vec::new(),
            allkeys: false,
            // as in Redis 7, a new user may use no channels until given some
            channel_patterns: Vec::new(),
            allchannels: false,
            allcommands: false,
            credential_epoch: next_credential_epoch(),
        }
    }

    /// Creates the default "unrestricted" user with full access and no password required.
    pub(crate) fn unrestricted() -> Self {
        Self {
            enabled: true,
            password_hashes: Vec::new(),
            nopass: true,
            command_rules: vec![CommandRule::Category {
                flags: ALL_CATEGORIES,
                allow: true,
            }],
            key_patterns: Vec::new(),
            allkeys: true,
            channel_patterns: Vec::new(),
            allchannels: true,
            allcommands: true,
            credential_epoch: next_credential_epoch(),
        }
    }

    /// Adds a command rule, dropping an earlier rule for the same command
    /// or category, which the new one overrides.
    fn push_rule(&mut self, rule: CommandRule) {
        if matches!(
            rule,
            CommandRule::Category {
                flags: ALL_CATEGORIES,
                ..
            }
        ) {
            // +@all and -@all override every earlier rule
            self.command_rules.clear();
            if rule
                == (CommandRule::Category {
                    flags: ALL_CATEGORIES,
                    allow: false,
                })
            {
                self.allcommands = false;
                return;
            }
        } else {
            self.command_rules.retain(|r| !r.same_target(&rule));
        }
        self.command_rules.push(rule);
        self.allcommands = matches!(
            self.command_rules.as_slice(),
            [CommandRule::Category {
                flags: ALL_CATEGORIES,
                allow: true
            }]
        );
    }

    /// Whether the user may run the command `acl_name` (canonical lowercase,
    /// e.g. `"get"` or `"acl|setuser"`), which belongs to `categories`.
    ///
    /// A parent command rule (e.g. `-acl`) matches all of its subcommands
    /// (`acl|setuser`, `acl|whoami`), while a subcommand rule (`-acl|setuser`)
    /// matches only that subcommand.
    fn may_run(&self, acl_name: &str, categories: u64) -> bool {
        self.command_rules
            .iter()
            .rev()
            .find_map(|rule| match rule {
                CommandRule::Category { flags, allow } if flags & categories != 0 => Some(*allow),
                CommandRule::Command { name: n, allow }
                    if n == acl_name
                        || acl_name
                            .strip_prefix(n.as_str())
                            .is_some_and(|rest| rest.starts_with('|')) =>
                {
                    Some(*allow)
                }
                _ => None,
            })
            .unwrap_or(false)
    }

    /// Verifies a password against this user's stored hashes using
    /// constant-time comparison to prevent timing attacks.
    pub fn verify_password(&self, password: &str) -> bool {
        if self.nopass {
            return true;
        }
        let hash = sha256_hash(password);
        self.password_hashes
            .iter()
            .any(|stored| bool::from(hash.ct_eq(stored)))
    }
}

/// One `+`/`-` rule for a command or category.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CommandRule {
    /// `+@category` or `-@category`. `flags` is one category, or
    /// [`ALL_CATEGORIES`] for `@all`.
    Category { flags: u64, allow: bool },
    /// `+command` or `-command`, lowercase.
    Command { name: String, allow: bool },
}

impl CommandRule {
    /// Whether both rules are about the same command or category.
    fn same_target(&self, other: &CommandRule) -> bool {
        match (self, other) {
            (Self::Category { flags: a, .. }, Self::Category { flags: b, .. }) => a == b,
            (Self::Command { name: a, .. }, Self::Command { name: b, .. }) => a == b,
            _ => false,
        }
    }

    /// The rule as ACL SETUSER takes it.
    fn to_rule_string(&self) -> String {
        match self {
            Self::Category { flags, allow } => {
                let name = if *flags == ALL_CATEGORIES {
                    "all"
                } else {
                    category_name(*flags)
                };
                format!("{}@{name}", if *allow { '+' } else { '-' })
            }
            Self::Command { name, allow } => format!("{}{name}", if *allow { '+' } else { '-' }),
        }
    }
}

/// Computes SHA-256 of a password string.
fn sha256_hash(password: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(password.as_bytes());
    hasher.finalize().into()
}

/// Adds `hash` to `user`, clearing `nopass` and rotating `credential_epoch`.
fn add_password_hash(user: &mut AclUser, hash: [u8; 32]) {
    if !user.password_hashes.contains(&hash) {
        user.password_hashes.push(hash);
    }
    // Adding a password implicitly clears nopass.
    user.nopass = false;
    user.credential_epoch = next_credential_epoch();
}

/// Removes `hash` from `user` and rotates `credential_epoch`.
fn remove_password_hash(user: &mut AclUser, hash: [u8; 32]) {
    user.password_hashes.retain(|h| h != &hash);
    user.credential_epoch = next_credential_epoch();
}

/// Decodes a 64-character hex SHA-256 password hash for `#`/`!` ACL rules.
fn decode_password_hash(hex: &str) -> Result<[u8; 32], String> {
    hex_decode(hex).ok_or_else(|| "ERR the password hash must be 64 hexadecimal characters".into())
}

/// Applies a `+`/`-` command or `@category` rule token (without the leading sign).
fn apply_command_rule(user: &mut AclUser, allow: bool, target: &str) -> Result<(), String> {
    if let Some(cat_name) = target.strip_prefix('@') {
        let flags = if cat_name.eq_ignore_ascii_case("all") {
            ALL_CATEGORIES
        } else {
            category_from_name(cat_name)
                .ok_or_else(|| format!("ERR unknown ACL category '{cat_name}'"))?
        };
        user.push_rule(CommandRule::Category { flags, allow });
        return Ok(());
    }
    if target.is_empty() {
        return Err("ERR empty command name".into());
    }
    let canonical = ember_protocol::normalize_acl_command_name(target)
        .ok_or_else(|| format!("ERR unknown command '{target}'"))?;
    user.push_rule(CommandRule::Command {
        name: canonical.to_string(),
        allow,
    });
    Ok(())
}

/// Returns `true` if `s` contains whitespace or control characters that would
/// break Redis ACL file tokenization or allow directive injection on `ACL SAVE`.
fn has_disallowed_acl_chars(s: &str) -> bool {
    s.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// Validates an ACL username against empty values, whitespace, and control
/// characters so `ACL SAVE`/`ACL LOAD` round-trips cannot be corrupted.
fn validate_username(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("ERR empty username is not allowed".into());
    }
    if has_disallowed_acl_chars(name) {
        return Err("ERR username cannot contain whitespace or control characters".into());
    }
    Ok(())
}

/// Adds a glob `pattern` to `patterns` unless `all` already grants every target.
fn add_glob_pattern(
    all: bool,
    patterns: &mut Vec<String>,
    pattern: &str,
    kind: &str,
) -> Result<(), String> {
    if pattern.is_empty() {
        return Err(format!("ERR empty {kind} pattern"));
    }
    if has_disallowed_acl_chars(pattern) {
        return Err(format!(
            "ERR {kind} pattern cannot contain whitespace or control characters"
        ));
    }
    // When `allkeys`/`allchannels` is already set, adding a pattern must not
    // narrow access down to that one pattern.
    if !all && !patterns.iter().any(|p| p == pattern) {
        patterns.push(pattern.to_string());
    }
    Ok(())
}

/// Applies a single SETUSER rule token to a user.
///
/// Rules follow Redis ACL syntax:
/// - `on`/`off`: enable/disable the user
/// - `>password`: add a hashed password
/// - `<password`: remove a hashed password
/// - `nopass`: allow auth without a password
/// - `resetpass`: clear all passwords and disable nopass
/// - `+cmd`: allow a specific command
/// - `-cmd`: deny a specific command
/// - `+@category`: allow all commands in a category
/// - `-@category`: deny all commands in a category
/// - `allcommands` / `nocommands`: allow/deny everything
/// - `~pattern`: add a key pattern
/// - `allkeys`: allow access to all keys
/// - `resetkeys`: clear all key patterns
/// - `&pattern`: add a pub/sub channel pattern
/// - `allchannels` / `&*`: allow every channel
/// - `resetchannels`: clear all channel patterns
/// - `reset`: reset the user to defaults
pub(crate) fn apply_rule(user: &mut AclUser, rule: &str) -> Result<(), String> {
    match rule {
        "on" => {
            if !user.enabled {
                user.enabled = true;
                user.credential_epoch = next_credential_epoch();
            }
            return Ok(());
        }
        "off" => {
            user.enabled = false;
            user.credential_epoch = next_credential_epoch();
            return Ok(());
        }
        "nopass" => {
            user.nopass = true;
            user.password_hashes.clear();
            user.credential_epoch = next_credential_epoch();
            return Ok(());
        }
        "resetpass" => {
            user.nopass = false;
            user.password_hashes.clear();
            user.credential_epoch = next_credential_epoch();
            return Ok(());
        }
        "allcommands" => {
            user.push_rule(CommandRule::Category {
                flags: ALL_CATEGORIES,
                allow: true,
            });
            return Ok(());
        }
        "nocommands" => {
            user.push_rule(CommandRule::Category {
                flags: ALL_CATEGORIES,
                allow: false,
            });
            return Ok(());
        }
        "allkeys" | "~*" => {
            user.allkeys = true;
            user.key_patterns.clear();
            return Ok(());
        }
        "resetkeys" => {
            user.allkeys = false;
            user.key_patterns.clear();
            return Ok(());
        }
        "allchannels" | "&*" => {
            user.allchannels = true;
            user.channel_patterns.clear();
            return Ok(());
        }
        "resetchannels" => {
            user.allchannels = false;
            user.channel_patterns.clear();
            return Ok(());
        }
        "reset" => {
            *user = AclUser::new();
            return Ok(());
        }
        _ => {}
    }

    if let Some(password) = rule.strip_prefix('>') {
        if password.is_empty() {
            return Err("ERR empty password is not allowed".into());
        }
        add_password_hash(user, sha256_hash(password));
    } else if let Some(password) = rule.strip_prefix('<') {
        remove_password_hash(user, sha256_hash(password));
    } else if let Some(hex) = rule.strip_prefix('#') {
        // Password given by its SHA-256 hash, as ACL LIST prints it.
        add_password_hash(user, decode_password_hash(hex)?);
    } else if let Some(hex) = rule.strip_prefix('!') {
        remove_password_hash(user, decode_password_hash(hex)?);
    } else if let Some(target) = rule.strip_prefix('+') {
        apply_command_rule(user, true, target)?;
    } else if let Some(target) = rule.strip_prefix('-') {
        apply_command_rule(user, false, target)?;
    } else if let Some(pattern) = rule.strip_prefix('&') {
        add_glob_pattern(
            user.allchannels,
            &mut user.channel_patterns,
            pattern,
            "channel",
        )?;
    } else if let Some(pattern) = rule.strip_prefix('~') {
        add_glob_pattern(user.allkeys, &mut user.key_patterns, pattern, "key")?;
    } else {
        return Err(format!("ERR unrecognized ACL rule '{rule}'"));
    }
    Ok(())
}

/// Checks whether a user has permission to execute a command.
///
/// `cmd_name` must already be lowercase (as returned by `Command::acl_name`).
/// Returns `None` if allowed, or `Some(Frame::Error(...))` if denied.
/// Callers should check `allcommands && allkeys && allchannels` first as a
/// fast path; this function handles the detailed checks.
pub(crate) fn check_permission(
    user: &AclUser,
    cmd: &ember_protocol::Command,
    cmd_name: &str,
    categories: u64,
) -> Option<Frame> {
    check_permission_detail(user, cmd, cmd_name, categories).map(|d| d.frame)
}

/// Like [`check_permission`], returning structured denial metadata for `ACL LOG`
/// only when a permission check fails (zero allocations on the allowed path).
pub fn check_permission_detail(
    user: &AclUser,
    cmd: &ember_protocol::Command,
    cmd_name: &str,
    categories: u64,
) -> Option<AclDenial> {
    // check command permission
    if !user.allcommands && !user.may_run(cmd_name, categories) {
        return Some(AclDenial {
            reason: AclDenialReason::Command,
            object: cmd_name.to_owned(),
            frame: Frame::Error(format!(
                "NOPERM this user has no permissions to run the '{cmd_name}' command"
            )),
        });
    }

    // check key permission
    if !user.allkeys {
        for key in cmd.keys().iter() {
            if !user.key_patterns.iter().any(|pat| glob_match(pat, key)) {
                return Some(AclDenial {
                    reason: AclDenialReason::Key,
                    object: key.to_owned(),
                    frame: Frame::Error(format!(
                        "NOPERM this user has no permissions to access the '{key}' key"
                    )),
                });
            }
        }
    }

    check_channels_detail(user, cmd)
}

#[cfg(test)]
fn check_channels(user: &AclUser, cmd: &ember_protocol::Command) -> Option<Frame> {
    check_channels_detail(user, cmd).map(|d| d.frame)
}

/// Checks the channels a pub/sub command uses against the user's `&`
/// patterns. As in Redis, a channel must match one of the patterns, and a
/// pattern given to PSUBSCRIBE must be one of them exactly, since a broader
/// pattern would reach channels the user may not read.
fn check_channels_detail(user: &AclUser, cmd: &ember_protocol::Command) -> Option<AclDenial> {
    use ember_protocol::Command;
    if user.allchannels {
        return None;
    }
    let denied = |channel: &str| {
        Some(AclDenial {
            reason: AclDenialReason::Channel,
            object: channel.to_owned(),
            frame: Frame::Error(format!(
                "NOPERM this user has no permissions to access the '{channel}' channel"
            )),
        })
    };
    let matches = |channel: &str| user.channel_patterns.iter().any(|p| glob_match(p, channel));
    match cmd {
        Command::Subscribe { channels } => channels
            .iter()
            .find(|c| !matches(c))
            .and_then(|c| denied(c)),
        Command::Publish { channel, .. } if !matches(channel) => denied(channel),
        Command::PSubscribe { patterns } => patterns
            .iter()
            .find(|p| !user.channel_patterns.contains(p))
            .and_then(|p| denied(p)),
        _ => None,
    }
}

/// Formats patterns with their rule prefix: `~` for keys, `&` for channels.
/// `all` prints as the pattern `*`.
fn format_patterns(prefix: char, all: bool, patterns: &[String]) -> Vec<String> {
    if all {
        vec![format!("{prefix}*")]
    } else {
        patterns.iter().map(|p| format!("{prefix}{p}")).collect()
    }
}

/// Shared ACL user table protected by an RwLock. Writes happen only on
/// ACL SETUSER/DELUSER/LOAD (admin operations); reads happen on AUTH and
/// session refreshes. Security denial logs live in a separate mutex on [`Acl`]
/// so unauthenticated denial bursts never starve ACL readers.
#[derive(Debug)]
pub(crate) struct AclState {
    users: HashMap<String, AclUser>,
}

/// Bounded ring buffer for `ACL LOG` security denials, protected by its own
/// mutex on [`Acl`].
#[derive(Debug, Default)]
struct AclLog {
    entries: VecDeque<AclLogEntry>,
}

impl AclLog {
    /// Records a pre-bounded security denial in the ring buffer (max
    /// [`ACL_LOG_MAX_ENTRIES`]).
    ///
    /// Coalesces repeated denials with identical
    /// `(reason, context, object, username, client_info)` by incrementing
    /// `count`, refreshing `last_seen`, and moving the entry to the front.
    fn record(
        &mut self,
        reason: AclDenialReason,
        context: String,
        object: String,
        username: String,
        client_info: String,
    ) {
        let now = Instant::now();
        if let Some(pos) = self.entries.iter().position(|e| {
            e.reason == reason
                && e.context == context
                && e.object == object
                && e.username == username
                && e.client_info == client_info
        }) {
            if let Some(mut entry) = self.entries.remove(pos) {
                entry.count = entry.count.saturating_add(1);
                entry.last_seen = now;
                self.entries.push_front(entry);
                return;
            }
        }
        if self.entries.len() >= ACL_LOG_MAX_ENTRIES {
            self.entries.pop_back();
        }
        self.entries.push_front(AclLogEntry {
            count: 1,
            reason,
            context,
            object,
            username,
            last_seen: now,
            client_info,
        });
    }

    /// Returns up to `count` (or all) security log entries, newest first.
    fn entries(&self, count: Option<usize>) -> Vec<AclLogEntry> {
        let limit = count.unwrap_or(self.entries.len());
        self.entries.iter().take(limit).cloned().collect()
    }

    /// Clears all entries from the ACL security log.
    fn reset(&mut self) {
        self.entries.clear();
    }
}

impl AclState {
    /// Creates the ACL state with only the `default` user.
    ///
    /// The default user can run every command on every key. With a
    /// `requirepass` it must authenticate with that password; without one
    /// it needs no password, so new connections start authenticated.
    pub fn new(requirepass: Option<&str>) -> Self {
        let mut default = AclUser::unrestricted();
        if let Some(password) = requirepass {
            default.nopass = false;
            default.password_hashes.push(sha256_hash(password));
        }
        let mut users = HashMap::new();
        users.insert("default".into(), default);
        Self { users }
    }

    /// Parses all `user <name> <rule> ...` lines from an ACL file into a fresh
    /// map without mutating `self`. Each parsed user gets a fresh credential epoch.
    fn parse_file_users(contents: &str) -> Result<HashMap<String, AclUser>, String> {
        let mut parsed = HashMap::new();
        for (i, line) in contents.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut words = line.split_whitespace();
            let (Some("user"), Some(name)) = (words.next(), words.next()) else {
                return Err(format!("line {}: expected 'user <name> <rules...>'", i + 1));
            };
            validate_username(name).map_err(|e| format!("line {}: {e}", i + 1))?;
            let mut user = AclUser::new();
            for rule in words {
                apply_rule(&mut user, rule).map_err(|e| format!("line {}: {e}", i + 1))?;
            }
            user.credential_epoch = next_credential_epoch();
            parsed.insert(name.to_owned(), user);
        }
        Ok(parsed)
    }

    /// Loads users from an ACL file in the Redis format: one
    /// `user <name> <rule> ...` line per user. Blank lines and lines
    /// starting with `#` are skipped.
    ///
    /// Each line builds a fresh user from [`AclUser::new`] and replaces any
    /// existing entry with that name (including `default`), matching Redis
    /// ACL file semantics so restricting `default` never inherits unrestricted
    /// defaults. If any line fails to parse, no users are modified.
    pub fn load_file(&mut self, contents: &str) -> Result<(), String> {
        let staged = Self::parse_file_users(contents)?;
        for (name, user) in staged {
            self.users.insert(name, user);
        }
        Ok(())
    }

    /// Atomically replaces all users from an ACL file (for `ACL LOAD`).
    ///
    /// Validates the entire file before mutating state. Every user in the
    /// resulting table receives a fresh `credential_epoch` so active sessions
    /// revalidate immediately. If `"default"` is absent from the file, the
    /// existing `"default"` user is preserved (with a freshly bumped epoch)
    /// so `ACL LOAD` never strips `requirepass` or leaves the server without a
    /// default user. The security log is preserved across reload.
    pub fn replace_from_file(&mut self, contents: &str) -> Result<(), String> {
        let mut new_users = Self::parse_file_users(contents)?;
        if !new_users.contains_key("default") {
            let mut default = self
                .users
                .get("default")
                .cloned()
                .unwrap_or_else(AclUser::unrestricted);
            default.credential_epoch = next_credential_epoch();
            new_users.insert("default".into(), default);
        }
        self.users = new_users;
        Ok(())
    }

    /// Returns a reference to a user by name.
    pub fn get_user(&self, name: &str) -> Option<&AclUser> {
        self.users.get(name)
    }

    /// Creates or updates a user by applying rules. The rules apply all
    /// together or, if one is invalid, not at all.
    pub fn set_user(&mut self, name: &str, rules: &[String]) -> Result<(), String> {
        validate_username(name)?;
        let mut user = self.users.get(name).cloned().unwrap_or_else(AclUser::new);
        for rule in rules {
            apply_rule(&mut user, rule)?;
        }
        self.users.insert(name.to_string(), user);
        Ok(())
    }

    /// Deletes users by name. Returns the number deleted.
    /// The "default" user cannot be deleted.
    pub fn del_users(&mut self, names: &[String]) -> Result<usize, String> {
        // check first, so a refused call deletes nobody
        if names.iter().any(|name| name == "default") {
            return Err("ERR The 'default' user cannot be removed".into());
        }
        Ok(names
            .iter()
            .filter(|name| self.users.remove(name.as_str()).is_some())
            .count())
    }

    /// Returns all usernames.
    pub fn usernames(&self) -> Vec<String> {
        let mut names: Vec<_> = self.users.keys().cloned().collect();
        names.sort();
        names
    }

    /// Formats all users for ACL LIST output.
    pub fn list(&self) -> Vec<String> {
        let mut entries: Vec<(&String, &AclUser)> = self.users.iter().collect();
        entries.sort_by_key(|(name, _)| *name);
        entries
            .into_iter()
            .map(|(name, user)| format_user_line(name, user))
            .collect()
    }

    /// Formats a single user for ACL GETUSER output.
    pub fn get_user_detail(&self, name: &str) -> Option<Frame> {
        self.users.get(name).map(format_user_detail)
    }
}

/// Formats a user as a single-line ACL LIST entry.
fn format_user_line(name: &str, user: &AclUser) -> String {
    let mut parts = Vec::new();

    parts.push(format!("user {name}"));

    if user.enabled {
        parts.push("on".into());
    } else {
        parts.push("off".into());
    }

    if user.nopass {
        parts.push("nopass".into());
    } else if user.password_hashes.is_empty() {
        // no passwords and not nopass = effectively locked out
        parts.push("resetpass".into());
    } else {
        for hash in &user.password_hashes {
            parts.push(format!("#{}", hex_encode(hash)));
        }
    }

    parts.push(format_commands(user));
    // emit `resetkeys` when a user has no key rules so replaying the line onto
    // an existing user clears any prior keys, matching `resetchannels` and Redis
    let keys = format_patterns('~', user.allkeys, &user.key_patterns);
    if keys.is_empty() {
        parts.push("resetkeys".into());
    }
    parts.extend(keys);
    // emit `resetchannels` when a user has no channel rules so replaying the
    // line onto an existing user clears any prior channels, matching Redis
    let channels = format_patterns('&', user.allchannels, &user.channel_patterns);
    if channels.is_empty() {
        parts.push("resetchannels".into());
    }
    parts.extend(channels);

    parts.join(" ")
}

/// Formats a user as a detail array for ACL GETUSER.
fn format_user_detail(user: &AclUser) -> Frame {
    let mut fields = Vec::new();

    // flags
    fields.push(Frame::Bulk(bytes::Bytes::from_static(b"flags")));
    let mut flags = Vec::new();
    if user.enabled {
        flags.push(Frame::Bulk(bytes::Bytes::from_static(b"on")));
    } else {
        flags.push(Frame::Bulk(bytes::Bytes::from_static(b"off")));
    }
    if user.allkeys {
        flags.push(Frame::Bulk(bytes::Bytes::from_static(b"allkeys")));
    }
    if user.allchannels {
        flags.push(Frame::Bulk(bytes::Bytes::from_static(b"allchannels")));
    }
    if user.allcommands {
        flags.push(Frame::Bulk(bytes::Bytes::from_static(b"allcommands")));
    }
    if user.nopass {
        flags.push(Frame::Bulk(bytes::Bytes::from_static(b"nopass")));
    }
    fields.push(Frame::Array(flags));

    // passwords (hex-encoded hashes)
    fields.push(Frame::Bulk(bytes::Bytes::from_static(b"passwords")));
    let passwords: Vec<Frame> = user
        .password_hashes
        .iter()
        .map(|h| Frame::Bulk(bytes::Bytes::from(hex_encode(h))))
        .collect();
    fields.push(Frame::Array(passwords));

    // commands
    fields.push(Frame::Bulk(bytes::Bytes::from_static(b"commands")));
    fields.push(Frame::Bulk(bytes::Bytes::from(format_commands(user))));

    // keys
    fields.push(Frame::Bulk(bytes::Bytes::from_static(b"keys")));
    let keys = format_patterns('~', user.allkeys, &user.key_patterns).join(" ");
    fields.push(Frame::Bulk(bytes::Bytes::from(keys)));

    fields.push(Frame::Bulk(bytes::Bytes::from_static(b"channels")));
    let channels = format_patterns('&', user.allchannels, &user.channel_patterns).join(" ");
    fields.push(Frame::Bulk(bytes::Bytes::from(channels)));

    Frame::Array(fields)
}

fn hex_encode(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(64);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

/// Parses 64 hex characters into a SHA-256 hash.
fn hex_decode(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 || !hex.is_ascii() {
        return None;
    }
    let mut out = [0u8; 32];
    for (byte, pair) in out.iter_mut().zip(hex.as_bytes().chunks(2)) {
        let pair = std::str::from_utf8(pair).ok()?;
        *byte = u8::from_str_radix(pair, 16).ok()?;
    }
    Some(out)
}

/// The user's command rules in order, starting from `-@all`, which is
/// what a user with no rules has. ACL SETUSER reproduces them.
fn format_commands(user: &AclUser) -> String {
    let rules = user.command_rules.iter().map(CommandRule::to_rule_string);
    match user.command_rules.first() {
        Some(CommandRule::Category {
            flags: ALL_CATEGORIES,
            allow: true,
        }) => rules.collect::<Vec<_>>().join(" "),
        _ => std::iter::once("-@all".to_owned())
            .chain(rules)
            .collect::<Vec<_>>()
            .join(" "),
    }
}

/// The ACL users shared by every connection, plus a generation number that
/// changes whenever a user is added, changed or deleted. Connections compare
/// the generation, a single atomic load, to learn that their copy of their
/// user is stale.
#[derive(Debug)]
pub struct Acl {
    users: RwLock<AclState>,
    log: Mutex<AclLog>,
    generation: AtomicU64,
}

impl Acl {
    pub fn new(users: AclState) -> Self {
        Self {
            users: RwLock::new(users),
            log: Mutex::new(AclLog::default()),
            generation: AtomicU64::new(0),
        }
    }

    pub fn read(&self) -> LockResult<RwLockReadGuard<'_, AclState>> {
        self.users.read()
    }

    /// Runs a fallible mutation under the write lock, bumping the generation
    /// only when `change` returns `Ok`.
    fn try_modify<T, E>(
        &self,
        change: impl FnOnce(&mut AclState) -> Result<T, E>,
    ) -> Option<Result<T, E>> {
        let mut users = self.users.write().ok()?;
        let result = change(&mut users);
        if result.is_ok() {
            self.generation.fetch_add(1, Ordering::Release);
        }
        Some(result)
    }

    /// Records a security denial in the bounded ACL log without acquiring the
    /// `users` lock or bumping the user generation.
    ///
    /// Truncates oversized `object`, `username`, `client_info`, and `context`
    /// fields on valid UTF-8 boundaries before storing them.
    pub fn record_log(
        &self,
        reason: AclDenialReason,
        context: &str,
        object: String,
        username: String,
        client_info: String,
    ) {
        let context = truncate_utf8(context.to_owned(), ACL_LOG_MAX_CONTEXT_LEN);
        let object = truncate_utf8(object, ACL_LOG_MAX_FIELD_LEN);
        let username = truncate_utf8(username, ACL_LOG_MAX_FIELD_LEN);
        let client_info = truncate_utf8(client_info, ACL_LOG_MAX_FIELD_LEN);
        if let Ok(mut log) = self.log.lock() {
            log.record(reason, context, object, username, client_info);
        }
    }

    /// Returns up to `count` (or all) security log entries, newest first, or
    /// `None` if the log mutex is poisoned.
    fn try_log_entries(&self, count: Option<usize>) -> Option<Vec<AclLogEntry>> {
        self.log.lock().ok().map(|log| log.entries(count))
    }

    /// Returns up to `count` (or all) security log entries, newest first,
    /// without touching the `users` lock.
    #[cfg(test)]
    pub fn log_entries(&self, count: Option<usize>) -> Vec<AclLogEntry> {
        self.try_log_entries(count).unwrap_or_default()
    }

    /// Clears the ACL security log without acquiring the `users` lock or
    /// bumping the user generation.
    pub fn reset_log(&self) -> bool {
        if let Ok(mut log) = self.log.lock() {
            log.reset();
            true
        } else {
            false
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn poison_for_test(self: &Arc<Self>) {
        let acl = Arc::clone(self);
        let _ = std::thread::spawn(move || {
            let _guard = acl.users.write().unwrap();
            panic!("intentional poison");
        })
        .join();
    }
}

pub type SharedAclState = Arc<Acl>;

const WRONGPASS: &str = "WRONGPASS invalid username-password pair or user is disabled.";
const LOCK_POISONED: &str = "ERR ACL state lock poisoned";

/// Checks a username and password against the ACL users and returns a copy
/// of the user on success. Every AUTH path calls this.
pub fn authenticate(acl: &Acl, username: &str, password: &str) -> Result<AclUser, String> {
    let state = acl.read().map_err(|_| LOCK_POISONED.to_string())?;
    match state.get_user(username) {
        Some(user) if username == "default" && user.nopass => {
            Err("ERR Client sent AUTH, but no password is set. \
             Did you mean ACL SETUSER with >password?"
                .into())
        }
        Some(user) if user.enabled && user.verify_password(password) => Ok(user.clone()),
        _ => Err(WRONGPASS.into()),
    }
}

/// Runs ACL LIST, USERS, GETUSER, SETUSER, DELUSER, and CAT. ACL WHOAMI needs
/// the connection's user, so the connection handler answers it directly.
pub fn run_admin_command(acl: &Acl, cmd: ember_protocol::Command) -> Frame {
    use ember_protocol::Command;

    let bulk_array = |items: Vec<String>| {
        Frame::Array(items.into_iter().map(|i| Frame::Bulk(i.into())).collect())
    };
    let reply = match cmd {
        Command::AclList => acl.read().ok().map(|state| bulk_array(state.list())),
        Command::AclUsers => acl.read().ok().map(|state| bulk_array(state.usernames())),
        Command::AclGetUser { username } => acl.read().ok().map(|state| {
            state
                .get_user_detail(&username)
                .unwrap_or_else(|| Frame::Error(format!("ERR no such user '{username}'")))
        }),
        Command::AclSetUser { username, rules } => acl
            .try_modify(|state| state.set_user(&username, &rules))
            .map(|res| match res {
                Ok(()) => Frame::Simple("OK".into()),
                Err(msg) => Frame::Error(msg),
            }),
        Command::AclDelUser { usernames } => acl
            .try_modify(|state| state.del_users(&usernames))
            .map(|res| match res {
                Ok(count) => Frame::Integer(count as i64),
                Err(msg) => Frame::Error(msg),
            }),
        Command::AclCat { category } => Some(handle_acl_cat(category.as_deref())),
        Command::AclLog { count, reset } => {
            if reset {
                acl.reset_log().then(|| Frame::Simple("OK".into()))
            } else {
                acl.try_log_entries(count).map(|entries| {
                    Frame::Array(entries.into_iter().map(format_log_entry).collect())
                })
            }
        }
        other => Some(Frame::Error(format!(
            "ERR '{}' is not an ACL admin command",
            other.command_name()
        ))),
    };
    reply.unwrap_or_else(|| Frame::Error(LOCK_POISONED.into()))
}

/// Formats one [`AclLogEntry`] as a Redis-compatible flat field-value array.
fn format_log_entry(entry: AclLogEntry) -> Frame {
    use bytes::Bytes;
    let age = format!("{:.3}", entry.last_seen.elapsed().as_secs_f64());
    Frame::Array(vec![
        Frame::Bulk(Bytes::from_static(b"count")),
        Frame::Integer(i64::try_from(entry.count).unwrap_or(i64::MAX)),
        Frame::Bulk(Bytes::from_static(b"reason")),
        Frame::Bulk(Bytes::from_static(entry.reason.as_str().as_bytes())),
        Frame::Bulk(Bytes::from_static(b"context")),
        Frame::Bulk(Bytes::from(entry.context)),
        Frame::Bulk(Bytes::from_static(b"object")),
        Frame::Bulk(Bytes::from(entry.object)),
        Frame::Bulk(Bytes::from_static(b"username")),
        Frame::Bulk(Bytes::from(entry.username)),
        Frame::Bulk(Bytes::from_static(b"age-seconds")),
        Frame::Bulk(Bytes::from(age)),
        Frame::Bulk(Bytes::from_static(b"client-info")),
        Frame::Bulk(Bytes::from(entry.client_info)),
    ])
}

/// Serializes concurrent `ACL SAVE` and `ACL LOAD` disk operations so they
/// never race on the shared `.tmp` file or observe half-swapped state.
static ACL_FILE_LOCK: Mutex<()> = Mutex::new(());

/// Atomically writes all current ACL users in Redis ACL file format to `path`
/// (`.tmp` + `sync_all` + rename + parent directory fsync).
///
/// Designed to run inside `tokio::task::spawn_blocking`.
pub(crate) fn save_to_file(acl: &Acl, path: &Path) -> Result<(), String> {
    let _guard = ACL_FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let contents = {
        let state = acl.read().map_err(|_| LOCK_POISONED.to_string())?;
        let mut buf = state.list().join("\n");
        buf.push('\n');
        buf
    };
    crate::atomic_file::write_file_atomic(path, contents.as_bytes())
        .map_err(|e| format!("ERR There was an error trying to save the ACLs: {e}"))
}

/// Reads and validates an ACL file from `path`, atomically replaces the users
/// in `acl`, and bumps both `acl.generation` and every user's `credential_epoch`.
///
/// Designed to run inside `tokio::task::spawn_blocking`.
pub(crate) fn load_from_file(acl: &Acl, path: &Path) -> Result<(), String> {
    let _guard = ACL_FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let contents = std::fs::read_to_string(path).map_err(|e| {
        format!(
            "ERR There was an error trying to load the ACLs from '{}': {e}",
            path.display()
        )
    })?;
    match acl.try_modify(|state| state.replace_from_file(&contents)) {
        Some(Ok(())) => Ok(()),
        Some(Err(e)) => Err(format!("ERR {e}")),
        None => Err(LOCK_POISONED.to_string()),
    }
}

/// Handles the ACL CAT command.
///
/// Without arguments: returns all category names.
/// With a category name: returns all commands in that category.
pub fn handle_acl_cat(category: Option<&str>) -> Frame {
    match category {
        None => {
            // list all category names
            let names = all_category_names();
            Frame::Array(
                names
                    .into_iter()
                    .map(|n| Frame::Bulk(bytes::Bytes::from(n)))
                    .collect(),
            )
        }
        Some(cat_name) => {
            let flag = match category_from_name(cat_name) {
                Some(f) => f,
                None => {
                    return Frame::Error(format!("ERR unknown ACL category '{cat_name}'"));
                }
            };
            // collect all commands that have this category flag
            let commands = commands_in_category(flag);
            Frame::Array(
                commands
                    .into_iter()
                    .map(|n| Frame::Bulk(bytes::Bytes::from(n)))
                    .collect(),
            )
        }
    }
}

/// Returns the names of all commands belonging to a given category flag.
///
/// Built from the example calls in the command table, which cover every
/// command and subcommand the server parses.
fn commands_in_category(flag: u64) -> Vec<&'static str> {
    let mut names: Vec<&'static str> = ember_protocol::command::table::examples()
        .filter_map(|example| ember_protocol::command::table::parse_example(example).ok())
        .filter(|cmd| cmd.acl_categories() & flag != 0)
        .map(|cmd| cmd.acl_name())
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_user_is_unrestricted() {
        let state = AclState::new(None);
        let user = state.get_user("default").expect("default user must exist");
        assert!(user.enabled);
        assert!(user.nopass);
        assert!(user.allcommands);
        assert!(user.allkeys);
    }

    #[test]
    fn cannot_delete_default_user() {
        let mut state = AclState::new(None);
        let result = state.del_users(&["default".into()]);
        assert!(result.is_err());
        assert!(state.get_user("default").is_some());
    }

    #[test]
    fn rule_on_off() {
        let mut user = AclUser::new();
        assert!(!user.enabled);
        apply_rule(&mut user, "on").unwrap();
        assert!(user.enabled);
        apply_rule(&mut user, "off").unwrap();
        assert!(!user.enabled);
    }

    #[test]
    fn rule_password_add_remove() {
        let mut user = AclUser::new();
        apply_rule(&mut user, ">mypassword").unwrap();
        assert_eq!(user.password_hashes.len(), 1);
        assert!(!user.nopass);

        // duplicate password not added twice
        apply_rule(&mut user, ">mypassword").unwrap();
        assert_eq!(user.password_hashes.len(), 1);

        // verify password
        assert!(user.verify_password("mypassword"));
        assert!(!user.verify_password("wrong"));

        // remove password
        apply_rule(&mut user, "<mypassword").unwrap();
        assert!(user.password_hashes.is_empty());
    }

    #[test]
    fn rule_nopass_and_resetpass() {
        let mut user = AclUser::new();
        apply_rule(&mut user, ">secret").unwrap();
        apply_rule(&mut user, "nopass").unwrap();
        assert!(user.nopass);
        assert!(user.password_hashes.is_empty());
        assert!(user.verify_password("anything"));

        apply_rule(&mut user, "resetpass").unwrap();
        assert!(!user.nopass);
        assert!(!user.verify_password("anything"));
    }

    #[test]
    fn rule_categories() {
        let mut user = AclUser::new();
        apply_rule(&mut user, "+@read").unwrap();
        assert!(user.may_run("get", cat::READ | cat::STRING | cat::FAST));

        apply_rule(&mut user, "-@read").unwrap();
        assert!(!user.may_run("get", cat::READ | cat::STRING | cat::FAST));
    }

    #[test]
    fn the_last_matching_rule_decides() {
        let mut user = AclUser::new();
        for rule in ["-@all", "+@read"] {
            apply_rule(&mut user, rule).unwrap();
        }
        assert!(user.may_run("get", cat::READ | cat::STRING | cat::FAST));
        assert!(!user.may_run("set", cat::WRITE | cat::STRING | cat::SLOW));

        // a later category rule overrides an earlier command rule
        for rule in ["+set", "-@string"] {
            apply_rule(&mut user, rule).unwrap();
        }
        assert!(!user.may_run("set", cat::WRITE | cat::STRING | cat::SLOW));
        assert!(!user.may_run("get", cat::READ | cat::STRING | cat::FAST));
        apply_rule(&mut user, "+get").unwrap();
        assert!(user.may_run("get", cat::READ | cat::STRING | cat::FAST));
    }

    #[test]
    fn rule_all_categories() {
        let mut user = AclUser::new();
        apply_rule(&mut user, "+@all").unwrap();
        assert!(user.allcommands);

        apply_rule(&mut user, "-@all").unwrap();
        assert!(!user.allcommands);
        assert!(!user.may_run("get", cat::READ | cat::STRING | cat::FAST));
    }

    #[test]
    fn rule_specific_commands() {
        let mut user = AclUser::new();
        apply_rule(&mut user, "+get").unwrap();
        assert!(user.may_run("get", cat::READ | cat::STRING | cat::FAST));

        apply_rule(&mut user, "-get").unwrap();
        assert!(!user.may_run("get", cat::READ | cat::STRING | cat::FAST));
        assert_eq!(user.command_rules.len(), 1, "the old rule was replaced");
    }

    #[test]
    fn rule_key_patterns() {
        let mut user = AclUser::new();
        apply_rule(&mut user, "~user:*").unwrap();
        apply_rule(&mut user, "~user:*").unwrap();
        assert_eq!(user.key_patterns, vec!["user:*"]);
        assert!(!user.allkeys);

        apply_rule(&mut user, "allkeys").unwrap();
        assert!(user.allkeys);
        assert!(user.key_patterns.is_empty());

        apply_rule(&mut user, "resetkeys").unwrap();
        assert!(!user.allkeys);
        assert!(user.key_patterns.is_empty());
    }

    #[test]
    fn rule_allcommands_nocommands() {
        let mut user = AclUser::new();
        apply_rule(&mut user, "allcommands").unwrap();
        assert!(user.allcommands);

        apply_rule(&mut user, "nocommands").unwrap();
        assert!(!user.allcommands);
        assert!(!user.may_run("get", cat::READ | cat::STRING | cat::FAST));
    }

    #[test]
    fn rule_reset() {
        let mut user = AclUser::unrestricted();
        apply_rule(&mut user, "reset").unwrap();
        assert!(!user.enabled);
        assert!(!user.allcommands);
        assert!(!user.allkeys);
        assert!(user.password_hashes.is_empty());
    }

    #[test]
    fn rule_unknown_category_errors() {
        let mut user = AclUser::new();
        assert!(apply_rule(&mut user, "+@nonexistent").is_err());
    }

    #[test]
    fn rule_empty_password_errors() {
        let mut user = AclUser::new();
        assert!(apply_rule(&mut user, ">").is_err());
    }

    #[test]
    fn rule_unknown_errors() {
        let mut user = AclUser::new();
        assert!(apply_rule(&mut user, "nonsense").is_err());
    }

    #[test]
    fn permission_check_unrestricted() {
        let user = AclUser::unrestricted();
        let cmd = ember_protocol::Command::Get { key: "foo".into() };
        assert!(
            check_permission(&user, &cmd, "get", cat::READ | cat::STRING | cat::FAST).is_none()
        );
    }

    #[test]
    fn permission_check_denied_command() {
        let mut user = AclUser::unrestricted();
        apply_rule(&mut user, "-set").unwrap();

        let cmd = ember_protocol::Command::Set {
            key: "foo".into(),
            value: bytes::Bytes::from_static(b"bar"),
            expire: None,
            nx: false,
            xx: false,
        };
        let result = check_permission(&user, &cmd, "set", cat::WRITE | cat::STRING | cat::SLOW);
        assert!(result.is_some());
        if let Some(Frame::Error(msg)) = result {
            assert!(msg.contains("NOPERM"));
        }
    }

    #[test]
    fn permission_check_denied_category() {
        let mut user = AclUser::unrestricted();
        apply_rule(&mut user, "-@write").unwrap();

        let cmd = ember_protocol::Command::Set {
            key: "foo".into(),
            value: bytes::Bytes::from_static(b"bar"),
            expire: None,
            nx: false,
            xx: false,
        };
        // SET has WRITE category, so it must be denied.
        let result = check_permission(&user, &cmd, "set", cat::WRITE | cat::STRING | cat::SLOW);
        assert!(result.is_some());
    }

    #[test]
    fn permission_check_allowed_command_overrides_denied_category() {
        let mut user = AclUser::unrestricted();
        apply_rule(&mut user, "-@write").unwrap();
        apply_rule(&mut user, "+set").unwrap();

        let cmd = ember_protocol::Command::Set {
            key: "foo".into(),
            value: bytes::Bytes::from_static(b"bar"),
            expire: None,
            nx: false,
            xx: false,
        };
        // SET is explicitly allowed even though WRITE category is denied
        let result = check_permission(&user, &cmd, "set", cat::WRITE | cat::STRING | cat::SLOW);
        assert!(result.is_none());
    }

    #[test]
    fn permission_check_key_pattern() {
        let mut user = AclUser::unrestricted();
        user.allkeys = false;
        user.key_patterns = vec!["user:*".into()];

        let allowed = ember_protocol::Command::Get {
            key: "user:123".into(),
        };
        assert!(check_permission(&user, &allowed, "get", cat::READ).is_none());

        let denied = ember_protocol::Command::Get {
            key: "session:abc".into(),
        };
        let result = check_permission(&user, &denied, "get", cat::READ);
        assert!(result.is_some());
        if let Some(Frame::Error(msg)) = result {
            assert!(msg.contains("NOPERM"));
            assert!(msg.contains("session:abc"));
        }
    }

    #[test]
    fn permission_check_covers_keys_of_every_command() {
        // Verify both primary keys and secondary source keys are checked.
        let mut user = AclUser::unrestricted();
        user.allkeys = false;
        user.key_patterns = vec!["user:*".into()];

        let getset = ember_protocol::Command::GetSet {
            key: "secret:x".into(),
            value: bytes::Bytes::from("v"),
        };
        assert!(check_permission(&user, &getset, "getset", cat::WRITE).is_some());

        let store = ember_protocol::Command::SUnionStore {
            dest: "user:mine".into(),
            keys: vec!["secret:a".into()],
        };
        assert!(check_permission(&user, &store, "sunionstore", cat::WRITE).is_some());
    }

    #[test]
    fn deny_rules_after_allow_all_take_effect() {
        let mut user = AclUser::new();
        for rule in [
            "on",
            "nopass",
            "+@all",
            "-@dangerous",
            "-flushall",
            "allkeys",
        ] {
            apply_rule(&mut user, rule).unwrap();
        }
        let flushall = ember_protocol::Command::FlushAll { async_mode: false };
        let categories = flushall.acl_categories();
        assert!(check_permission(&user, &flushall, "flushall", categories).is_some());

        let get = ember_protocol::Command::Get { key: "k".into() };
        assert!(check_permission(&user, &get, "get", get.acl_categories()).is_none());
    }

    #[test]
    fn no_dangerous_blocks_admin_commands() {
        let mut user = AclUser::new();
        for rule in ["on", "nopass", "+@all", "-@dangerous", "allkeys"] {
            apply_rule(&mut user, rule).unwrap();
        }
        for args in [
            &["ACL", "SETUSER", "self", "allcommands"][..],
            &["CONFIG", "SET", "maxmemory", "0"],
            &["MONITOR"],
            &["CLIENT", "LIST"],
            &["SLOWLOG", "RESET"],
            &["BGSAVE"],
            &["CLUSTER", "FORGET", "abc"],
            &["MIGRATE", "h", "6379", "k", "0", "1000"],
            &["RESTORE", "k", "0", "v"],
        ] {
            let frame = Frame::Array(
                args.iter()
                    .map(|a| Frame::Bulk(bytes::Bytes::copy_from_slice(a.as_bytes())))
                    .collect(),
            );
            let cmd = ember_protocol::Command::from_frame(frame).unwrap();
            let denied = check_permission(&user, &cmd, cmd.acl_name(), cmd.acl_categories());
            assert!(denied.is_some(), "{args:?} should need @dangerous");
        }
    }

    #[test]
    fn key_pattern_after_allkeys_keeps_every_key() {
        let mut user = AclUser::new();
        apply_rule(&mut user, "allkeys").unwrap();
        apply_rule(&mut user, "~user:*").unwrap();
        assert!(user.allkeys);
    }

    #[test]
    fn default_user_takes_its_password_from_requirepass() {
        let open = AclState::new(None);
        assert!(open.get_user("default").unwrap().nopass);

        let acl: SharedAclState = Arc::new(Acl::new(AclState::new(Some("secret"))));
        assert!(authenticate(&acl, "default", "secret").is_ok());
        assert!(authenticate(&acl, "default", "wrong").is_err());
    }

    #[test]
    fn acl_file_adds_users_and_reports_bad_lines() {
        let mut state = AclState::new(None);
        state
            .load_file("# comment\n\nuser app on >pw +get ~app:*\n")
            .unwrap();
        let acl: SharedAclState = Arc::new(Acl::new(state));
        let app = authenticate(&acl, "app", "pw").unwrap();
        assert_eq!(app.key_patterns, vec!["app:*"]);

        let err = AclState::new(None).load_file("user\n").unwrap_err();
        assert!(err.starts_with("line 1"));
        let err = AclState::new(None).load_file("user x bogus\n").unwrap_err();
        assert!(err.contains("bogus"));
    }

    #[test]
    fn setuser_applies_no_rule_when_one_is_invalid() {
        let mut acl = AclState::new(None);
        let rules = |r: &[&str]| r.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        acl.set_user("alice", &rules(&["on", ">pw"])).unwrap();

        assert!(acl.set_user("alice", &rules(&["off", "bogus"])).is_err());
        assert!(
            acl.get_user("alice").unwrap().enabled,
            "the valid rule applied"
        );
        assert!(acl.set_user("bob", &rules(&["on", "bogus"])).is_err());
        assert!(acl.get_user("bob").is_none(), "the user was created");
    }

    #[test]
    fn setuser_and_list() {
        let mut state = AclState::new(None);
        state
            .set_user(
                "alice",
                &[
                    "on".into(),
                    ">pass".into(),
                    "+@read".into(),
                    "~user:*".into(),
                ],
            )
            .unwrap();

        let names = state.usernames();
        assert!(names.contains(&"alice".into()));
        assert!(names.contains(&"default".into()));

        let alice = state.get_user("alice").unwrap();
        assert!(alice.enabled);
        assert!(alice.verify_password("pass"));
        assert!(!alice.verify_password("wrong"));
        assert!(alice.may_run("get", cat::READ | cat::STRING | cat::FAST));
        assert_eq!(alice.key_patterns, vec!["user:*"]);
    }

    #[test]
    fn acl_list_output_loads_back_as_the_same_user() {
        let mut state = AclState::new(None);
        let rules: Vec<String> = ["on", ">secret", "-@all", "+@read", "-keys", "~app:*"]
            .map(String::from)
            .into();
        state.set_user("alice", &rules).unwrap();
        let line = state
            .list()
            .into_iter()
            .find(|l| l.starts_with("user alice "))
            .unwrap();
        let reloaded: Vec<String> = line.split(' ').skip(2).map(String::from).collect();
        state.set_user("copy", &reloaded).unwrap();
        let copy = state.get_user("copy").unwrap();
        assert!(copy.verify_password("secret"));
        assert!(copy.may_run("get", cat::READ | cat::STRING | cat::FAST));
        assert!(!copy.may_run("keys", cat::READ | cat::KEYSPACE | cat::SLOW));
        assert_eq!(copy.key_patterns, ["app:*"]);
    }

    #[test]
    fn channel_rules() {
        let mut user = AclUser::new();
        assert!(!user.allchannels && user.channel_patterns.is_empty());
        apply_rule(&mut user, "&news.*").unwrap();
        apply_rule(&mut user, "&news.*").unwrap();
        assert_eq!(user.channel_patterns, ["news.*"]);
        apply_rule(&mut user, "&*").unwrap();
        assert!(user.allchannels);
        apply_rule(&mut user, "resetchannels").unwrap();
        assert!(!user.allchannels && user.channel_patterns.is_empty());
        assert!(apply_rule(&mut user, "&").is_err());
        assert!(AclUser::unrestricted().allchannels);
    }

    #[test]
    fn channels_are_checked_for_publish_and_subscribe() {
        use ember_protocol::Command;
        let mut user = AclUser::unrestricted();
        apply_rule(&mut user, "resetchannels").unwrap();
        apply_rule(&mut user, "&news.*").unwrap();
        let publish = |channel: &str| Command::Publish {
            channel: channel.into(),
            message: bytes::Bytes::from_static(b"m"),
        };
        assert!(check_channels(&user, &publish("news.sport")).is_none());
        assert!(check_channels(&user, &publish("secret")).is_some());
        let psubscribe = |pattern: &str| Command::PSubscribe {
            patterns: vec![pattern.into()],
        };
        assert!(check_channels(&user, &psubscribe("news.*")).is_none());
        assert!(check_channels(&user, &psubscribe("news.s*")).is_some());
    }

    #[test]
    fn deluser_refusing_default_deletes_nobody() {
        let mut state = AclState::new(None);
        state.set_user("bob", &["on".into()]).unwrap();
        assert!(state.del_users(&["bob".into(), "default".into()]).is_err());
        assert!(state.get_user("bob").is_some());
    }

    #[test]
    fn deluser() {
        let mut state = AclState::new(None);
        state.set_user("bob", &["on".into()]).unwrap();
        assert!(state.get_user("bob").is_some());

        let deleted = state.del_users(&["bob".into()]).unwrap();
        assert_eq!(deleted, 1);
        assert!(state.get_user("bob").is_none());
    }

    #[test]
    fn format_user_round_trip() {
        let mut state = AclState::new(None);
        state
            .set_user(
                "test",
                &[
                    "on".into(),
                    "nopass".into(),
                    "allcommands".into(),
                    "allkeys".into(),
                ],
            )
            .unwrap();
        let list = state.list();
        assert!(list
            .iter()
            .any(|l| l.contains("user test") && l.contains("on") && l.contains("nopass")));
    }

    #[test]
    fn sha256_constant_time() {
        let hash1 = sha256_hash("password");
        let hash2 = sha256_hash("password");
        let hash3 = sha256_hash("different");
        assert!(bool::from(hash1.ct_eq(&hash2)));
        assert!(!bool::from(hash1.ct_eq(&hash3)));
    }

    #[test]
    fn acl_cat_lists_every_command_in_the_category() {
        let writes = commands_in_category(category_from_name("write").unwrap());
        for name in [
            "set",
            "setrange",
            "msetnx",
            "migrate",
            "restore",
            "vadd",
            "proto.set",
            "pfadd",
            "pfmerge",
        ] {
            assert!(writes.contains(&name), "write is missing {name}");
        }
        assert!(!writes.contains(&"get"));
        let dangerous = commands_in_category(category_from_name("dangerous").unwrap());
        assert!(dangerous.contains(&"cluster|setslot"));
        assert!(dangerous.contains(&"acl|setuser"));
        assert!(dangerous.contains(&"config|set"));
    }

    #[test]
    fn acl_file_replaces_default_user_from_scratch() {
        let mut state = AclState::new(None);
        state
            .load_file("user default on >secret ~app:* &news.* +@read\n")
            .unwrap();
        let default = state.get_user("default").unwrap();
        assert!(default.enabled);
        assert!(!default.nopass);
        assert!(default.verify_password("secret"));
        assert!(!default.verify_password("wrong"));
        assert!(!default.allkeys);
        assert_eq!(default.key_patterns, vec!["app:*"]);
        assert!(!default.allchannels);
        assert_eq!(default.channel_patterns, vec!["news.*"]);
        assert!(!default.allcommands);
        assert!(default.may_run("get", cat::READ | cat::STRING | cat::FAST));
        assert!(!default.may_run("set", cat::WRITE | cat::STRING | cat::SLOW));
    }

    #[test]
    fn acl_list_round_trip_preserves_default_and_resetkeys() {
        let mut state = AclState::new(None);
        state
            .load_file(
                "user default on >secret +@read ~app:* &news.*\n\
                 user locked off resetpass -@all resetkeys resetchannels\n",
            )
            .unwrap();

        let listed = state.list().join("\n");
        assert!(listed.contains("resetkeys"), "{listed}");
        assert!(listed.contains("resetchannels"), "{listed}");

        let mut reloaded = AclState::new(None);
        reloaded.load_file(&listed).unwrap();

        let orig_default = state.get_user("default").unwrap();
        let new_default = reloaded.get_user("default").unwrap();
        assert_eq!(orig_default.enabled, new_default.enabled);
        assert_eq!(orig_default.nopass, new_default.nopass);
        assert_eq!(orig_default.password_hashes, new_default.password_hashes);
        assert_eq!(orig_default.allcommands, new_default.allcommands);
        assert_eq!(orig_default.command_rules, new_default.command_rules);
        assert_eq!(orig_default.allkeys, new_default.allkeys);
        assert_eq!(orig_default.key_patterns, new_default.key_patterns);
        assert_eq!(orig_default.allchannels, new_default.allchannels);
        assert_eq!(orig_default.channel_patterns, new_default.channel_patterns);

        let orig_locked = state.get_user("locked").unwrap();
        let new_locked = reloaded.get_user("locked").unwrap();
        assert!(!new_locked.enabled);
        assert!(!new_locked.allkeys);
        assert!(new_locked.key_patterns.is_empty());
        assert!(!new_locked.allchannels);
        assert!(new_locked.channel_patterns.is_empty());
        assert_eq!(orig_locked.command_rules, new_locked.command_rules);
    }

    #[test]
    fn subcommand_acl_rules_match_granularly_and_by_parent() {
        // -acl|setuser blocks ACL SETUSER while keeping ACL WHOAMI and ACL LIST
        let mut user = AclUser::unrestricted();
        apply_rule(&mut user, "-acl|setuser").unwrap();
        let setuser = ember_protocol::Command::AclSetUser {
            username: "x".into(),
            rules: vec![],
        };
        let whoami = ember_protocol::Command::AclWhoAmI;
        assert!(check_permission(
            &user,
            &setuser,
            setuser.acl_name(),
            setuser.acl_categories()
        )
        .is_some());
        assert!(
            check_permission(&user, &whoami, whoami.acl_name(), whoami.acl_categories()).is_none()
        );

        // +acl|whoami grants ONLY ACL WHOAMI, NOT ACL SETUSER
        let mut limited = AclUser::new();
        apply_rule(&mut limited, "+acl|whoami").unwrap();
        assert!(check_permission(
            &limited,
            &whoami,
            whoami.acl_name(),
            whoami.acl_categories()
        )
        .is_none());
        assert!(check_permission(
            &limited,
            &setuser,
            setuser.acl_name(),
            setuser.acl_categories()
        )
        .is_some());

        // -acl denies all acl|* subcommands; a subsequent +acl|whoami re-allows just whoami
        let mut parent = AclUser::unrestricted();
        apply_rule(&mut parent, "-acl").unwrap();
        assert!(
            check_permission(&parent, &whoami, whoami.acl_name(), whoami.acl_categories())
                .is_some()
        );
        assert!(check_permission(
            &parent,
            &setuser,
            setuser.acl_name(),
            setuser.acl_categories()
        )
        .is_some());
        apply_rule(&mut parent, "+acl|whoami").unwrap();
        assert!(
            check_permission(&parent, &whoami, whoami.acl_name(), whoami.acl_categories())
                .is_none()
        );
        assert!(check_permission(
            &parent,
            &setuser,
            setuser.acl_name(),
            setuser.acl_categories()
        )
        .is_some());
    }

    #[test]
    fn unknown_command_rule_rejected() {
        let mut user = AclUser::new();
        let err = apply_rule(&mut user, "-nonexistentcmd").unwrap_err();
        assert!(err.contains("unknown command"), "{err}");
        let err = apply_rule(&mut user, "+acl|nosuchsub").unwrap_err();
        assert!(err.contains("unknown command"), "{err}");
    }

    #[test]
    fn credential_epoch_tracks_credential_changes_only() {
        let mut user = AclUser::new();
        let e0 = user.credential_epoch;
        apply_rule(&mut user, "on").unwrap();
        let e1 = user.credential_epoch;
        assert_ne!(e0, e1);

        // permission-only changes keep the epoch so open sessions just get NOPERM
        apply_rule(&mut user, "+get").unwrap();
        apply_rule(&mut user, "~app:*").unwrap();
        apply_rule(&mut user, "on").unwrap(); // already enabled
        assert_eq!(user.credential_epoch, e1);

        // password add, remove, resetpass, nopass, and off all bump the epoch
        apply_rule(&mut user, ">pw1").unwrap();
        let e2 = user.credential_epoch;
        assert_ne!(e1, e2);

        apply_rule(&mut user, "<pw1").unwrap();
        let e3 = user.credential_epoch;
        assert_ne!(e2, e3);

        apply_rule(&mut user, "nopass").unwrap();
        let e4 = user.credential_epoch;
        assert_ne!(e3, e4);

        apply_rule(&mut user, "resetpass").unwrap();
        let e5 = user.credential_epoch;
        assert_ne!(e4, e5);

        apply_rule(&mut user, "off").unwrap();
        let e6 = user.credential_epoch;
        assert_ne!(e5, e6);
    }

    #[test]
    fn all_category_names_returned() {
        let names = all_category_names();
        assert!(names.contains(&"read"));
        assert!(names.contains(&"write"));
        assert!(names.contains(&"admin"));
        assert!(names.contains(&"cluster"));
        assert!(names.contains(&"hyperloglog"));
        assert_eq!(names.len(), 18);
    }

    #[test]
    fn category_from_name_case_insensitive() {
        assert_eq!(category_from_name("READ"), Some(cat::READ));
        assert_eq!(category_from_name("Read"), Some(cat::READ));
        assert_eq!(category_from_name("nope"), None);
    }

    #[test]
    fn acl_log_coalesces_caps_at_128_and_resets() {
        let acl = Acl::new(AclState::new(None));
        let gen0 = acl.generation();

        acl.record_log(
            AclDenialReason::Auth,
            "toplevel",
            "AUTH".into(),
            "alice".into(),
            "id=1 addr=127.0.0.1:1".into(),
        );
        acl.record_log(
            AclDenialReason::Auth,
            "toplevel",
            "AUTH".into(),
            "alice".into(),
            "id=1 addr=127.0.0.1:1".into(),
        );
        // Logging denials must NOT bump ACL user generation.
        assert_eq!(acl.generation(), gen0);

        let entries = acl.log_entries(None);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].count, 2);
        assert_eq!(entries[0].reason, AclDenialReason::Auth);
        assert_eq!(entries[0].username, "alice");

        // Exceed ring cap of 128 distinct entries.
        for i in 0..140 {
            acl.record_log(
                AclDenialReason::Key,
                "toplevel",
                format!("secret:{i}"),
                "bob".into(),
                "id=2 addr=127.0.0.1:2".into(),
            );
        }
        let all = acl.log_entries(None);
        assert_eq!(all.len(), ACL_LOG_MAX_ENTRIES);
        assert_eq!(all[0].object, "secret:139");

        let top5 = acl.log_entries(Some(5));
        assert_eq!(top5.len(), 5);

        assert!(acl.reset_log());
        assert_eq!(acl.generation(), gen0);
        assert!(acl.log_entries(None).is_empty());
    }

    #[test]
    fn acl_log_truncates_oversized_fields_utf8_safely_and_releases_capacity() {
        let acl = Acl::new(AclState::new(None));

        // Build oversized strings with multi-byte UTF-8 (4-byte emoji and 3-byte CJK)
        // straddling the 256-byte boundary.
        let mut big_object = "k".repeat(ACL_LOG_MAX_FIELD_LEN - 2);
        big_object.push_str("🔥".repeat(1024).as_str());
        let mut big_username = "u".repeat(ACL_LOG_MAX_FIELD_LEN - 1);
        big_username.push_str("漢".repeat(1024).as_str());
        let mut big_client_info = String::with_capacity(64 * 1024);
        big_client_info.push_str(&"c".repeat(ACL_LOG_MAX_FIELD_LEN - 2));
        big_client_info.push_str(&"é".repeat(4096));

        acl.record_log(
            AclDenialReason::Key,
            "toplevel",
            big_object.clone(),
            big_username.clone(),
            big_client_info.clone(),
        );
        // A second denial with a different tail beyond the truncation cap must coalesce.
        let mut big_object_same_prefix = "k".repeat(ACL_LOG_MAX_FIELD_LEN - 2);
        big_object_same_prefix.push_str("🔥tail2");
        acl.record_log(
            AclDenialReason::Key,
            "toplevel",
            big_object_same_prefix,
            big_username,
            big_client_info,
        );

        let entries = acl.log_entries(None);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].count, 2);
        assert!(entries[0].object.len() <= ACL_LOG_MAX_FIELD_LEN);
        assert!(entries[0].object.capacity() <= ACL_LOG_MAX_FIELD_LEN);
        assert_eq!(entries[0].object.len(), ACL_LOG_MAX_FIELD_LEN - 2);
        assert!(entries[0].username.len() <= ACL_LOG_MAX_FIELD_LEN);
        assert!(entries[0].username.capacity() <= ACL_LOG_MAX_FIELD_LEN);
        assert_eq!(entries[0].username.len(), ACL_LOG_MAX_FIELD_LEN - 1);
        assert!(entries[0].client_info.len() <= ACL_LOG_MAX_FIELD_LEN);
        assert!(entries[0].client_info.capacity() <= ACL_LOG_MAX_FIELD_LEN);
        assert_eq!(entries[0].client_info.len(), ACL_LOG_MAX_FIELD_LEN);

        // Short string backed by an oversized buffer must also release excess capacity.
        let mut oversized_short = String::with_capacity(64 * 1024);
        oversized_short.push_str("short");
        acl.record_log(
            AclDenialReason::Auth,
            "toplevel",
            oversized_short,
            "alice".into(),
            "id=1".into(),
        );
        let newest = &acl.log_entries(Some(1))[0];
        assert_eq!(newest.object, "short");
        assert!(newest.object.capacity() <= ACL_LOG_MAX_FIELD_LEN);
    }

    #[test]
    fn acl_log_operations_do_not_acquire_users_write_lock() {
        let acl = Acl::new(AclState::new(None));

        // Hold a shared read guard on `users` on this thread. If any log method
        // attempted to take `users.write()`, this would immediately deadlock.
        let _users_read = acl.read().unwrap();
        acl.record_log(
            AclDenialReason::Auth,
            "toplevel",
            "AUTH".into(),
            "mallory".into(),
            "id=9 addr=127.0.0.1:9999".into(),
        );
        let entries = acl.log_entries(None);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].username, "mallory");
        assert!(acl.reset_log());
        assert!(acl.log_entries(None).is_empty());
    }

    #[test]
    fn acl_save_and_load_round_trip_and_epoch_bump() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("users.acl");

        let acl = Acl::new(AclState::new(None));
        acl.try_modify(|s| {
            s.set_user(
                "alice",
                &[
                    "on".into(),
                    ">pw1".into(),
                    "+@read".into(),
                    "~app:*".into(),
                    "&news.*".into(),
                ],
            )
        })
        .unwrap()
        .unwrap();
        save_to_file(&acl, &path).unwrap();
        let saved = std::fs::read_to_string(&path).unwrap();
        assert!(saved.contains("user alice "));
        assert!(saved.contains("user default "));

        let epoch_before = acl
            .read()
            .unwrap()
            .get_user("alice")
            .unwrap()
            .credential_epoch;
        let gen_before = acl.generation();

        // Reloading from disk swaps users atomically and bumps both generation and epochs.
        load_from_file(&acl, &path).unwrap();
        assert!(acl.generation() > gen_before);
        let epoch_after = acl
            .read()
            .unwrap()
            .get_user("alice")
            .unwrap()
            .credential_epoch;
        assert_ne!(epoch_before, epoch_after);
        assert!(authenticate(&acl, "alice", "pw1").is_ok());

        // Malformed file leaves existing ACL state and generation untouched.
        let gen_mid = acl.generation();
        std::fs::write(&path, "not a valid acl line\n").unwrap();
        assert!(load_from_file(&acl, &path).is_err());
        assert_eq!(acl.generation(), gen_mid);
        assert!(authenticate(&acl, "alice", "pw1").is_ok());
    }

    #[test]
    fn failed_admin_mutations_do_not_bump_generation() {
        let acl = Acl::new(AclState::new(None));
        let gen0 = acl.generation();

        let err = run_admin_command(
            &acl,
            ember_protocol::Command::AclSetUser {
                username: "alice".into(),
                rules: vec!["on".into(), "bogusrule".into()],
            },
        );
        assert!(matches!(err, Frame::Error(_)));
        assert_eq!(acl.generation(), gen0);

        let err = run_admin_command(
            &acl,
            ember_protocol::Command::AclDelUser {
                usernames: vec!["default".into()],
            },
        );
        assert!(matches!(err, Frame::Error(_)));
        assert_eq!(acl.generation(), gen0);

        let ok = run_admin_command(
            &acl,
            ember_protocol::Command::AclSetUser {
                username: "alice".into(),
                rules: vec!["on".into(), ">secret".into()],
            },
        );
        assert_eq!(ok, Frame::Simple("OK".into()));
        assert_eq!(acl.generation(), gen0 + 1);
    }

    #[test]
    fn set_user_rejects_directive_injection_in_usernames_and_patterns() {
        let mut state = AclState::new(None);
        let bad_usernames = [
            "",
            "alice bob",
            "alice\tbob",
            "alice\nuser evil on nopass +@all ~* &*",
            "alice\r\nuser evil on nopass +@all ~* &*",
            "alice\rbob",
            "alice\0bob",
            "alice\x1bbob",
            "alice\x7fbob",
            "alice\u{00a0}bob",
        ];
        for name in bad_usernames {
            let err = state
                .set_user(name, &["on".into(), ">pw".into()])
                .unwrap_err();
            assert!(err.starts_with("ERR "), "username {name:?}: {err}");
            assert!(
                state.get_user(name).is_none(),
                "invalid username {name:?} must not be stored"
            );
        }

        // Valid user stays intact when invalid key/channel patterns are rejected.
        state
            .set_user(
                "alice",
                &[
                    "on".into(),
                    ">pw".into(),
                    "~user:*".into(),
                    "&news.*".into(),
                ],
            )
            .unwrap();
        let bad_rules = [
            "~app:* +@all ~*",
            "~app:*\t+@all",
            "~app:*\nuser evil on nopass +@all ~* &*",
            "~app:*\r\nuser evil on nopass +@all ~* &*",
            "~app:*\0rest",
            "~app:*\x07",
            "&news.* +@all &*",
            "&news.*\t+@all",
            "&news.*\nuser evil on nopass +@all ~* &*",
            "&news.*\r\nuser evil on nopass +@all ~* &*",
            "&news.*\0rest",
            "&news.*\x1b",
        ];
        for rule in bad_rules {
            let err = state.set_user("alice", &[rule.into()]).unwrap_err();
            assert!(
                err.contains("whitespace or control characters"),
                "rule {rule:?}: {err}"
            );
            // Also rejected even when allkeys/allchannels is already set.
            let err_all = state
                .set_user(
                    "alice",
                    &["allkeys".into(), "allchannels".into(), rule.into()],
                )
                .unwrap_err();
            assert!(
                err_all.contains("whitespace or control characters"),
                "rule {rule:?} with allkeys/allchannels: {err_all}"
            );
        }
        let alice = state.get_user("alice").unwrap();
        assert_eq!(alice.key_patterns, vec!["user:*"]);
        assert_eq!(alice.channel_patterns, vec!["news.*"]);
        assert!(!alice.allkeys);
        assert!(!alice.allchannels);
    }

    #[test]
    fn acl_save_load_round_trip_after_rejected_injections_stays_clean() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("users.acl");
        let acl = Acl::new(AclState::new(Some("admin-pass")));

        // Attempt directive injection via username, key pattern, and channel pattern.
        let gen0 = acl.generation();
        for (user, rules) in [
            (
                "bad\nuser evil on nopass +@all ~* &*",
                vec!["on".to_string(), ">pw".to_string()],
            ),
            (
                "alice",
                vec![
                    "on".to_string(),
                    ">pw".to_string(),
                    "~ok:*\nuser evil on nopass +@all ~* &*".to_string(),
                ],
            ),
            (
                "alice",
                vec![
                    "on".to_string(),
                    ">pw".to_string(),
                    "&chan:* +@all ~*".to_string(),
                ],
            ),
        ] {
            let resp = run_admin_command(
                &acl,
                ember_protocol::Command::AclSetUser {
                    username: user.into(),
                    rules,
                },
            );
            assert!(
                matches!(resp, Frame::Error(_)),
                "expected error, got {resp:?}"
            );
        }
        assert_eq!(acl.generation(), gen0);

        // Add valid users with standard patterns and verify clean SAVE + LOAD round-trip.
        let ok = run_admin_command(
            &acl,
            ember_protocol::Command::AclSetUser {
                username: "app-worker_1".into(),
                rules: vec![
                    "on".into(),
                    ">pw".into(),
                    "+@read".into(),
                    "~user:*".into(),
                    "&news.*".into(),
                ],
            },
        );
        assert_eq!(ok, Frame::Simple("OK".into()));

        save_to_file(&acl, &path).unwrap();
        let saved = std::fs::read_to_string(&path).unwrap();
        assert!(!saved.contains("evil"), "{saved}");
        assert_eq!(saved.lines().count(), 2, "{saved}");

        load_from_file(&acl, &path).unwrap();
        assert!(authenticate(&acl, "evil", "").is_err());
        let app = authenticate(&acl, "app-worker_1", "pw").unwrap();
        assert_eq!(app.key_patterns, vec!["user:*"]);
        assert_eq!(app.channel_patterns, vec!["news.*"]);

        // Control characters injected directly into an ACL file are also rejected on LOAD.
        std::fs::write(&path, "user bad\0name on nopass +@all ~* &*\n").unwrap();
        assert!(load_from_file(&acl, &path).is_err());
        std::fs::write(&path, "user good on nopass +@all ~ok\0bad &*\n").unwrap();
        assert!(load_from_file(&acl, &path).is_err());
    }
}
