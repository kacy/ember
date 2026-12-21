//! Per-user access control (ACL) for ember.
//!
//! Provides command, key, and pub/sub channel permissions per user. ACL is
//! always active: the `default` user takes its password from `requirepass`
//! (or has none), and `--aclfile` or ACL SETUSER add more users. A user with
//! access to every command, key, and channel skips the detailed checks
//! through three boolean flags (`allcommands`, `allkeys`, `allchannels`).

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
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

/// All category flags OR'd together.
const ALL_CATEGORIES: u64 = cat::READ
    | cat::WRITE
    | cat::STRING
    | cat::LIST
    | cat::SET
    | cat::SORTEDSET
    | cat::HASH
    | cat::KEYSPACE
    | cat::SERVER
    | cat::CONNECTION
    | cat::TRANSACTION
    | cat::PUBSUB
    | cat::FAST
    | cat::SLOW
    | cat::ADMIN
    | cat::DANGEROUS
    | cat::CLUSTER
    | cat::HYPERLOGLOG;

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

    /// Creates the default "unrestricted" user — full access, no password required.
    pub fn unrestricted() -> Self {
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

/// Applies a single SETUSER rule token to a user.
///
/// Rules follow Redis ACL syntax:
/// - `on`/`off` — enable/disable the user
/// - `>password` — add a hashed password
/// - `<password` — remove a hashed password
/// - `nopass` — allow auth without a password
/// - `resetpass` — clear all passwords and disable nopass
/// - `+cmd` — allow a specific command
/// - `-cmd` — deny a specific command
/// - `+@category` — allow all commands in a category
/// - `-@category` — deny all commands in a category
/// - `allcommands` / `nocommands` — allow/deny everything
/// - `~pattern` — add a key pattern
/// - `allkeys` — allow access to all keys
/// - `resetkeys` — clear all key patterns
/// - `&pattern` — add a pub/sub channel pattern
/// - `allchannels` / `&*` — allow every channel
/// - `resetchannels` — clear all channel patterns
/// - `reset` — reset the user to defaults
pub fn apply_rule(user: &mut AclUser, rule: &str) -> Result<(), String> {
    match rule {
        "on" => {
            if !user.enabled {
                user.enabled = true;
                user.credential_epoch = next_credential_epoch();
            }
        }
        "off" => {
            user.enabled = false;
            user.credential_epoch = next_credential_epoch();
        }
        "nopass" => {
            user.nopass = true;
            user.password_hashes.clear();
            user.credential_epoch = next_credential_epoch();
        }
        "resetpass" => {
            user.nopass = false;
            user.password_hashes.clear();
            user.credential_epoch = next_credential_epoch();
        }
        "allcommands" => user.push_rule(CommandRule::Category {
            flags: ALL_CATEGORIES,
            allow: true,
        }),
        "nocommands" => user.push_rule(CommandRule::Category {
            flags: ALL_CATEGORIES,
            allow: false,
        }),
        "allkeys" | "~*" => {
            user.allkeys = true;
            user.key_patterns.clear();
        }
        "resetkeys" => {
            user.allkeys = false;
            user.key_patterns.clear();
        }
        "allchannels" | "&*" => {
            user.allchannels = true;
            user.channel_patterns.clear();
        }
        "resetchannels" => {
            user.allchannels = false;
            user.channel_patterns.clear();
        }
        "reset" => {
            *user = AclUser::new();
        }
        _ if rule.starts_with('>') => {
            let password = &rule[1..];
            if password.is_empty() {
                return Err("ERR empty password is not allowed".into());
            }
            let hash = sha256_hash(password);
            if !user.password_hashes.iter().any(|h| h == &hash) {
                user.password_hashes.push(hash);
            }
            // adding a password implicitly clears nopass
            user.nopass = false;
            user.credential_epoch = next_credential_epoch();
        }
        _ if rule.starts_with('<') => {
            let password = &rule[1..];
            let hash = sha256_hash(password);
            user.password_hashes.retain(|h| h != &hash);
            user.credential_epoch = next_credential_epoch();
        }
        // a password given by its SHA-256 hash, as ACL LIST prints it
        _ if rule.starts_with('#') => {
            let hash = hex_decode(&rule[1..])
                .ok_or("ERR the password hash must be 64 hexadecimal characters")?;
            if !user.password_hashes.contains(&hash) {
                user.password_hashes.push(hash);
            }
            user.nopass = false;
            user.credential_epoch = next_credential_epoch();
        }
        _ if rule.starts_with('!') => {
            let hash = hex_decode(&rule[1..])
                .ok_or("ERR the password hash must be 64 hexadecimal characters")?;
            user.password_hashes.retain(|h| h != &hash);
            user.credential_epoch = next_credential_epoch();
        }
        _ if rule.starts_with("+@") || rule.starts_with("-@") => {
            let cat_name = &rule[2..];
            let flags = if cat_name.eq_ignore_ascii_case("all") {
                ALL_CATEGORIES
            } else {
                category_from_name(cat_name)
                    .ok_or_else(|| format!("ERR unknown ACL category '{cat_name}'"))?
            };
            user.push_rule(CommandRule::Category {
                flags,
                allow: rule.starts_with('+'),
            });
        }
        _ if rule.starts_with('+') || rule.starts_with('-') => {
            let raw = &rule[1..];
            if raw.is_empty() {
                return Err("ERR empty command name".into());
            }
            let canonical = ember_protocol::normalize_acl_command_name(raw)
                .ok_or_else(|| format!("ERR unknown command '{raw}'"))?;
            user.push_rule(CommandRule::Command {
                name: canonical.to_string(),
                allow: rule.starts_with('+'),
            });
        }
        _ if rule.starts_with('&') => {
            let pattern = &rule[1..];
            if pattern.is_empty() {
                return Err("ERR empty channel pattern".into());
            }
            // `allchannels` already matches every channel
            if !user.allchannels && !user.channel_patterns.iter().any(|p| p == pattern) {
                user.channel_patterns.push(pattern.to_string());
            }
        }
        _ if rule.starts_with('~') => {
            let pattern = &rule[1..];
            if pattern.is_empty() {
                return Err("ERR empty key pattern".into());
            }
            // `allkeys` already matches every key. adding a pattern after it
            // must not narrow access down to that one pattern.
            if !user.allkeys && !user.key_patterns.iter().any(|p| p == pattern) {
                user.key_patterns.push(pattern.to_string());
            }
        }
        _ => {
            return Err(format!("ERR unrecognized ACL rule '{rule}'"));
        }
    }
    Ok(())
}

/// Checks whether a user has permission to execute a command.
///
/// `cmd_name` must already be lowercase (as returned by `Command::acl_name`).
/// Returns `None` if allowed, or `Some(Frame::Error(...))` if denied.
/// The caller should check `allcommands && allkeys && allchannels` before
/// calling this function as a fast path — this function handles the
/// detailed checks.
pub fn check_permission(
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

/// Shared ACL state. Protected by RwLock — writes happen only on
/// ACL SETUSER/DELUSER/LOAD (admin operations) and denial logging, reads on AUTH.
#[derive(Debug)]
pub struct AclState {
    users: HashMap<String, AclUser>,
    log: VecDeque<AclLogEntry>,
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
        Self {
            users,
            log: VecDeque::new(),
        }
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

    /// Records a security denial in the bounded ring buffer (max [`ACL_LOG_MAX_ENTRIES`]).
    ///
    /// Coalesces consecutive or repeated denials with identical
    /// `(reason, context, object, username, client_info)` by incrementing
    /// `count`, refreshing `last_seen`, and moving the entry to the front.
    pub fn record_log(
        &mut self,
        reason: AclDenialReason,
        context: &str,
        object: String,
        username: String,
        client_info: String,
    ) {
        let now = Instant::now();
        if let Some(pos) = self.log.iter().position(|e| {
            e.reason == reason
                && e.context == context
                && e.object == object
                && e.username == username
                && e.client_info == client_info
        }) {
            if let Some(mut entry) = self.log.remove(pos) {
                entry.count = entry.count.saturating_add(1);
                entry.last_seen = now;
                self.log.push_front(entry);
                return;
            }
        }
        if self.log.len() >= ACL_LOG_MAX_ENTRIES {
            self.log.pop_back();
        }
        self.log.push_front(AclLogEntry {
            count: 1,
            reason,
            context: context.to_owned(),
            object,
            username,
            last_seen: now,
            client_info,
        });
    }

    /// Returns up to `count` (or all) security log entries, newest first.
    pub fn log_entries(&self, count: Option<usize>) -> Vec<AclLogEntry> {
        let limit = count.unwrap_or(self.log.len());
        self.log.iter().take(limit).cloned().collect()
    }

    /// Clears all entries from the ACL security log.
    pub fn reset_log(&mut self) {
        self.log.clear();
    }

    /// Returns a reference to a user by name.
    pub fn get_user(&self, name: &str) -> Option<&AclUser> {
        self.users.get(name)
    }

    /// Creates or updates a user by applying rules. The rules apply all
    /// together or, if one is invalid, not at all.
    pub fn set_user(&mut self, name: &str, rules: &[String]) -> Result<(), String> {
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
    generation: AtomicU64,
}

impl Acl {
    pub fn new(users: AclState) -> Self {
        Self {
            users: RwLock::new(users),
            generation: AtomicU64::new(0),
        }
    }

    pub fn read(&self) -> LockResult<RwLockReadGuard<'_, AclState>> {
        self.users.read()
    }

    /// Changes the users under the write lock and bumps the generation.
    /// Returns `None` if the lock is poisoned.
    fn modify<T>(&self, change: impl FnOnce(&mut AclState) -> T) -> Option<T> {
        let mut users = self.users.write().ok()?;
        let result = change(&mut users);
        self.generation.fetch_add(1, Ordering::Release);
        Some(result)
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

    /// Records a security denial in the ACL log without bumping the user
    /// generation (so logging a denial never triggers session refreshes).
    pub fn record_log(
        &self,
        reason: AclDenialReason,
        context: &str,
        object: String,
        username: String,
        client_info: String,
    ) {
        if let Ok(mut state) = self.users.write() {
            state.record_log(reason, context, object, username, client_info);
        }
    }

    /// Clears the ACL security log without bumping the user generation.
    pub fn reset_log(&self) -> bool {
        if let Ok(mut state) = self.users.write() {
            state.reset_log();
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
        Command::AclSetUser { username, rules } => {
            acl.modify(|state| match state.set_user(&username, &rules) {
                Ok(()) => Frame::Simple("OK".into()),
                Err(msg) => Frame::Error(msg),
            })
        }
        Command::AclDelUser { usernames } => {
            acl.modify(|state| match state.del_users(&usernames) {
                Ok(count) => Frame::Integer(count as i64),
                Err(msg) => Frame::Error(msg),
            })
        }
        Command::AclCat { category } => Some(handle_acl_cat(category.as_deref())),
        Command::AclLog { count, reset } => {
            if reset {
                acl.reset_log().then(|| Frame::Simple("OK".into()))
            } else {
                acl.read().ok().map(|state| {
                    let entries = state.log_entries(count);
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
pub fn save_to_file(acl: &Acl, path: &Path) -> Result<(), String> {
    let _guard = ACL_FILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let contents = {
        let state = acl.read().map_err(|_| LOCK_POISONED.to_string())?;
        let mut buf = state.list().join("\n");
        buf.push('\n');
        buf
    };
    write_acl_file_atomic(path, contents.as_bytes())
        .map_err(|e| format!("ERR There was an error trying to save the ACLs: {e}"))
}

/// Reads and validates an ACL file from `path`, atomically replaces the users
/// in `acl`, and bumps both `acl.generation` and every user's `credential_epoch`.
///
/// Designed to run inside `tokio::task::spawn_blocking`.
pub fn load_from_file(acl: &Acl, path: &Path) -> Result<(), String> {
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

/// Replaces `path` with `contents` atomically through a `0o600` temp file,
/// `sync_all`, rename, and parent directory sync. Preserves existing file
/// permissions when `path` already exists.
fn write_acl_file_atomic(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    struct TempFileGuard {
        path: PathBuf,
        armed: bool,
    }

    impl Drop for TempFileGuard {
        fn drop(&mut self) {
            if self.armed {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }

    let existing_perms = match std::fs::metadata(path) {
        Ok(meta) => Some(meta.permissions()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };

    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp_path = PathBuf::from(tmp_os);
    let _ = std::fs::remove_file(&tmp_path);

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&tmp_path)?;
    let mut guard = TempFileGuard {
        path: tmp_path,
        armed: true,
    };

    file.write_all(contents)?;
    if let Some(perms) = existing_perms {
        file.set_permissions(perms)?;
    }
    file.sync_all()?;
    drop(file);

    std::fs::rename(&guard.path, path)?;
    guard.armed = false;

    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        let dir = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Ok(dir_file) = std::fs::File::open(dir) {
            let _ = dir_file.sync_all();
        }
    }

    Ok(())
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
        // SET has WRITE category — should be denied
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
        // these commands used to skip the key check entirely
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

        let entries = acl.read().unwrap().log_entries(None);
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
        let all = acl.read().unwrap().log_entries(None);
        assert_eq!(all.len(), ACL_LOG_MAX_ENTRIES);
        assert_eq!(all[0].object, "secret:139");

        let top5 = acl.read().unwrap().log_entries(Some(5));
        assert_eq!(top5.len(), 5);

        assert!(acl.reset_log());
        assert_eq!(acl.generation(), gen0);
        assert!(acl.read().unwrap().log_entries(None).is_empty());
    }

    #[test]
    fn acl_save_and_load_round_trip_and_epoch_bump() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("users.acl");

        let acl = Acl::new(AclState::new(None));
        acl.modify(|s| {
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
            .unwrap();
        });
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
}
