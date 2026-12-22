//! Per-connection authentication and ACL session state.

#[cfg(feature = "grpc")]
use std::net::SocketAddr;
use std::sync::Arc;

use ember_protocol::types::Frame;
use ember_protocol::Command;

use crate::acl::{AclDenialReason, AclUser};
use crate::metrics::on_auth_failure;
use crate::server::ServerContext;

/// Peer address carried on [`AclAuditContext`] without heap allocation on the
/// allowed fast path.
#[derive(Clone, Copy)]
pub(crate) enum PeerAddr<'a> {
    /// Pre-formatted peer address string cached per RESP connection.
    Str(&'a str),
    /// Optional socket address from a gRPC request, formatted only on denial.
    #[cfg(feature = "grpc")]
    Socket(Option<SocketAddr>),
}

/// Lightweight stack-only metadata passed to audited ACL checks.
/// Zero allocations on the allowed fast path; client info is only formatted
/// when an auth failure or permission denial actually occurs.
#[derive(Clone, Copy)]
pub(crate) struct AclAuditContext<'a> {
    pub ctx: &'a ServerContext,
    pub context: &'static str,
    pub client_id: u64,
    pub peer_addr: PeerAddr<'a>,
}

#[cold]
#[inline(never)]
fn record_acl_denial(
    audit: AclAuditContext<'_>,
    reason: AclDenialReason,
    object: String,
    username: &str,
) {
    #[cfg(feature = "grpc")]
    let peer_owned: String;
    #[cfg(feature = "grpc")]
    let peer_addr = match audit.peer_addr {
        PeerAddr::Str(s) => s,
        PeerAddr::Socket(Some(addr)) => {
            peer_owned = addr.to_string();
            &peer_owned
        }
        PeerAddr::Socket(None) => "",
    };
    #[cfg(not(feature = "grpc"))]
    let PeerAddr::Str(peer_addr) = audit.peer_addr;
    let client_info = audit
        .ctx
        .format_client_info(audit.client_id, peer_addr, username);
    audit.ctx.acl.record_log(
        reason,
        audit.context,
        object,
        username.to_owned(),
        client_info,
    );
}

/// Checks whether a raw frame is one of the named commands, compared
/// without case. Lets the connection loop route special commands before
/// parsing the whole frame.
pub(crate) fn is_command_frame(frame: &Frame, names: &[&[u8]]) -> bool {
    let Frame::Array(parts) = frame else {
        return false;
    };
    let Some(Frame::Bulk(name)) = parts.first() else {
        return false;
    };
    names.iter().any(|n| name.eq_ignore_ascii_case(n))
}

/// Checks if a raw frame is an AUTH command (before full parsing).
///
/// Peeks at the first bulk element to avoid a full `Command::from_frame`
/// round-trip on unauthenticated connections.
pub(crate) fn is_auth_frame(frame: &Frame) -> bool {
    is_command_frame(frame, &[b"AUTH"])
}

/// Checks if a raw frame represents a command allowed before authentication.
///
/// Per Redis semantics, only AUTH, PING, ECHO, and QUIT are permitted
/// on unauthenticated connections.
pub(crate) fn is_allowed_before_auth(frame: &Frame) -> bool {
    is_command_frame(frame, &[b"AUTH", b"PING", b"ECHO", b"QUIT"])
}

/// Who a connection is authenticated as.
///
/// Holds a copy of the connection's ACL user so permission checks need no
/// lock. [`refresh`](Self::refresh) reloads that copy when ACL SETUSER or
/// DELUSER has changed the users since it was taken.
#[derive(Clone)]
pub(crate) struct Session {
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
    /// does. Records `WRONGPASS` failures in `ACL LOG` using `audit`.
    pub fn login_audited(
        username: &str,
        password: &str,
        audit: AclAuditContext<'_>,
    ) -> Result<Self, String> {
        if let Some(err) = crate::validation::validate_auth_credentials(Some(username), password) {
            return Err(err);
        }
        let generation = audit.ctx.acl.generation();
        match crate::acl::authenticate(&audit.ctx.acl, username, password) {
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
                    record_acl_denial(audit, AclDenialReason::Auth, "AUTH".into(), username);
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

    /// Handles an AUTH frame with `ACL LOG` auditing on auth failure.
    ///
    /// On success the session switches to the user that authenticated, so AUTH
    /// on an authenticated connection changes its permissions. Returns the
    /// reply and whether AUTH succeeded.
    pub fn auth_audited(&mut self, frame: Frame, audit: AclAuditContext<'_>) -> (Frame, bool) {
        let cmd = match Command::from_frame(frame) {
            Ok(cmd) => cmd,
            Err(e) => return (Frame::Error(format!("ERR {e}")), false),
        };
        if let Some(err) = crate::validation::validate_command_sizes(&cmd, &audit.ctx.limits) {
            return (err, false);
        }
        let (username, password) = match cmd {
            Command::Auth { username, password } => {
                (username.unwrap_or_else(|| "default".into()), password)
            }
            _ => return (Frame::Error("ERR expected AUTH command".into()), false),
        };
        match Self::login_audited(&username, &password, audit) {
            Ok(session) => {
                *self = session;
                (Frame::Simple("OK".into()), true)
            }
            Err(msg) => (Frame::Error(msg), false),
        }
    }

    /// Reloads the user if the ACL users changed since it was loaded. A
    /// user that was deleted, switched off, or had its credentials rotated
    /// (including by `ACL LOAD`) leaves the session unauthenticated so its
    /// next command gets `NOAUTH`.
    ///
    /// Exception: if the user remains `enabled && nopass` across a reload,
    /// existing sessions adopt the refreshed user and its new rules instead of
    /// getting trapped in `NOAUTH` (for `default`, `AUTH` rejects passwordless
    /// logins; for non-`default` `nopass` users, no password is required).
    pub fn refresh(&mut self, ctx: &ServerContext) {
        let generation = ctx.acl.generation();
        if generation == self.generation {
            return;
        }
        self.generation = generation;
        self.users_changed = true;
        if self.user.is_some() {
            let refreshed = ctx.acl.read().ok().and_then(|state| {
                state.get_user(&self.username).and_then(|user| {
                    if user.enabled
                        && (user.credential_epoch == self.credential_epoch || user.nopass)
                    {
                        Some((user.credential_epoch, Arc::new(user.clone())))
                    } else {
                        None
                    }
                })
            });
            match refreshed {
                Some((epoch, user)) => {
                    self.credential_epoch = epoch;
                    self.user = Some(user);
                }
                None => {
                    self.user = None;
                }
            }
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

    /// Resolves the active restricted user for `cmd`, returning `Ok(None)` on
    /// the zero-allocation fast path (unauthenticated allowlist or unrestricted
    /// user), `Ok(Some(user))` when detailed ACL checks are required, or
    /// `Err(NOAUTH)` when unauthenticated and not allowlisted.
    fn resolve_restricted_user(&self, cmd: &Command) -> Result<Option<&AclUser>, Frame> {
        let Some(user) = self.user.as_ref() else {
            // Without a user, only commands allowed before AUTH may run.
            return match cmd {
                Command::Ping(_) | Command::Echo(_) | Command::Quit | Command::Auth { .. } => {
                    Ok(None)
                }
                _ => Err(Frame::Error("NOAUTH Authentication required.".into())),
            };
        };
        if user.allcommands && user.allkeys && user.allchannels {
            return Ok(None);
        }
        Ok(Some(user))
    }

    /// Returns the error to send if this session's user may not run `cmd`,
    /// recording command/key/channel denials in `ACL LOG`.
    ///
    /// Fast path: unrestricted users return `None` with zero allocations.
    pub(crate) fn check_audited(&self, cmd: &Command, audit: AclAuditContext<'_>) -> Option<Frame> {
        let user = match self.resolve_restricted_user(cmd) {
            Ok(Some(user)) => user,
            Ok(None) => return None,
            Err(err) => return Some(err),
        };
        let denial =
            crate::acl::check_permission_detail(user, cmd, cmd.acl_name(), cmd.acl_categories())?;
        on_auth_failure("acl_deny");
        record_acl_denial(audit, denial.reason, denial.object, &self.username);
        Some(denial.frame)
    }

    /// Returns the error to send if this session's user may not run `cmd`
    /// without recording to `ACL LOG` (used for background subscription/monitor rechecks).
    pub(crate) fn check(&self, cmd: &Command) -> Option<Frame> {
        let user = match self.resolve_restricted_user(cmd) {
            Ok(Some(user)) => user,
            Ok(None) => return None,
            Err(err) => return Some(err),
        };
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

    /// Parses `frame` and checks it with [`check_audited`](Self::check_audited),
    /// returning the parsed [`Command`] on success or an error [`Frame`] on
    /// parse/ACL failure.
    pub fn parse_and_check_audited(
        &self,
        frame: Frame,
        audit: AclAuditContext<'_>,
    ) -> Result<Command, Frame> {
        let cmd = Command::from_frame(frame).map_err(|e| Frame::Error(format!("ERR {e}")))?;
        if let Some(err) = self.check_audited(&cmd, audit) {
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

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn refresh_preserves_non_default_nopass_user_across_acl_load() {
        let dir = tempfile::tempdir().unwrap();
        let acl_path = dir.path().join("users.acl");
        std::fs::write(
            &acl_path,
            "user default on >admin ~* &* +@all\n\
             user open_reader on nopass ~pub:* -@all +get\n\
             user pw_reader on >rpass ~pub:* -@all +get\n",
        )
        .unwrap();

        let mut state = crate::acl::AclState::new(None);
        state
            .load_file(&std::fs::read_to_string(&acl_path).unwrap())
            .unwrap();
        let acl = Arc::new(crate::acl::Acl::new(state));
        let ctx = ServerContext::test_default(Arc::clone(&acl));
        let audit = AclAuditContext {
            ctx: &ctx,
            context: "toplevel",
            client_id: 1,
            peer_addr: PeerAddr::Str("127.0.0.1:1234"),
        };

        let mut open_session = Session::login_audited("open_reader", "", audit).unwrap();
        let mut pw_session = Session::login_audited("pw_reader", "rpass", audit).unwrap();
        assert!(open_session.is_authenticated());
        assert!(open_session.allows_key("pub:1"));
        assert!(!open_session.allows_key("priv:1"));
        assert!(pw_session.is_authenticated());

        // Reload ACL file with updated key patterns for open_reader (still enabled && nopass).
        std::fs::write(
            &acl_path,
            "user default on >admin ~* &* +@all\n\
             user open_reader on nopass ~all:* -@all +get\n\
             user pw_reader on >rpass ~all:* -@all +get\n",
        )
        .unwrap();
        crate::acl::load_from_file(&acl, &acl_path).unwrap();

        // Non-default nopass user stays authenticated and adopts the refreshed key patterns.
        open_session.refresh(&ctx);
        assert!(open_session.is_authenticated());
        assert!(open_session.allows_key("all:1"));
        assert!(!open_session.allows_key("pub:1"));

        // Password-protected user is still revoked on ACL LOAD.
        pw_session.refresh(&ctx);
        assert!(!pw_session.is_authenticated());

        // Adding a password to open_reader clears nopass and revokes its active session.
        std::fs::write(
            &acl_path,
            "user default on >admin ~* &* +@all\n\
             user open_reader on >nowsecret ~all:* -@all +get\n",
        )
        .unwrap();
        crate::acl::load_from_file(&acl, &acl_path).unwrap();
        open_session.refresh(&ctx);
        assert!(!open_session.is_authenticated());
    }

    #[test]
    fn auth_audited_rejects_oversized_credentials_without_logging() {
        use crate::validation::{MAX_AUTH_PASSWORD_LEN, MAX_AUTH_USERNAME_LEN};
        use bytes::Bytes;

        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(Some(
            "secret",
        ))));
        let ctx = ServerContext::test_default(Arc::clone(&acl));
        let audit = AclAuditContext {
            ctx: &ctx,
            context: "toplevel",
            client_id: 1,
            peer_addr: PeerAddr::Str("127.0.0.1:1234"),
        };

        let mut session = Session::new(&ctx);
        let big_user_frame = Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"AUTH")),
            Frame::Bulk(Bytes::from("u".repeat(MAX_AUTH_USERNAME_LEN + 1))),
            Frame::Bulk(Bytes::from_static(b"secret")),
        ]);
        let (reply, ok) = session.auth_audited(big_user_frame, audit);
        assert!(!ok);
        assert!(matches!(reply, Frame::Error(ref msg) if msg.contains("username length")));
        assert!(acl.log_entries(None).is_empty());

        let big_pass_frame = Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"AUTH")),
            Frame::Bulk(Bytes::from("p".repeat(MAX_AUTH_PASSWORD_LEN + 1))),
        ]);
        let (reply, ok) = session.auth_audited(big_pass_frame, audit);
        assert!(!ok);
        assert!(matches!(reply, Frame::Error(ref msg) if msg.contains("password length")));
        assert!(acl.log_entries(None).is_empty());
    }
}
