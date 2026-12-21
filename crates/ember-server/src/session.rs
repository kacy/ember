//! Per-connection authentication and ACL session state.

use std::sync::Arc;

use ember_protocol::types::Frame;
use ember_protocol::Command;

use crate::acl::AclUser;
use crate::metrics::on_auth_failure;
use crate::server::ServerContext;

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
}
