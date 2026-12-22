//! gRPC service implementation for ember.
//!
//! Implements the `EmberCache` tonic service. Each handler turns its proto
//! request into a [`Command`] and runs it through the same path as a RESP
//! command, so ACLs, cluster checks, persistence, replication and keyspace
//! notifications behave the same for both protocols. [`reply`] maps the
//! RESP reply back to the proto response.

// tonic's Status is large, and it is the error type every handler returns
#![allow(clippy::result_large_err)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use ember_core::Engine;
use ember_protocol::{Command, Frame};
use tokio_stream::wrappers::ReceiverStream;
use tonic::service::interceptor::InterceptedService;
use tonic::{Request, Response, Status, Streaming};

use crate::connection::exec::ExecCtx;
use crate::pubsub::PubSubManager;
use crate::server::ServerContext;
use crate::session::{AclAuditContext, PeerAddr, Session};
use crate::slowlog::SlowLog;

pub mod proto {
    tonic::include_proto!("ember.v1");
}

mod hashes;
mod keyspace;
pub(crate) mod listener;
mod lists;
mod pubsub;
mod reply;
mod server;
mod sets;
mod sorted_sets;
mod strings;
mod vector;

use proto::ember_cache_server::EmberCache;

/// The gRPC service backed by the sharded engine.
pub struct EmberService {
    engine: Engine,
    ctx: Arc<ServerContext>,
    slow_log: Arc<SlowLog>,
    pubsub: Arc<PubSubManager>,
}

impl EmberService {
    pub fn new(
        engine: Engine,
        ctx: Arc<ServerContext>,
        slow_log: Arc<SlowLog>,
        pubsub: Arc<PubSubManager>,
    ) -> Self {
        Self {
            engine,
            ctx,
            slow_log,
            pubsub,
        }
    }

    /// Builds this service into a tonic router behind [`AuthInterceptor`].
    pub fn into_service(
        self,
    ) -> InterceptedService<proto::ember_cache_server::EmberCacheServer<Self>, AuthInterceptor>
    {
        let interceptor = AuthInterceptor::new(Arc::clone(&self.ctx));
        let svc = proto::ember_cache_server::EmberCacheServer::new(self)
            .max_decoding_message_size(4 * 1024 * 1024) // 4 MB
            .max_encoding_message_size(4 * 1024 * 1024);
        InterceptedService::new(svc, interceptor)
    }

    /// Runs `cmd` as the caller in `session`, through the same checks and
    /// execution path as a RESP command: size limits, ACL, cluster slot and
    /// replica checks, keyspace notifications, metrics and the slowlog. An
    /// error reply becomes a gRPC status.
    pub(super) async fn run(
        &self,
        session: &Session,
        peer: Option<SocketAddr>,
        cmd: Command,
    ) -> Result<Frame, Status> {
        let cx = ExecCtx {
            engine: &self.engine,
            ctx: &self.ctx,
            slow_log: &self.slow_log,
            pubsub: &self.pubsub,
            session,
        };
        let audit = AclAuditContext {
            ctx: &self.ctx,
            context: "grpc",
            client_id: 0,
            peer_addr: PeerAddr::Socket(peer),
        };
        let frame =
            crate::connection::dispatch::run_command(cmd, &cx, &mut false, 0, session, audit).await;
        match frame {
            Frame::Error(msg) => Err(error_status(msg)),
            frame => Ok(frame),
        }
    }

    /// Runs the command `to_cmd` builds from the request, as the caller
    /// the interceptor logged in.
    pub(super) async fn call<T>(
        &self,
        request: Request<T>,
        to_cmd: impl FnOnce(T) -> Command,
    ) -> Result<Frame, Status> {
        self.try_call(request, |req| Ok(to_cmd(req))).await
    }

    /// Like [`call`](Self::call), for requests that can fail validation.
    pub(super) async fn try_call<T>(
        &self,
        request: Request<T>,
        to_cmd: impl FnOnce(T) -> Result<Command, Status>,
    ) -> Result<Frame, Status> {
        let session = session_of(&request);
        let peer = request.remote_addr();
        let cmd = to_cmd(request.into_inner())?;
        self.run(&session, peer, cmd).await
    }

    /// Checks that the caller may run `cmd`, for handlers that answer from
    /// server state instead of running the command.
    pub(super) fn authorize<T>(&self, request: &Request<T>, cmd: &Command) -> Result<(), Status> {
        let audit = AclAuditContext {
            ctx: &self.ctx,
            context: "grpc",
            client_id: 0,
            peer_addr: PeerAddr::Socket(request.remote_addr()),
        };
        match session_of(request).check_audited(cmd, audit) {
            Some(Frame::Error(msg)) => Err(error_status(msg)),
            Some(other) => Err(Status::internal(format!("unexpected reply: {other:?}"))),
            None => Ok(()),
        }
    }
}

/// Maximum time a streaming RPC waits to enqueue its shutdown status when the
/// outbound channel is full before closing the stream.
const SHUTDOWN_STATUS_SEND_TIMEOUT: Duration = Duration::from_millis(250);

/// Attempts to deliver `Status::unavailable("server shutting down")` on a
/// streaming RPC's outbound channel, bounded by both phase-2 shard shutdown
/// and [`SHUTDOWN_STATUS_SEND_TIMEOUT`] so slow or wedged clients cannot stall
/// graceful shutdown.
pub(super) async fn send_shutdown_status<T>(
    tx: &tokio::sync::mpsc::Sender<Result<T, Status>>,
    ctx: &ServerContext,
) {
    let send = tx.send(Err(Status::unavailable("server shutting down")));
    tokio::select! {
        biased;
        _ = ctx.wait_shard_shutdown() => {}
        _ = tokio::time::timeout(SHUTDOWN_STATUS_SEND_TIMEOUT, send) => {}
    }
}

/// Window over which per-peer gRPC auth failures are counted.
const GRPC_AUTH_FAILURE_WINDOW: Duration = Duration::from_secs(60);

/// Maximum distinct peer IPs tracked in the gRPC auth failure table.
const MAX_TRACKED_AUTH_PEERS: usize = 10_000;

/// Tracks per-peer gRPC authentication failures within a rolling window.
#[derive(Clone, Default)]
struct AuthFailureTracker {
    entries: Arc<DashMap<IpAddr, (u32, Instant)>>,
}

impl AuthFailureTracker {
    /// Returns `Err(ResourceExhausted)` if `peer` is currently locked out.
    fn check_lockout(&self, peer: IpAddr, max_failures: u32, now: Instant) -> Result<(), Status> {
        if max_failures == 0 {
            return Ok(());
        }
        let expired = if let Some(entry) = self.entries.get(&peer) {
            let (count, window_start) = *entry;
            if now.duration_since(window_start) < GRPC_AUTH_FAILURE_WINDOW {
                if count >= max_failures {
                    return Err(Status::resource_exhausted(
                        "too many authentication failures; try again later",
                    ));
                }
                false
            } else {
                true
            }
        } else {
            false
        };
        if expired {
            self.entries.remove_if(&peer, |_, (_, start)| {
                now.duration_since(*start) >= GRPC_AUTH_FAILURE_WINDOW
            });
        }
        Ok(())
    }

    /// Clears recorded failures for `peer` after a successful login.
    fn record_success(&self, peer: IpAddr) {
        self.entries.remove(&peer);
    }

    /// Records a failed auth attempt for `peer` and returns `Err(ResourceExhausted)`
    /// once `max_failures` is reached (or the tracking table is saturated).
    fn record_failure(&self, peer: IpAddr, max_failures: u32, now: Instant) -> Option<Status> {
        if max_failures == 0 {
            return None;
        }
        if self.entries.len() >= MAX_TRACKED_AUTH_PEERS && !self.entries.contains_key(&peer) {
            self.entries
                .retain(|_, (_, start)| now.duration_since(*start) < GRPC_AUTH_FAILURE_WINDOW);
            if self.entries.len() >= MAX_TRACKED_AUTH_PEERS {
                return Some(Status::resource_exhausted(
                    "too many authentication failures; try again later",
                ));
            }
        }
        let mut entry = self.entries.entry(peer).or_insert((0, now));
        if now.duration_since(entry.1) >= GRPC_AUTH_FAILURE_WINDOW {
            *entry = (1, now);
        } else {
            entry.0 = entry.0.saturating_add(1);
        }
        let count = entry.0;
        drop(entry);
        (count >= max_failures).then(|| {
            Status::resource_exhausted("too many authentication failures; try again later")
        })
    }
}

/// gRPC authentication interceptor.
///
/// Logs each request in as an ACL user, the way AUTH does on a RESP
/// connection, and stores the [`Session`] in the request's extensions for
/// [`EmberService::run`]. The `authorization` metadata header carries the
/// password, and the optional `username` header names the user (`default`
/// when absent). When `default` needs no password, a request without
/// `username` or `authorization` headers runs as `default`.
#[derive(Clone)]
pub struct AuthInterceptor {
    ctx: Arc<ServerContext>,
    failures: AuthFailureTracker,
}

impl AuthInterceptor {
    fn new(ctx: Arc<ServerContext>) -> Self {
        Self {
            ctx,
            failures: AuthFailureTracker::default(),
        }
    }
}

impl tonic::service::Interceptor for AuthInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        // the same protected mode the RESP listeners apply
        let peer = req.remote_addr().map(|addr| addr.ip());
        if crate::server::is_protected_mode_violation(&self.ctx, peer) {
            return Err(Status::permission_denied(
                "protected mode: no password is set, so only loopback clients may connect",
            ));
        }

        let peer_key = peer.unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        let max_failures = self.ctx.limits.max_auth_failures;
        let now = Instant::now();
        self.failures.check_lockout(peer_key, max_failures, now)?;

        let audit = AclAuditContext {
            ctx: &self.ctx,
            context: "grpc",
            client_id: 0,
            peer_addr: PeerAddr::Socket(req.remote_addr()),
        };
        let header = |name| req.metadata().get(name).and_then(|v| v.to_str().ok());
        let auth_result = match (header("username"), header("authorization")) {
            (None, None) => {
                // Only check open default-user access when no auth headers were sent.
                let open = Session::new(&self.ctx);
                if open.is_authenticated() {
                    Ok(open)
                } else {
                    Err(Status::unauthenticated("authentication required"))
                }
            }
            (None, Some(password)) => {
                Session::login_audited("default", password, audit).map_err(Status::unauthenticated)
            }
            (Some(username), password) => {
                Session::login_audited(username, password.unwrap_or(""), audit)
                    .map_err(Status::unauthenticated)
            }
        };

        let session = match auth_result {
            Ok(session) => {
                self.failures.record_success(peer_key);
                session
            }
            Err(status) => {
                if let Some(lockout) = self.failures.record_failure(peer_key, max_failures, now) {
                    return Err(lockout);
                }
                return Err(status);
            }
        };
        req.extensions_mut().insert(session);
        Ok(req)
    }
}

/// Returns the session the interceptor stored on `req`. A request that
/// did not pass through the interceptor gets an unauthenticated session,
/// whose commands fail with NOAUTH.
pub(super) fn session_of<T>(req: &Request<T>) -> Session {
    req.extensions()
        .get::<Session>()
        .cloned()
        .unwrap_or_else(Session::anonymous)
}

/// Maps an error reply from command execution to a gRPC status. The
/// message keeps the full Redis error text.
pub(super) fn error_status(msg: String) -> Status {
    let code = msg.split_whitespace().next().unwrap_or_default();
    match code {
        "NOAUTH" | "WRONGPASS" => Status::unauthenticated(msg),
        "NOPERM" => Status::permission_denied(msg),
        "OOM" => Status::resource_exhausted(msg),
        "CLUSTERDOWN" | "TRYAGAIN" | "LOADING" => Status::unavailable(msg),
        "WRONGTYPE" | "MOVED" | "ASK" | "READONLY" | "CROSSSLOT" => {
            Status::failed_precondition(msg)
        }
        _ if msg.starts_with("ERR no such key") => Status::not_found(msg),
        _ if msg.starts_with("ERR unknown command") => Status::unimplemented(msg),
        _ => Status::invalid_argument(msg),
    }
}

/// Rejects an empty key list, which the RESP parser would refuse for
/// having too few arguments.
pub(super) fn non_empty(keys: Vec<String>) -> Result<Vec<String>, Status> {
    if keys.is_empty() {
        return Err(Status::invalid_argument("at least one key required"));
    }
    Ok(keys)
}

/// Generates the `#[tonic::async_trait] impl EmberCache for EmberService`
/// delegation methods without repeating 100+ identical forwarders.
macro_rules! delegate_rpcs {
    (
        unary {
            $( $method:ident : $req:ident => $resp:ident => $module:ident ),* $(,)?
        }
        streaming {
            $( type $stream_ty:ident = $stream_expr:ty;
               $smethod:ident : $sreq:ty => $sresp:ty => $smodule:ident; )*
        }
    ) => {
        #[tonic::async_trait]
        impl EmberCache for EmberService {
            $(
                async fn $method(
                    &self,
                    request: Request<proto::$req>,
                ) -> Result<Response<proto::$resp>, Status> {
                    $module::$method(self, request).await
                }
            )*
            $(
                type $stream_ty = $stream_expr;

                async fn $smethod(
                    &self,
                    request: Request<$sreq>,
                ) -> Result<Response<$sresp>, Status> {
                    $smodule::$smethod(self, request).await
                }
            )*
        }
    };
}

delegate_rpcs! {
    unary {
        // strings & bitmaps
        get: GetRequest => GetResponse => strings,
        set: SetRequest => SetResponse => strings,
        m_get: MGetRequest => MGetResponse => strings,
        m_set: MSetRequest => MSetResponse => strings,
        msetnx: MsetnxRequest => BoolResponse => strings,
        incr: IncrRequest => IntResponse => strings,
        decr: DecrRequest => IntResponse => strings,
        incr_by: IncrByRequest => IntResponse => strings,
        decr_by: DecrByRequest => IntResponse => strings,
        incr_by_float: IncrByFloatRequest => FloatResponse => strings,
        append: AppendRequest => IntResponse => strings,
        strlen: StrlenRequest => IntResponse => strings,
        get_del: GetDelRequest => GetResponse => strings,
        get_ex: GetExRequest => GetResponse => strings,
        getset: GetsetRequest => GetResponse => strings,
        get_range: GetRangeRequest => GetResponse => strings,
        set_range: SetRangeRequest => IntResponse => strings,
        getbit: GetbitRequest => IntResponse => strings,
        setbit: SetbitRequest => IntResponse => strings,
        bitcount: BitcountRequest => IntResponse => strings,
        bitpos: BitposRequest => IntResponse => strings,
        bitop: BitopRequest => IntResponse => strings,

        // keys
        del: DelRequest => DelResponse => keyspace,
        unlink: UnlinkRequest => DelResponse => keyspace,
        exists: ExistsRequest => IntResponse => keyspace,
        touch: TouchRequest => IntResponse => keyspace,
        expire: ExpireRequest => BoolResponse => keyspace,
        p_expire: PExpireRequest => BoolResponse => keyspace,
        expireat: ExpireatRequest => BoolResponse => keyspace,
        pexpireat: PexpireatRequest => BoolResponse => keyspace,
        persist: PersistRequest => BoolResponse => keyspace,
        ttl: TtlRequest => TtlResponse => keyspace,
        p_ttl: PTtlRequest => TtlResponse => keyspace,
        expiretime: ExpiretimeRequest => IntResponse => keyspace,
        pexpiretime: PexpiretimeRequest => IntResponse => keyspace,
        r#type: TypeRequest => TypeResponse => keyspace,
        keys: KeysRequest => KeysResponse => keyspace,
        rename: RenameRequest => StatusResponse => keyspace,
        copy: CopyRequest => BoolResponse => keyspace,
        scan: ScanRequest => ScanResponse => keyspace,
        random_key: RandomKeyRequest => GetResponse => keyspace,

        // lists
        l_push: LPushRequest => IntResponse => lists,
        r_push: RPushRequest => IntResponse => lists,
        l_pop: LPopRequest => GetResponse => lists,
        r_pop: RPopRequest => GetResponse => lists,
        l_range: LRangeRequest => ArrayResponse => lists,
        l_len: LLenRequest => IntResponse => lists,
        l_index: LIndexRequest => GetResponse => lists,
        l_set: LSetRequest => StatusResponse => lists,
        l_trim: LTrimRequest => StatusResponse => lists,
        l_insert: LInsertRequest => IntResponse => lists,
        l_rem: LRemRequest => IntResponse => lists,
        l_pos: LPosRequest => OptionalIntResponse => lists,
        l_move: LMoveRequest => GetResponse => lists,
        lmpop: LmpopRequest => LmpopResponse => lists,

        // hashes
        h_set: HSetRequest => IntResponse => hashes,
        h_get: HGetRequest => GetResponse => hashes,
        h_get_all: HGetAllRequest => HashResponse => hashes,
        h_del: HDelRequest => IntResponse => hashes,
        h_exists: HExistsRequest => BoolResponse => hashes,
        h_len: HLenRequest => IntResponse => hashes,
        h_incr_by: HIncrByRequest => IntResponse => hashes,
        h_keys: HKeysRequest => KeysResponse => hashes,
        h_vals: HValsRequest => ArrayResponse => hashes,
        hm_get: HmGetRequest => OptionalArrayResponse => hashes,
        h_scan: HScanRequest => HScanResponse => hashes,
        hrandfield: HrandfieldRequest => ArrayResponse => hashes,

        // sets
        s_add: SAddRequest => IntResponse => sets,
        s_rem: SRemRequest => IntResponse => sets,
        s_members: SMembersRequest => KeysResponse => sets,
        s_is_member: SIsMemberRequest => BoolResponse => sets,
        s_card: SCardRequest => IntResponse => sets,
        s_union: SUnionRequest => KeysResponse => sets,
        s_inter: SInterRequest => KeysResponse => sets,
        s_diff: SDiffRequest => KeysResponse => sets,
        s_union_store: SUnionStoreRequest => IntResponse => sets,
        s_inter_store: SInterStoreRequest => IntResponse => sets,
        s_diff_store: SDiffStoreRequest => IntResponse => sets,
        s_rand_member: SRandMemberRequest => ArrayResponse => sets,
        s_pop: SPopRequest => ArrayResponse => sets,
        s_mis_member: SMisMemberRequest => BoolArrayResponse => sets,
        s_scan: SScanRequest => SScanResponse => sets,
        smove: SmoveRequest => BoolResponse => sets,
        sintercard: SintercardRequest => IntResponse => sets,

        // sorted sets
        z_add: ZAddRequest => IntResponse => sorted_sets,
        z_rem: ZRemRequest => IntResponse => sorted_sets,
        z_score: ZScoreRequest => OptionalFloatResponse => sorted_sets,
        z_rank: ZRankRequest => OptionalIntResponse => sorted_sets,
        z_rev_rank: ZRevRankRequest => OptionalIntResponse => sorted_sets,
        z_card: ZCardRequest => IntResponse => sorted_sets,
        z_range: ZRangeRequest => ZRangeResponse => sorted_sets,
        z_rev_range: ZRevRangeRequest => ZRangeResponse => sorted_sets,
        z_count: ZCountRequest => IntResponse => sorted_sets,
        z_incr_by: ZIncrByRequest => FloatResponse => sorted_sets,
        z_range_by_score: ZRangeByScoreRequest => ZRangeResponse => sorted_sets,
        z_rev_range_by_score: ZRevRangeByScoreRequest => ZRangeResponse => sorted_sets,
        z_pop_min: ZPopMinRequest => ZRangeResponse => sorted_sets,
        z_pop_max: ZPopMaxRequest => ZRangeResponse => sorted_sets,
        z_diff: ZDiffRequest => ZRangeResponse => sorted_sets,
        z_inter: ZInterRequest => ZRangeResponse => sorted_sets,
        z_union: ZUnionRequest => ZRangeResponse => sorted_sets,
        z_scan: ZScanRequest => ZScanResponse => sorted_sets,
        zmpop: ZmpopRequest => ZmpopResponse => sorted_sets,
        zrandmember: ZrandmemberRequest => ArrayResponse => sorted_sets,

        // vectors
        v_add: VAddRequest => BoolResponse => vector,
        v_add_batch: VAddBatchRequest => IntResponse => vector,
        v_sim: VSimRequest => VSimResponse => vector,
        v_rem: VRemRequest => BoolResponse => vector,
        v_get: VGetRequest => VGetResponse => vector,
        v_card: VCardRequest => IntResponse => vector,
        v_dim: VDimRequest => IntResponse => vector,
        v_info: VInfoRequest => VInfoResponse => vector,

        // server & slowlog
        ping: PingRequest => PingResponse => server,
        echo: EchoRequest => EchoResponse => server,
        flush_db: FlushDbRequest => StatusResponse => server,
        db_size: DbSizeRequest => IntResponse => server,
        info: InfoRequest => InfoResponse => server,
        bg_save: BgSaveRequest => StatusResponse => server,
        bg_rewrite_aof: BgRewriteAofRequest => StatusResponse => server,
        slow_log_get: SlowLogGetRequest => SlowLogGetResponse => server,
        slow_log_len: SlowLogLenRequest => IntResponse => server,
        slow_log_reset: SlowLogResetRequest => StatusResponse => server,
        time: TimeRequest => TimeResponse => server,
        last_save: LastSaveRequest => IntResponse => server,

        // pub/sub (unary)
        publish: PublishRequest => IntResponse => pubsub,
        pub_sub_channels: PubSubChannelsRequest => KeysResponse => pubsub,
        pub_sub_num_sub: PubSubNumSubRequest => PubSubNumSubResponse => pubsub,
        pub_sub_num_pat: PubSubNumPatRequest => IntResponse => pubsub,
    }
    streaming {
        type SubscribeStream = ReceiverStream<Result<proto::SubscribeEvent, Status>>;
        subscribe: proto::SubscribeRequest => Self::SubscribeStream => pubsub;

        type PipelineStream = ReceiverStream<Result<proto::PipelineResponse, Status>>;
        pipeline: Streaming<proto::PipelineRequest> => Self::PipelineStream => server;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_failure_tracker_locks_out_and_recovers_after_window() {
        let tracker = AuthFailureTracker::default();
        let peer: IpAddr = "10.0.0.42".parse().unwrap();
        let t0 = Instant::now();

        assert!(tracker.check_lockout(peer, 3, t0).is_ok());
        assert!(tracker.record_failure(peer, 3, t0).is_none());
        assert!(tracker.record_failure(peer, 3, t0).is_none());
        // 3rd failure hits max_failures and returns ResourceExhausted
        let lockout = tracker.record_failure(peer, 3, t0).unwrap();
        assert_eq!(lockout.code(), tonic::Code::ResourceExhausted);

        // Subsequent attempts within the 60s window are rejected before auth
        let err = tracker
            .check_lockout(peer, 3, t0 + Duration::from_secs(30))
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);

        // Once the window expires, the peer is allowed again
        assert!(tracker
            .check_lockout(peer, 3, t0 + GRPC_AUTH_FAILURE_WINDOW)
            .is_ok());
    }

    #[tokio::test]
    async fn run_records_peer_addr_in_acl_log_on_denial() {
        let mut acl_state = crate::acl::AclState::new(None);
        acl_state
            .set_user(
                "reader",
                &[
                    "on".into(),
                    ">secret".into(),
                    "+get".into(),
                    "allkeys".into(),
                ],
            )
            .unwrap();
        let acl = Arc::new(crate::acl::Acl::new(acl_state));
        let ctx = ServerContext::test_default(Arc::clone(&acl));
        let engine = Engine::new(1);
        let slow_log = Arc::new(SlowLog::new(crate::slowlog::SlowLogConfig::default()));
        let pubsub = Arc::new(PubSubManager::new());
        let svc = EmberService::new(engine, Arc::clone(&ctx), slow_log, pubsub);

        let peer: SocketAddr = "10.1.2.3:4567".parse().unwrap();
        let login_audit = AclAuditContext {
            ctx: &ctx,
            context: "grpc",
            client_id: 0,
            peer_addr: PeerAddr::Socket(Some(peer)),
        };
        let session = Session::login_audited("reader", "secret", login_audit).unwrap();

        let status = svc
            .run(
                &session,
                Some(peer),
                Command::Set {
                    key: "k".into(),
                    value: bytes::Bytes::from_static(b"v"),
                    expire: None,
                    nx: false,
                    xx: false,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);

        let entries = acl.log_entries(None);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].context, "grpc");
        assert_eq!(entries[0].username, "reader");
        assert!(
            entries[0].client_info.contains("addr=10.1.2.3:4567"),
            "expected peer addr in ACL LOG client_info, got: {}",
            entries[0].client_info
        );
    }

    #[test]
    fn auth_interceptor_matches_resp_nopass_and_default_password_semantics() {
        use tonic::service::Interceptor;

        let mut acl_state = crate::acl::AclState::new(None);
        acl_state
            .set_user(
                "nopass_user",
                &["on".into(), "nopass".into(), "+get".into(), "~pub:*".into()],
            )
            .unwrap();
        acl_state
            .set_user(
                "pw_user",
                &[
                    "on".into(),
                    ">secret".into(),
                    "+@all".into(),
                    "allkeys".into(),
                ],
            )
            .unwrap();
        let acl = Arc::new(crate::acl::Acl::new(acl_state));
        let ctx = ServerContext::test_default(Arc::clone(&acl));
        let mut interceptor = AuthInterceptor::new(Arc::clone(&ctx));

        let make_req = |user: Option<&str>, pass: Option<&str>| {
            let mut req = Request::new(());
            if let Some(u) = user {
                req.metadata_mut().insert("username", u.parse().unwrap());
            }
            if let Some(p) = pass {
                req.metadata_mut()
                    .insert("authorization", p.parse().unwrap());
            }
            req
        };

        // 1. (None, None) on open default succeeds as default.
        let req = interceptor.call(make_req(None, None)).unwrap();
        assert_eq!(session_of(&req).username(), "default");

        // 2. (Some("nopass_user"), None) authenticates as nopass_user.
        let req = interceptor
            .call(make_req(Some("nopass_user"), None))
            .unwrap();
        let session = session_of(&req);
        assert_eq!(session.username(), "nopass_user");
        assert!(session.allows_key("pub:1"));
        assert!(!session.allows_key("priv:1"));

        // 3. (Some("pw_user"), None) fails cleanly with Unauthenticated.
        let err = interceptor
            .call(make_req(Some("pw_user"), None))
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(err.message().starts_with("WRONGPASS"), "{err:?}");

        // 4. (None, Some("wrong")) against nopass default is rejected (not silently accepted).
        let err = interceptor.call(make_req(None, Some("wrong"))).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(err.message().contains("no password is set"), "{err:?}");

        // 5. Even after giving default a password, (Some("nopass_user"), None) still succeeds.
        crate::acl::run_admin_command(
            &acl,
            Command::AclSetUser {
                username: "default".into(),
                rules: vec![">admin-pw".into()],
            },
        );
        let req = interceptor
            .call(make_req(Some("nopass_user"), None))
            .unwrap();
        assert_eq!(session_of(&req).username(), "nopass_user");
        let err = interceptor.call(make_req(None, Some("wrong"))).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        let req = interceptor.call(make_req(None, Some("admin-pw"))).unwrap();
        assert_eq!(session_of(&req).username(), "default");
    }
}
