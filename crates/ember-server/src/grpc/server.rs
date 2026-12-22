//! Server administration, slowlog, and pipeline handlers for the gRPC service.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use ember_protocol::Command;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::TcpConnectInfo;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::session::Session;

use super::proto::ember_cache_server::EmberCache;
use super::{proto, reply, session_of, EmberService};

pub(super) async fn ping(
    svc: &EmberService,
    request: Request<proto::PingRequest>,
) -> Result<Response<proto::PingResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Ping(r.message.map(Bytes::from)))
        .await?;
    Ok(Response::new(proto::PingResponse {
        message: reply::string(frame)?,
    }))
}

pub(super) async fn echo(
    svc: &EmberService,
    request: Request<proto::EchoRequest>,
) -> Result<Response<proto::EchoResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Echo(Bytes::from(r.message)))
        .await?;
    Ok(Response::new(proto::EchoResponse {
        message: reply::string(frame)?,
    }))
}

pub(super) async fn flush_db(
    svc: &EmberService,
    request: Request<proto::FlushDbRequest>,
) -> Result<Response<proto::StatusResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::FlushDb {
            async_mode: r.r#async,
        })
        .await?;
    reply::status_response(frame)
}

pub(super) async fn db_size(
    svc: &EmberService,
    request: Request<proto::DbSizeRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |_| Command::DbSize).await?;
    reply::int_response(frame)
}

pub(super) async fn info(
    svc: &EmberService,
    request: Request<proto::InfoRequest>,
) -> Result<Response<proto::InfoResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Info { section: r.section })
        .await?;
    Ok(Response::new(proto::InfoResponse {
        info: reply::string(frame)?,
    }))
}

pub(super) async fn bg_save(
    svc: &EmberService,
    request: Request<proto::BgSaveRequest>,
) -> Result<Response<proto::StatusResponse>, Status> {
    let frame = svc.call(request, |_| Command::BgSave).await?;
    reply::status_response(frame)
}

pub(super) async fn bg_rewrite_aof(
    svc: &EmberService,
    request: Request<proto::BgRewriteAofRequest>,
) -> Result<Response<proto::StatusResponse>, Status> {
    let frame = svc.call(request, |_| Command::BgRewriteAof).await?;
    reply::status_response(frame)
}

/// Authorizes `SLOWLOG GET`, reads the typed slowlog entries directly, and
/// records command counter + Prometheus latency telemetry.
pub(super) async fn slow_log_get(
    svc: &EmberService,
    request: Request<proto::SlowLogGetRequest>,
) -> Result<Response<proto::SlowLogGetResponse>, Status> {
    let count = request
        .get_ref()
        .count
        .map(|c| reply::to_usize(c, "count"))
        .transpose()?;
    svc.authorize(&request, &Command::SlowLogGet { count })?;

    let start = svc.ctx.metrics_enabled.then(Instant::now);
    let entries = svc.slow_log.get(count);
    svc.ctx.commands_processed.fetch_add(1, Ordering::Relaxed);
    if let Some(start) = start {
        crate::metrics::record_command("slowlog", start.elapsed(), false);
    }

    Ok(Response::new(proto::SlowLogGetResponse {
        entries: entries
            .into_iter()
            .map(|e| {
                let ts = e
                    .timestamp
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                proto::SlowLogEntry {
                    id: e.id,
                    timestamp_unix: ts,
                    duration_micros: u64::try_from(e.duration.as_micros()).unwrap_or(u64::MAX),
                    command: e.command,
                }
            })
            .collect(),
    }))
}

pub(super) async fn slow_log_len(
    svc: &EmberService,
    request: Request<proto::SlowLogLenRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |_| Command::SlowLogLen).await?;
    reply::int_response(frame)
}

pub(super) async fn slow_log_reset(
    svc: &EmberService,
    request: Request<proto::SlowLogResetRequest>,
) -> Result<Response<proto::StatusResponse>, Status> {
    let frame = svc.call(request, |_| Command::SlowLogReset).await?;
    reply::status_response(frame)
}

pub(super) async fn time(
    svc: &EmberService,
    request: Request<proto::TimeRequest>,
) -> Result<Response<proto::TimeResponse>, Status> {
    let frame = svc.call(request, |_| Command::Time).await?;
    let mut parts = reply::items(frame)?.into_iter().map(reply::string);
    let mut next = || -> Result<i64, Status> {
        let text = parts.next().transpose()?.unwrap_or_default();
        text.parse()
            .map_err(|_| Status::internal(format!("bad TIME reply: {text}")))
    };
    Ok(Response::new(proto::TimeResponse {
        seconds: next()?,
        microseconds: next()?,
    }))
}

pub(super) async fn last_save(
    svc: &EmberService,
    request: Request<proto::LastSaveRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |_| Command::LastSave).await?;
    reply::int_response(frame)
}

/// Maps a tonic [`Status`] returned by a pipelined RPC into the proto
/// [`proto::ErrorKind`] enum.
fn status_to_error_kind(status: &Status) -> proto::ErrorKind {
    let prefix = status
        .message()
        .split_whitespace()
        .next()
        .unwrap_or_default();
    match status.code() {
        Code::FailedPrecondition if prefix == "WRONGTYPE" => proto::ErrorKind::WrongType,
        Code::ResourceExhausted if prefix == "OOM" => proto::ErrorKind::OutOfMemory,
        Code::InvalidArgument => proto::ErrorKind::InvalidArgument,
        Code::FailedPrecondition
        | Code::PermissionDenied
        | Code::Unauthenticated
        | Code::Unavailable
        | Code::ResourceExhausted => proto::ErrorKind::Unspecified,
        _ => proto::ErrorKind::Internal,
    }
}

pub(super) async fn pipeline(
    svc: &EmberService,
    request: Request<Streaming<proto::PipelineRequest>>,
) -> Result<Response<ReceiverStream<Result<proto::PipelineResponse, Status>>>, Status> {
    let mut session = session_of(&request);
    let conn_info = request.extensions().get::<TcpConnectInfo>().cloned();
    let mut stream = request.into_inner();
    let engine = svc.engine.clone();
    let ctx = Arc::clone(&svc.ctx);
    let slow_log = Arc::clone(&svc.slow_log);
    let pubsub = Arc::clone(&svc.pubsub);

    let (tx, rx) = tokio::sync::mpsc::channel(256);

    tokio::spawn(async move {
        let svc = EmberService::new(engine, ctx, slow_log, pubsub);
        let shutdown = svc.ctx.wait_shutdown();
        tokio::pin!(shutdown);
        loop {
            let req = tokio::select! {
                biased;
                _ = tx.closed() => break,
                _ = &mut shutdown => {
                    super::send_shutdown_status(&tx, &svc.ctx).await;
                    break;
                }
                msg = stream.message() => match msg {
                    Ok(Some(req)) => req,
                    Ok(None) | Err(_) => break,
                },
            };
            let id = req.id;
            // A stream can outlive a change to its user, so each command
            // sees the user as it is now.
            session.refresh(&svc.ctx);
            let result = handle_pipeline_command(&svc, &session, conn_info.as_ref(), req).await;
            let resp = match result {
                Ok(pr) => pr,
                Err(status) => proto::PipelineResponse {
                    id,
                    result: Some(proto::pipeline_response::Result::Error(
                        proto::ErrorResponse {
                            kind: status_to_error_kind(&status) as i32,
                            message: status.message().to_string(),
                        },
                    )),
                },
            };
            // Deliver the response for any command that was already dispatched
            // before exiting on shutdown; phase-2 shard shutdown bounds a
            // stalled receiver.
            let sent = tokio::select! {
                biased;
                res = tx.send(Ok(resp)) => res.is_ok(),
                _ = svc.ctx.wait_shard_shutdown() => false,
            };
            if !sent {
                break;
            }
        }
    });

    Ok(Response::new(ReceiverStream::new(rx)))
}

/// Dispatches a single pipeline command to the corresponding [`EmberCache`]
/// method and wraps the reply in a [`proto::PipelineResponse`].
macro_rules! pipeline_dispatch {
    ($svc:expr, $session:expr, $conn_info:expr, $id:expr, $cmd:expr, {
        $( $Variant:ident => $method:ident => $Result:ident ),* $(,)?
    }) => {
        match $cmd {
            $(
                proto::pipeline_request::Command::$Variant(r) => {
                    // Each command runs as the stream's caller with its peer info.
                    let mut req = Request::new(r);
                    req.extensions_mut().insert($session.clone());
                    if let Some(info) = $conn_info {
                        req.extensions_mut().insert(info.clone());
                    }
                    let resp = $svc.$method(req).await?;
                    Ok(proto::PipelineResponse {
                        id: $id,
                        result: Some(proto::pipeline_response::Result::$Result(resp.into_inner())),
                    })
                }
            )*
        }
    };
}

async fn handle_pipeline_command(
    svc: &EmberService,
    session: &Session,
    conn_info: Option<&TcpConnectInfo>,
    req: proto::PipelineRequest,
) -> Result<proto::PipelineResponse, Status> {
    let id = req.id;
    let cmd = req
        .command
        .ok_or_else(|| Status::invalid_argument("missing command"))?;

    pipeline_dispatch!(svc, session, conn_info, id, cmd, {
        // string commands
        Get         => get           => Get,
        Set         => set           => Set,
        Del         => del           => Del,
        Exists      => exists        => IntVal,
        Incr        => incr          => IntVal,
        IncrBy      => incr_by       => IntVal,
        DecrBy      => decr_by       => IntVal,
        IncrByFloat => incr_by_float => FloatVal,
        Append      => append        => IntVal,
        Strlen      => strlen        => IntVal,

        // ttl / expiry
        Expire  => expire   => BoolVal,
        Pexpire => p_expire => BoolVal,
        Persist => persist  => BoolVal,
        Ttl     => ttl      => Ttl,
        Pttl    => p_ttl    => Ttl,
        Type    => r#type   => Type,

        // list commands
        Lpush  => l_push  => IntVal,
        Rpush  => r_push  => IntVal,
        Lpop   => l_pop   => Get,
        Rpop   => r_pop   => Get,
        Lrange => l_range => Array,
        Llen   => l_len   => IntVal,

        // hash commands
        Hset    => h_set     => IntVal,
        Hget    => h_get     => Get,
        Hgetall => h_get_all => Hash,
        Hdel    => h_del     => IntVal,
        Hexists => h_exists  => BoolVal,
        Hlen    => h_len     => IntVal,
        HincrBy => h_incr_by => IntVal,
        Hkeys   => h_keys    => Keys,
        Hvals   => h_vals    => Array,
        Hmget   => hm_get    => OptionalArray,

        // set commands
        Sadd      => s_add       => IntVal,
        Srem      => s_rem       => IntVal,
        Smembers  => s_members   => Keys,
        Sismember => s_is_member => BoolVal,
        Scard     => s_card      => IntVal,

        // sorted set commands
        Zadd   => z_add   => IntVal,
        Zrem   => z_rem   => IntVal,
        Zscore => z_score => OptionalFloat,
        Zrank  => z_rank  => OptionalInt,
        Zcard  => z_card  => IntVal,
        Zrange => z_range => Zrange,

        // vector commands
        Vadd      => v_add       => BoolVal,
        VaddBatch => v_add_batch => IntVal,
        Vsim      => v_sim       => Vsim,
        Vrem      => v_rem       => BoolVal,
        Vget      => v_get       => Vget,
        Vcard     => v_card      => IntVal,
        Vdim      => v_dim       => IntVal,
        Vinfo     => v_info      => Vinfo,

        // server commands
        Ping         => ping           => Ping,
        Echo         => echo           => Echo,
        Decr         => decr           => IntVal,
        Unlink       => unlink         => Del,
        Flushdb      => flush_db       => Status,
        Dbsize       => db_size        => IntVal,
        Bgsave       => bg_save        => Status,
        Bgrewriteaof => bg_rewrite_aof => Status,
        Mget         => m_get          => Mget,
        Mset         => m_set          => Mset,
        Keys         => keys           => Keys,
        Rename       => rename         => Status,
        Scan         => scan           => Scan,

        // slowlog
        SlowlogGet   => slow_log_get   => SlowlogGet,
        SlowlogLen   => slow_log_len   => IntVal,
        SlowlogReset => slow_log_reset => Status,

        // pub/sub (unary only; Subscribe is streaming)
        Publish        => publish          => IntVal,
        PubsubChannels => pub_sub_channels => Keys,
        PubsubNumsub   => pub_sub_num_sub  => PubsubNumsub,
        PubsubNumpat   => pub_sub_num_pat  => IntVal,

        // extended strings
        GetDel   => get_del   => Get,
        GetEx    => get_ex    => Get,
        GetRange => get_range => Get,
        SetRange => set_range => IntVal,

        // extended keys
        Copy      => copy       => BoolVal,
        RandomKey => random_key => Get,
        Touch     => touch      => IntVal,

        // extended lists
        Lindex  => l_index  => Get,
        Lset    => l_set    => Status,
        Ltrim   => l_trim   => Status,
        Linsert => l_insert => IntVal,
        Lrem    => l_rem    => IntVal,
        Lpos    => l_pos    => OptionalInt,
        Lmove   => l_move   => Get,

        // extended sets
        Sunion      => s_union       => Keys,
        Sinter      => s_inter       => Keys,
        Sdiff       => s_diff        => Keys,
        SunionStore => s_union_store => IntVal,
        SinterStore => s_inter_store => IntVal,
        SdiffStore  => s_diff_store  => IntVal,
        SrandMember => s_rand_member => Array,
        Spop        => s_pop         => Array,
        Smismember  => s_mis_member  => BoolArray,

        // extended hashes
        Hscan => h_scan => Hscan,

        // extended sorted sets
        ZrevRank         => z_rev_rank           => OptionalInt,
        ZrevRange        => z_rev_range          => Zrange,
        Zcount           => z_count              => IntVal,
        Zincrby          => z_incr_by            => FloatVal,
        ZrangeByScore    => z_range_by_score     => Zrange,
        ZrevRangeByScore => z_rev_range_by_score => Zrange,
        Zpopmin          => z_pop_min            => Zrange,
        Zpopmax          => z_pop_max            => Zrange,
        Zdiff            => z_diff               => Zrange,
        Zinter           => z_inter              => Zrange,
        Zunion           => z_union              => Zrange,
        Zscan            => z_scan               => Zscan,

        // scans
        Sscan => s_scan => Sscan,

        // extended server
        Time     => time      => TimeResp,
        LastSave => last_save => IntVal,

        // new keys
        Expiretime  => expiretime  => IntVal,
        Pexpiretime => pexpiretime => IntVal,
        Expireat    => expireat    => BoolVal,
        Pexpireat   => pexpireat   => BoolVal,

        // new strings
        Getset => getset => Get,
        Msetnx => msetnx => BoolVal,

        // bitmaps
        Getbit   => getbit   => IntVal,
        Setbit   => setbit   => IntVal,
        Bitcount => bitcount => IntVal,
        Bitpos   => bitpos   => IntVal,
        Bitop    => bitop    => IntVal,

        // new sets
        Smove      => smove      => BoolVal,
        Sintercard => sintercard => IntVal,

        // new lists
        Lmpop => lmpop => Lmpop,

        // new hashes
        Hrandfield => hrandfield => Array,

        // new sorted sets
        Zmpop       => zmpop       => Zmpop,
        Zrandmember => zrandmember => Array,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_to_error_kind_maps_every_status_accurately() {
        // WRONGTYPE requires exact word prefix on FailedPrecondition.
        assert_eq!(
            status_to_error_kind(&Status::failed_precondition(
                "WRONGTYPE Operation against a key holding the wrong kind of value"
            )),
            proto::ErrorKind::WrongType
        );
        assert_eq!(
            status_to_error_kind(&Status::failed_precondition("WRONGTYPE")),
            proto::ErrorKind::WrongType
        );
        assert_eq!(
            status_to_error_kind(&Status::failed_precondition("WRONGTYPED custom")),
            proto::ErrorKind::Unspecified
        );

        // Non-WRONGTYPE FailedPrecondition (cluster/replica redirects) stay Unspecified.
        for msg in [
            "MOVED 3999 127.0.0.1:6381",
            "ASK 3999 127.0.0.1:6381",
            "READONLY You can't write against a read only replica.",
            "CROSSSLOT Keys in request don't hash to the same slot",
        ] {
            assert_eq!(
                status_to_error_kind(&Status::failed_precondition(msg)),
                proto::ErrorKind::Unspecified,
                "FailedPrecondition({msg:?})"
            );
        }

        // OOM requires exact word prefix on ResourceExhausted; auth lockouts stay Unspecified.
        assert_eq!(
            status_to_error_kind(&Status::resource_exhausted(
                "OOM command not allowed when used memory > 'maxmemory'."
            )),
            proto::ErrorKind::OutOfMemory
        );
        assert_eq!(
            status_to_error_kind(&Status::resource_exhausted("OOM")),
            proto::ErrorKind::OutOfMemory
        );
        assert_eq!(
            status_to_error_kind(&Status::resource_exhausted("OOMPH something else")),
            proto::ErrorKind::Unspecified
        );
        assert_eq!(
            status_to_error_kind(&Status::resource_exhausted(
                "too many authentication failures; try again later"
            )),
            proto::ErrorKind::Unspecified
        );

        // InvalidArgument maps to InvalidArgument.
        assert_eq!(
            status_to_error_kind(&Status::invalid_argument(
                "ERR value is not an integer or out of range"
            )),
            proto::ErrorKind::InvalidArgument
        );

        // Auth, permission, and availability errors stay Unspecified (not Internal).
        assert_eq!(
            status_to_error_kind(&Status::permission_denied(
                "NOPERM this user has no permissions to run the 'set' command"
            )),
            proto::ErrorKind::Unspecified
        );
        assert_eq!(
            status_to_error_kind(&Status::unauthenticated("NOAUTH Authentication required.")),
            proto::ErrorKind::Unspecified
        );
        assert_eq!(
            status_to_error_kind(&Status::unavailable("CLUSTERDOWN The cluster is down")),
            proto::ErrorKind::Unspecified
        );

        // Truly internal / unmapped status codes map to Internal.
        assert_eq!(
            status_to_error_kind(&Status::internal("unexpected reply")),
            proto::ErrorKind::Internal
        );
        assert_eq!(
            status_to_error_kind(&Status::unknown("something failed")),
            proto::ErrorKind::Internal
        );
    }

    #[tokio::test]
    async fn send_shutdown_status_delivers_on_drain_and_unblocks_when_stalled() {
        use std::time::Duration;
        use tokio::sync::{mpsc, watch};

        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let (shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx =
            crate::server::ServerContext::test_with_shutdown(acl, shutdown_rx, shard_shutdown_rx);

        // 1. Full channel that drains shortly after receives Status::unavailable.
        let (tx, mut rx) = mpsc::channel::<Result<proto::PipelineResponse, Status>>(1);
        tx.send(Ok(proto::PipelineResponse {
            id: 1,
            result: None,
        }))
        .await
        .unwrap();
        let sender = tokio::spawn({
            let ctx = Arc::clone(&ctx);
            async move {
                super::super::send_shutdown_status(&tx, &ctx).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(rx.recv().await.unwrap().is_ok());
        let shutdown_err = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("timed out waiting for shutdown status")
            .expect("channel closed without delivering shutdown status")
            .unwrap_err();
        assert_eq!(shutdown_err.code(), Code::Unavailable);
        assert!(shutdown_err.message().contains("shutting down"));
        sender.await.unwrap();

        // 2. Full channel with a stalled receiver unblocks immediately on phase-2 shutdown.
        let (tx2, _rx2) = mpsc::channel::<Result<proto::PipelineResponse, Status>>(1);
        tx2.send(Ok(proto::PipelineResponse {
            id: 2,
            result: None,
        }))
        .await
        .unwrap();
        shard_shutdown_tx.send(true).unwrap();
        tokio::time::timeout(
            Duration::from_millis(100),
            super::super::send_shutdown_status(&tx2, &ctx),
        )
        .await
        .expect("send_shutdown_status did not unblock on phase-2 shard shutdown");
    }
}
