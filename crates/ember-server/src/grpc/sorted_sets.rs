//! Sorted set command handlers for the gRPC service.

use ember_protocol::command::{ScoreBound, ZAddFlags};
use ember_protocol::{Command, Frame};
use tonic::{Request, Response, Status};

use super::{non_empty, proto, reply, EmberService};

/// Rejects NaN and infinite scores, as the RESP parser does.
fn finite(score: f64) -> Result<f64, Status> {
    if score.is_finite() {
        Ok(score)
    } else {
        Err(Status::invalid_argument("score must be a finite number"))
    }
}

/// Parses a Redis-style score bound using `ember_protocol::command::ScoreBound`'s
/// `FromStr` implementation (rejects `NaN`, accepts case-insensitive `±inf`).
fn score_bound(s: &str) -> Result<ScoreBound, Status> {
    s.parse::<ScoreBound>()
        .map_err(|_| Status::invalid_argument(format!("invalid score bound: {s}")))
}

pub(super) async fn z_add(
    svc: &EmberService,
    request: Request<proto::ZAddRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            let members = r
                .members
                .into_iter()
                .map(|m| Ok((finite(m.score)?, m.member)))
                .collect::<Result<_, Status>>()?;
            Ok(Command::ZAdd {
                key: r.key,
                flags: ZAddFlags {
                    nx: r.nx,
                    xx: r.xx,
                    gt: r.gt,
                    lt: r.lt,
                    ch: r.ch,
                },
                members,
            })
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn z_rem(
    svc: &EmberService,
    request: Request<proto::ZRemRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::ZRem {
            key: r.key,
            members: r.members,
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn z_score(
    svc: &EmberService,
    request: Request<proto::ZScoreRequest>,
) -> Result<Response<proto::OptionalFloatResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::ZScore {
            key: r.key,
            member: r.member,
        })
        .await?;
    Ok(Response::new(proto::OptionalFloatResponse {
        value: reply::opt_float(frame)?,
    }))
}

pub(super) async fn z_rank(
    svc: &EmberService,
    request: Request<proto::ZRankRequest>,
) -> Result<Response<proto::OptionalIntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::ZRank {
            key: r.key,
            member: r.member,
        })
        .await?;
    reply::opt_int_response(frame)
}

pub(super) async fn z_rev_rank(
    svc: &EmberService,
    request: Request<proto::ZRevRankRequest>,
) -> Result<Response<proto::OptionalIntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::ZRevRank {
            key: r.key,
            member: r.member,
        })
        .await?;
    reply::opt_int_response(frame)
}

pub(super) async fn z_card(
    svc: &EmberService,
    request: Request<proto::ZCardRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |r| Command::ZCard { key: r.key }).await?;
    reply::int_response(frame)
}

pub(super) async fn z_range(
    svc: &EmberService,
    request: Request<proto::ZRangeRequest>,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    let with_scores = request.get_ref().with_scores;
    let frame = svc
        .call(request, |r| Command::ZRange {
            key: r.key,
            start: r.start,
            stop: r.stop,
            with_scores,
        })
        .await?;
    zrange_response(frame, with_scores)
}

pub(super) async fn z_rev_range(
    svc: &EmberService,
    request: Request<proto::ZRevRangeRequest>,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    let with_scores = request.get_ref().with_scores;
    let frame = svc
        .call(request, |r| Command::ZRevRange {
            key: r.key,
            start: r.start,
            stop: r.stop,
            with_scores,
        })
        .await?;
    zrange_response(frame, with_scores)
}

pub(super) async fn z_count(
    svc: &EmberService,
    request: Request<proto::ZCountRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZCount {
                min: score_bound(&r.min)?,
                max: score_bound(&r.max)?,
                key: r.key,
            })
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn z_incr_by(
    svc: &EmberService,
    request: Request<proto::ZIncrByRequest>,
) -> Result<Response<proto::FloatResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZIncrBy {
                key: r.key,
                increment: finite(r.delta)?,
                member: r.member,
            })
        })
        .await?;
    Ok(Response::new(proto::FloatResponse {
        value: reply::string(frame)?,
    }))
}

pub(super) async fn z_range_by_score(
    svc: &EmberService,
    request: Request<proto::ZRangeByScoreRequest>,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    let with_scores = request.get_ref().with_scores;
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZRangeByScore {
                min: score_bound(&r.min)?,
                max: score_bound(&r.max)?,
                key: r.key,
                with_scores,
                offset: reply::to_usize(r.offset.unwrap_or(0).max(0), "offset")?,
                count: r
                    .count
                    .map(|c| reply::to_usize(c.max(0), "count"))
                    .transpose()?,
            })
        })
        .await?;
    zrange_response(frame, with_scores)
}

pub(super) async fn z_rev_range_by_score(
    svc: &EmberService,
    request: Request<proto::ZRevRangeByScoreRequest>,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    let with_scores = request.get_ref().with_scores;
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZRevRangeByScore {
                min: score_bound(&r.min)?,
                max: score_bound(&r.max)?,
                key: r.key,
                with_scores,
                offset: reply::to_usize(r.offset.unwrap_or(0).max(0), "offset")?,
                count: r
                    .count
                    .map(|c| reply::to_usize(c.max(0), "count"))
                    .transpose()?,
            })
        })
        .await?;
    zrange_response(frame, with_scores)
}

pub(super) async fn z_pop_min(
    svc: &EmberService,
    request: Request<proto::ZPopMinRequest>,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZPopMin {
                key: r.key,
                count: reply::to_usize(r.count, "count")?,
            })
        })
        .await?;
    zrange_response(frame, true)
}

pub(super) async fn z_pop_max(
    svc: &EmberService,
    request: Request<proto::ZPopMaxRequest>,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZPopMax {
                key: r.key,
                count: reply::to_usize(r.count, "count")?,
            })
        })
        .await?;
    zrange_response(frame, true)
}

pub(super) async fn z_diff(
    svc: &EmberService,
    request: Request<proto::ZDiffRequest>,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    let with_scores = request.get_ref().with_scores;
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZDiff {
                keys: non_empty(r.keys)?,
                with_scores,
            })
        })
        .await?;
    zrange_response(frame, with_scores)
}

pub(super) async fn z_inter(
    svc: &EmberService,
    request: Request<proto::ZInterRequest>,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    let with_scores = request.get_ref().with_scores;
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZInter {
                keys: non_empty(r.keys)?,
                with_scores,
            })
        })
        .await?;
    zrange_response(frame, with_scores)
}

pub(super) async fn z_union(
    svc: &EmberService,
    request: Request<proto::ZUnionRequest>,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    let with_scores = request.get_ref().with_scores;
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZUnion {
                keys: non_empty(r.keys)?,
                with_scores,
            })
        })
        .await?;
    zrange_response(frame, with_scores)
}

pub(super) async fn z_scan(
    svc: &EmberService,
    request: Request<proto::ZScanRequest>,
) -> Result<Response<proto::ZScanResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::ZScan {
                key: r.key,
                cursor: r.cursor,
                pattern: r.pattern,
                count: reply::scan_count(r.count)?,
            })
        })
        .await?;
    let (cursor, page) = reply::scan(frame)?;
    Ok(Response::new(proto::ZScanResponse {
        cursor,
        members: reply::score_members(page, true)?,
    }))
}

pub(super) async fn zmpop(
    svc: &EmberService,
    request: Request<proto::ZmpopRequest>,
) -> Result<Response<proto::ZmpopResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::Zmpop {
                keys: non_empty(r.keys)?,
                min: r.min,
                count: reply::to_usize(r.count.max(1), "count")?,
            })
        })
        .await?;
    let response = match reply::keyed(frame)? {
        Some((key, members)) => proto::ZmpopResponse {
            found: true,
            key,
            members: reply::score_members(members, true)?,
        },
        None => proto::ZmpopResponse::default(),
    };
    Ok(Response::new(response))
}

/// With scores, the array alternates member and score.
pub(super) async fn zrandmember(
    svc: &EmberService,
    request: Request<proto::ZrandmemberRequest>,
) -> Result<Response<proto::ArrayResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            if !r.has_count && r.with_scores {
                return Err(Status::invalid_argument(
                    "WITHSCORES requires has_count to be set",
                ));
            }
            Ok(Command::ZRandMember {
                key: r.key,
                count: r.has_count.then_some(i64::from(r.count)),
                with_scores: r.with_scores,
            })
        })
        .await?;
    Ok(Response::new(proto::ArrayResponse {
        values: reply::one_or_many(frame)?,
    }))
}

fn zrange_response(
    frame: Frame,
    with_scores: bool,
) -> Result<Response<proto::ZRangeResponse>, Status> {
    Ok(Response::new(proto::ZRangeResponse {
        members: reply::score_members(frame, with_scores)?,
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ember_core::Engine;

    use crate::acl::{Acl, AclState};
    use crate::pubsub::PubSubManager;
    use crate::server::ServerContext;
    use crate::session::Session;
    use crate::slowlog::{SlowLog, SlowLogConfig};

    use super::*;

    #[tokio::test]
    async fn zrandmember_rejects_with_scores_without_count() {
        let acl = Arc::new(Acl::new(AclState::new(None)));
        let ctx = ServerContext::test_default(acl);
        let svc = EmberService::new(
            Engine::new(1),
            Arc::clone(&ctx),
            Arc::new(SlowLog::new(SlowLogConfig::default())),
            Arc::new(PubSubManager::new()),
        );
        let mut req = Request::new(proto::ZrandmemberRequest {
            key: "z".into(),
            has_count: false,
            count: 0,
            with_scores: true,
        });
        req.extensions_mut().insert(Session::new(&ctx));
        let err = zrandmember(&svc, req).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
}
