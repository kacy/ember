//! Set command handlers for the gRPC service.

use ember_protocol::Command;
use tonic::{Request, Response, Status};

use super::{non_empty, proto, reply, EmberService};

pub(super) async fn s_add(
    svc: &EmberService,
    request: Request<proto::SAddRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::SAdd {
            key: r.key,
            members: r.members,
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn s_rem(
    svc: &EmberService,
    request: Request<proto::SRemRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::SRem {
            key: r.key,
            members: r.members,
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn s_members(
    svc: &EmberService,
    request: Request<proto::SMembersRequest>,
) -> Result<Response<proto::KeysResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::SMembers { key: r.key })
        .await?;
    reply::keys_response(frame)
}

pub(super) async fn s_is_member(
    svc: &EmberService,
    request: Request<proto::SIsMemberRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::SIsMember {
            key: r.key,
            member: r.member,
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn s_card(
    svc: &EmberService,
    request: Request<proto::SCardRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |r| Command::SCard { key: r.key }).await?;
    reply::int_response(frame)
}

pub(super) async fn s_union(
    svc: &EmberService,
    request: Request<proto::SUnionRequest>,
) -> Result<Response<proto::KeysResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SUnion {
                keys: non_empty(r.keys)?,
            })
        })
        .await?;
    reply::keys_response(frame)
}

pub(super) async fn s_inter(
    svc: &EmberService,
    request: Request<proto::SInterRequest>,
) -> Result<Response<proto::KeysResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SInter {
                keys: non_empty(r.keys)?,
            })
        })
        .await?;
    reply::keys_response(frame)
}

pub(super) async fn s_diff(
    svc: &EmberService,
    request: Request<proto::SDiffRequest>,
) -> Result<Response<proto::KeysResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SDiff {
                keys: non_empty(r.keys)?,
            })
        })
        .await?;
    reply::keys_response(frame)
}

pub(super) async fn s_union_store(
    svc: &EmberService,
    request: Request<proto::SUnionStoreRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SUnionStore {
                dest: r.destination,
                keys: non_empty(r.keys)?,
            })
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn s_inter_store(
    svc: &EmberService,
    request: Request<proto::SInterStoreRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SInterStore {
                dest: r.destination,
                keys: non_empty(r.keys)?,
            })
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn s_diff_store(
    svc: &EmberService,
    request: Request<proto::SDiffStoreRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SDiffStore {
                dest: r.destination,
                keys: non_empty(r.keys)?,
            })
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn s_rand_member(
    svc: &EmberService,
    request: Request<proto::SRandMemberRequest>,
) -> Result<Response<proto::ArrayResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::SRandMember {
            key: r.key,
            count: Some(i64::from(r.count)),
        })
        .await?;
    Ok(Response::new(proto::ArrayResponse {
        values: reply::one_or_many(frame)?,
    }))
}

pub(super) async fn s_pop(
    svc: &EmberService,
    request: Request<proto::SPopRequest>,
) -> Result<Response<proto::ArrayResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SPop {
                key: r.key,
                count: reply::to_usize(r.count, "count")?,
            })
        })
        .await?;
    Ok(Response::new(proto::ArrayResponse {
        values: reply::one_or_many(frame)?,
    }))
}

pub(super) async fn s_mis_member(
    svc: &EmberService,
    request: Request<proto::SMisMemberRequest>,
) -> Result<Response<proto::BoolArrayResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::SMisMember {
            key: r.key,
            members: r.members,
        })
        .await?;
    let values = reply::items(frame)?
        .into_iter()
        .map(reply::flag)
        .collect::<Result<_, _>>()?;
    Ok(Response::new(proto::BoolArrayResponse { values }))
}

pub(super) async fn s_scan(
    svc: &EmberService,
    request: Request<proto::SScanRequest>,
) -> Result<Response<proto::SScanResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SScan {
                key: r.key,
                cursor: r.cursor,
                pattern: r.pattern,
                count: reply::scan_count(r.count)?,
            })
        })
        .await?;
    let (cursor, page) = reply::scan(frame)?;
    Ok(Response::new(proto::SScanResponse {
        cursor,
        members: reply::string_list(page)?,
    }))
}

pub(super) async fn smove(
    svc: &EmberService,
    request: Request<proto::SmoveRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::SMove {
            source: r.source,
            destination: r.destination,
            member: r.member,
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn sintercard(
    svc: &EmberService,
    request: Request<proto::SintercardRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SInterCard {
                keys: non_empty(r.keys)?,
                limit: reply::to_usize(r.limit, "limit")?,
            })
        })
        .await?;
    reply::int_response(frame)
}
