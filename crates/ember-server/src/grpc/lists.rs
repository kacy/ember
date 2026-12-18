//! List command handlers for the gRPC service.

use bytes::Bytes;
use ember_protocol::Command;
use tonic::{Request, Response, Status};

use super::{non_empty, proto, reply, EmberService};

pub(super) async fn l_push(
    svc: &EmberService,
    request: Request<proto::LPushRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LPush {
            key: r.key,
            values: r.values.into_iter().map(Bytes::from).collect(),
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn r_push(
    svc: &EmberService,
    request: Request<proto::RPushRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::RPush {
            key: r.key,
            values: r.values.into_iter().map(Bytes::from).collect(),
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn l_pop(
    svc: &EmberService,
    request: Request<proto::LPopRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LPop {
            key: r.key,
            count: None,
        })
        .await?;
    reply::get_response(frame)
}

pub(super) async fn r_pop(
    svc: &EmberService,
    request: Request<proto::RPopRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::RPop {
            key: r.key,
            count: None,
        })
        .await?;
    reply::get_response(frame)
}

pub(super) async fn l_range(
    svc: &EmberService,
    request: Request<proto::LRangeRequest>,
) -> Result<Response<proto::ArrayResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LRange {
            key: r.key,
            start: r.start,
            stop: r.stop,
        })
        .await?;
    reply::array_response(frame)
}

pub(super) async fn l_len(
    svc: &EmberService,
    request: Request<proto::LLenRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |r| Command::LLen { key: r.key }).await?;
    reply::int_response(frame)
}

pub(super) async fn l_index(
    svc: &EmberService,
    request: Request<proto::LIndexRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LIndex {
            key: r.key,
            index: r.index,
        })
        .await?;
    reply::get_response(frame)
}

pub(super) async fn l_set(
    svc: &EmberService,
    request: Request<proto::LSetRequest>,
) -> Result<Response<proto::StatusResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LSet {
            key: r.key,
            index: r.index,
            value: Bytes::from(r.value),
        })
        .await?;
    reply::status_response(frame)
}

pub(super) async fn l_trim(
    svc: &EmberService,
    request: Request<proto::LTrimRequest>,
) -> Result<Response<proto::StatusResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LTrim {
            key: r.key,
            start: r.start,
            stop: r.stop,
        })
        .await?;
    reply::status_response(frame)
}

pub(super) async fn l_insert(
    svc: &EmberService,
    request: Request<proto::LInsertRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LInsert {
            key: r.key,
            before: r.before,
            pivot: Bytes::from(r.pivot),
            value: Bytes::from(r.value),
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn l_rem(
    svc: &EmberService,
    request: Request<proto::LRemRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LRem {
            key: r.key,
            count: r.count,
            value: Bytes::from(r.value),
        })
        .await?;
    reply::int_response(frame)
}

/// Returns the position of the first match. The response holds a single
/// position, so the request's `count` does not change the result.
pub(super) async fn l_pos(
    svc: &EmberService,
    request: Request<proto::LPosRequest>,
) -> Result<Response<proto::OptionalIntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LPos {
            key: r.key,
            element: Bytes::from(r.value),
            rank: 1,
            count: None,
            maxlen: 0,
        })
        .await?;
    reply::opt_int_response(frame)
}

pub(super) async fn l_move(
    svc: &EmberService,
    request: Request<proto::LMoveRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::LMove {
            source: r.source,
            destination: r.destination,
            src_left: r.src_left,
            dst_left: r.dst_left,
        })
        .await?;
    reply::get_response(frame)
}

pub(super) async fn lmpop(
    svc: &EmberService,
    request: Request<proto::LmpopRequest>,
) -> Result<Response<proto::LmpopResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::Lmpop {
                keys: non_empty(r.keys)?,
                left: r.left,
                count: reply::to_usize(r.count.max(1), "count")?,
            })
        })
        .await?;
    let response = match reply::keyed(frame)? {
        Some((key, elements)) => proto::LmpopResponse {
            found: true,
            key,
            elements: reply::byte_list(elements)?,
        },
        None => proto::LmpopResponse::default(),
    };
    Ok(Response::new(response))
}
