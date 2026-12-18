//! Key-level command handlers for the gRPC service: DEL, EXISTS, EXPIRE,
//! TTL, TYPE, KEYS, RENAME, SCAN and friends.

use ember_protocol::Command;
use tonic::{Request, Response, Status};

use super::{proto, reply, EmberService};

pub(super) async fn del(
    svc: &EmberService,
    request: Request<proto::DelRequest>,
) -> Result<Response<proto::DelResponse>, Status> {
    let frame = svc.call(request, |r| Command::Del { keys: r.keys }).await?;
    Ok(Response::new(proto::DelResponse {
        deleted: reply::int(frame)?,
    }))
}

pub(super) async fn unlink(
    svc: &EmberService,
    request: Request<proto::UnlinkRequest>,
) -> Result<Response<proto::DelResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Unlink { keys: r.keys })
        .await?;
    Ok(Response::new(proto::DelResponse {
        deleted: reply::int(frame)?,
    }))
}

pub(super) async fn exists(
    svc: &EmberService,
    request: Request<proto::ExistsRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Exists { keys: r.keys })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn touch(
    svc: &EmberService,
    request: Request<proto::TouchRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Touch { keys: r.keys })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn expire(
    svc: &EmberService,
    request: Request<proto::ExpireRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Expire {
            key: r.key,
            seconds: r.seconds,
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn p_expire(
    svc: &EmberService,
    request: Request<proto::PExpireRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Pexpire {
            key: r.key,
            milliseconds: r.milliseconds,
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn expireat(
    svc: &EmberService,
    request: Request<proto::ExpireatRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Expireat {
            key: r.key,
            timestamp: r.timestamp,
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn pexpireat(
    svc: &EmberService,
    request: Request<proto::PexpireatRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Pexpireat {
            key: r.key,
            timestamp_ms: r.timestamp_ms,
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn persist(
    svc: &EmberService,
    request: Request<proto::PersistRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Persist { key: r.key })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn ttl(
    svc: &EmberService,
    request: Request<proto::TtlRequest>,
) -> Result<Response<proto::TtlResponse>, Status> {
    let frame = svc.call(request, |r| Command::Ttl { key: r.key }).await?;
    Ok(Response::new(proto::TtlResponse {
        value: reply::int(frame)?,
    }))
}

pub(super) async fn p_ttl(
    svc: &EmberService,
    request: Request<proto::PTtlRequest>,
) -> Result<Response<proto::TtlResponse>, Status> {
    let frame = svc.call(request, |r| Command::Pttl { key: r.key }).await?;
    Ok(Response::new(proto::TtlResponse {
        value: reply::int(frame)?,
    }))
}

pub(super) async fn expiretime(
    svc: &EmberService,
    request: Request<proto::ExpiretimeRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Expiretime { key: r.key })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn pexpiretime(
    svc: &EmberService,
    request: Request<proto::PexpiretimeRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Pexpiretime { key: r.key })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn r#type(
    svc: &EmberService,
    request: Request<proto::TypeRequest>,
) -> Result<Response<proto::TypeResponse>, Status> {
    let frame = svc.call(request, |r| Command::Type { key: r.key }).await?;
    Ok(Response::new(proto::TypeResponse {
        type_name: reply::string(frame)?,
    }))
}

pub(super) async fn keys(
    svc: &EmberService,
    request: Request<proto::KeysRequest>,
) -> Result<Response<proto::KeysResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Keys { pattern: r.pattern })
        .await?;
    reply::keys_response(frame)
}

pub(super) async fn rename(
    svc: &EmberService,
    request: Request<proto::RenameRequest>,
) -> Result<Response<proto::StatusResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Rename {
            key: r.key,
            newkey: r.new_key,
        })
        .await?;
    reply::status_response(frame)
}

pub(super) async fn copy(
    svc: &EmberService,
    request: Request<proto::CopyRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Copy {
            source: r.source,
            destination: r.destination,
            replace: r.replace,
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn scan(
    svc: &EmberService,
    request: Request<proto::ScanRequest>,
) -> Result<Response<proto::ScanResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::Scan {
                cursor: r.cursor,
                pattern: r.pattern,
                count: reply::scan_count(r.count)?,
            })
        })
        .await?;
    let (cursor, page) = reply::scan(frame)?;
    Ok(Response::new(proto::ScanResponse {
        cursor,
        keys: reply::string_list(page)?,
    }))
}

pub(super) async fn random_key(
    svc: &EmberService,
    request: Request<proto::RandomKeyRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc.call(request, |_| Command::RandomKey).await?;
    reply::get_response(frame)
}
