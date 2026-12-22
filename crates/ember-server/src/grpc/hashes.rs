//! Hash command handlers for the gRPC service.

use bytes::Bytes;
use ember_protocol::Command;
use tonic::{Request, Response, Status};

use super::{proto, reply, EmberService};

pub(super) async fn h_set(
    svc: &EmberService,
    request: Request<proto::HSetRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::HSet {
            key: r.key,
            fields: r
                .fields
                .into_iter()
                .map(|f| (f.field, Bytes::from(f.value)))
                .collect(),
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn h_get(
    svc: &EmberService,
    request: Request<proto::HGetRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::HGet {
            key: r.key,
            field: r.field,
        })
        .await?;
    reply::get_response(frame)
}

pub(super) async fn h_get_all(
    svc: &EmberService,
    request: Request<proto::HGetAllRequest>,
) -> Result<Response<proto::HashResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::HGetAll { key: r.key })
        .await?;
    Ok(Response::new(proto::HashResponse {
        fields: reply::field_values(frame)?,
    }))
}

pub(super) async fn h_del(
    svc: &EmberService,
    request: Request<proto::HDelRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::HDel {
            key: r.key,
            fields: r.fields,
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn h_exists(
    svc: &EmberService,
    request: Request<proto::HExistsRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::HExists {
            key: r.key,
            field: r.field,
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn h_len(
    svc: &EmberService,
    request: Request<proto::HLenRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |r| Command::HLen { key: r.key }).await?;
    reply::int_response(frame)
}

pub(super) async fn h_incr_by(
    svc: &EmberService,
    request: Request<proto::HIncrByRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::HIncrBy {
            key: r.key,
            field: r.field,
            delta: r.delta,
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn h_keys(
    svc: &EmberService,
    request: Request<proto::HKeysRequest>,
) -> Result<Response<proto::KeysResponse>, Status> {
    let frame = svc.call(request, |r| Command::HKeys { key: r.key }).await?;
    reply::keys_response(frame)
}

pub(super) async fn h_vals(
    svc: &EmberService,
    request: Request<proto::HValsRequest>,
) -> Result<Response<proto::ArrayResponse>, Status> {
    let frame = svc.call(request, |r| Command::HVals { key: r.key }).await?;
    reply::array_response(frame)
}

pub(super) async fn hm_get(
    svc: &EmberService,
    request: Request<proto::HmGetRequest>,
) -> Result<Response<proto::OptionalArrayResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::HMGet {
            key: r.key,
            fields: r.fields,
        })
        .await?;
    let values = reply::opt_byte_list(frame)?
        .into_iter()
        .map(|value| proto::OptionalValue { value })
        .collect();
    Ok(Response::new(proto::OptionalArrayResponse { values }))
}

pub(super) async fn h_scan(
    svc: &EmberService,
    request: Request<proto::HScanRequest>,
) -> Result<Response<proto::HScanResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::HScan {
                key: r.key,
                cursor: r.cursor,
                pattern: r.pattern,
                count: reply::scan_count(r.count)?,
            })
        })
        .await?;
    let (cursor, page) = reply::scan(frame)?;
    Ok(Response::new(proto::HScanResponse {
        cursor,
        fields: reply::field_values(page)?,
    }))
}

/// With values, the array alternates field and value.
pub(super) async fn hrandfield(
    svc: &EmberService,
    request: Request<proto::HrandfieldRequest>,
) -> Result<Response<proto::ArrayResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            if !r.has_count && r.with_values {
                return Err(Status::invalid_argument(
                    "WITHVALUES requires has_count to be set",
                ));
            }
            Ok(Command::HRandField {
                key: r.key,
                count: r.has_count.then_some(i64::from(r.count)),
                with_values: r.with_values,
            })
        })
        .await?;
    Ok(Response::new(proto::ArrayResponse {
        values: reply::one_or_many(frame)?,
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
    async fn hrandfield_rejects_with_values_without_count() {
        let acl = Arc::new(Acl::new(AclState::new(None)));
        let ctx = ServerContext::test_default(acl);
        let svc = EmberService::new(
            Engine::new(1),
            Arc::clone(&ctx),
            Arc::new(SlowLog::new(SlowLogConfig::default())),
            Arc::new(PubSubManager::new()),
        );
        let mut req = Request::new(proto::HrandfieldRequest {
            key: "h".into(),
            has_count: false,
            count: 0,
            with_values: true,
        });
        req.extensions_mut().insert(Session::new(&ctx));
        let err = hrandfield(&svc, req).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
}
