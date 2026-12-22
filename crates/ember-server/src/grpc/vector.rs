//! Vector similarity search command handlers for the gRPC service.
//!
//! The RESP parser checks these limits for RESP clients. gRPC requests
//! build their commands directly, so the checks are enforced here as well.
//! A server built without the `vector` feature answers every command with
//! `Unimplemented`.

use ember_protocol::{Command, Frame};
use tonic::{Request, Response, Status};

use super::{proto, reply, EmberService};

// Match the RESP parser's limits in `ember_protocol::command::parse::vector`.
const MAX_VECTOR_DIMS: usize = 65_536;
const MAX_HNSW_PARAM: u32 = 1_024;
const MAX_VSIM_COUNT: usize = 10_000;
const MAX_VADD_BATCH_SIZE: usize = 10_000;

/// Index options shared by VADD and VADD_BATCH, as the command fields
/// `(metric, quantization, connectivity, expansion_add)`.
fn index_options(
    metric: proto::VectorMetric,
    quantization: proto::VectorQuantization,
    connectivity: Option<u32>,
    ef_construction: Option<u32>,
) -> Result<(u8, u8, u32, u32), Status> {
    if let Some(m) = connectivity.filter(|&m| m > MAX_HNSW_PARAM) {
        return Err(Status::invalid_argument(format!(
            "connectivity {m} exceeds max {MAX_HNSW_PARAM}"
        )));
    }
    if let Some(ef) = ef_construction.filter(|&ef| ef > MAX_HNSW_PARAM) {
        return Err(Status::invalid_argument(format!(
            "ef_construction {ef} exceeds max {MAX_HNSW_PARAM}"
        )));
    }
    let metric = match metric {
        proto::VectorMetric::Cosine => 0,
        proto::VectorMetric::Euclidean => 1,
        proto::VectorMetric::InnerProduct => 2,
    };
    let quantization = match quantization {
        proto::VectorQuantization::None => 0,
        proto::VectorQuantization::F16 => 1,
        proto::VectorQuantization::I8 => 2,
    };
    Ok((
        metric,
        quantization,
        connectivity.unwrap_or(16),
        ef_construction.unwrap_or(64),
    ))
}

fn validate_vector(vec: &[f32], label: &str) -> Result<(), Status> {
    if vec.is_empty() || vec.len() > MAX_VECTOR_DIMS {
        return Err(Status::invalid_argument(format!(
            "{label} dimensions {} out of range (1..={MAX_VECTOR_DIMS})",
            vec.len()
        )));
    }
    if vec.iter().any(|v| !v.is_finite()) {
        return Err(Status::invalid_argument(format!(
            "{label} contains non-finite value (NaN or infinity)"
        )));
    }
    Ok(())
}

pub(super) async fn v_add(
    svc: &EmberService,
    request: Request<proto::VAddRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            validate_vector(&r.vector, "vector")?;
            let (metric, quantization, connectivity, expansion_add) = index_options(
                r.metric(),
                r.quantization(),
                r.connectivity,
                r.ef_construction,
            )?;
            Ok(Command::VAdd {
                key: r.key,
                element: r.element,
                vector: r.vector,
                metric,
                quantization,
                connectivity,
                expansion_add,
            })
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn v_add_batch(
    svc: &EmberService,
    request: Request<proto::VAddBatchRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            let Some(first) = r.entries.first() else {
                return Err(Status::invalid_argument("entries must not be empty"));
            };
            if r.entries.len() > MAX_VADD_BATCH_SIZE {
                return Err(Status::invalid_argument(format!(
                    "batch size {} exceeds max {MAX_VADD_BATCH_SIZE}",
                    r.entries.len()
                )));
            }
            // every vector must have the first one's dimensions and finite components
            let dim = first.vector.len();
            if dim == 0 || dim > MAX_VECTOR_DIMS {
                return Err(Status::invalid_argument(format!(
                    "vector dimensions {dim} out of range (1..={MAX_VECTOR_DIMS})"
                )));
            }
            for entry in &r.entries {
                if entry.vector.len() != dim {
                    return Err(Status::invalid_argument(format!(
                        "dimension mismatch: expected {dim}, element '{}' has {}",
                        entry.element,
                        entry.vector.len()
                    )));
                }
                if entry.vector.iter().any(|v| !v.is_finite()) {
                    return Err(Status::invalid_argument(format!(
                        "vector for element '{}' contains non-finite value (NaN or infinity)",
                        entry.element
                    )));
                }
            }
            let (metric, quantization, connectivity, expansion_add) = index_options(
                r.metric(),
                r.quantization(),
                r.connectivity,
                r.ef_construction,
            )?;
            Ok(Command::VAddBatch {
                key: r.key,
                entries: r
                    .entries
                    .into_iter()
                    .map(|e| (e.element, e.vector))
                    .collect(),
                dim,
                metric,
                quantization,
                connectivity,
                expansion_add,
            })
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn v_sim(
    svc: &EmberService,
    request: Request<proto::VSimRequest>,
) -> Result<Response<proto::VSimResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            validate_vector(&r.query, "query vector")?;
            let count = reply::to_usize(r.count, "count")?;
            if count > MAX_VSIM_COUNT {
                return Err(Status::invalid_argument(format!(
                    "vsim count {count} exceeds max {MAX_VSIM_COUNT}"
                )));
            }
            let ef_search = match r.ef_search {
                Some(ef) if ef > MAX_HNSW_PARAM => {
                    return Err(Status::invalid_argument(format!(
                        "ef_search {ef} exceeds max {MAX_HNSW_PARAM}"
                    )));
                }
                Some(ef) => reply::to_usize(ef, "ef_search")?,
                None => 0,
            };
            Ok(Command::VSim {
                key: r.key,
                query: r.query,
                count,
                ef_search,
                with_scores: true,
            })
        })
        .await?;
    let results = reply::pairs(frame)?
        .into_iter()
        .map(|(element, distance)| {
            Ok(proto::VSimResult {
                element: reply::string(element)?,
                distance: f32_of(distance)?,
            })
        })
        .collect::<Result<_, Status>>()?;
    Ok(Response::new(proto::VSimResponse { results }))
}

pub(super) async fn v_rem(
    svc: &EmberService,
    request: Request<proto::VRemRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::VRem {
            key: r.key,
            element: r.element,
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn v_get(
    svc: &EmberService,
    request: Request<proto::VGetRequest>,
) -> Result<Response<proto::VGetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::VGet {
            key: r.key,
            element: r.element,
        })
        .await?;
    let exists = !matches!(frame, Frame::Null);
    let vector = reply::items(frame)?
        .into_iter()
        .map(f32_of)
        .collect::<Result<_, _>>()?;
    Ok(Response::new(proto::VGetResponse {
        exists: Some(exists),
        vector,
    }))
}

pub(super) async fn v_card(
    svc: &EmberService,
    request: Request<proto::VCardRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |r| Command::VCard { key: r.key }).await?;
    reply::int_response(frame)
}

pub(super) async fn v_dim(
    svc: &EmberService,
    request: Request<proto::VDimRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |r| Command::VDim { key: r.key }).await?;
    reply::int_response(frame)
}

pub(super) async fn v_info(
    svc: &EmberService,
    request: Request<proto::VInfoRequest>,
) -> Result<Response<proto::VInfoResponse>, Status> {
    let frame = svc.call(request, |r| Command::VInfo { key: r.key }).await?;
    let exists = !matches!(frame, Frame::Null);
    Ok(Response::new(proto::VInfoResponse {
        exists,
        info: reply::field_values(frame)?,
    }))
}

fn f32_of(frame: Frame) -> Result<f32, Status> {
    let text = reply::string(frame)?;
    text.parse()
        .map_err(|_| Status::internal(format!("not a number: {text}")))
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
    async fn v_add_batch_rejects_empty_entries() {
        let acl = Arc::new(Acl::new(AclState::new(None)));
        let ctx = ServerContext::test_default(acl);
        let svc = EmberService::new(
            Engine::new(1),
            Arc::clone(&ctx),
            Arc::new(SlowLog::new(SlowLogConfig::default())),
            Arc::new(PubSubManager::new()),
        );
        let mut req = Request::new(proto::VAddBatchRequest {
            key: "vecs".into(),
            entries: vec![],
            ..Default::default()
        });
        req.extensions_mut().insert(Session::new(&ctx));
        let err = v_add_batch(&svc, req).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
}
