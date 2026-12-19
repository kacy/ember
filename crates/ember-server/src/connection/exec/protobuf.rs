//! Protobuf command handlers (`PROTO.REGISTER`, `PROTO.SCHEMAS`, `PROTO.DESCRIBE`,
//! `PROTO.GETFIELD`, `PROTO.SCAN`, `PROTO.FIND`).

use bytes::Bytes;
use ember_core::{ProtoFindRequest, ShardRequest, ShardResponse};
use ember_protocol::Frame;

use super::ExecCtx;

fn protobuf_disabled() -> Frame {
    Frame::Error("ERR protobuf support is not enabled".into())
}

pub(in crate::connection) async fn proto_register(
    name: String,
    descriptor: Bytes,
    cx: &ExecCtx<'_>,
) -> Frame {
    let Some(registry) = cx.engine.schema_registry() else {
        return protobuf_disabled();
    };
    let result = {
        let mut reg = match registry.write() {
            Ok(r) => r,
            Err(_) => return Frame::Error("ERR schema registry lock poisoned".into()),
        };
        reg.register(name.clone(), descriptor.clone())
    };
    match result {
        Ok(types) => {
            // persist the registration to all shards' AOF and surface any error
            if let Err(e) = cx
                .engine
                .broadcast_ok(|| ShardRequest::ProtoRegisterAof {
                    name: name.clone(),
                    descriptor: descriptor.clone(),
                })
                .await
            {
                tracing::warn!("failed to persist proto registration to AOF: {e}");
                return super::broadcast_error(e);
            }
            Frame::Array(
                types
                    .into_iter()
                    .map(|t| Frame::Bulk(Bytes::from(t)))
                    .collect(),
            )
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

pub(in crate::connection) fn proto_schemas(cx: &ExecCtx<'_>) -> Frame {
    let Some(registry) = cx.engine.schema_registry() else {
        return protobuf_disabled();
    };
    let reg = match registry.read() {
        Ok(r) => r,
        Err(_) => return Frame::Error("ERR schema registry lock poisoned".into()),
    };
    Frame::Array(
        reg.schema_names()
            .into_iter()
            .map(|n| Frame::Bulk(Bytes::from(n)))
            .collect(),
    )
}

pub(in crate::connection) fn proto_describe(name: String, cx: &ExecCtx<'_>) -> Frame {
    let Some(registry) = cx.engine.schema_registry() else {
        return protobuf_disabled();
    };
    let reg = match registry.read() {
        Ok(r) => r,
        Err(_) => return Frame::Error("ERR schema registry lock poisoned".into()),
    };
    match reg.describe(&name) {
        Some(types) => Frame::Array(
            types
                .into_iter()
                .map(|t| Frame::Bulk(Bytes::from(t)))
                .collect(),
        ),
        None => Frame::Error(format!("ERR unknown schema '{name}'")),
    }
}

pub(in crate::connection) async fn proto_get_field(
    key: String,
    field_path: String,
    cx: &ExecCtx<'_>,
) -> Frame {
    let Some(registry) = cx.engine.schema_registry() else {
        return protobuf_disabled();
    };
    let idx = cx.engine.shard_for_key(&key);
    let req = ShardRequest::ProtoGet { key };
    match cx.engine.send_to_shard(idx, req).await {
        Ok(ShardResponse::ProtoValue(Some(boxed))) => {
            let (type_name, data, _ttl) = *boxed;
            let reg = match registry.read() {
                Ok(r) => r,
                Err(_) => return Frame::Error("ERR schema registry lock poisoned".into()),
            };
            match reg.get_field(&type_name, &data, &field_path) {
                Ok(frame) => frame,
                Err(e) => Frame::Error(format!("ERR {e}")),
            }
        }
        Ok(ShardResponse::ProtoValue(None)) => Frame::Null,
        Ok(ShardResponse::WrongType) => super::wrongtype_error(),
        Ok(ShardResponse::Err(msg)) => Frame::Error(msg),
        Ok(other) => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

pub(in crate::connection) async fn proto_scan(
    cursor: u64,
    pattern: Option<String>,
    count: Option<usize>,
    type_name: Option<String>,
    cx: &ExecCtx<'_>,
) -> Frame {
    if cx.engine.schema_registry().is_none() {
        return protobuf_disabled();
    }
    super::shard_scan_filtered(
        cursor,
        count,
        cx,
        |pos, rem| ShardRequest::ProtoScan {
            cursor: pos,
            count: rem,
            pattern: pattern.clone(),
            type_name: type_name.clone(),
        },
        |key| cx.session.allows_key(key),
    )
    .await
}

pub(in crate::connection) async fn proto_find(
    cursor: u64,
    field_path: String,
    field_value: String,
    pattern: Option<String>,
    type_name: Option<String>,
    count: Option<usize>,
    cx: &ExecCtx<'_>,
) -> Frame {
    if cx.engine.schema_registry().is_none() {
        return protobuf_disabled();
    }
    super::shard_scan_filtered(
        cursor,
        count,
        cx,
        |pos, rem| {
            ShardRequest::ProtoFind(Box::new(ProtoFindRequest {
                cursor: pos,
                count: rem,
                pattern: pattern.clone(),
                type_name: type_name.clone(),
                field_path: field_path.clone(),
                field_value: field_value.clone(),
            }))
        },
        |key| cx.session.allows_key(key),
    )
    .await
}
