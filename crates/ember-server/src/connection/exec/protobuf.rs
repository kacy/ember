//! Protobuf command handlers (`PROTO.REGISTER`, `PROTO.SCHEMAS`, `PROTO.DESCRIBE`,
//! `PROTO.GETFIELD`, `PROTO.SCAN`, `PROTO.FIND`).

use std::sync::RwLockReadGuard;

use bytes::Bytes;
use ember_core::schema::{SchemaRegistry, SharedSchemaRegistry};
use ember_core::{Engine, ProtoFindRequest, ShardRequest, ShardResponse};
use ember_protocol::Frame;

use super::ExecCtx;

/// Returns the shared schema registry, or an error frame if protobuf is disabled.
pub(in crate::connection) fn require_schema_registry(
    engine: &Engine,
) -> Result<&SharedSchemaRegistry, Frame> {
    engine
        .schema_registry()
        .ok_or_else(|| Frame::Error("ERR protobuf support is not enabled".into()))
}

/// Acquires a read lock on the schema registry, mapping lock poisoning to a RESP error.
pub(in crate::connection) fn read_schema_registry(
    registry: &SharedSchemaRegistry,
) -> Result<RwLockReadGuard<'_, SchemaRegistry>, Frame> {
    registry
        .read()
        .map_err(|_| Frame::Error("ERR schema registry lock poisoned".into()))
}

pub(in crate::connection) async fn proto_register(
    name: String,
    descriptor: Bytes,
    cx: &ExecCtx<'_>,
) -> Frame {
    let registry = match require_schema_registry(cx.engine) {
        Ok(r) => r,
        Err(err) => return err,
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
            // Persist the registration to all shards' AOF and surface any error.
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
    let registry = match require_schema_registry(cx.engine) {
        Ok(r) => r,
        Err(err) => return err,
    };
    let reg = match read_schema_registry(registry) {
        Ok(r) => r,
        Err(err) => return err,
    };
    Frame::Array(
        reg.schema_names()
            .into_iter()
            .map(|n| Frame::Bulk(Bytes::from(n)))
            .collect(),
    )
}

pub(in crate::connection) fn proto_describe(name: String, cx: &ExecCtx<'_>) -> Frame {
    let registry = match require_schema_registry(cx.engine) {
        Ok(r) => r,
        Err(err) => return err,
    };
    let reg = match read_schema_registry(registry) {
        Ok(r) => r,
        Err(err) => return err,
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
    let registry = match require_schema_registry(cx.engine) {
        Ok(r) => r,
        Err(err) => return err,
    };
    let idx = cx.engine.shard_for_key(&key);
    let req = ShardRequest::ProtoGet { key };
    match cx.engine.send_to_shard(idx, req).await {
        Ok(ShardResponse::ProtoValue(Some(boxed))) => {
            let (type_name, data, _ttl) = *boxed;
            let reg = match read_schema_registry(registry) {
                Ok(r) => r,
                Err(err) => return err,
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
    if let Err(err) = require_schema_registry(cx.engine) {
        return err;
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
    if let Err(err) = require_schema_registry(cx.engine) {
        return err;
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
