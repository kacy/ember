//! String and bitmap command handlers for the gRPC service.

use bytes::Bytes;
use ember_protocol::command::{BitOpKind, BitRange, BitRangeUnit, SetExpire};
use ember_protocol::Command;
use tonic::{Request, Response, Status};

use super::{proto, reply, EmberService};

pub(super) async fn get(
    svc: &EmberService,
    request: Request<proto::GetRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc.call(request, |r| Command::Get { key: r.key }).await?;
    reply::get_response(frame)
}

pub(super) async fn set(
    svc: &EmberService,
    request: Request<proto::SetRequest>,
) -> Result<Response<proto::SetResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            if r.nx && r.xx {
                return Err(Status::invalid_argument(
                    "NX and XX options are mutually exclusive",
                ));
            }
            let expire = set_expire(r.expire_seconds, r.expire_millis)?;
            Ok(Command::Set {
                expire,
                key: r.key,
                value: Bytes::from(r.value),
                nx: r.nx,
                xx: r.xx,
            })
        })
        .await?;
    Ok(Response::new(proto::SetResponse {
        ok: reply::flag(frame)?,
    }))
}

pub(super) async fn m_get(
    svc: &EmberService,
    request: Request<proto::MGetRequest>,
) -> Result<Response<proto::MGetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::MGet { keys: r.keys })
        .await?;
    let values = reply::opt_byte_list(frame)?
        .into_iter()
        .map(|value| proto::OptionalValue { value })
        .collect();
    Ok(Response::new(proto::MGetResponse { values }))
}

pub(super) async fn m_set(
    svc: &EmberService,
    request: Request<proto::MSetRequest>,
) -> Result<Response<proto::MSetResponse>, Status> {
    svc.call(request, |r| Command::MSet {
        pairs: key_values(r.pairs),
    })
    .await?;
    Ok(Response::new(proto::MSetResponse {}))
}

pub(super) async fn incr(
    svc: &EmberService,
    request: Request<proto::IncrRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |r| Command::Incr { key: r.key }).await?;
    reply::int_response(frame)
}

pub(super) async fn incr_by(
    svc: &EmberService,
    request: Request<proto::IncrByRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::IncrBy {
            key: r.key,
            delta: r.delta,
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn decr_by(
    svc: &EmberService,
    request: Request<proto::DecrByRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::DecrBy {
            key: r.key,
            delta: r.delta,
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn incr_by_float(
    svc: &EmberService,
    request: Request<proto::IncrByFloatRequest>,
) -> Result<Response<proto::FloatResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::IncrByFloat {
            key: r.key,
            delta: r.delta,
        })
        .await?;
    Ok(Response::new(proto::FloatResponse {
        value: reply::string(frame)?,
    }))
}

pub(super) async fn append(
    svc: &EmberService,
    request: Request<proto::AppendRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Append {
            key: r.key,
            value: Bytes::from(r.value),
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn strlen(
    svc: &EmberService,
    request: Request<proto::StrlenRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Strlen { key: r.key })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn decr(
    svc: &EmberService,
    request: Request<proto::DecrRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |r| Command::Decr { key: r.key }).await?;
    reply::int_response(frame)
}

pub(super) async fn get_del(
    svc: &EmberService,
    request: Request<proto::GetDelRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::GetDel { key: r.key })
        .await?;
    reply::get_response(frame)
}

pub(super) async fn get_ex(
    svc: &EmberService,
    request: Request<proto::GetExRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            let expire = getex_expiry(&r)?;
            Ok(Command::GetEx { expire, key: r.key })
        })
        .await?;
    reply::get_response(frame)
}

/// Maps the GETEX expiry fields to the command's convention: `None` leaves
/// the TTL alone, `Some(None)` removes it, and `Some(Some(_))` sets it.
///
/// Rejects mutually exclusive option combinations (`persist` with a TTL, or
/// both `expire_seconds` and `expire_millis`).
fn getex_expiry(req: &proto::GetExRequest) -> Result<Option<Option<SetExpire>>, Status> {
    if req.persist && (req.expire_seconds > 0 || req.expire_millis > 0) {
        return Err(Status::invalid_argument(
            "PERSIST and EX/PX options are mutually exclusive",
        ));
    }
    if req.persist {
        Ok(Some(None))
    } else {
        Ok(set_expire(req.expire_seconds, req.expire_millis)?.map(Some))
    }
}

/// The expiry for a pair of seconds and milliseconds fields, where 0 means
/// unset. Rejects requests that set both.
fn set_expire(seconds: u64, millis: u64) -> Result<Option<SetExpire>, Status> {
    if seconds > 0 && millis > 0 {
        return Err(Status::invalid_argument(
            "EX and PX options are mutually exclusive",
        ));
    }
    if millis > 0 {
        Ok(Some(SetExpire::Px(millis)))
    } else if seconds > 0 {
        Ok(Some(SetExpire::Ex(seconds)))
    } else {
        Ok(None)
    }
}

pub(super) async fn get_range(
    svc: &EmberService,
    request: Request<proto::GetRangeRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::GetRange {
            key: r.key,
            start: r.start,
            end: r.end,
        })
        .await?;
    reply::get_response(frame)
}

pub(super) async fn set_range(
    svc: &EmberService,
    request: Request<proto::SetRangeRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            let offset = usize::try_from(r.offset)
                .map_err(|_| Status::invalid_argument("offset must not be negative"))?;
            Ok(Command::SetRange {
                key: r.key,
                offset,
                value: Bytes::from(r.value),
            })
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn getset(
    svc: &EmberService,
    request: Request<proto::GetsetRequest>,
) -> Result<Response<proto::GetResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::GetSet {
            key: r.key,
            value: Bytes::from(r.value),
        })
        .await?;
    reply::get_response(frame)
}

pub(super) async fn msetnx(
    svc: &EmberService,
    request: Request<proto::MsetnxRequest>,
) -> Result<Response<proto::BoolResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            if r.pairs.is_empty() {
                return Err(Status::invalid_argument("at least one pair required"));
            }
            Ok(Command::MSetNx {
                pairs: key_values(r.pairs),
            })
        })
        .await?;
    reply::bool_response(frame)
}

pub(super) async fn getbit(
    svc: &EmberService,
    request: Request<proto::GetbitRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::GetBit {
            key: r.key,
            offset: r.offset,
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn setbit(
    svc: &EmberService,
    request: Request<proto::SetbitRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::SetBit {
                key: r.key,
                offset: r.offset,
                value: bit(r.value, "bit value must be 0 or 1")?,
            })
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn bitcount(
    svc: &EmberService,
    request: Request<proto::BitcountRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::BitCount {
                range: bit_range(r.has_range, r.start, r.end, &r.unit)?,
                key: r.key,
            })
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn bitpos(
    svc: &EmberService,
    request: Request<proto::BitposRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .try_call(request, |r| {
            Ok(Command::BitPos {
                bit: bit(r.bit, "bit argument must be 0 or 1")?,
                range: bit_range(r.has_range, r.start, r.end, &r.unit)?,
                key: r.key,
            })
        })
        .await?;
    reply::int_response(frame)
}

fn parse_bitop_command(r: proto::BitopRequest) -> Result<Command, Status> {
    if r.keys.is_empty() {
        return Err(Status::invalid_argument("at least one source key required"));
    }
    let op = match r.op.to_uppercase().as_str() {
        "AND" => BitOpKind::And,
        "OR" => BitOpKind::Or,
        "XOR" => BitOpKind::Xor,
        "NOT" => BitOpKind::Not,
        other => {
            return Err(Status::invalid_argument(format!(
                "unsupported BITOP operation: {other}"
            )));
        }
    };
    if matches!(op, BitOpKind::Not) && r.keys.len() != 1 {
        return Err(Status::invalid_argument(
            "BITOP NOT must be called with a single source key",
        ));
    }
    Ok(Command::BitOp {
        op,
        dest: r.dest,
        keys: r.keys,
    })
}

pub(super) async fn bitop(
    svc: &EmberService,
    request: Request<proto::BitopRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.try_call(request, parse_bitop_command).await?;
    reply::int_response(frame)
}

fn bit(value: u32, msg: &'static str) -> Result<u8, Status> {
    match value {
        0 | 1 => Ok(value as u8),
        _ => Err(Status::invalid_argument(msg)),
    }
}

fn bit_range(
    has_range: bool,
    start: i64,
    end: i64,
    unit: &str,
) -> Result<Option<BitRange>, Status> {
    if !has_range {
        return Ok(None);
    }
    let unit = if unit.is_empty() || unit.eq_ignore_ascii_case("BYTE") {
        BitRangeUnit::Byte
    } else if unit.eq_ignore_ascii_case("BIT") {
        BitRangeUnit::Bit
    } else {
        return Err(Status::invalid_argument(format!(
            "invalid bit range unit '{unit}', expected BYTE or BIT"
        )));
    };
    Ok(Some(BitRange { start, end, unit }))
}

fn key_values(pairs: Vec<proto::KeyValue>) -> Vec<(String, Bytes)> {
    pairs
        .into_iter()
        .map(|kv| (kv.key, Bytes::from(kv.value)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn getex_expiry_keeps_huge_seconds() {
        let req = proto::GetExRequest {
            expire_seconds: u64::MAX,
            ..Default::default()
        };
        assert_eq!(
            getex_expiry(&req).unwrap(),
            Some(Some(SetExpire::Ex(u64::MAX)))
        );
    }

    #[test]
    fn bitop_not_rejects_multiple_source_keys() {
        let req = proto::BitopRequest {
            op: "NOT".into(),
            dest: "d".into(),
            keys: vec!["k1".into(), "k2".into()],
        };
        let err = parse_bitop_command(req).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let ok_req = proto::BitopRequest {
            op: "NOT".into(),
            dest: "d".into(),
            keys: vec!["k1".into()],
        };
        assert!(parse_bitop_command(ok_req).is_ok());
    }

    #[test]
    fn set_expire_and_getex_reject_mutually_exclusive_options() {
        assert_eq!(set_expire(0, 0).unwrap(), None);
        assert_eq!(set_expire(10, 0).unwrap(), Some(SetExpire::Ex(10)));
        assert_eq!(set_expire(0, 500).unwrap(), Some(SetExpire::Px(500)));
        assert_eq!(
            set_expire(10, 500).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let persist_and_ex = proto::GetExRequest {
            persist: true,
            expire_seconds: 10,
            ..Default::default()
        };
        assert_eq!(
            getex_expiry(&persist_and_ex).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let persist_and_px = proto::GetExRequest {
            persist: true,
            expire_millis: 500,
            ..Default::default()
        };
        assert_eq!(
            getex_expiry(&persist_and_px).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let ex_and_px = proto::GetExRequest {
            expire_seconds: 10,
            expire_millis: 500,
            ..Default::default()
        };
        assert_eq!(
            getex_expiry(&ex_and_px).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn bit_range_validates_unit_case_insensitively() {
        assert_eq!(bit_range(false, 0, 1, "BOGUS").unwrap(), None);
        assert_eq!(
            bit_range(true, 1, 2, "").unwrap(),
            Some(BitRange {
                start: 1,
                end: 2,
                unit: BitRangeUnit::Byte,
            })
        );
        assert_eq!(
            bit_range(true, 1, 2, "byte").unwrap(),
            Some(BitRange {
                start: 1,
                end: 2,
                unit: BitRangeUnit::Byte,
            })
        );
        assert_eq!(
            bit_range(true, 1, 2, "bit").unwrap(),
            Some(BitRange {
                start: 1,
                end: 2,
                unit: BitRangeUnit::Bit,
            })
        );
        assert_eq!(
            bit_range(true, 1, 2, "BiT").unwrap(),
            Some(BitRange {
                start: 1,
                end: 2,
                unit: BitRangeUnit::Bit,
            })
        );
        assert_eq!(
            bit_range(true, 1, 2, "BYTES").unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}
