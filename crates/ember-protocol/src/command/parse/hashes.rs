//! Parsers for hash commands.

use crate::command::Command;
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{extract_bytes, extract_string, parse_f64, parse_i64, wrong_arity};

fn parse_hash_set_fields(
    args: &[Frame],
    cmd: &'static str,
) -> Result<(String, Vec<(String, bytes::Bytes)>), ProtocolError> {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
        return Err(wrong_arity(cmd));
    }

    let key = extract_string(&args[0])?;
    let mut fields = Vec::with_capacity((args.len() - 1) / 2);

    for [f, v] in args[1..].as_chunks::<2>().0 {
        fields.push((extract_string(f)?, extract_bytes(v)?));
    }

    Ok((key, fields))
}

pub(super) fn parse_hset(args: &[Frame]) -> Result<Command, ProtocolError> {
    // HSET key field value [field value ...]
    let (key, fields) = parse_hash_set_fields(args, "HSET")?;
    Ok(Command::HSet { key, fields })
}

pub(super) fn parse_hmset(args: &[Frame]) -> Result<Command, ProtocolError> {
    // HMSET key field value [field value ...]
    let (key, fields) = parse_hash_set_fields(args, "HMSET")?;
    Ok(Command::HMSet { key, fields })
}

pub(super) fn parse_hincrby(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("HINCRBY"));
    }
    let key = extract_string(&args[0])?;
    let field = extract_string(&args[1])?;
    let delta = parse_i64(&args[2], "HINCRBY")?;
    Ok(Command::HIncrBy { key, field, delta })
}

pub(super) fn parse_hincrbyfloat(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("HINCRBYFLOAT"));
    }
    let key = extract_string(&args[0])?;
    let field = extract_string(&args[1])?;
    let delta = parse_f64(&args[2], "HINCRBYFLOAT")?;
    Ok(Command::HIncrByFloat { key, field, delta })
}
