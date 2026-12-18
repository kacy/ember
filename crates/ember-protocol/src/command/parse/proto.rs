//! Parsers for protobuf commands.

use crate::command::Command;
use crate::error::ProtocolError;
use crate::types::Frame;

use super::strings::parse_set_options;
use super::{extract_bytes, extract_string, parse_scan_options, parse_u64, wrong_arity};

pub(super) fn parse_proto_set(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 3 {
        return Err(wrong_arity("PROTO.SET"));
    }

    let key = extract_string(&args[0])?;
    let type_name = extract_string(&args[1])?;
    let data = extract_bytes(&args[2])?;
    let (expire, nx, xx) = parse_set_options(&args[3..], "PROTO.SET")?;

    Ok(Command::ProtoSet {
        key,
        type_name,
        data,
        expire,
        nx,
        xx,
    })
}

pub(super) fn parse_proto_setfield(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("PROTO.SETFIELD"));
    }
    let key = extract_string(&args[0])?;
    let field_path = extract_string(&args[1])?;
    let value = extract_string(&args[2])?;
    Ok(Command::ProtoSetField {
        key,
        field_path,
        value,
    })
}

pub(super) fn parse_proto_scan(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((cursor_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("PROTO.SCAN"));
    };
    let cursor = parse_u64(cursor_frame, "PROTO.SCAN")?;
    let opts = parse_scan_options(rest, "PROTO.SCAN", true)?;

    Ok(Command::ProtoScan {
        cursor,
        pattern: opts.pattern,
        count: opts.count,
        type_name: opts.type_name,
    })
}

pub(super) fn parse_proto_find(args: &[Frame]) -> Result<Command, ProtocolError> {
    // minimum: cursor field_path value
    if args.len() < 3 {
        return Err(wrong_arity("PROTO.FIND"));
    }
    let cursor = parse_u64(&args[0], "PROTO.FIND")?;
    let field_path = extract_string(&args[1])?;
    let field_value = extract_string(&args[2])?;
    let opts = parse_scan_options(&args[3..], "PROTO.FIND", true)?;

    Ok(Command::ProtoFind {
        cursor,
        field_path,
        field_value,
        pattern: opts.pattern,
        type_name: opts.type_name,
        count: opts.count,
    })
}
