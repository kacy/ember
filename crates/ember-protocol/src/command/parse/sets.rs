//! Parsers for set commands.

use crate::command::Command;
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{
    extract_raw_bytes, extract_string, parse_i64, parse_numkeys, parse_usize, wrong_arity,
};

pub(super) fn parse_smove(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("SMOVE"));
    }
    let source = extract_string(&args[0])?;
    let destination = extract_string(&args[1])?;
    let member = extract_string(&args[2])?;
    Ok(Command::SMove {
        source,
        destination,
        member,
    })
}

pub(super) fn parse_sintercard(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity("SINTERCARD"));
    }
    let (keys, rest) = parse_numkeys(args, "SINTERCARD")?;
    let limit = match rest {
        [] => 0,
        [tag, n] => {
            if !extract_raw_bytes(tag)?.eq_ignore_ascii_case(b"LIMIT") {
                return Err(ProtocolError::InvalidCommandFrame(
                    "SINTERCARD: expected LIMIT keyword".into(),
                ));
            }
            parse_usize(n, "SINTERCARD")?
        }
        _ => return Err(wrong_arity("SINTERCARD")),
    };
    Ok(Command::SInterCard { keys, limit })
}

pub(super) fn parse_srandmember(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity("SRANDMEMBER"));
    }
    let key = extract_string(&args[0])?;
    let count = args
        .get(1)
        .map(|f| parse_i64(f, "SRANDMEMBER"))
        .transpose()?;
    Ok(Command::SRandMember { key, count })
}
