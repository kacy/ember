//! Parsers for list commands.

use bytes::Bytes;

use crate::command::Command;
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{
    extract_bytes, extract_bytes_vec, extract_string, extract_strings, parse_i64, parse_numkeys,
    parse_timeout, parse_usize, uppercase_arg, wrong_arity, MAX_KEYWORD_LEN,
};

/// LPUSH / RPUSH: `key value [value ...]`.
pub(super) fn parse_push(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(String, Vec<Bytes>) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity(cmd));
    }
    let key = extract_string(&args[0])?;
    let values = extract_bytes_vec(&args[1..])?;
    Ok(make(key, values))
}

/// LPOP / RPOP: `key [count]`.
pub(super) fn parse_pop(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(String, Option<usize>) -> Command,
) -> Result<Command, ProtocolError> {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity(cmd));
    }
    let key = extract_string(&args[0])?;
    let count = args.get(1).map(|f| parse_usize(f, cmd)).transpose()?;
    Ok(make(key, count))
}

/// BLPOP / BRPOP: `key [key ...] timeout`.
pub(super) fn parse_bpop(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(Vec<String>, f64) -> Command,
) -> Result<Command, ProtocolError> {
    let Some((timeout_frame, key_frames)) = args.split_last() else {
        return Err(wrong_arity(cmd));
    };
    if key_frames.is_empty() {
        return Err(wrong_arity(cmd));
    }
    let timeout_secs = parse_timeout(timeout_frame, cmd)?;
    let keys = extract_strings(key_frames)?;
    Ok(make(keys, timeout_secs))
}

pub(super) fn parse_lset(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("LSET"));
    }
    let key = extract_string(&args[0])?;
    let index = parse_i64(&args[1], "LSET")?;
    let value = extract_bytes(&args[2])?;
    Ok(Command::LSet { key, index, value })
}

pub(super) fn parse_linsert(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 4 {
        return Err(wrong_arity("LINSERT"));
    }
    let key = extract_string(&args[0])?;
    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let before = match uppercase_arg(&args[1], &mut kw)? {
        "BEFORE" => true,
        "AFTER" => false,
        _ => return Err(ProtocolError::InvalidCommandFrame("syntax error".into())),
    };
    let pivot = extract_bytes(&args[2])?;
    let value = extract_bytes(&args[3])?;
    Ok(Command::LInsert {
        key,
        before,
        pivot,
        value,
    })
}

pub(super) fn parse_lrem(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("LREM"));
    }
    let key = extract_string(&args[0])?;
    let count = parse_i64(&args[1], "LREM")?;
    let value = extract_bytes(&args[2])?;
    Ok(Command::LRem { key, count, value })
}

pub(super) fn parse_lpos(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity("LPOS"));
    }
    let key = extract_string(&args[0])?;
    let element = extract_bytes(&args[1])?;

    let mut rank: i64 = 1;
    let mut count: Option<usize> = None;
    let mut maxlen: usize = 0;

    let mut i = 2;
    while i < args.len() {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let opt = uppercase_arg(&args[i], &mut kw)?;
        match opt {
            "RANK" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| ProtocolError::InvalidCommandFrame("syntax error".into()))?;
                rank = parse_i64(val, "LPOS")?;
                if rank == 0 {
                    return Err(ProtocolError::InvalidCommandFrame(
                        "RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative values for starting from the end of the list".into(),
                    ));
                }
            }
            "COUNT" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| ProtocolError::InvalidCommandFrame("syntax error".into()))?;
                let n = parse_i64(val, "LPOS")?;
                if n < 0 {
                    return Err(ProtocolError::InvalidCommandFrame(
                        "COUNT can't be negative".into(),
                    ));
                }
                count = Some(usize::try_from(n).map_err(|_| {
                    ProtocolError::InvalidCommandFrame("COUNT is out of range".into())
                })?);
            }
            "MAXLEN" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| ProtocolError::InvalidCommandFrame("syntax error".into()))?;
                let n = parse_i64(val, "LPOS")?;
                if n < 0 {
                    return Err(ProtocolError::InvalidCommandFrame(
                        "MAXLEN can't be negative".into(),
                    ));
                }
                maxlen = usize::try_from(n).map_err(|_| {
                    ProtocolError::InvalidCommandFrame("MAXLEN is out of range".into())
                })?;
            }
            _ => return Err(ProtocolError::InvalidCommandFrame("syntax error".into())),
        }
        i += 1;
    }

    Ok(Command::LPos {
        key,
        element,
        rank,
        count,
        maxlen,
    })
}

pub(super) fn parse_lmpop(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 3 {
        return Err(wrong_arity("LMPOP"));
    }
    let (keys, rest) = parse_numkeys(args, "LMPOP")?;
    let (left, count) = parse_mpop_tail(rest, "LMPOP", "LEFT", "RIGHT")?;
    Ok(Command::Lmpop { keys, left, count })
}

/// Parses the `<side> [COUNT n]` tail shared by LMPOP and ZMPOP.
///
/// Returns `true` when the side is `first` (LEFT or MIN), and the count,
/// which defaults to 1.
pub(super) fn parse_mpop_tail(
    rest: &[Frame],
    cmd: &'static str,
    first: &str,
    second: &str,
) -> Result<(bool, usize), ProtocolError> {
    let (side, count) = match rest {
        [side] => (side, 1),
        [side, tag, n] => {
            let mut kw = [0u8; MAX_KEYWORD_LEN];
            if uppercase_arg(tag, &mut kw)? != "COUNT" {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "{cmd}: expected COUNT"
                )));
            }
            let n = parse_usize(n, cmd)?;
            if n == 0 {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "{cmd}: COUNT must be positive"
                )));
            }
            (side, n)
        }
        _ => return Err(wrong_arity(cmd)),
    };
    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let side = uppercase_arg(side, &mut kw)?;
    if side == first {
        Ok((true, count))
    } else if side == second {
        Ok((false, count))
    } else {
        Err(ProtocolError::InvalidCommandFrame(format!(
            "{cmd}: expected {first} or {second}"
        )))
    }
}

pub(super) fn parse_lmove(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 4 {
        return Err(wrong_arity("LMOVE"));
    }
    let source = extract_string(&args[0])?;
    let destination = extract_string(&args[1])?;

    let parse_side = |frame: &Frame, label: &str| {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        match uppercase_arg(frame, &mut kw)? {
            "LEFT" => Ok(true),
            "RIGHT" => Ok(false),
            other => Err(ProtocolError::InvalidCommandFrame(format!(
                "LMOVE: invalid {label} '{other}', expected LEFT or RIGHT"
            ))),
        }
    };

    let src_left = parse_side(&args[2], "wherefrom")?;
    let dst_left = parse_side(&args[3], "whereto")?;

    Ok(Command::LMove {
        source,
        destination,
        src_left,
        dst_left,
    })
}
