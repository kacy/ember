//! Parsers for string and bitmap commands.

use bytes::Bytes;

use crate::command::{BitOpKind, BitRange, BitRangeUnit, Command, SetExpire};
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{
    extract_bytes, extract_string, extract_strings, parse_f64, parse_i64, parse_positive_expire,
    parse_u64, parse_usize, take_bytes, uppercase_arg, wrong_arity, MAX_KEYWORD_LEN,
};

/// Parses NX / XX / EX / PX options from a slice of command arguments.
///
/// Returns `(expire, nx, xx)`. `cmd` is used in error messages.
#[inline(never)]
pub(super) fn parse_set_options(
    args: &[Frame],
    cmd: &'static str,
) -> Result<(Option<SetExpire>, bool, bool), ProtocolError> {
    let mut expire = None;
    let mut nx = false;
    let mut xx = false;
    let mut idx = 0;

    while idx < args.len() {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let flag = uppercase_arg(&args[idx], &mut kw)?;
        match flag {
            "NX" => {
                nx = true;
                idx += 1;
            }
            "XX" => {
                xx = true;
                idx += 1;
            }
            "EX" | "PX" => {
                idx += 1;
                let Some(val) = args.get(idx) else {
                    return Err(wrong_arity(cmd));
                };
                let amount = parse_positive_expire(val, cmd)?;
                expire = Some(if flag == "EX" {
                    SetExpire::Ex(amount)
                } else {
                    SetExpire::Px(amount)
                });
                idx += 1;
            }
            _ => {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "unsupported {cmd} option '{flag}'"
                )));
            }
        }
    }

    if nx && xx {
        return Err(ProtocolError::InvalidCommandFrame(
            "XX and NX options at the same time are not compatible".into(),
        ));
    }

    Ok((expire, nx, xx))
}

#[inline]
pub(super) fn parse_set_mut(args: &mut [Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity("SET"));
    }

    let key = extract_string(&args[0])?;
    let value = take_bytes(&mut args[1])?;
    let (expire, nx, xx) = if args.len() == 2 {
        (None, false, false)
    } else {
        parse_set_options(&args[2..], "SET")?
    };

    Ok(Command::Set {
        key,
        value,
        expire,
        nx,
        xx,
    })
}

pub(super) fn parse_set(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity("SET"));
    }

    let key = extract_string(&args[0])?;
    let value = extract_bytes(&args[1])?;
    let (expire, nx, xx) = if args.len() == 2 {
        (None, false, false)
    } else {
        parse_set_options(&args[2..], "SET")?
    };

    Ok(Command::Set {
        key,
        value,
        expire,
        nx,
        xx,
    })
}

pub(super) fn parse_incrbyfloat(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 2 {
        return Err(wrong_arity("INCRBYFLOAT"));
    }
    let key = extract_string(&args[0])?;
    let delta = parse_f64(&args[1], "INCRBYFLOAT")?;
    Ok(Command::IncrByFloat { key, delta })
}

/// SETEX / PSETEX: `key ttl value`.
pub(super) fn parse_setex(
    args: &[Frame],
    cmd: &'static str,
    make_expire: fn(u64) -> SetExpire,
) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity(cmd));
    }
    let key = extract_string(&args[0])?;
    let ttl = parse_positive_expire(&args[1], cmd)?;
    let value = extract_bytes(&args[2])?;
    Ok(Command::Set {
        key,
        value,
        expire: Some(make_expire(ttl)),
        nx: false,
        xx: false,
    })
}

/// SETRANGE key offset value.
pub(super) fn parse_setrange(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("SETRANGE"));
    }
    let key = extract_string(&args[0])?;
    let offset = parse_usize(&args[1], "SETRANGE")?;
    let value = extract_bytes(&args[2])?;
    Ok(Command::SetRange { key, offset, value })
}

/// SETBIT key offset value.
pub(super) fn parse_setbit(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("SETBIT"));
    }
    let key = extract_string(&args[0])?;
    let offset = parse_u64(&args[1], "SETBIT")?;
    let raw = parse_u64(&args[2], "SETBIT")?;
    if raw > 1 {
        return Err(ProtocolError::InvalidCommandFrame(
            "SETBIT: bit value must be 0 or 1".into(),
        ));
    }
    Ok(Command::SetBit {
        key,
        offset,
        value: raw as u8,
    })
}

/// Parses an optional `[start end [BYTE|BIT]]` suffix for BITCOUNT / BITPOS.
///
/// Accepts 0, 2, or 3 trailing arguments. Returns `None` when there are none.
fn parse_bit_range(args: &[Frame], cmd: &str) -> Result<Option<BitRange>, ProtocolError> {
    match args.len() {
        0 => Ok(None),
        2 | 3 => {
            let start = parse_i64(&args[0], cmd)?;
            let end = parse_i64(&args[1], cmd)?;
            let unit = if args.len() == 3 {
                let mut kw = [0u8; MAX_KEYWORD_LEN];
                match uppercase_arg(&args[2], &mut kw)? {
                    "BYTE" => BitRangeUnit::Byte,
                    "BIT" => BitRangeUnit::Bit,
                    other => {
                        return Err(ProtocolError::InvalidCommandFrame(format!(
                            "{cmd}: invalid unit '{other}', expected BYTE or BIT"
                        )));
                    }
                }
            } else {
                BitRangeUnit::Byte
            };
            Ok(Some(BitRange { start, end, unit }))
        }
        _ => Err(ProtocolError::InvalidCommandFrame(format!(
            "{cmd}: wrong number of arguments"
        ))),
    }
}

/// BITCOUNT key [start end [BYTE|BIT]].
pub(super) fn parse_bitcount(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.is_empty() {
        return Err(wrong_arity("BITCOUNT"));
    }
    let key = extract_string(&args[0])?;
    let range = parse_bit_range(&args[1..], "BITCOUNT")?;
    Ok(Command::BitCount { key, range })
}

/// BITPOS key bit [start [end [BYTE|BIT]]].
///
/// Redis allows 1, 2, or 3 trailing args (start, start+end, start+end+unit).
/// No trailing args means "search the whole string".
pub(super) fn parse_bitpos(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity("BITPOS"));
    }
    let key = extract_string(&args[0])?;
    let raw = parse_u64(&args[1], "BITPOS")?;
    if raw > 1 {
        return Err(ProtocolError::InvalidCommandFrame(
            "BITPOS: bit value must be 0 or 1".into(),
        ));
    }
    let bit = raw as u8;
    let range = match args.len() - 2 {
        0 => None,
        1 => {
            let start = parse_i64(&args[2], "BITPOS")?;
            Some(BitRange {
                start,
                end: -1,
                unit: BitRangeUnit::Byte,
            })
        }
        2 | 3 => parse_bit_range(&args[2..], "BITPOS")?,
        _ => {
            return Err(ProtocolError::InvalidCommandFrame(
                "BITPOS: wrong number of arguments".into(),
            ));
        }
    };
    Ok(Command::BitPos { key, bit, range })
}

/// BITOP AND|OR|XOR|NOT destkey key [key ...].
pub(super) fn parse_bitop(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 3 {
        return Err(wrong_arity("BITOP"));
    }
    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let op = match uppercase_arg(&args[0], &mut kw)? {
        "AND" => BitOpKind::And,
        "OR" => BitOpKind::Or,
        "XOR" => BitOpKind::Xor,
        "NOT" => BitOpKind::Not,
        other => {
            return Err(ProtocolError::InvalidCommandFrame(format!(
                "BITOP: unknown operation '{other}'"
            )));
        }
    };
    let dest = extract_string(&args[1])?;
    let keys = extract_strings(&args[2..])?;
    if op == BitOpKind::Not && keys.len() != 1 {
        return Err(ProtocolError::InvalidCommandFrame(
            "BITOP NOT must be called with a single source key".into(),
        ));
    }
    Ok(Command::BitOp { op, dest, keys })
}

/// MSET / MSETNX: `key value [key value ...]`.
pub(super) fn parse_mset(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(Vec<(String, Bytes)>) -> Command,
) -> Result<Command, ProtocolError> {
    if args.is_empty() || !args.len().is_multiple_of(2) {
        return Err(wrong_arity(cmd));
    }
    let mut pairs = Vec::with_capacity(args.len() / 2);
    for [k, v] in args.as_chunks::<2>().0 {
        pairs.push((extract_string(k)?, extract_bytes(v)?));
    }
    Ok(make(pairs))
}

pub(super) fn parse_getex(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((key_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("GETEX"));
    };
    let key = extract_string(key_frame)?;

    let expire = match rest {
        [] => None,
        [opt] => {
            let mut kw = [0u8; MAX_KEYWORD_LEN];
            match uppercase_arg(opt, &mut kw)? {
                "PERSIST" => Some(None),
                "EX" | "PX" | "EXAT" | "PXAT" => return Err(wrong_arity("GETEX")),
                other => {
                    return Err(ProtocolError::InvalidCommandFrame(format!(
                        "GETEX: unsupported option '{other}'"
                    )));
                }
            }
        }
        [opt, val] => {
            let mut kw = [0u8; MAX_KEYWORD_LEN];
            let exp = match uppercase_arg(opt, &mut kw)? {
                "EX" => SetExpire::Ex(parse_positive_expire(val, "GETEX")?),
                "PX" => SetExpire::Px(parse_positive_expire(val, "GETEX")?),
                "EXAT" => SetExpire::ExAt(parse_u64(val, "GETEX")?),
                "PXAT" => SetExpire::PxAt(parse_u64(val, "GETEX")?),
                "PERSIST" => return Err(wrong_arity("GETEX")),
                other => {
                    return Err(ProtocolError::InvalidCommandFrame(format!(
                        "GETEX: unsupported option '{other}'"
                    )));
                }
            };
            Some(Some(exp))
        }
        _ => return Err(wrong_arity("GETEX")),
    };

    Ok(Command::GetEx { key, expire })
}
