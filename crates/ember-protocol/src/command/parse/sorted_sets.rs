//! Parsers for sorted set commands.

use crate::command::{Command, ZAddFlags};
use crate::error::ProtocolError;
use crate::types::Frame;

use super::lists::parse_mpop_tail;
use super::{
    extract_string, parse_f64, parse_i64, parse_lex_bound, parse_numkeys, parse_score_bound,
    parse_usize, uppercase_arg, wrong_arity, MAX_KEYWORD_LEN,
};

pub(super) fn parse_zadd(args: &[Frame]) -> Result<Command, ProtocolError> {
    // ZADD key [NX|XX] [GT|LT] [CH] score member [score member ...]
    if args.len() < 3 {
        return Err(wrong_arity("ZADD"));
    }

    let key = extract_string(&args[0])?;
    let mut flags = ZAddFlags::default();
    let mut idx = 1;

    while idx < args.len() {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let s = uppercase_arg(&args[idx], &mut kw)?;
        match s {
            "NX" => flags.nx = true,
            "XX" => flags.xx = true,
            "GT" => flags.gt = true,
            "LT" => flags.lt = true,
            "CH" => flags.ch = true,
            _ => break,
        }
        idx += 1;
    }

    if flags.nx && flags.xx {
        return Err(ProtocolError::InvalidCommandFrame(
            "XX and NX options at the same time are not compatible".into(),
        ));
    }
    if flags.gt && flags.lt {
        return Err(ProtocolError::InvalidCommandFrame(
            "GT and LT options at the same time are not compatible".into(),
        ));
    }

    let remaining = &args[idx..];
    if remaining.is_empty() || !remaining.len().is_multiple_of(2) {
        return Err(wrong_arity("ZADD"));
    }

    let mut members = Vec::with_capacity(remaining.len() / 2);
    for [score_frame, member_frame] in remaining.as_chunks::<2>().0 {
        let score = parse_f64(score_frame, "ZADD")?;
        let member = extract_string(member_frame)?;
        members.push((score, member));
    }

    Ok(Command::ZAdd {
        key,
        flags,
        members,
    })
}

/// ZRANGE / ZREVRANGE: `key start stop [WITHSCORES]`.
pub(super) fn parse_zrange(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(String, i64, i64, bool) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() < 3 || args.len() > 4 {
        return Err(wrong_arity(cmd));
    }
    let key = extract_string(&args[0])?;
    let start = parse_i64(&args[1], cmd)?;
    let stop = parse_i64(&args[2], cmd)?;

    let with_scores = if let Some(opt_frame) = args.get(3) {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let opt = uppercase_arg(opt_frame, &mut kw)?;
        if opt != "WITHSCORES" {
            return Err(ProtocolError::InvalidCommandFrame(format!(
                "unsupported {cmd} option '{opt}'"
            )));
        }
        true
    } else {
        false
    };

    Ok(make(key, start, stop, with_scores))
}

pub(super) fn parse_zcount(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("ZCOUNT"));
    }
    let key = extract_string(&args[0])?;
    let min = parse_score_bound(&args[1], "ZCOUNT")?;
    let max = parse_score_bound(&args[2], "ZCOUNT")?;
    Ok(Command::ZCount { key, min, max })
}

pub(super) fn parse_zincrby(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("ZINCRBY"));
    }
    let key = extract_string(&args[0])?;
    let increment = parse_f64(&args[1], "ZINCRBY")?;
    let member = extract_string(&args[2])?;
    Ok(Command::ZIncrBy {
        key,
        increment,
        member,
    })
}

/// Parses ZRANGEBYSCORE (`key min max ...`) and ZREVRANGEBYSCORE (`key max min ...`).
pub(super) fn parse_zrangebyscore(
    args: &[Frame],
    cmd: &'static str,
    reverse: bool,
) -> Result<Command, ProtocolError> {
    if args.len() < 3 {
        return Err(wrong_arity(cmd));
    }
    let key = extract_string(&args[0])?;
    let first = parse_score_bound(&args[1], cmd)?;
    let second = parse_score_bound(&args[2], cmd)?;
    let (min, max) = if reverse {
        (second, first)
    } else {
        (first, second)
    };

    let mut with_scores = false;
    let mut offset = 0usize;
    let mut count = None;
    let mut idx = 3;

    while idx < args.len() {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let opt = uppercase_arg(&args[idx], &mut kw)?;
        match opt {
            "WITHSCORES" => {
                with_scores = true;
                idx += 1;
            }
            "LIMIT" => {
                if idx + 2 >= args.len() {
                    return Err(wrong_arity(cmd));
                }
                offset = parse_usize(&args[idx + 1], cmd)?;
                count = Some(parse_usize(&args[idx + 2], cmd)?);
                idx += 3;
            }
            _ => {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "unsupported {cmd} option '{opt}'"
                )));
            }
        }
    }

    if reverse {
        Ok(Command::ZRevRangeByScore {
            key,
            min,
            max,
            with_scores,
            offset,
            count,
        })
    } else {
        Ok(Command::ZRangeByScore {
            key,
            min,
            max,
            with_scores,
            offset,
            count,
        })
    }
}

/// Parses ZRANGEBYLEX: `key min max [LIMIT offset count]`.
pub(super) fn parse_zrangebylex(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 && args.len() != 6 {
        return Err(wrong_arity("ZRANGEBYLEX"));
    }
    let key = extract_string(&args[0])?;
    let min = parse_lex_bound(&args[1])?;
    let max = parse_lex_bound(&args[2])?;

    let (offset, count) = if args.len() == 6 {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let opt = uppercase_arg(&args[3], &mut kw)?;
        if opt != "LIMIT" {
            return Err(ProtocolError::InvalidCommandFrame(format!(
                "unsupported ZRANGEBYLEX option '{opt}'"
            )));
        }
        let raw_offset = parse_i64(&args[4], "ZRANGEBYLEX")?;
        let raw_count = parse_i64(&args[5], "ZRANGEBYLEX")?;
        if raw_offset < 0 {
            // Redis returns an empty array when LIMIT offset is negative.
            (0, Some(0))
        } else {
            let offset = usize::try_from(raw_offset).map_err(|_| {
                ProtocolError::InvalidCommandFrame(
                    "offset is out of range for 'ZRANGEBYLEX'".into(),
                )
            })?;
            let count = if raw_count < 0 {
                None
            } else {
                Some(usize::try_from(raw_count).map_err(|_| {
                    ProtocolError::InvalidCommandFrame(
                        "count is out of range for 'ZRANGEBYLEX'".into(),
                    )
                })?)
            };
            (offset, count)
        }
    } else {
        (0, None)
    };

    Ok(Command::ZRangeByLex {
        key,
        min,
        max,
        offset,
        count,
    })
}

/// Parses ZLEXCOUNT: `key min max`.
pub(super) fn parse_zlexcount(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity("ZLEXCOUNT"));
    }
    let key = extract_string(&args[0])?;
    let min = parse_lex_bound(&args[1])?;
    let max = parse_lex_bound(&args[2])?;
    Ok(Command::ZLexCount { key, min, max })
}

/// ZPOPMIN / ZPOPMAX: `key [count]`.
pub(super) fn parse_zpop(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(String, usize) -> Command,
) -> Result<Command, ProtocolError> {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity(cmd));
    }
    let key = extract_string(&args[0])?;
    let count = match args.get(1) {
        Some(frame) => parse_usize(frame, cmd)?,
        None => 1,
    };
    Ok(make(key, count))
}

pub(super) fn parse_zmpop(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 3 {
        return Err(wrong_arity("ZMPOP"));
    }
    let (keys, rest) = parse_numkeys(args, "ZMPOP")?;
    let (min, count) = parse_mpop_tail(rest, "ZMPOP", "MIN", "MAX")?;
    Ok(Command::Zmpop { keys, min, count })
}

/// Parses ZDIFF / ZINTER / ZUNION: `numkeys key [key ...] [WITHSCORES]`.
pub(super) fn parse_zset_multi(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(Vec<String>, bool) -> Command,
) -> Result<Command, ProtocolError> {
    if args.is_empty() {
        return Err(wrong_arity(cmd));
    }
    let (keys, rest) = parse_numkeys(args, cmd)?;

    let with_scores = match rest {
        [] => false,
        [opt] => {
            let mut kw = [0u8; MAX_KEYWORD_LEN];
            match uppercase_arg(opt, &mut kw)? {
                "WITHSCORES" => true,
                other => {
                    return Err(ProtocolError::InvalidCommandFrame(format!(
                        "unsupported {cmd} option '{other}'"
                    )));
                }
            }
        }
        _ => return Err(wrong_arity(cmd)),
    };

    Ok(make(keys, with_scores))
}

/// Parses ZDIFFSTORE / ZINTERSTORE / ZUNIONSTORE: `destkey numkeys key [key ...]`.
pub(super) fn parse_zset_store(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(String, Vec<String>) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() < 3 {
        return Err(wrong_arity(cmd));
    }
    let dest = extract_string(&args[0])?;
    let (keys, rest) = parse_numkeys(&args[1..], cmd)?;
    if !rest.is_empty() {
        return Err(wrong_arity(cmd));
    }
    Ok(make(dest, keys))
}
