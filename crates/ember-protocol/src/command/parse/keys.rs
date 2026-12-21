//! Parsers for key and expiry commands.

use crate::command::Command;
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{
    extract_bytes, extract_raw_bytes, extract_string, parse_i64, parse_key_only,
    parse_positive_expire, parse_u64, wrong_arity, Keyword,
};

/// EXPIRE / PEXPIRE: `key ttl` (rejecting zero).
pub(super) fn parse_expire(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(String, u64) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() != 2 {
        return Err(wrong_arity(cmd));
    }
    let key = extract_string(&args[0])?;
    let ttl = parse_positive_expire(&args[1], cmd)?;
    Ok(make(key, ttl))
}

pub(super) fn parse_object(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((subcmd_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("OBJECT"));
    };

    let kw = Keyword::from_frame(subcmd_frame)?;
    match kw.as_str() {
        "ENCODING" => parse_key_only("OBJECT|ENCODING", rest, |key| Command::ObjectEncoding {
            key,
        }),
        "REFCOUNT" => parse_key_only("OBJECT|REFCOUNT", rest, |key| Command::ObjectRefcount {
            key,
        }),
        other => Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown OBJECT subcommand '{other}'"
        ))),
    }
}

pub(super) fn parse_copy(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity("COPY"));
    }
    let source = extract_string(&args[0])?;
    let destination = extract_string(&args[1])?;

    let mut replace = false;
    let mut i = 2;
    while i < args.len() {
        let kw = Keyword::from_frame(&args[i])?;
        let arg = kw.as_str();
        match arg {
            "REPLACE" => replace = true,
            "DB" => {
                // consume and ignore the DB argument (single-db server)
                i += 1;
                if i >= args.len() {
                    return Err(wrong_arity("COPY"));
                }
            }
            _ => {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "unsupported COPY option '{arg}'"
                )));
            }
        }
        i += 1;
    }

    Ok(Command::Copy {
        source,
        destination,
        replace,
    })
}

pub(super) fn parse_restore(args: &[Frame]) -> Result<Command, ProtocolError> {
    // RESTORE key ttl serialized-value [REPLACE]
    if args.len() < 3 {
        return Err(wrong_arity("RESTORE"));
    }

    let key = extract_string(&args[0])?;
    let ttl_ms = parse_u64(&args[1], "RESTORE")?;
    let data = extract_bytes(&args[2])?;

    let mut replace = false;
    for arg in &args[3..] {
        if extract_raw_bytes(arg)?.eq_ignore_ascii_case(b"REPLACE") {
            replace = true;
        } else {
            let opt = Keyword::from_frame(arg)?;
            return Err(ProtocolError::InvalidCommandFrame(format!(
                "unknown RESTORE option '{}'",
                opt.as_str()
            )));
        }
    }

    Ok(Command::Restore {
        key,
        ttl_ms,
        data,
        replace,
    })
}

pub(super) fn parse_sort(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.is_empty() {
        return Err(wrong_arity("SORT"));
    }
    let key = extract_string(&args[0])?;
    let mut desc = false;
    let mut alpha = false;
    let mut limit = None;
    let mut store = None;
    let mut i = 1;
    while i < args.len() {
        let kw = Keyword::from_frame(&args[i])?;
        let flag = kw.as_str();
        match flag {
            "ASC" => {
                desc = false;
                i += 1;
            }
            "DESC" => {
                desc = true;
                i += 1;
            }
            "ALPHA" => {
                alpha = true;
                i += 1;
            }
            "LIMIT" => {
                if i + 2 >= args.len() {
                    return Err(ProtocolError::InvalidCommandFrame(
                        "SORT LIMIT requires offset and count".into(),
                    ));
                }
                let offset = parse_i64(&args[i + 1], "SORT")?;
                let count = parse_i64(&args[i + 2], "SORT")?;
                limit = Some((offset, count));
                i += 3;
            }
            "STORE" => {
                if i + 1 >= args.len() {
                    return Err(wrong_arity("SORT"));
                }
                store = Some(extract_string(&args[i + 1])?);
                i += 2;
            }
            _ => {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "SORT: unsupported flag '{flag}'"
                )));
            }
        }
    }
    Ok(Command::Sort {
        key,
        desc,
        alpha,
        limit,
        store,
    })
}
