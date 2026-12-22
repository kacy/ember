//! Command parsing from RESP3 frames.
//!
//! This module holds `Command::from_frame()`, which picks a parser by the
//! command name, and shared combinators and extraction helpers used by
//! the per-family parser submodules.

use bytes::Bytes;

use crate::error::ProtocolError;
use crate::parse::{parse_i64_bytes, parse_u64_bytes};
use crate::types::Frame;

use super::{Command, LexBound, ScoreBound};

mod cluster;
mod hashes;
mod hyperloglog;
mod keys;
mod lists;
mod proto;
mod pubsub;
mod server;
mod sets;
mod sorted_sets;
mod strings;
pub mod table;
mod vector;

/// Maximum value for SCAN COUNT. Prevents clients from requesting a scan
/// hint so large it causes pre-allocation issues.
const MAX_SCAN_COUNT: u64 = 10_000_000;

/// Maximum length for a command name or keyword uppercased on the stack.
/// All Redis/Ember commands and subcommands are well under this limit.
const MAX_KEYWORD_LEN: usize = 32;

impl Command {
    /// Parses a [`Frame`] into a [`Command`].
    ///
    /// Expects an array frame where the first element is the command name
    /// (as a bulk or simple string) and the rest are arguments.
    pub fn from_frame(frame: Frame) -> Result<Command, ProtocolError> {
        let mut frames = match frame {
            Frame::Array(frames) => frames,
            _ => {
                return Err(ProtocolError::InvalidCommandFrame(
                    "expected array frame".into(),
                ));
            }
        };

        let Some((head, args)) = frames.split_first_mut() else {
            return Err(ProtocolError::InvalidCommandFrame(
                "empty command array".into(),
            ));
        };

        // Fast path for the two hottest commands: compare bytes directly
        // without uppercasing on the stack or entering the full command table.
        let name_bytes = extract_raw_bytes(head)?;
        if name_bytes.len() == 3 {
            if name_bytes.eq_ignore_ascii_case(b"GET") {
                return parse_key_only("GET", args, |key| Command::Get { key });
            }
            if name_bytes.eq_ignore_ascii_case(b"SET") {
                return strings::parse_set_mut(args);
            }
        }

        Self::from_frame_table(&frames)
    }

    #[inline(never)]
    fn from_frame_table(frames: &[Frame]) -> Result<Command, ProtocolError> {
        // Command names are short ASCII keywords; uppercase on the stack to
        // avoid two heap allocations (extract_string + to_ascii_uppercase).
        let Some(name_upper) = Keyword::try_from_frame(&frames[0])? else {
            let name = extract_string(&frames[0])?;
            return Ok(Command::Unknown(name));
        };

        table::parse_named(name_upper.as_str(), frames)
    }
}

/// Extracts a UTF-8 string from a Bulk or Simple frame.
///
/// Validates UTF-8 in-place on the `Bytes` buffer to avoid an intermediate
/// `Vec<u8>` allocation from `to_vec()`.
#[inline]
fn extract_string(frame: &Frame) -> Result<String, ProtocolError> {
    match frame {
        Frame::Bulk(data) => {
            let s = std::str::from_utf8(data).map_err(|_| {
                ProtocolError::InvalidCommandFrame("argument is not valid utf-8".into())
            })?;
            Ok(s.to_owned())
        }
        Frame::Simple(s) => Ok(s.clone()),
        _ => Err(ProtocolError::InvalidCommandFrame(
            "expected bulk or simple string argument".into(),
        )),
    }
}

/// Moves raw bytes out of an owned Bulk or Simple frame without bumping
/// `Bytes` refcounts or cloning `String` payloads.
#[inline]
fn take_bytes(frame: &mut Frame) -> Result<Bytes, ProtocolError> {
    match std::mem::replace(frame, Frame::Null) {
        Frame::Bulk(data) => Ok(data),
        Frame::Simple(s) => Ok(Bytes::from(s)),
        _ => Err(ProtocolError::InvalidCommandFrame(
            "expected bulk or simple string argument".into(),
        )),
    }
}

/// Extracts raw bytes from a Bulk or Simple frame.
#[inline]
fn extract_bytes(frame: &Frame) -> Result<Bytes, ProtocolError> {
    match frame {
        Frame::Bulk(data) => Ok(data.clone()),
        Frame::Simple(s) => Ok(Bytes::copy_from_slice(s.as_bytes())),
        _ => Err(ProtocolError::InvalidCommandFrame(
            "expected bulk or simple string argument".into(),
        )),
    }
}

/// Extracts all frames in a slice as UTF-8 strings.
fn extract_strings(frames: &[Frame]) -> Result<Vec<String>, ProtocolError> {
    frames.iter().map(extract_string).collect()
}

/// Extracts all frames in a slice as raw byte buffers.
fn extract_bytes_vec(frames: &[Frame]) -> Result<Vec<Bytes>, ProtocolError> {
    frames.iter().map(extract_bytes).collect()
}

/// Returns the raw bytes of a Bulk or Simple frame without allocating.
#[inline]
fn extract_raw_bytes(frame: &Frame) -> Result<&[u8], ProtocolError> {
    match frame {
        Frame::Bulk(data) => Ok(data.as_ref()),
        Frame::Simple(s) => Ok(s.as_bytes()),
        _ => Err(ProtocolError::InvalidCommandFrame(
            "expected bulk or simple string".into(),
        )),
    }
}

/// Stack-allocated uppercase ASCII keyword extracted from a [`Frame`].
///
/// Used for command names, subcommands, and option flags to avoid the heap
/// allocations of `extract_string()?.to_ascii_uppercase()`.
struct Keyword {
    buf: [u8; MAX_KEYWORD_LEN],
    len: u8,
}

impl Keyword {
    /// Uppercases a short frame's bytes on the stack, or returns `Ok(None)`
    /// when the frame is longer than [`MAX_KEYWORD_LEN`].
    #[inline]
    fn try_from_frame(frame: &Frame) -> Result<Option<Self>, ProtocolError> {
        const { assert!(MAX_KEYWORD_LEN <= u8::MAX as usize) };
        let bytes = extract_raw_bytes(frame)?;
        let len = bytes.len();
        if len > MAX_KEYWORD_LEN {
            return Ok(None);
        }
        let mut buf = [0u8; MAX_KEYWORD_LEN];
        buf[..len].copy_from_slice(bytes);
        buf[..len].make_ascii_uppercase();
        std::str::from_utf8(&buf[..len])
            .map_err(|_| ProtocolError::InvalidCommandFrame("keyword is not valid utf-8".into()))?;
        Ok(Some(Self {
            buf,
            len: len as u8,
        }))
    }

    /// Uppercases a frame's bytes on the stack, rejecting inputs longer than
    /// [`MAX_KEYWORD_LEN`].
    #[inline]
    fn from_frame(frame: &Frame) -> Result<Self, ProtocolError> {
        Self::try_from_frame(frame)?
            .ok_or_else(|| ProtocolError::InvalidCommandFrame("keyword too long".into()))
    }

    #[inline]
    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.buf[..usize::from(self.len)])
            .expect("Keyword bytes were validated as UTF-8 on construction")
    }
}

/// Parses a frame's bytes directly as a non-negative `u64` without allocating.
fn parse_u64(frame: &Frame, cmd: &str) -> Result<u64, ProtocolError> {
    let bytes = extract_raw_bytes(frame)?;
    parse_u64_bytes(bytes).ok_or_else(|| {
        ProtocolError::InvalidCommandFrame(format!("value is not a valid integer for '{cmd}'"))
    })
}

/// Parses a frame's bytes directly as a signed `i64` without allocating.
fn parse_i64(frame: &Frame, cmd: &str) -> Result<i64, ProtocolError> {
    let bytes = extract_raw_bytes(frame)?;
    parse_i64_bytes(bytes).ok_or_else(|| {
        ProtocolError::InvalidCommandFrame(format!("value is not a valid integer for '{cmd}'"))
    })
}

/// Parses a frame's bytes as a non-negative `usize`.
fn parse_usize(frame: &Frame, cmd: &str) -> Result<usize, ProtocolError> {
    let n = parse_u64(frame, cmd)?;
    usize::try_from(n).map_err(|_| {
        ProtocolError::InvalidCommandFrame(format!("count is out of range for '{cmd}'"))
    })
}

/// Parses a positive expiration duration (rejecting zero).
fn parse_positive_expire(frame: &Frame, cmd: &'static str) -> Result<u64, ProtocolError> {
    let amount = parse_u64(frame, cmd)?;
    if amount == 0 {
        return Err(ProtocolError::InvalidCommandFrame(format!(
            "invalid expire time in '{cmd}' command"
        )));
    }
    Ok(amount)
}

/// Parses a `numkeys` argument and the key names that follow it.
///
/// `args` starts at the `numkeys` frame. Returns the keys and the remaining
/// arguments. Zero is rejected, and so is any count larger than the number of
/// arguments left, so an oversized `numkeys` cannot overflow the index math.
fn parse_numkeys<'a>(
    args: &'a [Frame],
    cmd: &'static str,
) -> Result<(Vec<String>, &'a [Frame]), ProtocolError> {
    let (numkeys, rest) = args.split_first().ok_or_else(|| wrong_arity(cmd))?;
    let numkeys = parse_u64(numkeys, cmd)?;
    if numkeys == 0 || numkeys > rest.len() as u64 {
        return Err(ProtocolError::InvalidCommandFrame(format!(
            "numkeys must be positive and match the number of keys for '{cmd}'"
        )));
    }
    let (keys, rest) = rest.split_at(numkeys as usize);
    Ok((extract_strings(keys)?, rest))
}

/// Extracts the timeout argument for BLPOP/BRPOP. Redis accepts integer or
/// float seconds; negative values are an error.
fn parse_timeout(frame: &Frame, cmd: &str) -> Result<f64, ProtocolError> {
    let val = parse_f64(frame, cmd)?;
    if val < 0.0 {
        return Err(ProtocolError::InvalidCommandFrame(format!(
            "timeout is negative for '{cmd}'"
        )));
    }
    Ok(val)
}

/// Parses a frame's bytes as a finite `f64` without allocating.
fn parse_f64(frame: &Frame, cmd: &str) -> Result<f64, ProtocolError> {
    let bytes = extract_raw_bytes(frame)?;
    let s = std::str::from_utf8(bytes).map_err(|_| {
        ProtocolError::InvalidCommandFrame(format!("value is not a valid float for '{cmd}'"))
    })?;
    let v = s.parse::<f64>().map_err(|_| {
        ProtocolError::InvalidCommandFrame(format!("value is not a valid float for '{cmd}'"))
    })?;
    if !v.is_finite() {
        return Err(ProtocolError::InvalidCommandFrame(format!(
            "value is not a valid finite float for '{cmd}'"
        )));
    }
    Ok(v)
}

/// Parses a frame's bytes as a finite `f32` without allocating.
fn parse_f32(frame: &Frame, cmd: &str) -> Result<f32, ProtocolError> {
    let bytes = extract_raw_bytes(frame)?;
    let s = std::str::from_utf8(bytes).map_err(|_| {
        ProtocolError::InvalidCommandFrame(format!("value is not a valid float for '{cmd}'"))
    })?;
    let v = s.parse::<f32>().map_err(|_| {
        ProtocolError::InvalidCommandFrame(format!("value is not a valid float for '{cmd}'"))
    })?;
    if !v.is_finite() {
        return Err(ProtocolError::InvalidCommandFrame(format!(
            "{cmd}: vector components must be finite (no NaN/infinity)"
        )));
    }
    Ok(v)
}

/// Parses a Redis score bound string using [`ScoreBound::from_str`].
fn parse_score_bound(frame: &Frame, cmd: &str) -> Result<ScoreBound, ProtocolError> {
    let bytes = extract_raw_bytes(frame)?;
    let s = std::str::from_utf8(bytes).map_err(|_| {
        ProtocolError::InvalidCommandFrame(format!("invalid score bound for '{cmd}'"))
    })?;
    s.parse::<ScoreBound>().map_err(|_| {
        ProtocolError::InvalidCommandFrame(format!("min or max is not a float for '{cmd}'"))
    })
}

/// Parses a Redis lexicographical range bound using [`LexBound::from_str`].
fn parse_lex_bound(frame: &Frame) -> Result<LexBound, ProtocolError> {
    let bytes = extract_raw_bytes(frame)?;
    let s = std::str::from_utf8(bytes).map_err(|_| {
        ProtocolError::InvalidCommandFrame("min or max not valid string range item".into())
    })?;
    s.parse::<LexBound>().map_err(|_| {
        ProtocolError::InvalidCommandFrame("min or max not valid string range item".into())
    })
}

/// Shorthand for the wrong-arity error returned by every parser.
fn wrong_arity(cmd: &'static str) -> ProtocolError {
    ProtocolError::WrongArity(cmd.into())
}

// shared parser combinators

/// Parses a zero-argument command (`CMD`).
fn parse_no_args(
    cmd: &'static str,
    args: &[Frame],
    make: Command,
) -> Result<Command, ProtocolError> {
    if !args.is_empty() {
        return Err(wrong_arity(cmd));
    }
    Ok(make)
}

/// Parses a single-string command (`CMD key`).
#[inline]
fn parse_key_only(
    cmd: &'static str,
    args: &[Frame],
    make: impl FnOnce(String) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() != 1 {
        return Err(wrong_arity(cmd));
    }
    Ok(make(extract_string(&args[0])?))
}

/// Parses a two-string command (`CMD a b`).
fn parse_two_strings(
    cmd: &'static str,
    args: &[Frame],
    make: impl FnOnce(String, String) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() != 2 {
        return Err(wrong_arity(cmd));
    }
    Ok(make(extract_string(&args[0])?, extract_string(&args[1])?))
}

/// Parses a string + binary value command (`CMD key value`).
fn parse_key_and_bytes(
    cmd: &'static str,
    args: &[Frame],
    make: impl FnOnce(String, Bytes) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() != 2 {
        return Err(wrong_arity(cmd));
    }
    Ok(make(extract_string(&args[0])?, extract_bytes(&args[1])?))
}

/// Parses a key + signed integer command (`CMD key n`).
fn parse_key_and_i64(
    cmd: &'static str,
    args: &[Frame],
    make: impl FnOnce(String, i64) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() != 2 {
        return Err(wrong_arity(cmd));
    }
    Ok(make(extract_string(&args[0])?, parse_i64(&args[1], cmd)?))
}

/// Parses a key + non-negative integer command (`CMD key n`).
fn parse_key_and_u64(
    cmd: &'static str,
    args: &[Frame],
    make: impl FnOnce(String, u64) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() != 2 {
        return Err(wrong_arity(cmd));
    }
    Ok(make(extract_string(&args[0])?, parse_u64(&args[1], cmd)?))
}

/// Parses a key + inclusive integer range command (`CMD key start stop`).
fn parse_key_range(
    cmd: &'static str,
    args: &[Frame],
    make: impl FnOnce(String, i64, i64) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() != 3 {
        return Err(wrong_arity(cmd));
    }
    Ok(make(
        extract_string(&args[0])?,
        parse_i64(&args[1], cmd)?,
        parse_i64(&args[2], cmd)?,
    ))
}

/// Parses a non-empty list of strings (`CMD key [key ...]`).
fn parse_keys_nonempty(
    cmd: &'static str,
    args: &[Frame],
    make: impl FnOnce(Vec<String>) -> Command,
) -> Result<Command, ProtocolError> {
    if args.is_empty() {
        return Err(wrong_arity(cmd));
    }
    Ok(make(extract_strings(args)?))
}

/// Parses a leading key followed by one or more strings (`CMD key arg [arg ...]`).
fn parse_key_and_strings(
    cmd: &'static str,
    args: &[Frame],
    make: impl FnOnce(String, Vec<String>) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity(cmd));
    }
    Ok(make(
        extract_string(&args[0])?,
        extract_strings(&args[1..])?,
    ))
}

/// Parses `key [count]` with a default count of 1 (SPOP, ZPOPMIN, ZPOPMAX).
fn parse_key_and_count(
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

/// Parses `key [count [WITHVALUES|WITHSCORES]]` shared by HRANDFIELD and ZRANDMEMBER.
fn parse_rand_member_args(
    args: &[Frame],
    cmd: &'static str,
    with_flag: &'static str,
) -> Result<(String, Option<i64>, bool), ProtocolError> {
    if args.is_empty() {
        return Err(wrong_arity(cmd));
    }
    let key = extract_string(&args[0])?;
    let (count, with_extra) = match args.len() {
        1 => (None, false),
        2 => (Some(parse_i64(&args[1], cmd)?), false),
        3 => {
            let count = parse_i64(&args[1], cmd)?;
            if !extract_raw_bytes(&args[2])?.eq_ignore_ascii_case(with_flag.as_bytes()) {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "{cmd}: expected {with_flag}"
                )));
            }
            (Some(count), true)
        }
        _ => return Err(wrong_arity(cmd)),
    };
    Ok((key, count, with_extra))
}

/// Parsed trailing options for SCAN-family commands.
struct ScanOptions {
    pattern: Option<String>,
    count: Option<usize>,
    type_name: Option<String>,
}

/// Parses `[MATCH pattern] [COUNT count]` and optionally `[TYPE typename]`
/// for SCAN, SSCAN, HSCAN, ZSCAN, PROTO.SCAN, and PROTO.FIND.
fn parse_scan_options(
    args: &[Frame],
    cmd: &'static str,
    allow_type: bool,
) -> Result<ScanOptions, ProtocolError> {
    let mut opts = ScanOptions {
        pattern: None,
        count: None,
        type_name: None,
    };
    let mut idx = 0;

    while idx < args.len() {
        let kw = Keyword::from_frame(&args[idx])?;
        let flag = kw.as_str();
        idx += 1;
        match flag {
            "MATCH" => {
                let val = args.get(idx).ok_or_else(|| wrong_arity(cmd))?;
                opts.pattern = Some(extract_string(val)?);
            }
            "COUNT" => {
                let val = args.get(idx).ok_or_else(|| wrong_arity(cmd))?;
                let n = parse_u64(val, cmd)?;
                if n > MAX_SCAN_COUNT {
                    return Err(ProtocolError::InvalidCommandFrame(format!(
                        "{cmd} COUNT {n} exceeds max {MAX_SCAN_COUNT}"
                    )));
                }
                opts.count = Some(n as usize);
            }
            "TYPE" if allow_type => {
                let val = args.get(idx).ok_or_else(|| wrong_arity(cmd))?;
                opts.type_name = Some(extract_string(val)?);
            }
            _ => {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "unsupported {cmd} option '{flag}'"
                )));
            }
        }
        idx += 1;
    }

    Ok(opts)
}

fn parse_scan(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((cursor_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("SCAN"));
    };
    let cursor = parse_u64(cursor_frame, "SCAN")?;
    let opts = parse_scan_options(rest, "SCAN", false)?;
    Ok(Command::Scan {
        cursor,
        pattern: opts.pattern,
        count: opts.count,
    })
}

/// Shared parser for SSCAN, HSCAN, and ZSCAN:
/// `key cursor [MATCH pattern] [COUNT count]`.
fn parse_key_scan(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(String, u64, Option<String>, Option<usize>) -> Command,
) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity(cmd));
    }
    let key = extract_string(&args[0])?;
    let cursor = parse_u64(&args[1], cmd)?;
    let opts = parse_scan_options(&args[2..], cmd, false)?;
    Ok(make(key, cursor, opts.pattern, opts.count))
}
