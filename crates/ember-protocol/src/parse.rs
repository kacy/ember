//! Synchronous RESP3 wire protocol parser.
//!
//! Operates on buffered byte slices without consuming them, returning
//! `Ok(None)` when more network bytes are needed so the caller can retry
//! once additional data arrives.
//!
//! - [`parse_frame`] parses general RESP3 frames (responses and nested
//!   structures) in a single pass.
//! - [`parse_request`] parses client requests: either a flat RESP array of
//!   bulk strings (validated to be complete before allocating any `Frame`
//!   values) or a Redis-style inline text command.

use bytes::Bytes;

use crate::error::ProtocolError;
use crate::types::Frame;

/// Maximum nesting depth for arrays and maps. Prevents stack overflow
/// from malicious or malformed deeply-nested frames.
const MAX_NESTING_DEPTH: usize = 64;

/// Maximum number of elements in an array or map. Prevents memory
/// amplification attacks where tiny elements (3 bytes each) create
/// disproportionately large Vec allocations.
const MAX_ARRAY_ELEMENTS: usize = 1_048_576;

/// Maximum length of a bulk string in bytes (512 MB, matching Redis).
const MAX_BULK_LEN: i64 = 512 * 1024 * 1024;

/// Cap for Vec::with_capacity in array/map parsing. A declared count of
/// 1M elements with capacity pre-allocation costs ~72 MB upfront even
/// before any child data is parsed. This cap limits the initial allocation
/// while still letting the Vec grow organically as elements are parsed.
const PREALLOC_CAP: usize = 1024;

/// Stack span buffer size for `parse_command_array`. Most Redis commands
/// have at most 8 arguments, avoiding a heap allocation for the span table.
const INLINE_ARG_SPANS: usize = 8;

/// Longest simple string or error line accepted before `\r\n`.
const MAX_SIMPLE_LINE: usize = 64 * 1024;

/// Minimum wire bytes for a single RESP bulk string (`$0\r\n\r\n`).
const MIN_BULK_BYTES: usize = 6;

/// Minimum wire bytes for a single RESP3 array element (e.g. `_\r\n`).
const MIN_ARRAY_ELEM_BYTES: usize = 3;

/// Minimum wire bytes for a single RESP3 map entry (e.g. `_\r\n_\r\n`).
const MIN_MAP_ENTRY_BYTES: usize = 6;

/// Internal parser error distinguishing incomplete input from malformed frames.
enum ParseError {
    Incomplete,
    Protocol(ProtocolError),
}

impl From<ProtocolError> for ParseError {
    #[inline]
    fn from(err: ProtocolError) -> Self {
        Self::Protocol(err)
    }
}

/// Checks whether `buf` contains a complete RESP3 frame and parses it.
///
/// Bulk string data is copied into independent `Bytes` buffers so parsed
/// values do not pin the caller's read buffer.
///
/// Returns `Ok(Some((frame, consumed)))` if a complete frame was parsed,
/// `Ok(None)` if the buffer doesn't contain enough data yet,
/// or `Err(...)` if the data is malformed.
#[inline]
pub fn parse_frame(buf: &[u8]) -> Result<Option<(Frame, usize)>, ProtocolError> {
    if buf.is_empty() {
        return Ok(None);
    }

    let mut pos = 0;
    let mut remaining_elements = MAX_ARRAY_ELEMENTS;
    match try_parse(buf, &mut pos, 0, &mut remaining_elements) {
        Ok(frame) => Ok(Some((frame, pos))),
        Err(ParseError::Incomplete) => Ok(None),
        Err(ParseError::Protocol(e)) => Err(e),
    }
}

/// Longest inline command accepted, as in Redis. Without a newline in
/// this many bytes, the request is rejected.
const MAX_INLINE_LEN: usize = 64 * 1024;

/// Parses one client request: a RESP array, or an inline command such as
/// `SET key "hello world"` typed into telnet or piped through `nc`.
///
/// Inline arguments are split on whitespace. Double-quoted arguments take
/// the escapes `\n`, `\r`, `\t`, `\"`, `\\` and `\xHH`, and single-quoted
/// ones take `\'`, as in Redis. Blank lines are skipped. A line that
/// starts with `POST` or `Host:` is an error, since it means an HTTP
/// client is talking to this port.
///
/// A RESP request must be an array of bulk strings, as in Redis, and is
/// checked to be complete before anything is allocated for it.
///
/// Returns the same results as [`parse_frame`].
pub fn parse_request(buf: &[u8]) -> Result<Option<(Frame, usize)>, ProtocolError> {
    let mut start = 0;
    loop {
        // blank lines before a command are skipped but not consumed, so
        // each call scans them again. cap them like an inline command
        if start > MAX_INLINE_LEN {
            return Err(inline_error("too many blank lines"));
        }
        let rest = &buf[start..];
        match rest.first() {
            None => return Ok(None),
            Some(b'*') => {
                return Ok(parse_command_array(rest)?.map(|(frame, n)| (frame, start + n)))
            }
            Some(_) => {}
        }

        let window = &rest[..rest.len().min(MAX_INLINE_LEN + 1)];
        let Some(nl) = memchr::memchr(b'\n', window) else {
            if rest.len() > MAX_INLINE_LEN {
                return Err(inline_error("inline command too long"));
            }
            return Ok(None);
        };
        let line = &rest[..nl];
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        start += nl + 1;

        let args = split_inline(line)?;
        // a web page can make a browser send an HTTP request here, and
        // each header line would run as a command. refuse the connection
        // at the first sign of one, as Redis does.
        if args.first().is_some_and(|cmd| {
            cmd.eq_ignore_ascii_case(b"POST") || cmd.eq_ignore_ascii_case(b"Host:")
        }) {
            return Err(inline_error("HTTP request on the RESP port"));
        }
        if !args.is_empty() {
            let frame = Frame::Array(args.into_iter().map(Frame::Bulk).collect());
            return Ok(Some((frame, start)));
        }
    }
}

/// Longest length line in a request, such as `*3` or `$5`, before its
/// `\r\n`. A longer one is malformed, and refusing it early keeps a
/// client from making every read scan a growing line.
const MAX_LENGTH_LINE: usize = 32;

/// Scans one `$len\r\n<payload>\r\n` bulk string at `buf[*pos..]`, advancing
/// `*pos` past the trailing `\r\n` and returning `Some((payload_start, len))`.
/// Returns `Ok(None)` when more input bytes are needed.
#[inline]
fn scan_bulk_span(buf: &[u8], pos: &mut usize) -> Result<Option<(usize, usize)>, ProtocolError> {
    let Some(len) = length_line(buf, pos, b'$')? else {
        return Ok(None);
    };
    if len < 0 {
        return Err(ProtocolError::InvalidFrameLength(len));
    }
    if len > MAX_BULK_LEN {
        return Err(ProtocolError::BulkStringTooLarge(len as usize));
    }
    let len = len as usize;
    if buf.len().saturating_sub(*pos) < len + 2 {
        return Ok(None);
    }
    let start = *pos;
    let end = start + len;
    if &buf[end..end + 2] != b"\r\n" {
        return Err(ProtocolError::InvalidFrameLength(len as i64));
    }
    *pos = end + 2;
    Ok(Some((start, len)))
}

/// Parses a request sent as a RESP array of bulk strings.
///
/// For commands with up to [`INLINE_ARG_SPANS`] arguments (the common hot
/// path), pass 1 records each bulk string's `(start, len)` span on the stack
/// and pass 2 copies the payloads directly. For larger arrays, pass 1 performs
/// a zero-allocation validation scan (rejecting under-sized buffers in O(1)
/// before scanning) and pass 2 materializes `Vec<Frame>` directly without an
/// intermediate spans allocation.
fn parse_command_array(buf: &[u8]) -> Result<Option<(Frame, usize)>, ProtocolError> {
    let mut pos = 0;
    let Some(count) = length_line(buf, &mut pos, b'*')? else {
        return Ok(None);
    };
    if count < 0 {
        return Err(ProtocolError::InvalidFrameLength(count));
    }
    if count as usize > MAX_ARRAY_ELEMENTS {
        return Err(ProtocolError::TooManyElements(count as usize));
    }
    let count = count as usize;

    let args = if count <= INLINE_ARG_SPANS {
        let mut spans = [(0usize, 0usize); INLINE_ARG_SPANS];
        for slot in &mut spans[..count] {
            let Some(span) = scan_bulk_span(buf, &mut pos)? else {
                return Ok(None);
            };
            *slot = span;
        }
        build_bulk_frames(buf, &spans[..count])
    } else {
        // Every bulk string is at least "$0\r\n\r\n" (6 bytes). Reject
        // incomplete buffers in O(1) with zero allocations.
        if buf.len().saturating_sub(pos) < count.saturating_mul(MIN_BULK_BYTES) {
            return Ok(None);
        }

        // Pass 1: zero-allocation validation scan to verify the entire array
        // is present and well-formed before allocating anything.
        let mut scan_pos = pos;
        for remaining in (1..=count).rev() {
            if buf.len().saturating_sub(scan_pos) < remaining.saturating_mul(MIN_BULK_BYTES) {
                return Ok(None);
            }
            if scan_bulk_span(buf, &mut scan_pos)?.is_none() {
                return Ok(None);
            }
        }

        // Pass 2: the full array is verified present in `buf[pos..scan_pos]`.
        // Materialize frames directly without an intermediate spans Vec.
        let mut frames = Vec::with_capacity(count);
        for _ in 0..count {
            let Some((start, len)) = scan_bulk_span(buf, &mut pos)? else {
                return Ok(None);
            };
            frames.push(Frame::Bulk(Bytes::copy_from_slice(
                &buf[start..start + len],
            )));
        }
        debug_assert_eq!(pos, scan_pos);
        frames
    };

    Ok(Some((Frame::Array(args), pos)))
}

#[inline]
fn build_bulk_frames(buf: &[u8], spans: &[(usize, usize)]) -> Vec<Frame> {
    spans
        .iter()
        .map(|&(start, len)| Frame::Bulk(Bytes::copy_from_slice(&buf[start..start + len])))
        .collect()
}

/// Reads a line such as `*3` or `$5` at `pos`, which must start with
/// `prefix`, and moves `pos` past it. Returns `None` when the line isn't
/// complete yet.
#[inline]
fn length_line(buf: &[u8], pos: &mut usize, prefix: u8) -> Result<Option<i64>, ProtocolError> {
    let rest = &buf[*pos..];
    match rest.first() {
        None => return Ok(None),
        Some(&b) if b != prefix => return Err(ProtocolError::InvalidPrefix(b)),
        Some(_) => {}
    }
    let window = &rest[..rest.len().min(MAX_LENGTH_LINE)];
    let Some(cr) = find_crlf_in(window) else {
        if rest.len() >= MAX_LENGTH_LINE {
            return Err(ProtocolError::InvalidCommandFrame(
                "length line too long".into(),
            ));
        }
        return Ok(None);
    };
    let n = parse_i64_bytes(&rest[1..cr]).ok_or(ProtocolError::InvalidInteger)?;
    *pos += cr + 2;
    Ok(Some(n))
}

/// Splits an inline command line into arguments. See [`parse_request`].
fn split_inline(line: &[u8]) -> Result<Vec<Bytes>, ProtocolError> {
    let mut args = Vec::new();
    let mut i = 0;
    loop {
        while line.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        let Some(&first) = line.get(i) else {
            return Ok(args);
        };

        let mut arg = Vec::new();
        if first == b'"' || first == b'\'' {
            i += 1;
            loop {
                match (line.get(i), line.get(i + 1)) {
                    (None, _) => return Err(inline_error("unbalanced quotes in inline command")),
                    (Some(&c), _) if c == first => break,
                    (Some(b'\\'), Some(&next)) if first == b'\'' => {
                        // only \' is an escape inside single quotes
                        if next == b'\'' {
                            arg.push(b'\'');
                            i += 2;
                        } else {
                            arg.push(b'\\');
                            i += 1;
                        }
                    }
                    (Some(b'\\'), Some(&next)) => {
                        let hex = line
                            .get(i + 2..i + 4)
                            .filter(|h| h.iter().all(u8::is_ascii_hexdigit))
                            .and_then(|h| {
                                u8::from_str_radix(std::str::from_utf8(h).ok()?, 16).ok()
                            });
                        match (next, hex) {
                            (b'x', Some(byte)) => {
                                arg.push(byte);
                                i += 4;
                                continue;
                            }
                            (b'n', _) => arg.push(b'\n'),
                            (b'r', _) => arg.push(b'\r'),
                            (b't', _) => arg.push(b'\t'),
                            (b'b', _) => arg.push(0x08),
                            (b'a', _) => arg.push(0x07),
                            (other, _) => arg.push(other),
                        }
                        i += 2;
                    }
                    (Some(&c), _) => {
                        arg.push(c);
                        i += 1;
                    }
                }
            }
            i += 1;
            // a closing quote must end the argument
            if line.get(i).is_some_and(|b| !b.is_ascii_whitespace()) {
                return Err(inline_error("unbalanced quotes in inline command"));
            }
        } else {
            while let Some(&c) = line.get(i).filter(|b| !b.is_ascii_whitespace()) {
                arg.push(c);
                i += 1;
            }
        }
        args.push(Bytes::from(arg));
    }
}

fn inline_error(msg: &str) -> ProtocolError {
    ProtocolError::InvalidCommandFrame(msg.into())
}

// ---------------------------------------------------------------------------
// single-pass parser: validates and builds Frame values in one traversal
// ---------------------------------------------------------------------------

/// Parses a complete RESP3 frame starting at `buf[*pos]`, returning
/// [`ParseError::Incomplete`] if more data is needed.
fn try_parse(
    buf: &[u8],
    pos: &mut usize,
    depth: usize,
    remaining_elements: &mut usize,
) -> Result<Frame, ParseError> {
    let prefix = read_byte(buf, pos)?;

    match prefix {
        b'+' | b'-' => {
            let line = read_line(buf, pos, MAX_SIMPLE_LINE)?;
            let kind = if prefix == b'+' { "simple" } else { "error" };
            let s = std::str::from_utf8(line).map_err(|_| {
                ProtocolError::InvalidCommandFrame(format!("invalid utf-8 in {kind} string"))
            })?;
            Ok(if prefix == b'+' {
                Frame::Simple(s.to_owned())
            } else {
                Frame::Error(s.to_owned())
            })
        }
        b':' => Ok(Frame::Integer(read_integer_line(buf, pos)?)),
        b'$' => {
            let len = read_integer_line(buf, pos)?;
            if len < 0 {
                return Err(ProtocolError::InvalidFrameLength(len).into());
            }
            if len > MAX_BULK_LEN {
                return Err(ProtocolError::BulkStringTooLarge(len as usize).into());
            }
            let len = len as usize;

            if buf.len().saturating_sub(*pos) < len + 2 {
                return Err(ParseError::Incomplete);
            }

            let start = *pos;
            let end = start + len;
            if &buf[end..end + 2] != b"\r\n" {
                return Err(ProtocolError::InvalidFrameLength(len as i64).into());
            }
            *pos = end + 2;

            Ok(Frame::Bulk(Bytes::copy_from_slice(&buf[start..end])))
        }
        b'*' | b'%' => {
            let next_depth = depth + 1;
            if next_depth > MAX_NESTING_DEPTH {
                return Err(ProtocolError::NestingTooDeep(MAX_NESTING_DEPTH).into());
            }

            let count = read_integer_line(buf, pos)?;
            if count < 0 {
                return Err(ProtocolError::InvalidFrameLength(count).into());
            }
            let count = count as usize;
            if count > MAX_ARRAY_ELEMENTS {
                return Err(ProtocolError::TooManyElements(count).into());
            }

            // Enforce a shared element budget across all nested arrays and maps.
            // Each map entry holds two child frames (key and value).
            let needed = if prefix == b'%' {
                count.saturating_mul(2)
            } else {
                count
            };
            if needed > *remaining_elements {
                let total = (MAX_ARRAY_ELEMENTS - *remaining_elements).saturating_add(needed);
                return Err(ProtocolError::TooManyElements(total).into());
            }
            *remaining_elements -= needed;

            let remaining_bytes = buf.len().saturating_sub(*pos);
            if prefix == b'*' {
                let cap = count
                    .min(remaining_bytes / MIN_ARRAY_ELEM_BYTES)
                    .min(PREALLOC_CAP);
                let mut frames = Vec::with_capacity(cap);
                for _ in 0..count {
                    frames.push(try_parse(buf, pos, next_depth, remaining_elements)?);
                }
                Ok(Frame::Array(frames))
            } else {
                let cap = count
                    .min(remaining_bytes / MIN_MAP_ENTRY_BYTES)
                    .min(PREALLOC_CAP);
                let mut pairs = Vec::with_capacity(cap);
                for _ in 0..count {
                    let key = try_parse(buf, pos, next_depth, remaining_elements)?;
                    let val = try_parse(buf, pos, next_depth, remaining_elements)?;
                    pairs.push((key, val));
                }
                Ok(Frame::Map(pairs))
            }
        }
        b'_' => {
            let line = read_line(buf, pos, MAX_LENGTH_LINE)?;
            if !line.is_empty() {
                return Err(ProtocolError::InvalidCommandFrame("invalid null frame".into()).into());
            }
            Ok(Frame::Null)
        }
        other => Err(ProtocolError::InvalidPrefix(other).into()),
    }
}

// ---------------------------------------------------------------------------
// low-level slice cursor helpers
// ---------------------------------------------------------------------------

#[inline]
fn read_byte(buf: &[u8], pos: &mut usize) -> Result<u8, ParseError> {
    let &b = buf.get(*pos).ok_or(ParseError::Incomplete)?;
    *pos += 1;
    Ok(b)
}

/// Finds the byte offset of the first `\r\n` in `buf`, returning the index of `\r`.
#[inline]
fn find_crlf_in(buf: &[u8]) -> Option<usize> {
    // SIMD-accelerated scan for \r, then verify \n follows.
    let mut pos = 0;
    while let Some(offset) = memchr::memchr(b'\r', &buf[pos..]) {
        let cr = pos + offset;
        if cr + 1 < buf.len() && buf[cr + 1] == b'\n' {
            return Some(cr);
        }
        // bare \r without \n — keep scanning past it
        pos = cr + 1;
    }
    None
}

/// Returns the slice of bytes up to (but not including) the next `\r\n`,
/// and advances `pos` past the `\r\n`.
///
/// Rejects lines whose content exceeds `max_len` bytes before `\r\n`, even
/// when the terminator has not arrived yet, preventing unbounded scanning on
/// malformed input.
#[inline]
fn read_line<'a>(buf: &'a [u8], pos: &mut usize, max_len: usize) -> Result<&'a [u8], ParseError> {
    let rest = buf.get(*pos..).ok_or(ParseError::Incomplete)?;
    let limit = max_len.saturating_add(2);
    let window = &rest[..rest.len().min(limit)];
    let Some(cr) = find_crlf_in(window) else {
        if rest.len() >= limit {
            return Err(ProtocolError::InvalidCommandFrame("protocol line too long".into()).into());
        }
        return Err(ParseError::Incomplete);
    };
    *pos += cr + 2;
    Ok(&rest[..cr])
}

/// Reads a line and parses it as an i64.
#[inline]
fn read_integer_line(buf: &[u8], pos: &mut usize) -> Result<i64, ParseError> {
    let line = read_line(buf, pos, MAX_LENGTH_LINE)?;
    parse_i64_bytes(line).ok_or_else(|| ProtocolError::InvalidInteger.into())
}

/// Parses an unsigned base-10 integer directly from ASCII digits.
#[inline]
pub(crate) fn parse_u64_bytes(buf: &[u8]) -> Option<u64> {
    if buf.is_empty() {
        return None;
    }
    let mut n: u64 = 0;
    for &b in buf {
        if !b.is_ascii_digit() {
            return None;
        }
        n = n.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    Some(n)
}

/// Parses a signed base-10 integer directly from a byte slice without allocating.
#[inline]
pub(crate) fn parse_i64_bytes(buf: &[u8]) -> Option<i64> {
    let (negative, digits) = match buf.first()? {
        b'-' => (true, &buf[1..]),
        _ => (false, buf),
    };
    let mag = parse_u64_bytes(digits)?;
    if negative {
        if mag > i64::MIN.unsigned_abs() {
            return None;
        }
        Some((mag as i64).wrapping_neg())
    } else {
        i64::try_from(mag).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn must_parse(input: &[u8]) -> Frame {
        let (frame, consumed) = parse_frame(input)
            .expect("parse should not error")
            .expect("parse should return a frame");
        assert_eq!(consumed, input.len(), "should consume entire input");
        frame
    }

    #[test]
    fn simple_string() {
        assert_eq!(must_parse(b"+OK\r\n"), Frame::Simple("OK".into()));
        assert_eq!(
            must_parse(b"+hello world\r\n"),
            Frame::Simple("hello world".into())
        );
    }

    #[test]
    fn simple_error() {
        assert_eq!(
            must_parse(b"-ERR unknown command\r\n"),
            Frame::Error("ERR unknown command".into())
        );
    }

    #[test]
    fn integer() {
        assert_eq!(must_parse(b":42\r\n"), Frame::Integer(42));
        assert_eq!(must_parse(b":0\r\n"), Frame::Integer(0));
        assert_eq!(must_parse(b":-1\r\n"), Frame::Integer(-1));
        assert_eq!(
            must_parse(b":9223372036854775807\r\n"),
            Frame::Integer(i64::MAX)
        );
        assert_eq!(
            must_parse(b":-9223372036854775808\r\n"),
            Frame::Integer(i64::MIN)
        );
    }

    #[test]
    fn bulk_string() {
        assert_eq!(
            must_parse(b"$5\r\nhello\r\n"),
            Frame::Bulk(Bytes::from_static(b"hello"))
        );
    }

    #[test]
    fn empty_bulk_string() {
        assert_eq!(
            must_parse(b"$0\r\n\r\n"),
            Frame::Bulk(Bytes::from_static(b""))
        );
    }

    #[test]
    fn bulk_string_with_binary() {
        let input = b"$4\r\n\x00\x01\x02\x03\r\n";
        assert_eq!(
            must_parse(input),
            Frame::Bulk(Bytes::copy_from_slice(&[0, 1, 2, 3]))
        );
    }

    #[test]
    fn null() {
        assert_eq!(must_parse(b"_\r\n"), Frame::Null);
    }

    #[test]
    fn null_rejects_trailing_garbage() {
        let err = parse_frame(b"_garbage\r\n").unwrap_err();
        assert!(matches!(err, ProtocolError::InvalidCommandFrame(_)));
    }

    #[test]
    fn array() {
        let input = b"*2\r\n+hello\r\n+world\r\n";
        assert_eq!(
            must_parse(input),
            Frame::Array(vec![
                Frame::Simple("hello".into()),
                Frame::Simple("world".into()),
            ])
        );
    }

    #[test]
    fn empty_array() {
        assert_eq!(must_parse(b"*0\r\n"), Frame::Array(vec![]));
    }

    #[test]
    fn nested_array() {
        let input = b"*2\r\n*2\r\n:1\r\n:2\r\n*2\r\n:3\r\n:4\r\n";
        assert_eq!(
            must_parse(input),
            Frame::Array(vec![
                Frame::Array(vec![Frame::Integer(1), Frame::Integer(2)]),
                Frame::Array(vec![Frame::Integer(3), Frame::Integer(4)]),
            ])
        );
    }

    #[test]
    fn array_with_null() {
        let input = b"*3\r\n+OK\r\n_\r\n:1\r\n";
        assert_eq!(
            must_parse(input),
            Frame::Array(vec![
                Frame::Simple("OK".into()),
                Frame::Null,
                Frame::Integer(1),
            ])
        );
    }

    #[test]
    fn map() {
        let input = b"%2\r\n+key1\r\n:1\r\n+key2\r\n:2\r\n";
        assert_eq!(
            must_parse(input),
            Frame::Map(vec![
                (Frame::Simple("key1".into()), Frame::Integer(1)),
                (Frame::Simple("key2".into()), Frame::Integer(2)),
            ])
        );
    }

    #[test]
    fn incomplete_returns_none() {
        assert_eq!(parse_frame(b"").unwrap(), None);
        assert_eq!(parse_frame(b"+OK").unwrap(), None);
        assert_eq!(parse_frame(b"+OK\r").unwrap(), None);
        assert_eq!(parse_frame(b"$5\r\nhel").unwrap(), None);
        assert_eq!(parse_frame(b"*2\r\n+OK\r\n").unwrap(), None);
    }

    #[test]
    fn invalid_prefix() {
        let err = parse_frame(b"~invalid\r\n").unwrap_err();
        assert_eq!(err, ProtocolError::InvalidPrefix(b'~'));
    }

    #[test]
    fn invalid_integer() {
        let err = parse_frame(b":abc\r\n").unwrap_err();
        assert_eq!(err, ProtocolError::InvalidInteger);
    }

    #[test]
    fn negative_bulk_length() {
        let err = parse_frame(b"$-1\r\n").unwrap_err();
        assert!(matches!(err, ProtocolError::InvalidFrameLength(-1)));
    }

    #[test]
    fn parse_consumes_exact_bytes() {
        // buffer contains a full frame plus trailing garbage
        let buf = b"+OK\r\ntrailing";
        let (frame, consumed) = parse_frame(buf).unwrap().unwrap();
        assert_eq!(frame, Frame::Simple("OK".into()));
        assert_eq!(consumed, 5);
    }

    #[test]
    fn deeply_nested_array_rejected() {
        // build a frame nested 65 levels deep (exceeds MAX_NESTING_DEPTH of 64)
        let mut buf = Vec::new();
        for _ in 0..65 {
            buf.extend_from_slice(b"*1\r\n");
        }
        buf.extend_from_slice(b":1\r\n"); // leaf value

        let err = parse_frame(&buf).unwrap_err();
        assert!(
            matches!(err, ProtocolError::NestingTooDeep(64)),
            "expected NestingTooDeep, got {err:?}"
        );
    }

    #[test]
    fn nesting_at_limit_accepted() {
        // exactly 64 levels deep — should succeed
        let mut buf = Vec::new();
        for _ in 0..64 {
            buf.extend_from_slice(b"*1\r\n");
        }
        buf.extend_from_slice(b":1\r\n");

        let result = parse_frame(&buf);
        assert!(result.is_ok(), "64 levels of nesting should be accepted");
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn parse_i64_bytes_valid() {
        assert_eq!(parse_i64_bytes(b"0"), Some(0));
        assert_eq!(parse_i64_bytes(b"-0"), Some(0));
        assert_eq!(parse_i64_bytes(b"42"), Some(42));
        assert_eq!(parse_i64_bytes(b"-1"), Some(-1));
        assert_eq!(parse_i64_bytes(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_i64_bytes(b"-9223372036854775808"), Some(i64::MIN));
    }

    #[test]
    fn parse_i64_bytes_invalid() {
        assert_eq!(parse_i64_bytes(b""), None);
        assert_eq!(parse_i64_bytes(b"-"), None);
        assert_eq!(parse_i64_bytes(b"abc"), None);
        assert_eq!(parse_i64_bytes(b"12a"), None);
        assert_eq!(parse_i64_bytes(b"9223372036854775808"), None);
        assert_eq!(parse_i64_bytes(b"-9223372036854775809"), None);
    }

    #[test]
    fn request_parses_many_arguments_via_heap_spans() {
        let mut input = b"*12\r\n$4\r\nMGET\r\n".to_vec();
        for i in 0..11 {
            let key = format!("k{i}");
            input.extend_from_slice(format!("${}\r\n{key}\r\n", key.len()).as_bytes());
        }
        let (frame, consumed) = parse_request(&input).unwrap().unwrap();
        assert_eq!(consumed, input.len());
        let Frame::Array(items) = frame else {
            panic!("expected array");
        };
        assert_eq!(items.len(), 12);
        assert_eq!(items[0], Frame::Bulk(Bytes::from_static(b"MGET")));
        assert_eq!(items[11], Frame::Bulk(Bytes::from_static(b"k10")));
    }

    // --- inline commands ---

    fn inline(input: &str) -> Vec<String> {
        let (frame, consumed) = parse_request(input.as_bytes()).unwrap().unwrap();
        assert_eq!(consumed, input.len());
        let Frame::Array(items) = frame else {
            panic!("expected an array, got {frame:?}");
        };
        items
            .into_iter()
            .map(|f| match f {
                Frame::Bulk(b) => String::from_utf8(b.to_vec()).unwrap(),
                other => panic!("expected a bulk string, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn inline_splits_on_whitespace() {
        assert_eq!(inline("PING\r\n"), ["PING"]);
        assert_eq!(inline("SET  key\tvalue\n"), ["SET", "key", "value"]);
    }

    #[test]
    fn inline_quotes_and_escapes() {
        assert_eq!(inline("SET k \"a b\"\r\n"), ["SET", "k", "a b"]);
        assert_eq!(
            inline("SET k \"x\\ny\\x41\\\"\"\r\n"),
            ["SET", "k", "x\nyA\""]
        );
        assert_eq!(inline("SET k 'it\\'s'\r\n"), ["SET", "k", "it's"]);
        assert_eq!(inline("SET k 'a\\nb'\r\n"), ["SET", "k", "a\\nb"]);
        assert_eq!(inline("SET k \"\"\r\n"), ["SET", "k", ""]);
    }

    #[test]
    fn inline_skips_blank_lines() {
        assert_eq!(inline("\r\n\r\nPING\r\n"), ["PING"]);
        assert_eq!(parse_request(b"\r\n").unwrap(), None);
    }

    #[test]
    fn inline_waits_for_newline() {
        assert_eq!(parse_request(b"PIN").unwrap(), None);
    }

    #[test]
    fn inline_rejects_bad_quotes_and_long_lines() {
        assert!(parse_request(b"SET k \"abc\r\n").is_err());
        assert!(parse_request(b"SET k \"abc\"def\r\n").is_err());
        assert!(parse_request(&vec![b'a'; MAX_INLINE_LEN + 1]).is_err());
    }

    #[test]
    fn inline_rejects_http_requests() {
        assert!(parse_request(b"POST / HTTP/1.1\r\n").is_err());
        assert!(parse_request(b"host: localhost:6379\r\n").is_err());
    }

    #[test]
    fn request_parses_resp_arrays_too() {
        let input = b"*1\r\n$4\r\nPING\r\n";
        let (frame, consumed) = parse_request(input).unwrap().unwrap();
        assert_eq!(consumed, input.len());
        assert_eq!(
            frame,
            Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"PING"))])
        );
    }

    #[test]
    fn requests_are_flat_arrays_of_bulk_strings() {
        assert!(parse_request(b"*1\r\n*1\r\n$1\r\na\r\n").is_err());
        assert!(parse_request(b"*1\r\n:5\r\n").is_err());
        assert!(parse_request(b"*1\r\n%0\r\n").is_err());
    }

    #[test]
    fn every_prefix_of_a_request_is_incomplete() {
        let input = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
        for cut in 1..input.len() {
            assert_eq!(parse_request(&input[..cut]).unwrap(), None, "cut at {cut}");
        }
        assert!(parse_request(input).unwrap().is_some());
    }

    #[test]
    fn a_length_line_without_its_end_is_refused_early() {
        let mut input = b"*1\r\n$".to_vec();
        input.extend_from_slice(&[b'1'; MAX_LENGTH_LINE]);
        assert!(parse_request(&input).is_err());
    }

    #[test]
    fn endless_blank_lines_are_refused() {
        assert_eq!(parse_request(b"\r\n\r\n").unwrap(), None);
        assert!(parse_request(&b"\n".repeat(MAX_INLINE_LEN + 2)).is_err());
    }

    #[test]
    fn large_request_every_prefix_is_incomplete() {
        let mut input = b"*12\r\n$4\r\nMGET\r\n".to_vec();
        for i in 0..11 {
            let key = format!("k{i}");
            input.extend_from_slice(format!("${}\r\n{key}\r\n", key.len()).as_bytes());
        }
        for cut in 1..input.len() {
            assert_eq!(parse_request(&input[..cut]).unwrap(), None, "cut at {cut}");
        }
        let (frame, consumed) = parse_request(&input).unwrap().unwrap();
        assert_eq!(consumed, input.len());
        let Frame::Array(items) = frame else {
            panic!("expected array");
        };
        assert_eq!(items.len(), 12);
    }

    #[test]
    fn large_incomplete_request_rejects_undersized_buffer_without_allocating() {
        // Declares 1M elements but only provides one element — O(1) None return.
        assert_eq!(parse_request(b"*1048576\r\n$3\r\nGET\r\n").unwrap(), None);

        // Large payload in element 0 makes buffer > 10*6 bytes, yet elements 1..10 are missing.
        let mut partial = b"*10\r\n$100\r\n".to_vec();
        partial.extend_from_slice(&[b'x'; 100]);
        partial.extend_from_slice(b"\r\n$1\r\na\r\n");
        assert_eq!(parse_request(&partial).unwrap(), None);

        // Large array with enough bytes (>= 10*6) and malformed element errors cleanly.
        let mut malformed = b"*10\r\n:5\r\n".to_vec();
        malformed.extend_from_slice(&b"$0\r\n\r\n".repeat(10));
        assert!(matches!(
            parse_request(&malformed),
            Err(ProtocolError::InvalidPrefix(b':'))
        ));
    }

    #[test]
    fn parse_frame_enforces_cumulative_element_budget() {
        // Two sibling arrays inside an outer array: each is below MAX_ARRAY_ELEMENTS,
        // but together they exceed the shared budget (2 + 600_000 + 500_000 > 1_048_576).
        let mut buf = Vec::with_capacity(16 + 600_000 * 3 + 16);
        buf.extend_from_slice(b"*2\r\n*600000\r\n");
        for _ in 0..600_000 {
            buf.extend_from_slice(b"_\r\n");
        }
        buf.extend_from_slice(b"*500000\r\n");

        let err = parse_frame(&buf).unwrap_err();
        assert!(
            matches!(err, ProtocolError::TooManyElements(n) if n > MAX_ARRAY_ELEMENTS),
            "expected TooManyElements, got {err:?}"
        );

        // A single map of 524_289 pairs requires 1_048_578 child frames > MAX_ARRAY_ELEMENTS.
        let err = parse_frame(b"%524289\r\n").unwrap_err();
        assert!(
            matches!(err, ProtocolError::TooManyElements(n) if n > MAX_ARRAY_ELEMENTS),
            "expected TooManyElements for oversized map, got {err:?}"
        );
    }

    #[test]
    fn parse_frame_nested_incomplete_maps_stay_bounded() {
        // 64 levels of `%1024\r\n` = 448 bytes: must return Incomplete (None) cleanly.
        let input = b"%1024\r\n".repeat(MAX_NESTING_DEPTH);
        assert_eq!(parse_frame(&input).unwrap(), None);

        // 65 levels still hits the nesting depth limit.
        let too_deep = b"%1024\r\n".repeat(MAX_NESTING_DEPTH + 1);
        assert!(matches!(
            parse_frame(&too_deep),
            Err(ProtocolError::NestingTooDeep(64))
        ));
    }

    #[test]
    fn parse_frame_caps_simple_error_null_and_integer_line_lengths() {
        // Exact MAX_SIMPLE_LINE simple string is accepted.
        let mut exact = vec![b'+'];
        exact.extend_from_slice(&[b'a'; MAX_SIMPLE_LINE]);
        exact.extend_from_slice(b"\r\n");
        let (frame, consumed) = parse_frame(&exact).unwrap().unwrap();
        assert_eq!(consumed, exact.len());
        assert_eq!(frame, Frame::Simple("a".repeat(MAX_SIMPLE_LINE)));

        // Exact MAX_SIMPLE_LINE with trailing \r (missing \n) is incomplete, not an error.
        assert_eq!(parse_frame(&exact[..exact.len() - 1]).unwrap(), None);

        // MAX_SIMPLE_LINE + 1 simple string is rejected.
        let mut over = vec![b'+'];
        over.extend_from_slice(&[b'a'; MAX_SIMPLE_LINE + 1]);
        over.extend_from_slice(b"\r\n");
        assert!(matches!(
            parse_frame(&over),
            Err(ProtocolError::InvalidCommandFrame(_))
        ));

        // Unterminated simple / error lines exceeding MAX_SIMPLE_LINE are rejected early.
        let mut unterminated_simple = vec![b'+'];
        unterminated_simple.extend_from_slice(&[b'a'; MAX_SIMPLE_LINE + 2]);
        assert!(matches!(
            parse_frame(&unterminated_simple),
            Err(ProtocolError::InvalidCommandFrame(_))
        ));

        let mut unterminated_err = vec![b'-'];
        unterminated_err.extend_from_slice(&[b'e'; MAX_SIMPLE_LINE + 2]);
        assert!(matches!(
            parse_frame(&unterminated_err),
            Err(ProtocolError::InvalidCommandFrame(_))
        ));

        // Unterminated integer / bulk / array / null lines exceeding MAX_LENGTH_LINE are rejected early.
        for prefix in *b":$*%_" {
            let mut long_line = vec![prefix];
            long_line.extend_from_slice(&[b'1'; MAX_LENGTH_LINE + 2]);
            assert!(
                matches!(
                    parse_frame(&long_line),
                    Err(ProtocolError::InvalidCommandFrame(_))
                ),
                "expected error for prefix {:?}",
                prefix as char
            );
        }
    }
}
