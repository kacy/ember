//! Direct-to-buffer RESP3 serialization.
//!
//! Writes frames directly into a `BytesMut` buffer with no intermediate
//! allocations. Integer-to-string conversion uses `itoa` for fast
//! stack-based formatting.

use bytes::{BufMut, BytesMut};

use crate::types::{wire, Frame};

/// Maximum nesting depth for serialization. Matches the parser's limit.
const MAX_SERIALIZE_DEPTH: usize = 64;

/// Wire length of the nesting-too-deep fallback error frame.
const NESTING_ERROR_LEN: usize = b"-ERR nesting too deep\r\n".len();

impl Frame {
    /// Serializes this frame into the provided buffer.
    ///
    /// Writes the full RESP3 wire representation, including type prefix
    /// and trailing `\r\n` delimiters. Nested structures are bounded to
    /// [`MAX_SERIALIZE_DEPTH`] levels to prevent stack overflow.
    #[inline]
    pub fn serialize(&self, dst: &mut BytesMut) {
        match self {
            Frame::Simple(s) => match s.as_str() {
                "OK" => dst.put_slice(wire::OK),
                "PONG" => dst.put_slice(wire::PONG),
                _ => put_line(b'+', s, dst),
            },
            Frame::Error(msg) => put_line(b'-', msg, dst),
            Frame::Integer(n) => match *n {
                0 => dst.put_slice(wire::ZERO),
                1 => dst.put_slice(wire::ONE),
                -1 => dst.put_slice(wire::NEG_ONE),
                _ => write_integer_frame(*n, dst),
            },
            Frame::Bulk(data) => write_bulk_frame(data, dst),
            Frame::Null => dst.put_slice(wire::NULL),
            Frame::Array(_) | Frame::Map(_) => self.serialize_nested(dst, 0),
        }
    }

    #[inline(never)]
    fn serialize_nested(&self, dst: &mut BytesMut, depth: usize) {
        match self {
            Frame::Array(_) | Frame::Map(_) if depth >= MAX_SERIALIZE_DEPTH => {
                // Emit an error frame instead of overflowing the stack.
                dst.put_slice(b"-ERR nesting too deep\r\n");
            }
            Frame::Array(items) => {
                dst.put_u8(b'*');
                write_int(items.len(), dst);
                dst.put_slice(b"\r\n");
                for item in items {
                    item.serialize_at(dst, depth + 1);
                }
            }
            Frame::Map(pairs) => {
                dst.put_u8(b'%');
                write_int(pairs.len(), dst);
                dst.put_slice(b"\r\n");
                for (key, val) in pairs {
                    key.serialize_at(dst, depth + 1);
                    val.serialize_at(dst, depth + 1);
                }
            }
            _ => self.serialize(dst),
        }
    }

    #[inline]
    fn serialize_at(&self, dst: &mut BytesMut, depth: usize) {
        match self {
            Frame::Array(_) | Frame::Map(_) => self.serialize_nested(dst, depth),
            _ => self.serialize(dst),
        }
    }

    /// Returns the exact number of bytes that [`Self::serialize`] will write
    /// for this frame (saturating at `usize::MAX`).
    pub fn encoded_len(&self) -> usize {
        self.encoded_len_bounded(0, usize::MAX)
            .unwrap_or(usize::MAX)
    }

    /// Serializes this frame into `dst` only if its encoded wire length does
    /// not exceed `max_bytes`.
    ///
    /// On overflow, `dst` is left unchanged (truncated back to its starting
    /// length, without pre-allocating for the oversized frame) and
    /// `Err(attempted_bytes)` is returned with `attempted_bytes > max_bytes`.
    pub fn serialize_bounded(&self, dst: &mut BytesMut, max_bytes: usize) -> Result<(), usize> {
        let len = self.encoded_len_bounded(0, max_bytes)?;
        let start = dst.len();
        dst.reserve(len);
        self.serialize(dst);
        let written = dst.len() - start;
        if written > max_bytes {
            dst.truncate(start);
            return Err(written);
        }
        debug_assert_eq!(written, len);
        Ok(())
    }

    fn encoded_len_bounded(&self, depth: usize, limit: usize) -> Result<usize, usize> {
        let len = match self {
            Frame::Simple(s) | Frame::Error(s) => s.len().saturating_add(3),
            Frame::Integer(n) => {
                let mut buf = itoa::Buffer::new();
                buf.format(*n).len() + 3
            }
            Frame::Bulk(data) => {
                let mut buf = itoa::Buffer::new();
                let digits = buf.format(data.len()).len();
                digits.saturating_add(5).saturating_add(data.len())
            }
            Frame::Null => wire::NULL.len(),
            Frame::Array(_) | Frame::Map(_) if depth >= MAX_SERIALIZE_DEPTH => NESTING_ERROR_LEN,
            Frame::Array(items) => {
                let mut buf = itoa::Buffer::new();
                let mut total = buf.format(items.len()).len() + 3;
                if total > limit {
                    return Err(total);
                }
                for item in items {
                    let remaining = limit - total;
                    match item.encoded_len_bounded(depth + 1, remaining) {
                        Ok(item_len) => total += item_len,
                        Err(over) => return Err(total.saturating_add(over)),
                    }
                }
                return Ok(total);
            }
            Frame::Map(pairs) => {
                let mut buf = itoa::Buffer::new();
                let mut total = buf.format(pairs.len()).len() + 3;
                if total > limit {
                    return Err(total);
                }
                for (key, val) in pairs {
                    let remaining = limit - total;
                    match key.encoded_len_bounded(depth + 1, remaining) {
                        Ok(key_len) => total += key_len,
                        Err(over) => return Err(total.saturating_add(over)),
                    }
                    let remaining = limit - total;
                    match val.encoded_len_bounded(depth + 1, remaining) {
                        Ok(val_len) => total += val_len,
                        Err(over) => return Err(total.saturating_add(over)),
                    }
                }
                return Ok(total);
            }
        };
        if len > limit {
            Err(len)
        } else {
            Ok(len)
        }
    }
}

#[inline]
fn write_bulk_frame(data: &[u8], dst: &mut BytesMut) {
    let mut len_buf = itoa::Buffer::new();
    let len_str = len_buf.format(data.len()).as_bytes();
    let mut hdr = [0u8; 24];
    hdr[0] = b'$';
    let hdr_len = 1 + len_str.len();
    hdr[1..hdr_len].copy_from_slice(len_str);
    hdr[hdr_len] = b'\r';
    hdr[hdr_len + 1] = b'\n';
    dst.put_slice(&hdr[..hdr_len + 2]);
    dst.put_slice(data);
    dst.put_slice(b"\r\n");
}

#[inline]
fn write_integer_frame(n: i64, dst: &mut BytesMut) {
    let mut buf = itoa::Buffer::new();
    let digits = buf.format(n).as_bytes();
    let mut line = [0u8; 24];
    line[0] = b':';
    let end = 1 + digits.len();
    line[1..end].copy_from_slice(digits);
    line[end] = b'\r';
    line[end + 1] = b'\n';
    dst.put_slice(&line[..end + 2]);
}

/// Writes a simple string or error line. CR and LF become spaces, because
/// these frames end at the first CRLF: an error message that echoes client
/// input could otherwise add replies of its own.
#[inline(never)]
fn put_line(prefix: u8, text: &str, dst: &mut BytesMut) {
    dst.put_u8(prefix);
    let bytes = text.as_bytes();
    if memchr::memchr2(b'\r', b'\n', bytes).is_some() {
        dst.extend(bytes.iter().map(|&b| match b {
            b'\r' | b'\n' => b' ',
            b => b,
        }));
    } else {
        dst.put_slice(bytes);
    }
    dst.put_slice(b"\r\n");
}

/// Writes an integer as its decimal ASCII representation directly into the buffer.
#[inline]
fn write_int<I: itoa::Integer>(val: I, dst: &mut BytesMut) {
    let mut buf = itoa::Buffer::new();
    dst.put_slice(buf.format(val).as_bytes());
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn serialize(frame: &Frame) -> Vec<u8> {
        let mut buf = BytesMut::new();
        frame.serialize(&mut buf);
        buf.to_vec()
    }

    #[test]
    fn simple_string() {
        assert_eq!(serialize(&Frame::Simple("OK".into())), b"+OK\r\n");
    }

    #[test]
    fn error() {
        assert_eq!(serialize(&Frame::Error("ERR bad".into())), b"-ERR bad\r\n");
    }

    #[test]
    fn line_breaks_in_simple_strings_and_errors_become_spaces() {
        let injected = "ERR unknown command 'x\r\n+OK'";
        assert_eq!(
            serialize(&Frame::Error(injected.into())),
            b"-ERR unknown command 'x  +OK'\r\n"
        );
        assert_eq!(serialize(&Frame::Simple("a\nb\rc".into())), b"+a b c\r\n");
    }

    #[test]
    fn integer() {
        assert_eq!(serialize(&Frame::Integer(42)), b":42\r\n");
        assert_eq!(serialize(&Frame::Integer(-1)), b":-1\r\n");
        assert_eq!(serialize(&Frame::Integer(0)), b":0\r\n");
    }

    #[test]
    fn bulk_string() {
        assert_eq!(
            serialize(&Frame::Bulk(Bytes::from_static(b"hello"))),
            b"$5\r\nhello\r\n"
        );
    }

    #[test]
    fn empty_bulk_string() {
        assert_eq!(
            serialize(&Frame::Bulk(Bytes::from_static(b""))),
            b"$0\r\n\r\n"
        );
    }

    #[test]
    fn null() {
        assert_eq!(serialize(&Frame::Null), b"_\r\n");
    }

    #[test]
    fn array() {
        let frame = Frame::Array(vec![Frame::Simple("hello".into()), Frame::Integer(42)]);
        assert_eq!(serialize(&frame), b"*2\r\n+hello\r\n:42\r\n");
    }

    #[test]
    fn empty_array() {
        assert_eq!(serialize(&Frame::Array(vec![])), b"*0\r\n");
    }

    #[test]
    fn map() {
        let frame = Frame::Map(vec![(Frame::Simple("key".into()), Frame::Integer(1))]);
        assert_eq!(serialize(&frame), b"%1\r\n+key\r\n:1\r\n");
    }

    #[test]
    fn round_trip() {
        use crate::parse::parse_frame;

        let frames = vec![
            Frame::Simple("OK".into()),
            Frame::Error("ERR nope".into()),
            Frame::Integer(i64::MAX),
            Frame::Integer(i64::MIN),
            Frame::Bulk(Bytes::from_static(b"binary\x00data")),
            Frame::Bulk(Bytes::from_static(b"")),
            Frame::Null,
            Frame::Array(vec![
                Frame::Integer(1),
                Frame::Bulk(Bytes::from_static(b"two")),
                Frame::Null,
            ]),
            Frame::Map(vec![
                (Frame::Simple("a".into()), Frame::Integer(1)),
                (Frame::Simple("b".into()), Frame::Integer(2)),
            ]),
            Frame::Array(vec![
                Frame::Array(vec![Frame::Integer(1), Frame::Integer(2)]),
                Frame::Array(vec![Frame::Integer(3)]),
            ]),
        ];

        for original in &frames {
            let mut buf = BytesMut::new();
            original.serialize(&mut buf);

            let (parsed, consumed) = parse_frame(&buf)
                .expect("round-trip parse should not error")
                .expect("round-trip parse should return a frame");

            assert_eq!(&parsed, original, "round-trip failed for {original:?}");
            assert_eq!(consumed, buf.len(), "should consume entire buffer");
        }
    }

    #[test]
    fn encoded_len_matches_serialize_for_all_frame_types() {
        // Build a 65-level nested array and map to exercise MAX_SERIALIZE_DEPTH fallback too.
        let mut deep_array = Frame::Integer(1);
        for _ in 0..=MAX_SERIALIZE_DEPTH {
            deep_array = Frame::Array(vec![deep_array]);
        }
        let mut deep_map = Frame::Null;
        for _ in 0..=MAX_SERIALIZE_DEPTH {
            deep_map = Frame::Map(vec![(Frame::Simple("k".into()), deep_map)]);
        }

        let frames = vec![
            Frame::Simple("OK".into()),
            Frame::Simple("PONG".into()),
            Frame::Simple("hello\r\nworld".into()),
            Frame::Error("ERR bad\ninput".into()),
            Frame::Integer(0),
            Frame::Integer(1),
            Frame::Integer(-1),
            Frame::Integer(42),
            Frame::Integer(i64::MAX),
            Frame::Integer(i64::MIN),
            Frame::Bulk(Bytes::from_static(b"")),
            Frame::Bulk(Bytes::from_static(b"hello")),
            Frame::Bulk(Bytes::from(vec![0xab; 1024])),
            Frame::Null,
            Frame::Array(vec![]),
            Frame::Array(vec![
                Frame::Integer(1),
                Frame::Bulk(Bytes::from_static(b"two")),
                Frame::Null,
            ]),
            Frame::Map(vec![]),
            Frame::Map(vec![
                (Frame::Simple("a".into()), Frame::Integer(1)),
                (
                    Frame::Bulk(Bytes::from_static(b"nested")),
                    Frame::Array(vec![Frame::Simple("x".into())]),
                ),
            ]),
            deep_array,
            deep_map,
        ];

        for frame in &frames {
            let wire = serialize(frame);
            assert_eq!(
                frame.encoded_len(),
                wire.len(),
                "encoded_len mismatch for {frame:?}"
            );
        }
    }

    #[test]
    fn serialize_bounded_accepts_up_to_exact_limit_and_preserves_prefix() {
        let frame = Frame::Array(vec![
            Frame::Simple("OK".into()),
            Frame::Bulk(Bytes::from_static(b"hello")),
        ]);
        let expected = serialize(&frame);
        let exact = frame.encoded_len();
        assert_eq!(exact, expected.len());

        let mut buf = BytesMut::from(&b"PREFIX"[..]);
        frame.serialize_bounded(&mut buf, exact).unwrap();
        assert_eq!(&buf[..6], b"PREFIX");
        assert_eq!(&buf[6..], &expected[..]);
    }

    #[test]
    fn serialize_bounded_rejects_overflow_without_modifying_or_growing_buffer() {
        let frame = Frame::Array(vec![
            Frame::Bulk(Bytes::from(vec![b'a'; 64])),
            Frame::Bulk(Bytes::from(vec![b'b'; 64])),
        ]);
        let exact = frame.encoded_len();

        // One byte shy of the exact wire length must fail and leave existing data intact.
        let mut buf = BytesMut::from(&b"KEEP"[..]);
        let err = frame.serialize_bounded(&mut buf, exact - 1).unwrap_err();
        assert!(err > exact - 1);
        assert_eq!(&buf[..], b"KEEP");

        // Zero budget rejects even tiny frames.
        let mut empty = BytesMut::new();
        assert_eq!(Frame::Null.serialize_bounded(&mut empty, 0), Err(3));
        assert!(empty.is_empty());

        // Oversized bulk frame must not pre-allocate buffer capacity on rejection.
        let huge = Frame::Bulk(Bytes::from(vec![0u8; 1024 * 1024]));
        let mut untouched = BytesMut::new();
        let attempted = huge.serialize_bounded(&mut untouched, 1024).unwrap_err();
        assert!(attempted > 1024);
        assert!(untouched.is_empty());
        assert_eq!(untouched.capacity(), 0);
    }
}
