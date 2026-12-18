//! Direct-to-buffer RESP3 serialization.
//!
//! Writes frames directly into a `BytesMut` buffer with no intermediate
//! allocations. Integer-to-string conversion uses `itoa` for fast
//! stack-based formatting.

use bytes::{BufMut, BytesMut};

use crate::types::{wire, Frame};

/// Maximum nesting depth for serialization. Matches the parser's limit.
const MAX_SERIALIZE_DEPTH: usize = 64;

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
}
