//! Pretty-printing for RESP3 frames.
//!
//! Converts server responses into colorized, human-readable output
//! matching the style familiar to redis-cli users.

use std::fmt::Write as _;

use ember_protocol::Frame;

const RESET: &str = "\x1b[0m";
const RED: &str = "\x1b[31m";
const GREEN: &str = "\x1b[32m";
const YELLOW: &str = "\x1b[33m";
const DIM: &str = "\x1b[2m";

/// Formats a RESP3 frame for terminal display.
///
/// Respects `NO_COLOR`, `CLICOLOR`, and terminal detection via
/// `colored::control::SHOULD_COLORIZE`.
///
/// Output style matches redis-cli conventions:
/// - simple strings: green
/// - errors: red with `(error)` prefix
/// - integers: yellow with `(integer)` prefix
/// - bulk strings: green, quoted (unless multiline)
/// - nil: dim `(nil)`
/// - arrays: numbered list (nested arrays indented)
/// - maps: numbered `key => value` pairs
pub(crate) fn format_response(frame: &Frame) -> String {
    let color = colored::control::SHOULD_COLORIZE.should_colorize();
    format_frame(frame, 0, color)
}

/// Wraps `text` in an ANSI color sequence when `color` is enabled.
fn paint(text: &str, code: &str, color: bool) -> String {
    if color {
        format!("{code}{text}{RESET}")
    } else {
        text.to_string()
    }
}

/// Strips ANSI escape sequences and other control characters from
/// server-supplied strings to prevent terminal manipulation attacks.
/// Retains printable characters, tabs, and newlines (CR/LF).
fn sanitize(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            if let Some(next) = chars.next() {
                if next == '[' {
                    // CSI sequence — consume until a letter terminates it.
                    for c in chars.by_ref() {
                        if c.is_ascii_alphabetic() {
                            break;
                        }
                    }
                } else if next == ']' {
                    // OSC sequence (e.g. title changes) — consume until ST
                    // (BEL \x07 or ESC \).
                    for c in chars.by_ref() {
                        if c == '\x07' {
                            break;
                        }
                        if c == '\x1b' {
                            let _ = chars.next();
                            break;
                        }
                    }
                }
            }
        } else if ch == '\t' || ch == '\n' || ch == '\r' || !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

/// Formats `frame` assuming the first line is already positioned at column `indent`.
/// Continuation lines inside nested arrays/maps are indented by `indent` spaces.
fn format_frame(frame: &Frame, indent: usize, color: bool) -> String {
    match frame {
        Frame::Simple(s) => paint(&sanitize(s), GREEN, color),

        Frame::Error(e) => {
            let msg = format!("(error) {}", sanitize(e));
            paint(&msg, RED, color)
        }

        Frame::Integer(n) => paint(&format!("(integer) {n}"), YELLOW, color),

        Frame::Bulk(data) => match std::str::from_utf8(data) {
            Ok(s) if s.contains('\n') => {
                // Multiline output (like INFO) — print unquoted.
                paint(&sanitize(s), GREEN, color)
            }
            Ok(s) => paint(&format!("\"{}\"", sanitize(s)), GREEN, color),
            Err(_) => {
                // Binary data — show as lowercase hex.
                let mut hex = String::with_capacity(data.len() * 2);
                for b in data {
                    let _ = write!(hex, "{b:02x}");
                }
                paint(&hex, GREEN, color)
            }
        },

        Frame::Null => paint("(nil)", DIM, color),

        Frame::Array(items) if items.is_empty() => paint("(empty array)", DIM, color),

        Frame::Array(items) => {
            let cont_prefix = " ".repeat(indent);
            let mut lines = Vec::with_capacity(items.len());
            for (i, item) in items.iter().enumerate() {
                let num = format!("{})", i + 1);
                let line_prefix = if i == 0 { "" } else { &cont_prefix };
                let child_indent = indent + num.len() + 1;
                let formatted = format_frame(item, child_indent, color);
                lines.push(format!("{line_prefix}{num} {formatted}"));
            }
            lines.join("\n")
        }

        Frame::Map(pairs) if pairs.is_empty() => paint("(empty map)", DIM, color),

        Frame::Map(pairs) => {
            let cont_prefix = " ".repeat(indent);
            let mut lines = Vec::with_capacity(pairs.len());
            for (i, (key, val)) in pairs.iter().enumerate() {
                let num = format!("{})", i + 1);
                let line_prefix = if i == 0 { "" } else { &cont_prefix };
                let child_indent = indent + num.len() + 1;
                let key_str = format_frame(key, child_indent, color);
                let val_str = format_frame(val, child_indent, color);
                lines.push(format!("{line_prefix}{num} {key_str} => {val_str}"));
            }
            lines.join("\n")
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use ember_protocol::Frame;

    use super::{format_frame, sanitize, GREEN, RED, RESET};

    fn plain(frame: &Frame) -> String {
        format_frame(frame, 0, false)
    }

    #[test]
    fn format_simple_string() {
        assert_eq!(plain(&Frame::Simple("OK".into())), "OK");
    }

    #[test]
    fn format_simple_string_colored() {
        assert_eq!(
            format_frame(&Frame::Simple("OK".into()), 0, true),
            format!("{GREEN}OK{RESET}")
        );
    }

    #[test]
    fn format_error() {
        assert_eq!(
            plain(&Frame::Error("ERR unknown command".into())),
            "(error) ERR unknown command"
        );
        assert_eq!(
            format_frame(&Frame::Error("ERR boom".into()), 0, true),
            format!("{RED}(error) ERR boom{RESET}")
        );
    }

    #[test]
    fn format_integer() {
        assert_eq!(plain(&Frame::Integer(42)), "(integer) 42");
        assert_eq!(plain(&Frame::Integer(-1)), "(integer) -1");
    }

    #[test]
    fn format_bulk_string() {
        assert_eq!(
            plain(&Frame::Bulk(Bytes::from_static(b"hello"))),
            "\"hello\""
        );
    }

    #[test]
    fn format_bulk_multiline() {
        assert_eq!(
            plain(&Frame::Bulk(Bytes::from_static(b"line1\r\nline2"))),
            "line1\r\nline2"
        );
    }

    #[test]
    fn format_bulk_binary() {
        assert_eq!(
            plain(&Frame::Bulk(Bytes::from_static(&[0xff, 0x00]))),
            "ff00"
        );
    }

    #[test]
    fn format_null() {
        assert_eq!(plain(&Frame::Null), "(nil)");
    }

    #[test]
    fn format_empty_array() {
        assert_eq!(plain(&Frame::Array(vec![])), "(empty array)");
    }

    #[test]
    fn format_array() {
        let frame = Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"foo")),
            Frame::Bulk(Bytes::from_static(b"bar")),
        ]);
        assert_eq!(plain(&frame), "1) \"foo\"\n2) \"bar\"");
    }

    #[test]
    fn format_array_with_nil() {
        let frame = Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"hello")), Frame::Null]);
        assert_eq!(plain(&frame), "1) \"hello\"\n2) (nil)");
    }

    #[test]
    fn format_nested_array_indents_children() {
        let frame = Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"0")),
            Frame::Array(vec![
                Frame::Bulk(Bytes::from_static(b"k1")),
                Frame::Bulk(Bytes::from_static(b"k2")),
            ]),
        ]);
        assert_eq!(plain(&frame), "1) \"0\"\n2) 1) \"k1\"\n   2) \"k2\"");
    }

    #[test]
    fn format_empty_map() {
        assert_eq!(plain(&Frame::Map(vec![])), "(empty map)");
    }

    #[test]
    fn format_map() {
        let frame = Frame::Map(vec![(Frame::Simple("key".into()), Frame::Integer(1))]);
        assert_eq!(plain(&frame), "1) key => (integer) 1");
    }

    #[test]
    fn format_map_with_nested_array() {
        let frame = Frame::Map(vec![(
            Frame::Simple("items".into()),
            Frame::Array(vec![
                Frame::Bulk(Bytes::from_static(b"a")),
                Frame::Bulk(Bytes::from_static(b"b")),
            ]),
        )]);
        assert_eq!(plain(&frame), "1) items => 1) \"a\"\n   2) \"b\"");
    }

    #[test]
    fn sanitize_strips_ansi_escapes() {
        assert_eq!(sanitize("hello\x1b[31mworld\x1b[0m"), "helloworld");
    }

    #[test]
    fn sanitize_strips_control_chars() {
        assert_eq!(sanitize("hello\x07\x08world"), "helloworld");
    }

    #[test]
    fn sanitize_preserves_tabs_and_newlines() {
        assert_eq!(sanitize("line1\nline2\ttab"), "line1\nline2\ttab");
    }

    #[test]
    fn sanitize_server_response_with_escape() {
        assert_eq!(
            plain(&Frame::Simple("\x1b[31mfake-error\x1b[0m".into())),
            "fake-error"
        );
    }

    #[test]
    fn sanitize_strips_osc_with_bel() {
        assert_eq!(sanitize("before\x1b]0;evil-title\x07after"), "beforeafter");
    }

    #[test]
    fn sanitize_strips_osc_with_st() {
        assert_eq!(sanitize("before\x1b]0;evil\x1b\\after"), "beforeafter");
    }
}
