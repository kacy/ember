//! MONITOR event representation, argument extraction, credential redaction,
//! and Redis-compatible line formatting.

use ember_protocol::types::Frame;

use crate::session::is_command_frame;

/// Maximum byte length retained for a single argument in a MONITOR event.
const MAX_MONITOR_ARG_BYTES: usize = 1024;

/// Maximum number of arguments retained in a single MONITOR event.
const MAX_MONITOR_ARGS: usize = 64;

/// Checks if a raw frame is a MONITOR command.
pub(crate) fn is_monitor_frame(frame: &Frame) -> bool {
    is_command_frame(frame, &[b"MONITOR"])
}

/// Event broadcast to MONITOR subscribers.
#[derive(Clone, Debug)]
pub(crate) struct MonitorEvent {
    /// Unix timestamp with microsecond precision.
    pub timestamp: f64,
    /// Client address (e.g. "127.0.0.1:52431").
    pub client_addr: String,
    /// Raw command arguments as strings (e.g. ["SET", "key", "value"]).
    pub args: Vec<String>,
}

/// Formats a MONITOR event as a Redis-compatible status line.
///
/// Output matches Redis format:
///   +1234567890.123456 [127.0.0.1:52431] "SET" "key" "value"
pub(crate) fn format_monitor_event(event: &MonitorEvent) -> String {
    use std::fmt::Write;
    let mut out = format!("{:.6} [{}]", event.timestamp, event.client_addr);
    for arg in &event.args {
        write!(
            out,
            " \"{}\"",
            arg.replace('\\', "\\\\").replace('"', "\\\"")
        )
        .expect("write to string never fails");
    }
    out
}

/// Extracts command arguments from a raw frame as strings for MONITOR.
///
/// Returns an empty vec for non-array frames. Binary data is lossy-converted
/// to UTF-8 (matching Redis behavior for MONITOR output). Each argument is
/// truncated to [`MAX_MONITOR_ARG_BYTES`] bytes and at most
/// [`MAX_MONITOR_ARGS`] arguments are retained so MONITOR broadcasts stay
/// bounded in memory.
pub(crate) fn frame_to_monitor_args(frame: &Frame) -> Vec<String> {
    let Frame::Array(parts) = frame else {
        return Vec::new();
    };
    let mut args: Vec<String> = parts
        .iter()
        .take(MAX_MONITOR_ARGS)
        .map(|p| match p {
            Frame::Bulk(b) => {
                if b.len() > MAX_MONITOR_ARG_BYTES {
                    let mut s = String::from_utf8_lossy(&b[..MAX_MONITOR_ARG_BYTES]).into_owned();
                    s.push_str("...");
                    s
                } else {
                    String::from_utf8_lossy(b).into_owned()
                }
            }
            Frame::Simple(s) => {
                if s.len() > MAX_MONITOR_ARG_BYTES {
                    let mut end = MAX_MONITOR_ARG_BYTES;
                    while !s.is_char_boundary(end) {
                        end -= 1;
                    }
                    let mut out = s[..end].to_owned();
                    out.push_str("...");
                    out
                } else {
                    s.clone()
                }
            }
            Frame::Integer(n) => n.to_string(),
            _ => String::new(),
        })
        .collect();
    redact_secrets(&mut args);
    args
}

/// Replaces arguments that can carry passwords with `(redacted)`, as Redis
/// does, so MONITOR clients never see credentials.
fn redact_secrets(args: &mut [String]) {
    let is = |i: usize, word: &str| args.get(i).is_some_and(|a| a.eq_ignore_ascii_case(word));
    let from = if is(0, "AUTH") || is(0, "HELLO") {
        1
    } else if (is(0, "ACL") && is(1, "SETUSER")) || (is(0, "CONFIG") && is(1, "SET")) {
        2
    } else if is(0, "MIGRATE") {
        match (0..args.len()).find(|&i| is(i, "AUTH") || is(i, "AUTH2")) {
            Some(i) => i + 1,
            None => return,
        }
    } else {
        return;
    };
    for arg in args.iter_mut().skip(from) {
        *arg = "(redacted)".into();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn is_monitor_frame_detects_monitor() {
        let frame = Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"MONITOR"))]);
        assert!(is_monitor_frame(&frame));

        let frame = Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"monitor"))]);
        assert!(is_monitor_frame(&frame));

        let frame = Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"GET"))]);
        assert!(!is_monitor_frame(&frame));
    }

    #[test]
    fn format_monitor_event_matches_redis_format() {
        let event = MonitorEvent {
            timestamp: 1234567890.123456,
            client_addr: "127.0.0.1:52431".into(),
            args: vec!["SET".into(), "key".into(), "value".into()],
        };
        let output = format_monitor_event(&event);
        assert_eq!(
            output,
            "1234567890.123456 [127.0.0.1:52431] \"SET\" \"key\" \"value\""
        );
    }

    #[test]
    fn format_monitor_event_escapes_quotes() {
        let event = MonitorEvent {
            timestamp: 1.0,
            client_addr: "127.0.0.1:1".into(),
            args: vec!["SET".into(), "key".into(), "val\"ue".into()],
        };
        let output = format_monitor_event(&event);
        assert!(output.contains("\"val\\\"ue\""));
    }

    #[test]
    fn frame_to_monitor_args_extracts_bulk_strings() {
        let frame = Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"SET")),
            Frame::Bulk(Bytes::from_static(b"mykey")),
            Frame::Bulk(Bytes::from_static(b"myvalue")),
        ]);
        let args = frame_to_monitor_args(&frame);
        assert_eq!(args, vec!["SET", "mykey", "myvalue"]);
    }

    #[test]
    fn frame_to_monitor_args_redacts_credentials() {
        let args = |parts: &[&str]| {
            let frame = Frame::Array(
                parts
                    .iter()
                    .map(|p| Frame::Bulk(Bytes::copy_from_slice(p.as_bytes())))
                    .collect(),
            );
            frame_to_monitor_args(&frame)
        };
        assert_eq!(
            args(&["auth", "admin", "pw"]),
            ["auth", "(redacted)", "(redacted)"]
        );
        assert_eq!(
            args(&["HELLO", "3", "AUTH", "u", "pw"])[1..],
            ["(redacted)"; 4]
        );
        assert_eq!(
            args(&["ACL", "SETUSER", "bob", ">pw"]),
            ["ACL", "SETUSER", "(redacted)", "(redacted)"]
        );
        assert_eq!(
            args(&["CONFIG", "SET", "requirepass", "pw"]),
            ["CONFIG", "SET", "(redacted)", "(redacted)"]
        );
        assert_eq!(
            args(&["MIGRATE", "h", "6379", "k", "0", "10", "AUTH", "pw"])[7],
            "(redacted)"
        );
        assert_eq!(
            args(&["CONFIG", "GET", "maxmemory"]),
            ["CONFIG", "GET", "maxmemory"]
        );
    }

    #[test]
    fn frame_to_monitor_args_non_array_is_empty() {
        let frame = Frame::Simple("OK".into());
        assert!(frame_to_monitor_args(&frame).is_empty());
    }

    #[test]
    fn frame_to_monitor_args_truncates_large_args_and_caps_count() {
        let huge = Bytes::from(vec![b'a'; MAX_MONITOR_ARG_BYTES + 500]);
        let mut parts = vec![Frame::Bulk(Bytes::from_static(b"MSET")), Frame::Bulk(huge)];
        for i in 0..100 {
            parts.push(Frame::Bulk(Bytes::from(format!("k{i}"))));
        }
        let args = frame_to_monitor_args(&Frame::Array(parts));
        assert_eq!(args.len(), MAX_MONITOR_ARGS);
        assert_eq!(args[1].len(), MAX_MONITOR_ARG_BYTES + 3);
        assert!(args[1].ends_with("..."));
    }
}
