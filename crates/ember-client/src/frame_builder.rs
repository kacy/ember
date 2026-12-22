//! Unified RESP3 command-frame construction helpers.
//!
//! Shared across typed commands, pipelining, pub/sub, vector commands, and
//! connection helpers so argument encoding is defined in one place without
//! redundant heap allocations.

use std::fmt::{Display, Write as _};

use bytes::{Bytes, BytesMut};
use ember_protocol::types::Frame;

/// Builder for a RESP3 command array (`Frame::Array` of `Frame::Bulk`).
pub(crate) struct Cmd {
    parts: Vec<Frame>,
}

impl Cmd {
    /// Starts a command with a static uppercase command name and pre-allocated
    /// space for `extra_args` arguments.
    pub(crate) fn with_capacity(name: &'static [u8], extra_args: usize) -> Self {
        let mut parts = Vec::with_capacity(1 + extra_args);
        parts.push(Frame::Bulk(Bytes::from_static(name)));
        Self { parts }
    }

    /// Appends a static byte slice with zero allocation.
    pub(crate) fn static_arg(mut self, arg: &'static [u8]) -> Self {
        self.parts.push(Frame::Bulk(Bytes::from_static(arg)));
        self
    }

    /// Appends an arbitrary byte slice (`&str`, `&[u8]`, `Vec<u8>`, `Bytes`).
    pub(crate) fn arg(mut self, arg: impl AsRef<[u8]>) -> Self {
        self.parts
            .push(Frame::Bulk(Bytes::copy_from_slice(arg.as_ref())));
        self
    }

    /// Appends a `Display`-formatted value (integers, floats) with a single
    /// allocation by transferring ownership of the `String` buffer into `Bytes`.
    pub(crate) fn display_arg(mut self, value: impl Display) -> Self {
        self.parts.push(Frame::Bulk(Bytes::from(value.to_string())));
        self
    }

    /// Appends a slice of byte-convertible arguments.
    pub(crate) fn args<A: AsRef<[u8]>>(mut self, items: &[A]) -> Self {
        self.parts.reserve(items.len());
        for item in items {
            self.parts
                .push(Frame::Bulk(Bytes::copy_from_slice(item.as_ref())));
        }
        self
    }

    /// Appends alternating `(key, value)` pairs (for `MSET`, `MSETNX`, `HSET`).
    pub(crate) fn kv_args<V: AsRef<[u8]>>(mut self, pairs: &[(&str, V)]) -> Self {
        self.parts.reserve(pairs.len().saturating_mul(2));
        for (k, v) in pairs {
            self.parts
                .push(Frame::Bulk(Bytes::copy_from_slice(k.as_bytes())));
            self.parts
                .push(Frame::Bulk(Bytes::copy_from_slice(v.as_ref())));
        }
        self
    }

    /// Appends alternating `(score, member)` pairs (for `ZADD`), formatting all
    /// scores into a single shared buffer to avoid per-element allocations.
    pub(crate) fn scored_members(mut self, members: &[(f64, &str)]) -> Self {
        self.parts.reserve(members.len().saturating_mul(2));
        let mut buf = BytesMut::with_capacity(members.len().saturating_mul(16));
        for &(score, member) in members {
            let _ = write!(&mut buf, "{score}");
            self.parts.push(Frame::Bulk(buf.split().freeze()));
            self.parts
                .push(Frame::Bulk(Bytes::copy_from_slice(member.as_bytes())));
        }
        self
    }

    /// Appends `f32` vector components, formatting all floats into a single
    /// shared buffer to avoid per-component heap allocations.
    #[cfg(feature = "vector")]
    pub(crate) fn f32_slice(mut self, values: &[f32]) -> Self {
        self.parts.reserve(values.len());
        let mut buf = BytesMut::with_capacity(values.len().saturating_mul(12));
        for &v in values {
            let _ = write!(&mut buf, "{v}");
            self.parts.push(Frame::Bulk(buf.split().freeze()));
        }
        self
    }

    /// Appends `(element, vector)` entries for `VADD_BATCH`, formatting all
    /// float components into a single shared buffer.
    #[cfg(feature = "vector")]
    pub(crate) fn vector_entries(mut self, entries: &[(&str, &[f32])], dim: usize) -> Self {
        self.parts.reserve(entries.len().saturating_mul(1 + dim));
        let mut buf = BytesMut::with_capacity(entries.len().saturating_mul(dim).saturating_mul(12));
        for &(element, vector) in entries {
            self.parts
                .push(Frame::Bulk(Bytes::copy_from_slice(element.as_bytes())));
            for &v in vector {
                let _ = write!(&mut buf, "{v}");
                self.parts.push(Frame::Bulk(buf.split().freeze()));
            }
        }
        self
    }

    /// Finishes the command as a `Frame::Array`.
    pub(crate) fn build(self) -> Frame {
        Frame::Array(self.parts)
    }
}

/// Builds a 0-argument command (`CMD`).
pub(crate) fn cmd1(name: &'static [u8]) -> Frame {
    Cmd::with_capacity(name, 0).build()
}

/// Builds a 1-argument command (`CMD a`).
pub(crate) fn cmd2(name: &'static [u8], a: impl AsRef<[u8]>) -> Frame {
    Cmd::with_capacity(name, 1).arg(a).build()
}

/// Builds a 2-argument command (`CMD a b`).
pub(crate) fn cmd3(name: &'static [u8], a: impl AsRef<[u8]>, b: impl AsRef<[u8]>) -> Frame {
    Cmd::with_capacity(name, 2).arg(a).arg(b).build()
}

/// Builds a 3-argument command (`CMD a b c`).
pub(crate) fn cmd4(
    name: &'static [u8],
    a: impl AsRef<[u8]>,
    b: impl AsRef<[u8]>,
    c: impl AsRef<[u8]>,
) -> Frame {
    Cmd::with_capacity(name, 3).arg(a).arg(b).arg(c).build()
}

/// Builds `CMD arg1 arg2 ...`.
pub(crate) fn cmd_args<A: AsRef<[u8]>>(name: &'static [u8], args: &[A]) -> Frame {
    Cmd::with_capacity(name, args.len()).args(args).build()
}

/// Builds `CMD key arg1 arg2 ...`.
pub(crate) fn cmd_key_args<A: AsRef<[u8]>>(name: &'static [u8], key: &str, args: &[A]) -> Frame {
    Cmd::with_capacity(name, 1 + args.len())
        .arg(key)
        .args(args)
        .build()
}

/// Builds a raw command array from arbitrary byte-convertible tokens.
pub(crate) fn cmd_raw<A: AsRef<[u8]>>(args: &[A]) -> Frame {
    let parts = args
        .iter()
        .map(|a| Frame::Bulk(Bytes::copy_from_slice(a.as_ref())))
        .collect();
    Frame::Array(parts)
}

/// Builds a subcommand with no arguments (`CMD SUB`).
pub(crate) fn cmd_sub(name: &'static [u8], sub: &'static [u8]) -> Frame {
    Cmd::with_capacity(name, 1).static_arg(sub).build()
}

/// Builds a subcommand with one argument (`CMD SUB arg`).
pub(crate) fn cmd_sub_arg(name: &'static [u8], sub: &'static [u8], arg: impl AsRef<[u8]>) -> Frame {
    Cmd::with_capacity(name, 2).static_arg(sub).arg(arg).build()
}

/// Builds `CMD key <display>` (e.g., `EXPIRE`, `INCRBY`, `LINDEX`).
pub(crate) fn cmd_key_display(name: &'static [u8], key: &str, value: impl Display) -> Frame {
    Cmd::with_capacity(name, 2)
        .arg(key)
        .display_arg(value)
        .build()
}

/// Builds `CMD key [count]` (e.g., `SPOP`, `SRANDMEMBER`, `HRANDFIELD`, `ZPOPMIN`).
pub(crate) fn cmd_key_opt_display(
    name: &'static [u8],
    key: &str,
    value: Option<impl Display>,
) -> Frame {
    match value {
        Some(v) => cmd_key_display(name, key, v),
        None => cmd2(name, key),
    }
}

/// Builds `CMD key <display> arg` (e.g., `SETEX`, `LSET`, `ZINCRBY`).
pub(crate) fn cmd_key_display_arg(
    name: &'static [u8],
    key: &str,
    value: impl Display,
    arg: impl AsRef<[u8]>,
) -> Frame {
    Cmd::with_capacity(name, 3)
        .arg(key)
        .display_arg(value)
        .arg(arg)
        .build()
}

/// Builds `CMD key arg <display>` (e.g., `HINCRBY`, `HINCRBYFLOAT`).
pub(crate) fn cmd_key_arg_display(
    name: &'static [u8],
    key: &str,
    arg: impl AsRef<[u8]>,
    value: impl Display,
) -> Frame {
    Cmd::with_capacity(name, 3)
        .arg(key)
        .arg(arg)
        .display_arg(value)
        .build()
}

/// Builds `CMD key start stop` (e.g., `LRANGE`, `LTRIM`, `ZRANGE`, `GETRANGE`).
pub(crate) fn cmd_key_range(name: &'static [u8], key: &str, start: i64, stop: i64) -> Frame {
    Cmd::with_capacity(name, 3)
        .arg(key)
        .display_arg(start)
        .display_arg(stop)
        .build()
}

/// Builds `SET key value <NX|XX>`.
pub(crate) fn cmd_set_cond(key: &str, value: impl AsRef<[u8]>, flag: &'static [u8]) -> Frame {
    Cmd::with_capacity(b"SET", 3)
        .arg(key)
        .arg(value)
        .static_arg(flag)
        .build()
}

/// Builds `CMD k1 v1 [k2 v2 ...]` (e.g., `MSET`, `MSETNX`).
pub(crate) fn cmd_pairs<V: AsRef<[u8]>>(name: &'static [u8], pairs: &[(&str, V)]) -> Frame {
    Cmd::with_capacity(name, pairs.len().saturating_mul(2))
        .kv_args(pairs)
        .build()
}

/// Builds `CMD key f1 v1 [f2 v2 ...]` (e.g., `HSET`).
pub(crate) fn cmd_key_pairs<V: AsRef<[u8]>>(
    name: &'static [u8],
    key: &str,
    pairs: &[(&str, V)],
) -> Frame {
    Cmd::with_capacity(name, 1 + pairs.len().saturating_mul(2))
        .arg(key)
        .kv_args(pairs)
        .build()
}

/// Builds `COPY source destination [REPLACE]`.
pub(crate) fn cmd_copy(source: &str, destination: &str, replace: bool) -> Frame {
    let mut cmd = Cmd::with_capacity(b"COPY", 2 + usize::from(replace))
        .arg(source)
        .arg(destination);
    if replace {
        cmd = cmd.static_arg(b"REPLACE");
    }
    cmd.build()
}

/// Builds `ZADD key score member [score member ...]`.
pub(crate) fn cmd_zadd(key: &str, members: &[(f64, &str)]) -> Frame {
    Cmd::with_capacity(b"ZADD", 1 + members.len().saturating_mul(2))
        .arg(key)
        .scored_members(members)
        .build()
}

/// Builds `INFO [section]`.
pub(crate) fn cmd_info(section: Option<&str>) -> Frame {
    match section {
        Some(s) => cmd2(b"INFO", s),
        None => cmd1(b"INFO"),
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use ember_protocol::types::Frame;

    use super::{cmd1, cmd2, cmd3, cmd_args, cmd_key_args, cmd_raw, Cmd};

    fn bulk(b: &[u8]) -> Frame {
        Frame::Bulk(Bytes::copy_from_slice(b))
    }

    #[test]
    fn fixed_arity_helpers_produce_expected_arrays() {
        assert_eq!(cmd1(b"PING"), Frame::Array(vec![bulk(b"PING")]));
        assert_eq!(
            cmd2(b"GET", "k"),
            Frame::Array(vec![bulk(b"GET"), bulk(b"k")])
        );
        assert_eq!(
            cmd3(b"SET", "k", b"v"),
            Frame::Array(vec![bulk(b"SET"), bulk(b"k"), bulk(b"v")])
        );
    }

    #[test]
    fn variadic_helpers_preserve_order() {
        assert_eq!(
            cmd_args(b"DEL", &["a", "b"]),
            Frame::Array(vec![bulk(b"DEL"), bulk(b"a"), bulk(b"b")])
        );
        assert_eq!(
            cmd_key_args(b"LPUSH", "list", &[b"x", b"y"]),
            Frame::Array(vec![bulk(b"LPUSH"), bulk(b"list"), bulk(b"x"), bulk(b"y")])
        );
        assert_eq!(
            cmd_raw(&["ECHO", "hi"]),
            Frame::Array(vec![bulk(b"ECHO"), bulk(b"hi")])
        );
    }

    #[test]
    fn scored_members_formats_scores_and_members() {
        let frame = Cmd::with_capacity(b"ZADD", 5)
            .arg("lb")
            .scored_members(&[(1.5, "alice"), (-2.0, "bob")])
            .build();
        assert_eq!(
            frame,
            Frame::Array(vec![
                bulk(b"ZADD"),
                bulk(b"lb"),
                bulk(b"1.5"),
                bulk(b"alice"),
                bulk(b"-2"),
                bulk(b"bob"),
            ])
        );
    }
}
