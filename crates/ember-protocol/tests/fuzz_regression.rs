//! Deterministic fuzz and property regression tests for `ember-protocol`.
//!
//! Uses a fixed-seed xorshift64 PRNG (zero extra dependencies) to drive
//! thousands of adversarial, truncated, deeply-nested, mutated, and generated
//! RESP3 / inline-command inputs through `parse_frame`, `parse_request`,
//! `Command::from_frame`, `Frame::serialize`, and `key_slot` on every
//! `cargo test`.

use bytes::{Bytes, BytesMut};
use ember_protocol::slots::{extract_hash_tag, key_slot, SLOT_COUNT};
use ember_protocol::{parse_frame, parse_request, Command, Frame, ProtocolError};

/// Deterministic xorshift64 PRNG for reproducible fuzz regression runs.
struct XorShift64(u64);

impl XorShift64 {
    const fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_u8(&mut self) -> u8 {
        self.next_u64() as u8
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        if bound <= 1 {
            0
        } else {
            (self.next_u64() as usize) % bound
        }
    }

    fn random_bytes(&mut self, max_len: usize) -> Vec<u8> {
        let len = self.next_usize(max_len + 1);
        (0..len).map(|_| self.next_u8()).collect()
    }

    /// Generates bytes biased toward RESP3 wire delimiters and inline quoting
    /// syntax so the parser exercises deep state transitions rather than
    /// rejecting on byte 0.
    fn resp_biased_bytes(&mut self, max_len: usize) -> Vec<u8> {
        const TOKENS: &[&[u8]] = &[
            b"+",
            b"-",
            b":",
            b"$",
            b"*",
            b"%",
            b"_",
            b"\r\n",
            b"\r",
            b"\n",
            b"0",
            b"1",
            b"2",
            b"5",
            b"-1",
            b"999999999",
            b"OK",
            b"GET",
            b"SET",
            b"PING",
            b" ",
            b"\t",
            b"\"",
            b"'",
            b"\\",
            b"\\x41",
            b"\\n",
            b"\x00",
            b"\xff",
        ];
        let parts = 1 + self.next_usize(16);
        let mut out = Vec::with_capacity(max_len);
        for _ in 0..parts {
            if out.len() >= max_len {
                break;
            }
            if self.next_usize(4) == 0 {
                let raw_len = 1 + self.next_usize(8);
                for _ in 0..raw_len {
                    if out.len() < max_len {
                        out.push(self.next_u8());
                    }
                }
            } else {
                let tok = TOKENS[self.next_usize(TOKENS.len())];
                let take = tok.len().min(max_len - out.len());
                out.extend_from_slice(&tok[..take]);
            }
        }
        out
    }

    fn mutate(&mut self, base: &[u8]) -> Vec<u8> {
        let mut out = base.to_vec();
        let ops = 1 + self.next_usize(4);
        for _ in 0..ops {
            match self.next_usize(6) {
                // Single bit-flip
                0 if !out.is_empty() => {
                    let idx = self.next_usize(out.len());
                    let bit = 1u8 << self.next_usize(8);
                    out[idx] ^= bit;
                }
                // Replace byte with interesting boundary or random value
                1 if !out.is_empty() => {
                    const INTERESTING: &[u8] = &[
                        0, 1, b'\r', b'\n', b' ', b'"', b'\'', b'\\', b'*', b'$', b'+', b'-', b':',
                        b'%', b'_', 0x7f, 0x80, 0xff,
                    ];
                    let idx = self.next_usize(out.len());
                    out[idx] = if self.next_usize(2) == 0 {
                        INTERESTING[self.next_usize(INTERESTING.len())]
                    } else {
                        self.next_u8()
                    };
                }
                // Truncate
                2 if !out.is_empty() => {
                    let new_len = self.next_usize(out.len());
                    out.truncate(new_len);
                }
                // Delete a slice
                3 if out.len() > 1 => {
                    let start = self.next_usize(out.len());
                    let max_del = (out.len() - start).min(8);
                    let del = 1 + self.next_usize(max_del);
                    out.drain(start..start + del);
                }
                // Insert a few bytes
                4 if out.len() < 2048 => {
                    let idx = self.next_usize(out.len() + 1);
                    let extra = self.resp_biased_bytes(12);
                    out.splice(idx..idx, extra);
                }
                // Duplicate a chunk
                5 if !out.is_empty() && out.len() < 2048 => {
                    let start = self.next_usize(out.len());
                    let len = (1 + self.next_usize(8)).min(out.len() - start);
                    let chunk = out[start..start + len].to_vec();
                    let dst = self.next_usize(out.len() + 1);
                    out.splice(dst..dst, chunk);
                }
                _ => {}
            }
        }
        out
    }

    fn gen_frame(&mut self, depth: usize) -> Frame {
        let variant = if depth >= 4 {
            self.next_usize(5)
        } else {
            self.next_usize(7)
        };
        match variant {
            0 => Frame::Simple(self.gen_utf8_string(32)),
            1 => Frame::Error(self.gen_utf8_string(32)),
            2 => {
                let n = match self.next_usize(6) {
                    0 => 0,
                    1 => 1,
                    2 => -1,
                    3 => i64::MAX,
                    4 => i64::MIN,
                    _ => self.next_u64() as i64,
                };
                Frame::Integer(n)
            }
            3 => Frame::Bulk(Bytes::from(self.random_bytes(48))),
            4 => Frame::Null,
            5 => {
                let count = self.next_usize(5);
                let items = (0..count).map(|_| self.gen_frame(depth + 1)).collect();
                Frame::Array(items)
            }
            _ => {
                let count = self.next_usize(4);
                let pairs = (0..count)
                    .map(|_| (self.gen_frame(depth + 1), self.gen_frame(depth + 1)))
                    .collect();
                Frame::Map(pairs)
            }
        }
    }

    fn gen_utf8_string(&mut self, max_len: usize) -> String {
        const ALPHABET: &[char] = &[
            'a', 'Z', '0', '9', ' ', '-', '_', ':', '/', '\r', '\n', 'é', '🦀',
        ];
        let len = self.next_usize(max_len + 1);
        (0..len)
            .map(|_| ALPHABET[self.next_usize(ALPHABET.len())])
            .collect()
    }
}

/// Mirrors `Frame::serialize`'s CR/LF-to-space sanitization for Simple and Error
/// lines so round-trip assertions remain exact even on inputs containing bare
/// CR or LF characters.
fn sanitize_frame(frame: &Frame) -> Frame {
    match frame {
        Frame::Simple(s) if s.contains(['\r', '\n']) => Frame::Simple(s.replace(['\r', '\n'], " ")),
        Frame::Error(s) if s.contains(['\r', '\n']) => Frame::Error(s.replace(['\r', '\n'], " ")),
        Frame::Array(items) => Frame::Array(items.iter().map(sanitize_frame).collect()),
        Frame::Map(pairs) => Frame::Map(
            pairs
                .iter()
                .map(|(k, v)| (sanitize_frame(k), sanitize_frame(v)))
                .collect(),
        ),
        other => other.clone(),
    }
}

fn check_frame_roundtrip(frame: &Frame) {
    let expected = sanitize_frame(frame);
    let mut wire = BytesMut::new();
    frame.serialize(&mut wire);
    assert_eq!(wire.len(), frame.encoded_len());

    // Bounded serialization must succeed at the exact length and fail without
    // modifying `dst` at `len - 1`.
    let mut bounded = BytesMut::from(&b"prefix"[..]);
    frame
        .serialize_bounded(&mut bounded, wire.len())
        .expect("serialize_bounded at exact len must succeed");
    assert_eq!(&bounded[6..], &wire[..]);

    if wire.len() > 1 {
        let mut rejected = BytesMut::from(&b"keep"[..]);
        let over = frame
            .serialize_bounded(&mut rejected, wire.len() - 1)
            .expect_err("serialize_bounded below exact len must fail");
        assert!(over >= wire.len());
        assert_eq!(&rejected[..], b"keep");
    }

    let (reparsed, consumed) = parse_frame(&wire)
        .expect("serialized frame must parse cleanly")
        .expect("serialized frame must be complete");
    assert_eq!(consumed, wire.len());
    assert_eq!(reparsed, expected);

    // Second round-trip after sanitization must be byte-for-byte identical.
    let mut wire2 = BytesMut::new();
    reparsed.serialize(&mut wire2);
    assert_eq!(wire2, wire);
}

#[test]
fn fuzz_parse_frame_adversarial_and_random() {
    let mut rng = XorShift64::new(0x50A7_C0DE_0001);

    // Explicit adversarial cases targeting allocation caps, nesting limits,
    // integer boundaries, invalid UTF-8, bare CR/LF, and overlong lines.
    let mut adversarial: Vec<Vec<u8>> = vec![
        b"".to_vec(),
        b"+".to_vec(),
        b"-".to_vec(),
        b":".to_vec(),
        b"$".to_vec(),
        b"*".to_vec(),
        b"%".to_vec(),
        b"_".to_vec(),
        b"_\r\n".to_vec(),
        b"_junk\r\n".to_vec(),
        b"$-1\r\n".to_vec(),
        b"$-9223372036854775808\r\n".to_vec(),
        b"$536870913\r\n".to_vec(),
        b"$99999999999999999999\r\n".to_vec(),
        b"*-1\r\n".to_vec(),
        b"*1048577\r\n".to_vec(),
        b"%1048577\r\n".to_vec(),
        b"*999999999\r\n".to_vec(),
        b":9223372036854775807\r\n".to_vec(),
        b":-9223372036854775808\r\n".to_vec(),
        b":9223372036854775808\r\n".to_vec(),
        b":-9223372036854775809\r\n".to_vec(),
        b"+bare\rcr\nand\r\n".to_vec(),
        b"-ERR h\xc3\xa9llo\nworld\r\n".to_vec(),
        b"+\xff\xfe\xfd\r\n".to_vec(),
        b"-\x80\x81\r\n".to_vec(),
        b"$4\r\nabcd\n\r".to_vec(),
        b"$4\r\nab\r\n\r\n".to_vec(),
        // Overlong simple line (> 64 KiB)
        [&b"+"[..], &vec![b'A'; 65 * 1024], &b"\r\n"[..]].concat(),
        // Overlong length line (> 32 B)
        [&b"*"[..], &[b'0'; 40], &b"\r\n"[..]].concat(),
    ];

    // Deep nesting around and beyond MAX_NESTING_DEPTH (64).
    for depth in [63usize, 64, 65, 128] {
        let mut nested_arr = Vec::with_capacity(depth * 4 + 4);
        for _ in 0..depth {
            nested_arr.extend_from_slice(b"*1\r\n");
        }
        nested_arr.extend_from_slice(b":1\r\n");
        adversarial.push(nested_arr);

        let mut nested_map = Vec::with_capacity(depth * 8 + 4);
        for _ in 0..depth {
            nested_map.extend_from_slice(b"%1\r\n:0\r\n");
        }
        nested_map.extend_from_slice(b"_\r\n");
        adversarial.push(nested_map);
    }

    // Verify nesting boundary explicitly: 64 passes, 65 fails with NestingTooDeep.
    let nest_65 = [b"*1\r\n".repeat(65), b":1\r\n".to_vec()].concat();
    assert!(matches!(
        parse_frame(&nest_65),
        Err(ProtocolError::NestingTooDeep(64))
    ));

    for input in &adversarial {
        if let Ok(Some((frame, consumed))) = parse_frame(input) {
            assert!(consumed > 0 && consumed <= input.len());
            check_frame_roundtrip(&frame);
            let _ = Command::from_frame(frame);
        }
        let _ = parse_request(input);
    }

    // 5,000 deterministic random and RESP-grammar-biased byte buffers.
    for i in 0..5_000 {
        let input = if i % 2 == 0 {
            rng.resp_biased_bytes(160)
        } else {
            rng.random_bytes(160)
        };

        if let Ok(Some((frame, consumed))) = parse_frame(&input) {
            assert!(consumed > 0 && consumed <= input.len());
            check_frame_roundtrip(&frame);
            let _ = Command::from_frame(frame);
        }
    }
}

#[test]
fn fuzz_parse_request_and_inline_mutations() {
    let mut rng = XorShift64::new(0x50A7_C0DE_0002);

    let seeds: Vec<Vec<u8>> = vec![
        b"PING\r\n".to_vec(),
        b"PING hello\n".to_vec(),
        b"\r\n\r\n   SET mykey \"hello world\"\r\n".to_vec(),
        b"SET k 'single \\'quoted\\' value'\r\n".to_vec(),
        b"SET bin \"\\x00\\x01\\xff\\n\\r\\t\\b\\a\\\\\\\"\"\r\n".to_vec(),
        b"MSET a 1 b 2 c 3\r\n".to_vec(),
        b"GET \"unbalanced\r\n".to_vec(),
        b"GET 'unbalanced\r\n".to_vec(),
        b"SET \"a\"b c\r\n".to_vec(),
        b"POST / HTTP/1.1\r\n".to_vec(),
        b"Host: evil.example\r\n".to_vec(),
        b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n".to_vec(),
        b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n".to_vec(),
        b"*5\r\n$4\r\nZADD\r\n$2\r\nzs\r\n$2\r\nNX\r\n$4\r\n1.25\r\n$1\r\nm\r\n".to_vec(),
        b"*10\r\n$4\r\nMGET\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n$1\r\ne\r\n$1\r\nf\r\n$1\r\ng\r\n$1\r\nh\r\n$1\r\ni\r\n".to_vec(),
        // Overlong inline command (> 64 KiB)
        [vec![b'x'; 65 * 1024], b"\r\n".to_vec()].concat(),
        // Too many leading blank lines (> 64 KiB)
        vec![b'\n'; 65 * 1024],
    ];

    // HTTP smuggling lines must always be rejected.
    assert!(parse_request(b"POST / HTTP/1.1\r\n").is_err());
    assert!(parse_request(b"Host: example.com\r\n").is_err());

    // Exhaustive prefix truncations for every compact seed.
    for seed in &seeds {
        if seed.len() <= 256 {
            for cut in 0..=seed.len() {
                let prefix = &seed[..cut];
                let _ = parse_frame(prefix);
                if let Ok(Some((frame, consumed))) = parse_request(prefix) {
                    assert!(consumed > 0 && consumed <= prefix.len());
                    check_frame_roundtrip(&frame);
                    let _ = Command::from_frame(frame);
                }
            }
        } else {
            assert!(parse_request(seed).is_err());
        }
    }

    // 3,000 mutated request buffers.
    for i in 0..3_000 {
        let base = &seeds[i % (seeds.len() - 2)];
        let mutated = rng.mutate(base);
        if let Ok(Some((frame, consumed))) = parse_request(&mutated) {
            assert!(consumed > 0 && consumed <= mutated.len());
            let mut wire = BytesMut::new();
            frame.serialize(&mut wire);
            assert_eq!(wire.len(), frame.encoded_len());

            let (re_req, re_consumed) = parse_request(&wire)
                .expect("serialized request must re-parse")
                .expect("serialized request must be complete");
            assert_eq!(re_consumed, wire.len());
            assert_eq!(re_req, frame);

            let _ = Command::from_frame(frame);
        }
    }
}

#[test]
fn fuzz_generated_frames_roundtrip_and_prefix_freedom() {
    let mut rng = XorShift64::new(0x50A7_C0DE_0003);

    for _ in 0..1_500 {
        let frame = rng.gen_frame(0);
        check_frame_roundtrip(&frame);

        let mut wire = BytesMut::new();
        frame.serialize(&mut wire);

        // RESP3 frames are prefix-free: no strict prefix of a single serialized
        // frame can ever parse as a complete frame.
        if wire.len() <= 128 {
            for cut in 0..wire.len() {
                assert!(
                    !matches!(parse_frame(&wire[..cut]), Ok(Some(_))),
                    "strict prefix of len {cut}/{} unexpectedly parsed as complete frame for {frame:?}",
                    wire.len()
                );
            }
        } else {
            for _ in 0..32 {
                let cut = rng.next_usize(wire.len());
                assert!(
                    !matches!(parse_frame(&wire[..cut]), Ok(Some(_))),
                    "strict prefix of len {cut}/{} unexpectedly parsed as complete frame",
                    wire.len()
                );
            }
        }
    }
}

#[test]
fn fuzz_command_from_frame_adversarial_args() {
    let mut rng = XorShift64::new(0x50A7_C0DE_0004);

    const COMMANDS: &[&str] = &[
        "GET",
        "SET",
        "DEL",
        "UNLINK",
        "INCR",
        "INCRBY",
        "INCRBYFLOAT",
        "APPEND",
        "GETRANGE",
        "SETRANGE",
        "GETBIT",
        "SETBIT",
        "BITCOUNT",
        "BITPOS",
        "BITOP",
        "EXPIRE",
        "PEXPIRE",
        "EXPIREAT",
        "PEXPIREAT",
        "MSET",
        "MSETNX",
        "MGET",
        "LPUSH",
        "RPUSH",
        "LSET",
        "LTRIM",
        "LINSERT",
        "LREM",
        "HSET",
        "HDEL",
        "HINCRBY",
        "HINCRBYFLOAT",
        "SADD",
        "SREM",
        "ZADD",
        "ZREM",
        "ZRANGE",
        "ZRANGEBYSCORE",
        "ZCOUNT",
        "SCAN",
        "HSCAN",
        "SSCAN",
        "ZSCAN",
        "SORT",
        "COPY",
        "RENAME",
        "RESTORE",
        "MIGRATE",
        "CLUSTER",
        "ACL",
        "CONFIG",
        "CLIENT",
        "AUTH",
        "WAIT",
        "SUBSCRIBE",
        "PUBLISH",
        "VADD",
        "VSIM",
        "PROTO.SET",
        "PROTO.REGISTER",
        "PROTO.SCAN",
        "PROTO.FIND",
        "UNKNOWN_CMD_XYZ",
    ];

    const EDGE_ARGS: &[&[u8]] = &[
        b"",
        b"0",
        b"1",
        b"-1",
        b"9223372036854775807",
        b"-9223372036854775808",
        b"18446744073709551615",
        b"NaN",
        b"inf",
        b"-inf",
        b"+inf",
        b"(1.5",
        b"EX",
        b"PX",
        b"NX",
        b"XX",
        b"GT",
        b"LT",
        b"CH",
        b"BYTE",
        b"BIT",
        b"AND",
        b"OR",
        b"XOR",
        b"NOT",
        b"BEFORE",
        b"AFTER",
        b"MATCH",
        b"COUNT",
        b"LIMIT",
        b"ASC",
        b"DESC",
        b"ALPHA",
        b"STORE",
        b"REPLACE",
        b"COPY",
        b"AUTH",
        b"AUTH2",
        b"SETSLOT",
        b"IMPORTING",
        b"MIGRATING",
        b"NODE",
        b"STABLE",
        b"ADDSLOTSRANGE",
        b"FAILOVER",
        b"FORCE",
        b"TAKEOVER",
        b"REPLICATE",
        b"MEET",
        b"\xff\xfe",
    ];

    for i in 0..2_000 {
        let cmd_name = COMMANDS[i % COMMANDS.len()];
        let arg_count = rng.next_usize(10);
        let mut items = Vec::with_capacity(1 + arg_count);
        items.push(if i % 5 == 0 {
            Frame::Simple(cmd_name.to_owned())
        } else {
            Frame::Bulk(Bytes::copy_from_slice(cmd_name.as_bytes()))
        });
        for _ in 0..arg_count {
            let arg = match rng.next_usize(6) {
                0 => Frame::Bulk(Bytes::from_static(
                    EDGE_ARGS[rng.next_usize(EDGE_ARGS.len())],
                )),
                1 => Frame::Bulk(Bytes::from(rng.random_bytes(24))),
                2 => Frame::Simple(rng.gen_utf8_string(16)),
                3 => Frame::Integer(rng.next_u64() as i64),
                4 => Frame::Null,
                _ => Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"nested"))]),
            };
            items.push(arg);
        }
        let _ = Command::from_frame(Frame::Array(items));
    }

    // Non-array and empty-array frames must cleanly return Err.
    assert!(Command::from_frame(Frame::Null).is_err());
    assert!(Command::from_frame(Frame::Integer(1)).is_err());
    assert!(Command::from_frame(Frame::Array(vec![])).is_err());
}

#[test]
fn fuzz_key_slot_invariants() {
    let mut rng = XorShift64::new(0x50A7_C0DE_0005);

    for _ in 0..2_000 {
        let key = rng.random_bytes(96);
        let slot = key_slot(&key);
        assert!(slot < SLOT_COUNT);

        // Two keys sharing the same non-empty hash tag must land in the same slot.
        let tag = extract_hash_tag(&key);
        if !tag.is_empty() && !tag.contains(&b'{') && !tag.contains(&b'}') {
            let mut tagged_a = b"a:{".to_vec();
            tagged_a.extend_from_slice(tag);
            tagged_a.extend_from_slice(b"}:1");

            let mut tagged_b = b"b:{".to_vec();
            tagged_b.extend_from_slice(tag);
            tagged_b.extend_from_slice(b"}:2");

            assert_eq!(key_slot(&tagged_a), key_slot(&tagged_b));
        }
    }
}
