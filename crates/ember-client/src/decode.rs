//! Typed RESP3 frame decoders.
//!
//! Maps raw [`Frame`] replies into typed Rust values:
//! - `Frame::Error(msg)` becomes [`ClientError::Server`]
//! - unexpected frame shapes become [`ClientError::Protocol`]

use std::str::FromStr;

use bytes::Bytes;
use ember_protocol::types::Frame;

use crate::commands::{HashScanPage, ScanPage, SetScanPage, SlowlogEntry, ZScanPage};
use crate::connection::ClientError;

/// Decodes a `+OK` simple string response.
pub(crate) fn ok(frame: Frame) -> Result<(), ClientError> {
    match frame {
        Frame::Simple(s) if s == "OK" => Ok(()),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected +OK, got {other:?}"
        ))),
    }
}

/// Decodes a `+OK` (true) or `Null` (false) response (e.g. `SET ... NX|XX`).
pub(crate) fn ok_or_null(frame: Frame) -> Result<bool, ClientError> {
    match frame {
        Frame::Simple(s) if s == "OK" => Ok(true),
        Frame::Null => Ok(false),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected +OK or null, got {other:?}"
        ))),
    }
}

/// Decodes a `+PONG` simple string response.
pub(crate) fn pong(frame: Frame) -> Result<(), ClientError> {
    match frame {
        Frame::Simple(s) if s == "PONG" => Ok(()),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected PONG, got {other:?}"
        ))),
    }
}

/// Decodes an integer response.
pub(crate) fn integer(frame: Frame) -> Result<i64, ClientError> {
    match frame {
        Frame::Integer(n) => Ok(n),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected integer, got {other:?}"
        ))),
    }
}

/// Decodes an integer response, returning `None` for null.
pub(crate) fn optional_integer(frame: Frame) -> Result<Option<i64>, ClientError> {
    match frame {
        Frame::Integer(n) => Ok(Some(n)),
        Frame::Null => Ok(None),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected integer or null, got {other:?}"
        ))),
    }
}

/// Decodes an integer `0`/`1` flag as a boolean.
pub(crate) fn bool_flag(frame: Frame) -> Result<bool, ClientError> {
    match frame {
        Frame::Integer(1) => Ok(true),
        Frame::Integer(0) => Ok(false),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected 0 or 1, got {other:?}"
        ))),
    }
}

/// Decodes a required bulk string response.
pub(crate) fn bulk_bytes(frame: Frame, ctx: &str) -> Result<Bytes, ClientError> {
    match frame {
        Frame::Bulk(b) => Ok(b),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected bulk for {ctx}, got {other:?}"
        ))),
    }
}

/// Decodes a bulk string response, returning `None` for null.
pub(crate) fn optional_bytes(frame: Frame) -> Result<Option<Bytes>, ClientError> {
    match frame {
        Frame::Bulk(b) => Ok(Some(b)),
        Frame::Null => Ok(None),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected bulk or null, got {other:?}"
        ))),
    }
}

/// Decodes a simple string or bulk string response into a UTF-8 `String`.
///
/// Used by `TYPE`, `INFO`, `BGSAVE`, `BGREWRITEAOF`, and `ACL WHOAMI`.
pub(crate) fn string_value(frame: Frame) -> Result<String, ClientError> {
    match frame {
        Frame::Simple(s) => Ok(s),
        Frame::Bulk(b) => String::from_utf8(b.to_vec())
            .map_err(|_| ClientError::Protocol("response is not valid UTF-8".into())),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected simple or bulk string, got {other:?}"
        ))),
    }
}

/// Decodes a simple or bulk string response into `Option<String>`, returning
/// `None` for null (`CLIENT GETNAME`, `OBJECT ENCODING`).
pub(crate) fn optional_string(frame: Frame) -> Result<Option<String>, ClientError> {
    match frame {
        Frame::Null => Ok(None),
        other => string_value(other).map(Some),
    }
}

/// Decodes an array of UTF-8 strings (`ACL LIST`, `ACL USERS`).
pub(crate) fn string_vec(frame: Frame) -> Result<Vec<String>, ClientError> {
    match frame {
        Frame::Array(elems) => elems.into_iter().map(string_value).collect(),
        Frame::Null => Ok(Vec::new()),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected array, got {other:?}"
        ))),
    }
}

/// Decodes an array of alternating UTF-8 `(key, value)` string pairs (`CONFIG GET`).
pub(crate) fn string_pairs(frame: Frame) -> Result<Vec<(String, String)>, ClientError> {
    decode_pairs(frame, "string pairs", string_value, string_value)
}

/// Decodes an array of `0`/`1` integer flags (`SMISMEMBER`).
pub(crate) fn bool_vec(frame: Frame) -> Result<Vec<bool>, ClientError> {
    match frame {
        Frame::Array(elems) => elems.into_iter().map(bool_flag).collect(),
        Frame::Null => Ok(Vec::new()),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected array, got {other:?}"
        ))),
    }
}

/// Decodes a `TIME` response (`Array([Bulk(unix_secs), Bulk(micros)])`).
pub(crate) fn server_time(frame: Frame) -> Result<(u64, u64), ClientError> {
    let elems = match frame {
        Frame::Array(e) => e,
        Frame::Error(e) => return Err(ClientError::Server(e)),
        other => {
            return Err(ClientError::Protocol(format!(
                "expected array for TIME, got {other:?}"
            )));
        }
    };
    let [secs_f, micros_f] = <[Frame; 2]>::try_from(elems).map_err(|v| {
        ClientError::Protocol(format!(
            "TIME response must have 2 elements, got {}",
            v.len()
        ))
    })?;
    let secs_b = bulk_bytes(secs_f, "TIME seconds")?;
    let micros_b = bulk_bytes(micros_f, "TIME microseconds")?;
    let secs = parse_bulk_number::<u64>(&secs_b, "TIME seconds")?;
    let micros = parse_bulk_number::<u64>(&micros_b, "TIME microseconds")?;
    Ok((secs, micros))
}

/// Parses a UTF-8 bulk string payload as a numeric value (`f64`, `f32`, `u64`, ...).
pub(crate) fn parse_bulk_number<T: FromStr>(bytes: &[u8], ctx: &str) -> Result<T, ClientError> {
    let s = std::str::from_utf8(bytes)
        .map_err(|_| ClientError::Protocol(format!("{ctx} is not valid UTF-8")))?;
    s.parse::<T>()
        .map_err(|_| ClientError::Protocol(format!("{ctx} is not a valid number: {s:?}")))
}

/// Decodes an `f64` returned as a bulk string.
pub(crate) fn float_f64(frame: Frame) -> Result<f64, ClientError> {
    let b = bulk_bytes(frame, "float")?;
    parse_bulk_number(&b, "float")
}

/// Decodes an `f64` returned as a bulk string, returning `None` for null.
pub(crate) fn optional_f64(frame: Frame) -> Result<Option<f64>, ClientError> {
    match frame {
        Frame::Bulk(b) => parse_bulk_number(&b, "score").map(Some),
        Frame::Null => Ok(None),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected bulk or null for score, got {other:?}"
        ))),
    }
}

/// Decodes an `f32` returned as a bulk string.
#[cfg(feature = "vector")]
pub(crate) fn float_f32(frame: Frame, ctx: &str) -> Result<f32, ClientError> {
    let b = bulk_bytes(frame, ctx)?;
    parse_bulk_number(&b, ctx)
}

/// Decodes an array of bulk strings (`Null` maps to an empty `Vec`).
pub(crate) fn bytes_vec(frame: Frame) -> Result<Vec<Bytes>, ClientError> {
    match frame {
        Frame::Array(elems) => elems
            .into_iter()
            .map(|e| bulk_bytes(e, "array element"))
            .collect(),
        Frame::Null => Ok(Vec::new()),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected array, got {other:?}"
        ))),
    }
}

/// Decodes a reply that may be a single bulk string, null, or an array of bulk
/// strings (used by `HRANDFIELD` and `ZRANDMEMBER`).
pub(crate) fn bytes_one_or_many(frame: Frame, ctx: &str) -> Result<Vec<Bytes>, ClientError> {
    match frame {
        Frame::Bulk(b) => Ok(vec![b]),
        Frame::Null => Ok(Vec::new()),
        Frame::Array(_) => bytes_vec(frame),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "unexpected {ctx} response: {other:?}"
        ))),
    }
}

/// Decodes an array where individual elements may be null (`MGET`, `HMGET`).
pub(crate) fn optional_bytes_vec(frame: Frame) -> Result<Vec<Option<Bytes>>, ClientError> {
    match frame {
        Frame::Array(elems) => elems.into_iter().map(optional_bytes).collect(),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected array, got {other:?}"
        ))),
    }
}

/// Decodes a flat RESP3 array of alternating `(K, V)` elements into pairs.
///
/// Treats `Frame::Null` as an empty vector and rejects odd-length arrays.
pub(crate) fn decode_pairs<K, V>(
    frame: Frame,
    ctx: &str,
    mut decode_key: impl FnMut(Frame) -> Result<K, ClientError>,
    mut decode_val: impl FnMut(Frame) -> Result<V, ClientError>,
) -> Result<Vec<(K, V)>, ClientError> {
    let elems = match frame {
        Frame::Array(e) => e,
        Frame::Null => return Ok(Vec::new()),
        Frame::Error(e) => return Err(ClientError::Server(e)),
        other => {
            return Err(ClientError::Protocol(format!(
                "expected array for {ctx}, got {other:?}"
            )));
        }
    };

    if elems.len() % 2 != 0 {
        return Err(ClientError::Protocol(format!(
            "{ctx} array has odd length ({})",
            elems.len()
        )));
    }

    let mut result = Vec::with_capacity(elems.len() / 2);
    let mut iter = elems.into_iter();
    while let (Some(k), Some(v)) = (iter.next(), iter.next()) {
        result.push((decode_key(k)?, decode_val(v)?));
    }
    Ok(result)
}

/// Decodes alternating `(Bytes, Bytes)` pairs (`HGETALL`, `HRANDFIELD WITHVALUES`).
pub(crate) fn pairs(frame: Frame) -> Result<Vec<(Bytes, Bytes)>, ClientError> {
    decode_pairs(
        frame,
        "pairs",
        |k| bulk_bytes(k, "pair key"),
        |v| bulk_bytes(v, "pair value"),
    )
}

/// Decodes alternating `(member, score)` pairs (`ZRANGE WITHSCORES`, `ZMPOP`, `ZRANDMEMBER WITHSCORES`).
pub(crate) fn scored_members(frame: Frame) -> Result<Vec<(Bytes, f64)>, ClientError> {
    decode_pairs(frame, "WITHSCORES", |m| bulk_bytes(m, "member"), float_f64)
}

/// Decodes `PUBSUB NUMSUB` alternating `(channel, count)` pairs.
pub(crate) fn numsub_pairs(frame: Frame) -> Result<Vec<(Bytes, i64)>, ClientError> {
    decode_pairs(
        frame,
        "PUBSUB NUMSUB",
        |ch| bulk_bytes(ch, "PUBSUB NUMSUB channel"),
        integer,
    )
}

/// Decodes `LMPOP` / `ZMPOP`: `Null` or `Array([Bulk(key), items])`.
pub(crate) fn mpop<T>(
    frame: Frame,
    ctx: &str,
    decode_items: impl FnOnce(Frame) -> Result<T, ClientError>,
) -> Result<Option<(String, T)>, ClientError> {
    match frame {
        Frame::Null => Ok(None),
        Frame::Array(elems) => {
            let [key_frame, items_frame] = <[Frame; 2]>::try_from(elems).map_err(|v| {
                ClientError::Protocol(format!(
                    "expected 2 elements in {ctx} response, got {}",
                    v.len()
                ))
            })?;
            let key_bytes = bulk_bytes(key_frame, ctx)?;
            let key = String::from_utf8(key_bytes.to_vec())
                .map_err(|_| ClientError::Protocol(format!("{ctx} key is not valid UTF-8")))?;
            let items = decode_items(items_frame)?;
            Ok(Some((key, items)))
        }
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "unexpected {ctx} response: {other:?}"
        ))),
    }
}

/// Decodes a generic `[cursor, payload]` scan reply (`SCAN`, `HSCAN`, `SSCAN`, `ZSCAN`).
fn scan_cursor_and_items<T>(
    frame: Frame,
    ctx: &str,
    decode_items: impl FnOnce(Frame) -> Result<T, ClientError>,
) -> Result<(u64, T), ClientError> {
    let elems = match frame {
        Frame::Array(e) => e,
        Frame::Error(e) => return Err(ClientError::Server(e)),
        other => {
            return Err(ClientError::Protocol(format!(
                "expected array for {ctx}, got {other:?}"
            )));
        }
    };

    let [cursor_frame, items_frame] = <[Frame; 2]>::try_from(elems).map_err(|v| {
        ClientError::Protocol(format!(
            "{ctx} response must have 2 elements, got {}",
            v.len()
        ))
    })?;

    let cursor_bytes = bulk_bytes(cursor_frame, ctx)?;
    let cursor = parse_bulk_number::<u64>(&cursor_bytes, ctx)?;
    let items = decode_items(items_frame)?;
    Ok((cursor, items))
}

/// Decodes a `SCAN` response: `Array([Bulk(cursor), Array([Bulk(key), ...])])`.
pub(crate) fn scan_page(frame: Frame) -> Result<ScanPage, ClientError> {
    let (cursor, keys) = scan_cursor_and_items(frame, "SCAN", bytes_vec)?;
    Ok(ScanPage { cursor, keys })
}

/// Decodes an `HSCAN` response: `Array([Bulk(cursor), Array([field, value, ...])])`.
pub(crate) fn hash_scan_page(frame: Frame) -> Result<HashScanPage, ClientError> {
    let (cursor, fields) = scan_cursor_and_items(frame, "HSCAN", pairs)?;
    Ok(HashScanPage { cursor, fields })
}

/// Decodes an `SSCAN` response: `Array([Bulk(cursor), Array([member, ...])])`.
pub(crate) fn set_scan_page(frame: Frame) -> Result<SetScanPage, ClientError> {
    let (cursor, members) = scan_cursor_and_items(frame, "SSCAN", bytes_vec)?;
    Ok(SetScanPage { cursor, members })
}

/// Decodes a `ZSCAN` response: `Array([Bulk(cursor), Array([member, score, ...])])`.
pub(crate) fn zscan_page(frame: Frame) -> Result<ZScanPage, ClientError> {
    let (cursor, members) = scan_cursor_and_items(frame, "ZSCAN", scored_members)?;
    Ok(ZScanPage { cursor, members })
}

/// Decodes a `SLOWLOG GET` response into typed entries.
///
/// Each entry has the layout:
/// `Array([Integer(id), Integer(timestamp), Integer(duration_us), Array([Bulk(arg), ...]), ...])`.
pub(crate) fn slowlog_entries(frame: Frame) -> Result<Vec<SlowlogEntry>, ClientError> {
    let outer = match frame {
        Frame::Array(e) => e,
        Frame::Null => return Ok(Vec::new()),
        Frame::Error(e) => return Err(ClientError::Server(e)),
        other => {
            return Err(ClientError::Protocol(format!(
                "expected array for SLOWLOG, got {other:?}"
            )));
        }
    };

    outer
        .into_iter()
        .map(|entry_frame| {
            let entry = match entry_frame {
                Frame::Array(e) => e,
                other => {
                    return Err(ClientError::Protocol(format!(
                        "expected array for slowlog entry, got {other:?}"
                    )));
                }
            };

            let len = entry.len();
            let mut iter = entry.into_iter();
            let (Some(id_f), Some(ts_f), Some(dur_f), Some(cmd_f)) =
                (iter.next(), iter.next(), iter.next(), iter.next())
            else {
                return Err(ClientError::Protocol(format!(
                    "slowlog entry too short: {len} elements"
                )));
            };

            let id = integer(id_f)?;
            let timestamp = integer(ts_f)?;
            let duration_us = integer(dur_f)?;
            let command = match cmd_f {
                Frame::Array(parts) => parts
                    .into_iter()
                    .map(|p| bulk_bytes(p, "slowlog command"))
                    .collect::<Result<Vec<_>, _>>()?,
                other => {
                    return Err(ClientError::Protocol(format!(
                        "expected array for slowlog command, got {other:?}"
                    )));
                }
            };

            Ok(SlowlogEntry {
                id,
                timestamp,
                duration_us,
                command,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use ember_protocol::types::Frame;

    use super::{
        bool_flag, bool_vec, hash_scan_page, mpop, numsub_pairs, ok_or_null, optional_bytes,
        optional_bytes_vec, optional_f64, optional_string, pairs, scan_page, scored_members,
        server_time, set_scan_page, slowlog_entries, string_pairs, string_vec, zscan_page,
    };
    use crate::connection::ClientError;

    fn bulk(b: &[u8]) -> Frame {
        Frame::Bulk(Bytes::copy_from_slice(b))
    }

    #[test]
    fn optional_bytes_variants() {
        assert_eq!(
            optional_bytes(Frame::Bulk(Bytes::from_static(b"hello"))).unwrap(),
            Some(Bytes::from_static(b"hello"))
        );
        assert_eq!(optional_bytes(Frame::Null).unwrap(), None);
        assert!(matches!(
            optional_bytes(Frame::Error("WRONGTYPE".into())),
            Err(ClientError::Server(_))
        ));
        assert!(matches!(
            optional_bytes(Frame::Integer(1)),
            Err(ClientError::Protocol(_))
        ));
    }

    #[test]
    fn bool_flag_variants() {
        assert!(bool_flag(Frame::Integer(1)).unwrap());
        assert!(!bool_flag(Frame::Integer(0)).unwrap());
        assert!(matches!(
            bool_flag(Frame::Integer(42)),
            Err(ClientError::Protocol(_))
        ));
    }

    #[test]
    fn pairs_decoding() {
        let f = Frame::Array(vec![
            bulk(b"field1"),
            bulk(b"val1"),
            bulk(b"field2"),
            bulk(b"val2"),
        ]);
        let result = pairs(f).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0, Bytes::from_static(b"field1"));
        assert_eq!(result[0].1, Bytes::from_static(b"val1"));

        assert!(matches!(
            pairs(Frame::Array(vec![bulk(b"orphan")])),
            Err(ClientError::Protocol(_))
        ));
        assert_eq!(pairs(Frame::Array(vec![])).unwrap(), vec![]);
        assert_eq!(pairs(Frame::Null).unwrap(), vec![]);
    }

    #[test]
    fn optional_f64_variants() {
        let f = Frame::Bulk(Bytes::from_static(b"3.14159265358979"));
        let s = optional_f64(f).unwrap();
        assert!((s.unwrap() - std::f64::consts::PI).abs() < 1e-10);
        assert_eq!(optional_f64(Frame::Null).unwrap(), None);
        assert!(matches!(
            optional_f64(Frame::Bulk(Bytes::from_static(b"notanumber"))),
            Err(ClientError::Protocol(_))
        ));
    }

    #[test]
    fn optional_bytes_vec_null_elements() {
        let f = Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"value")),
            Frame::Null,
            Frame::Bulk(Bytes::from_static(b"another")),
        ]);
        let result = optional_bytes_vec(f).unwrap();
        assert_eq!(result.len(), 3);
        assert!(result[0].is_some());
        assert!(result[1].is_none());
        assert!(result[2].is_some());
    }

    #[test]
    fn scan_page_valid_and_invalid() {
        let f = Frame::Array(vec![
            bulk(b"42"),
            Frame::Array(vec![bulk(b"k1"), bulk(b"k2")]),
        ]);
        let page = scan_page(f).unwrap();
        assert_eq!(page.cursor, 42);
        assert_eq!(
            page.keys,
            vec![Bytes::from_static(b"k1"), Bytes::from_static(b"k2")]
        );

        assert!(matches!(
            scan_page(Frame::Array(vec![bulk(b"0")])),
            Err(ClientError::Protocol(_))
        ));
    }

    #[test]
    fn slowlog_entries_valid_and_extra_fields() {
        let f = Frame::Array(vec![Frame::Array(vec![
            Frame::Integer(7),
            Frame::Integer(1_700_000_000),
            Frame::Integer(150),
            Frame::Array(vec![bulk(b"GET"), bulk(b"foo")]),
            bulk(b"127.0.0.1:54321"), // extra optional metadata field
        ])]);
        let entries = slowlog_entries(f).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, 7);
        assert_eq!(entries[0].timestamp, 1_700_000_000);
        assert_eq!(entries[0].duration_us, 150);
        assert_eq!(
            entries[0].command,
            vec![Bytes::from_static(b"GET"), Bytes::from_static(b"foo")]
        );
    }

    #[test]
    fn mpop_and_numsub_decoding() {
        let f = Frame::Array(vec![
            bulk(b"scores"),
            Frame::Array(vec![bulk(b"a"), bulk(b"1.5")]),
        ]);
        let popped = mpop(f, "ZMPOP", scored_members).unwrap().unwrap();
        assert_eq!(popped.0, "scores");
        assert_eq!(popped.1, vec![(Bytes::from_static(b"a"), 1.5)]);
        assert!(mpop(Frame::Null, "ZMPOP", scored_members)
            .unwrap()
            .is_none());

        let ns = numsub_pairs(Frame::Array(vec![bulk(b"ch"), Frame::Integer(3)])).unwrap();
        assert_eq!(ns, vec![(Bytes::from_static(b"ch"), 3)]);
    }

    #[test]
    fn ok_or_null_and_string_helpers() {
        assert!(ok_or_null(Frame::Simple("OK".into())).unwrap());
        assert!(!ok_or_null(Frame::Null).unwrap());
        assert!(matches!(
            ok_or_null(Frame::Integer(1)),
            Err(ClientError::Protocol(_))
        ));

        assert_eq!(
            optional_string(bulk(b"worker-1")).unwrap(),
            Some("worker-1".into())
        );
        assert_eq!(optional_string(Frame::Null).unwrap(), None);

        assert_eq!(
            string_vec(Frame::Array(vec![bulk(b"default"), bulk(b"alice")])).unwrap(),
            vec!["default".to_string(), "alice".to_string()]
        );
        assert_eq!(
            string_pairs(Frame::Array(vec![bulk(b"maxmemory"), bulk(b"0")])).unwrap(),
            vec![("maxmemory".to_string(), "0".to_string())]
        );
        assert_eq!(
            bool_vec(Frame::Array(vec![Frame::Integer(1), Frame::Integer(0)])).unwrap(),
            vec![true, false]
        );
        assert_eq!(
            server_time(Frame::Array(vec![bulk(b"1700000000"), bulk(b"123456")])).unwrap(),
            (1_700_000_000, 123_456)
        );
    }

    #[test]
    fn collection_scan_page_decoders() {
        let hp = hash_scan_page(Frame::Array(vec![
            bulk(b"7"),
            Frame::Array(vec![bulk(b"f1"), bulk(b"v1")]),
        ]))
        .unwrap();
        assert_eq!(hp.cursor, 7);
        assert_eq!(
            hp.fields,
            vec![(Bytes::from_static(b"f1"), Bytes::from_static(b"v1"))]
        );

        let sp = set_scan_page(Frame::Array(vec![
            bulk(b"0"),
            Frame::Array(vec![bulk(b"m1"), bulk(b"m2")]),
        ]))
        .unwrap();
        assert_eq!(sp.cursor, 0);
        assert_eq!(
            sp.members,
            vec![Bytes::from_static(b"m1"), Bytes::from_static(b"m2")]
        );

        let zp = zscan_page(Frame::Array(vec![
            bulk(b"3"),
            Frame::Array(vec![bulk(b"alice"), bulk(b"42.5")]),
        ]))
        .unwrap();
        assert_eq!(zp.cursor, 3);
        assert_eq!(zp.members, vec![(Bytes::from_static(b"alice"), 42.5)]);
    }
}
