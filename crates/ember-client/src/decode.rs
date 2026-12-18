//! Typed RESP3 frame decoders.
//!
//! Maps raw [`Frame`] replies into typed Rust values:
//! - `Frame::Error(msg)` becomes [`ClientError::Server`]
//! - unexpected frame shapes become [`ClientError::Protocol`]

use std::str::FromStr;

use bytes::Bytes;
use ember_protocol::types::Frame;

use crate::commands::{ScanPage, SlowlogEntry};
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
/// Used by `TYPE`, `INFO`, `BGSAVE`, and `BGREWRITEAOF`.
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

/// Decodes a `SCAN` response: `Array([Bulk(cursor), Array([Bulk(key), ...])])`.
pub(crate) fn scan_page(frame: Frame) -> Result<ScanPage, ClientError> {
    let elems = match frame {
        Frame::Array(e) => e,
        Frame::Error(e) => return Err(ClientError::Server(e)),
        other => {
            return Err(ClientError::Protocol(format!(
                "expected array for SCAN, got {other:?}"
            )));
        }
    };

    let [cursor_frame, keys_frame] = <[Frame; 2]>::try_from(elems).map_err(|v| {
        ClientError::Protocol(format!(
            "SCAN response must have 2 elements, got {}",
            v.len()
        ))
    })?;

    let cursor_bytes = bulk_bytes(cursor_frame, "SCAN cursor")?;
    let cursor = parse_bulk_number::<u64>(&cursor_bytes, "SCAN cursor")?;
    let keys = bytes_vec(keys_frame)?;
    Ok(ScanPage { cursor, keys })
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
        bool_flag, mpop, numsub_pairs, optional_bytes, optional_bytes_vec, optional_f64, pairs,
        scan_page, scored_members, slowlog_entries,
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
}
