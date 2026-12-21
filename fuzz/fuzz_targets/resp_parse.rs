#![no_main]

use bytes::BytesMut;
use ember_protocol::slots::{key_slot, SLOT_COUNT};
use ember_protocol::{parse_frame, parse_request, Command, Frame};
use libfuzzer_sys::fuzz_target;

/// Normalizes bare CR/LF inside Simple and Error frames to spaces, matching
/// `Frame::serialize`'s header-injection sanitization (`put_line`).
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

fuzz_target!(|data: &[u8]| {
    // Hash-slot calculation must always return a slot in 0..SLOT_COUNT.
    assert!(key_slot(data) < SLOT_COUNT);

    // 1. General RESP3 frame parser + serialize round-trip + command dispatch.
    if let Ok(Some((frame, consumed))) = parse_frame(data) {
        assert!(consumed > 0 && consumed <= data.len());

        let expected = sanitize_frame(&frame);
        let mut wire = BytesMut::new();
        frame.serialize(&mut wire);
        assert_eq!(wire.len(), frame.encoded_len());

        let (reparsed, reparsed_len) = parse_frame(&wire)
            .expect("serialized frame must parse")
            .expect("serialized frame must be complete");
        assert_eq!(reparsed_len, wire.len());
        assert_eq!(reparsed, expected);

        let _ = Command::from_frame(frame);
    }

    // 2. Client request parser (flat RESP bulk arrays and inline text commands).
    if let Ok(Some((req_frame, consumed))) = parse_request(data) {
        assert!(consumed > 0 && consumed <= data.len());

        let mut wire = BytesMut::new();
        req_frame.serialize(&mut wire);
        assert_eq!(wire.len(), req_frame.encoded_len());

        let (reparsed, reparsed_len) = parse_frame(&wire)
            .expect("serialized request must parse as frame")
            .expect("serialized request must be complete");
        assert_eq!(reparsed_len, wire.len());
        assert_eq!(reparsed, req_frame);

        let (re_req, re_req_len) = parse_request(&wire)
            .expect("serialized request must parse as request")
            .expect("serialized request must be complete");
        assert_eq!(re_req_len, wire.len());
        assert_eq!(re_req, req_frame);

        let _ = Command::from_frame(req_frame);
    }
});
