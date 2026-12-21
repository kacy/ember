//! Micro-benchmarks for RESP3 parsing, serialization, and command dispatch.
//!
//! Run with `cargo bench -p ember-protocol -- resp3` or
//! `cargo bench -p ember-protocol -- command`.

use std::hint::black_box;

use bytes::{Bytes, BytesMut};
use criterion::{criterion_group, criterion_main, Criterion};
use ember_protocol::{parse_frame, parse_request, Command, Frame};

/// Builds the raw RESP3 bytes for `SET <key> <value>` where value is `size` bytes.
fn build_set_bytes(key: &str, value_size: usize) -> Vec<u8> {
    let value = "x".repeat(value_size);
    // *3\r\n$3\r\nSET\r\n$<keylen>\r\n<key>\r\n$<vallen>\r\n<val>\r\n
    format!(
        "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
        key.len(),
        key,
        value.len(),
        value
    )
    .into_bytes()
}

fn bench_parse(c: &mut Criterion) {
    let mut group = c.benchmark_group("resp3_parse");

    let ping = b"*1\r\n$4\r\nPING\r\n";
    group.bench_function("ping", |b| {
        b.iter(|| black_box(parse_frame(ping).unwrap().unwrap()));
    });

    let get_cmd = b"*2\r\n$3\r\nGET\r\n$9\r\nkey:12345\r\n";
    group.bench_function("get", |b| {
        b.iter(|| black_box(parse_frame(get_cmd).unwrap().unwrap()));
    });

    let set_64 = build_set_bytes("key:12345", 64);
    group.bench_function("set_64B", |b| {
        b.iter(|| black_box(parse_frame(&set_64).unwrap().unwrap()));
    });

    let set_1k = build_set_bytes("key:12345", 1024);
    group.bench_function("set_1KB", |b| {
        b.iter(|| black_box(parse_frame(&set_1k).unwrap().unwrap()));
    });

    group.finish();
}

fn bench_parse_request(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_request");

    let ping = b"*1\r\n$4\r\nPING\r\n";
    group.bench_function("ping", |b| {
        b.iter(|| black_box(parse_request(ping).unwrap().unwrap()));
    });

    let get_cmd = b"*2\r\n$3\r\nGET\r\n$9\r\nkey:12345\r\n";
    group.bench_function("get", |b| {
        b.iter(|| black_box(parse_request(get_cmd).unwrap().unwrap()));
    });

    let set_64 = build_set_bytes("key:12345", 64);
    group.bench_function("set_64B", |b| {
        b.iter(|| black_box(parse_request(&set_64).unwrap().unwrap()));
    });

    let set_1k = build_set_bytes("key:12345", 1024);
    group.bench_function("set_1KB", |b| {
        b.iter(|| black_box(parse_request(&set_1k).unwrap().unwrap()));
    });

    group.finish();
}

fn bench_serialize(c: &mut Criterion) {
    let mut group = c.benchmark_group("resp3_serialize");

    let ok = Frame::Simple("OK".into());
    group.bench_function("simple_ok", |b| {
        let mut buf = BytesMut::with_capacity(64);
        b.iter(|| {
            buf.clear();
            ok.serialize(&mut buf);
            black_box(&buf);
        });
    });

    let bulk_64 = Frame::Bulk(Bytes::from(vec![b'x'; 64]));
    group.bench_function("bulk_64B", |b| {
        let mut buf = BytesMut::with_capacity(128);
        b.iter(|| {
            buf.clear();
            bulk_64.serialize(&mut buf);
            black_box(&buf);
        });
    });

    let bulk_1k = Frame::Bulk(Bytes::from(vec![b'x'; 1024]));
    group.bench_function("bulk_1KB", |b| {
        let mut buf = BytesMut::with_capacity(2048);
        b.iter(|| {
            buf.clear();
            bulk_1k.serialize(&mut buf);
            black_box(&buf);
        });
    });

    let int_frame = Frame::Integer(123_456);
    group.bench_function("integer", |b| {
        let mut buf = BytesMut::with_capacity(32);
        b.iter(|| {
            buf.clear();
            int_frame.serialize(&mut buf);
            black_box(&buf);
        });
    });

    let array_16 = Frame::Array(
        (0..16)
            .map(|_| Frame::Bulk(Bytes::from(vec![b'x'; 64])))
            .collect(),
    );
    group.bench_function("array_16_bulk", |b| {
        let mut buf = BytesMut::with_capacity(2048);
        b.iter(|| {
            buf.clear();
            array_16.serialize(&mut buf);
            black_box(&buf);
        });
    });

    group.bench_function("serialize_bounded_array_16", |b| {
        let mut buf = BytesMut::with_capacity(2048);
        b.iter(|| {
            buf.clear();
            array_16.serialize_bounded(&mut buf, 64 * 1024).unwrap();
            black_box(&buf);
        });
    });

    let pipeline_replies: Vec<Frame> = (0..16)
        .map(|i| match i % 4 {
            0 => Frame::Simple("OK".into()),
            1 => Frame::Bulk(Bytes::from(vec![b'x'; 64])),
            2 => Frame::Integer(i as i64),
            _ => Frame::Null,
        })
        .collect();
    group.bench_function("pipeline_16_replies", |b| {
        let mut buf = BytesMut::with_capacity(2048);
        b.iter(|| {
            buf.clear();
            for reply in &pipeline_replies {
                reply.serialize(&mut buf);
            }
            black_box(&buf);
        });
    });

    group.finish();
}

fn bench_command_parse(c: &mut Criterion) {
    let mut group = c.benchmark_group("command_from_frame");

    let get_frame = Frame::Array(vec![
        Frame::Bulk(Bytes::from_static(b"GET")),
        Frame::Bulk(Bytes::from_static(b"key:12345")),
    ]);
    group.bench_function("get", |b| {
        b.iter(|| black_box(Command::from_frame(get_frame.clone()).unwrap()));
    });

    let set_frame = Frame::Array(vec![
        Frame::Bulk(Bytes::from_static(b"SET")),
        Frame::Bulk(Bytes::from_static(b"key:12345")),
        Frame::Bulk(Bytes::from(vec![b'x'; 64])),
    ]);
    group.bench_function("set_64B", |b| {
        b.iter(|| black_box(Command::from_frame(set_frame.clone()).unwrap()));
    });

    let set_ex_nx_frame = Frame::Array(vec![
        Frame::Bulk(Bytes::from_static(b"SET")),
        Frame::Bulk(Bytes::from_static(b"key:12345")),
        Frame::Bulk(Bytes::from(vec![b'x'; 64])),
        Frame::Bulk(Bytes::from_static(b"EX")),
        Frame::Bulk(Bytes::from_static(b"60")),
        Frame::Bulk(Bytes::from_static(b"NX")),
    ]);
    group.bench_function("set_ex_nx", |b| {
        b.iter(|| black_box(Command::from_frame(set_ex_nx_frame.clone()).unwrap()));
    });

    let hset_frame = Frame::Array(vec![
        Frame::Bulk(Bytes::from_static(b"HSET")),
        Frame::Bulk(Bytes::from_static(b"hash:1")),
        Frame::Bulk(Bytes::from_static(b"f0")),
        Frame::Bulk(Bytes::from(vec![b'a'; 32])),
        Frame::Bulk(Bytes::from_static(b"f1")),
        Frame::Bulk(Bytes::from(vec![b'b'; 32])),
        Frame::Bulk(Bytes::from_static(b"f2")),
        Frame::Bulk(Bytes::from(vec![b'c'; 32])),
        Frame::Bulk(Bytes::from_static(b"f3")),
        Frame::Bulk(Bytes::from(vec![b'd'; 32])),
    ]);
    group.bench_function("hset_4_fields", |b| {
        b.iter(|| black_box(Command::from_frame(hset_frame.clone()).unwrap()));
    });

    let zadd_frame = Frame::Array(vec![
        Frame::Bulk(Bytes::from_static(b"ZADD")),
        Frame::Bulk(Bytes::from_static(b"zset:1")),
        Frame::Bulk(Bytes::from_static(b"1.5")),
        Frame::Bulk(Bytes::from_static(b"m0")),
        Frame::Bulk(Bytes::from_static(b"2.5")),
        Frame::Bulk(Bytes::from_static(b"m1")),
        Frame::Bulk(Bytes::from_static(b"3.5")),
        Frame::Bulk(Bytes::from_static(b"m2")),
        Frame::Bulk(Bytes::from_static(b"4.5")),
        Frame::Bulk(Bytes::from_static(b"m3")),
    ]);
    group.bench_function("zadd_4_members", |b| {
        b.iter(|| black_box(Command::from_frame(zadd_frame.clone()).unwrap()));
    });

    let mget_frame = Frame::Array(
        std::iter::once(Frame::Bulk(Bytes::from_static(b"MGET")))
            .chain((0..8).map(|i| Frame::Bulk(Bytes::from(format!("key:{i:05}")))))
            .collect(),
    );
    group.bench_function("mget_8_keys", |b| {
        b.iter(|| black_box(Command::from_frame(mget_frame.clone()).unwrap()));
    });

    group.finish();
}

/// Builds a pipelined buffer containing `count` alternating GET and SET (64B) commands.
fn build_pipeline_bytes(count: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(count * 96);
    for i in 0..count {
        let key = format!("key:{i:05}");
        if i.is_multiple_of(2) {
            let cmd = format!("*2\r\n$3\r\nGET\r\n${}\r\n{}\r\n", key.len(), key);
            buf.extend_from_slice(cmd.as_bytes());
        } else {
            buf.extend_from_slice(&build_set_bytes(&key, 64));
        }
    }
    buf
}

fn bench_pipeline(c: &mut Criterion) {
    let mut group = c.benchmark_group("resp3_pipeline");

    let pipe_16 = build_pipeline_bytes(16);
    let pipe_64 = build_pipeline_bytes(64);

    group.bench_function("parse_frame_p16", |b| {
        b.iter(|| {
            let mut offset = 0;
            while offset < pipe_16.len() {
                let (frame, consumed) = parse_frame(&pipe_16[offset..]).unwrap().unwrap();
                black_box(frame);
                offset += consumed;
            }
            debug_assert_eq!(offset, pipe_16.len());
        });
    });

    group.bench_function("parse_request_p16", |b| {
        b.iter(|| {
            let mut offset = 0;
            while offset < pipe_16.len() {
                let (frame, consumed) = parse_request(&pipe_16[offset..]).unwrap().unwrap();
                black_box(frame);
                offset += consumed;
            }
            debug_assert_eq!(offset, pipe_16.len());
        });
    });

    group.bench_function("parse_request_p64", |b| {
        b.iter(|| {
            let mut offset = 0;
            while offset < pipe_64.len() {
                let (frame, consumed) = parse_request(&pipe_64[offset..]).unwrap().unwrap();
                black_box(frame);
                offset += consumed;
            }
            debug_assert_eq!(offset, pipe_64.len());
        });
    });

    group.bench_function("parse_and_dispatch_p16", |b| {
        b.iter(|| {
            let mut offset = 0;
            while offset < pipe_16.len() {
                let (frame, consumed) = parse_request(&pipe_16[offset..]).unwrap().unwrap();
                black_box(Command::from_frame(frame).unwrap());
                offset += consumed;
            }
            debug_assert_eq!(offset, pipe_16.len());
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_parse,
    bench_parse_request,
    bench_serialize,
    bench_command_parse,
    bench_pipeline
);
criterion_main!(benches);
