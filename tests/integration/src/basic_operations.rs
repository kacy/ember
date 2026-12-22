//! Integration tests for basic string/key operations.

use ember_protocol::Frame;

use crate::helpers::{ServerOptions, TestServer};

#[tokio::test]
async fn ping_pong() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let resp = c.cmd(&["PING"]).await;
    assert!(matches!(resp, Frame::Simple(ref s) if s == "PONG"));
}

#[tokio::test]
async fn ping_with_message() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let resp = c.get_bulk(&["PING", "hello"]).await;
    assert_eq!(resp, Some("hello".into()));
}

#[tokio::test]
async fn echo() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let resp = c.get_bulk(&["ECHO", "test"]).await;
    assert_eq!(resp, Some("test".into()));
}

#[tokio::test]
async fn set_get_roundtrip() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "foo", "bar"]).await;
    let val = c.get_bulk(&["GET", "foo"]).await;
    assert_eq!(val, Some("bar".into()));
}

#[tokio::test]
async fn get_missing_key() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let resp = c.cmd(&["GET", "nonexistent"]).await;
    assert!(matches!(resp, Frame::Null));
}

#[tokio::test]
async fn set_with_nx() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "key", "first", "NX"]).await;
    // second SET NX should return null (key already exists)
    let resp = c.cmd(&["SET", "key", "second", "NX"]).await;
    assert!(matches!(resp, Frame::Null));
    // original value preserved
    assert_eq!(c.get_bulk(&["GET", "key"]).await, Some("first".into()));
}

#[tokio::test]
async fn set_with_xx() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    // XX on missing key → null
    let resp = c.cmd(&["SET", "key", "val", "XX"]).await;
    assert!(matches!(resp, Frame::Null));

    c.ok(&["SET", "key", "val"]).await;
    // XX on existing key → OK
    c.ok(&["SET", "key", "updated", "XX"]).await;
    assert_eq!(c.get_bulk(&["GET", "key"]).await, Some("updated".into()));
}

/// Many clients racing on the same keys: exactly one SET NX wins each
/// key, and no INCR is lost. Each command must read and write its key as
/// one step.
#[tokio::test]
async fn set_nx_and_incr_are_atomic_across_clients() {
    const CLIENTS: usize = 20;
    const KEYS: usize = 100;
    let server = TestServer::start();

    let mut tasks = Vec::new();
    for _ in 0..CLIENTS {
        let mut c = server.connect().await;
        tasks.push(tokio::spawn(async move {
            let mut won = 0;
            for k in 0..KEYS {
                let key = format!("lock:{k}");
                if matches!(c.cmd(&["SET", &key, "x", "NX"]).await, Frame::Simple(_)) {
                    won += 1;
                }
                c.get_int(&["INCR", "counter"]).await;
            }
            won
        }));
    }
    let mut winners = 0;
    for task in tasks {
        winners += task.await.unwrap();
    }

    let mut c = server.connect().await;
    assert_eq!(
        winners, KEYS,
        "each key should have exactly one SET NX winner"
    );
    assert_eq!(
        c.get_bulk(&["GET", "counter"]).await,
        Some((CLIENTS * KEYS).to_string())
    );
}

#[tokio::test]
async fn set_with_ex() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "ttl", "val", "EX", "10"]).await;
    let ttl = c.get_int(&["TTL", "ttl"]).await;
    assert!(ttl > 0 && ttl <= 10);
}

#[tokio::test]
async fn set_with_px() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "ttl", "val", "PX", "10000"]).await;
    let pttl = c.get_int(&["PTTL", "ttl"]).await;
    assert!(pttl > 0 && pttl <= 10000);
}

#[tokio::test]
async fn del_existing_and_missing() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "a", "1"]).await;
    c.ok(&["SET", "b", "2"]).await;

    let count = c.get_int(&["DEL", "a", "b", "c"]).await;
    assert_eq!(count, 2);
}

#[tokio::test]
async fn exists() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "here", "yes"]).await;
    assert_eq!(c.get_int(&["EXISTS", "here"]).await, 1);
    assert_eq!(c.get_int(&["EXISTS", "gone"]).await, 0);
}

#[tokio::test]
async fn unlink() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "key", "val"]).await;
    let count = c.get_int(&["UNLINK", "key"]).await;
    assert_eq!(count, 1);
    assert!(matches!(c.cmd(&["GET", "key"]).await, Frame::Null));
}

#[tokio::test]
async fn incr_decr() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    assert_eq!(c.get_int(&["INCR", "counter"]).await, 1);
    assert_eq!(c.get_int(&["INCR", "counter"]).await, 2);
    assert_eq!(c.get_int(&["DECR", "counter"]).await, 1);
}

#[tokio::test]
async fn incrby_decrby() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "n", "10"]).await;
    assert_eq!(c.get_int(&["INCRBY", "n", "5"]).await, 15);
    assert_eq!(c.get_int(&["DECRBY", "n", "3"]).await, 12);
}

#[tokio::test]
async fn expire_ttl_persist() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "key", "val"]).await;
    assert_eq!(c.get_int(&["TTL", "key"]).await, -1); // no expiry

    c.get_int(&["EXPIRE", "key", "100"]).await;
    let ttl = c.get_int(&["TTL", "key"]).await;
    assert!(ttl > 0 && ttl <= 100);

    c.get_int(&["PERSIST", "key"]).await;
    assert_eq!(c.get_int(&["TTL", "key"]).await, -1);
}

#[tokio::test]
async fn mget_mset() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["MSET", "a", "1", "b", "2", "c", "3"]).await;

    let resp = c.cmd(&["MGET", "a", "b", "c", "missing"]).await;
    match resp {
        Frame::Array(frames) => {
            assert_eq!(frames.len(), 4);
            assert!(matches!(&frames[0], Frame::Bulk(b) if b == &b"1"[..]));
            assert!(matches!(&frames[1], Frame::Bulk(b) if b == &b"2"[..]));
            assert!(matches!(&frames[2], Frame::Bulk(b) if b == &b"3"[..]));
            assert!(matches!(&frames[3], Frame::Null));
        }
        other => panic!("expected Array, got {other:?}"),
    }
}

#[tokio::test]
async fn type_command() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "s", "val"]).await;
    let resp = c.cmd(&["TYPE", "s"]).await;
    assert!(matches!(resp, Frame::Simple(ref t) if t == "string"));

    c.cmd(&["LPUSH", "l", "a"]).await;
    let resp = c.cmd(&["TYPE", "l"]).await;
    assert!(matches!(resp, Frame::Simple(ref t) if t == "list"));

    let resp = c.cmd(&["TYPE", "missing"]).await;
    assert!(matches!(resp, Frame::Simple(ref t) if t == "none"));
}

#[tokio::test]
async fn rename() {
    // use a single shard so RENAME doesn't hit cross-shard errors
    let server = TestServer::start_with(ServerOptions {
        shards: Some(1),
        ..Default::default()
    });
    let mut c = server.connect().await;

    c.ok(&["SET", "old", "value"]).await;
    c.ok(&["RENAME", "old", "new"]).await;
    assert!(matches!(c.cmd(&["GET", "old"]).await, Frame::Null));
    assert_eq!(c.get_bulk(&["GET", "new"]).await, Some("value".into()));
}

#[tokio::test]
async fn strlen_append() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "key", "hello"]).await;
    assert_eq!(c.get_int(&["STRLEN", "key"]).await, 5);
    assert_eq!(c.get_int(&["APPEND", "key", " world"]).await, 11);
    assert_eq!(
        c.get_bulk(&["GET", "key"]).await,
        Some("hello world".into())
    );
}

#[tokio::test]
async fn dbsize() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    assert_eq!(c.get_int(&["DBSIZE"]).await, 0);
    c.ok(&["SET", "a", "1"]).await;
    c.ok(&["SET", "b", "2"]).await;
    assert_eq!(c.get_int(&["DBSIZE"]).await, 2);
}

#[tokio::test]
async fn flushdb() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "a", "1"]).await;
    c.ok(&["SET", "b", "2"]).await;
    c.ok(&["FLUSHDB"]).await;
    assert_eq!(c.get_int(&["DBSIZE"]).await, 0);
}

#[tokio::test]
async fn keys_pattern() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "user:1", "a"]).await;
    c.ok(&["SET", "user:2", "b"]).await;
    c.ok(&["SET", "item:1", "c"]).await;

    let resp = c.cmd(&["KEYS", "user:*"]).await;
    match resp {
        Frame::Array(frames) => {
            assert_eq!(frames.len(), 2);
        }
        other => panic!("expected Array, got {other:?}"),
    }
}

#[tokio::test]
async fn scan_basic() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    for i in 0..5 {
        c.ok(&["SET", &format!("key:{i}"), "v"]).await;
    }

    // scan with a large count to get everything in one pass
    let resp = c.cmd(&["SCAN", "0", "COUNT", "100"]).await;
    match resp {
        Frame::Array(frames) => {
            assert_eq!(frames.len(), 2);
            // cursor should be "0" (complete)
            assert!(matches!(&frames[0], Frame::Bulk(b) if b == &b"0"[..]));
            // should have 5 keys
            if let Frame::Array(ref keys) = frames[1] {
                assert_eq!(keys.len(), 5);
            } else {
                panic!("expected array of keys");
            }
        }
        other => panic!("expected Array, got {other:?}"),
    }
}

#[tokio::test]
async fn info_returns_sections() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let resp = c.cmd(&["INFO"]).await;
    match resp {
        Frame::Bulk(data) => {
            let text = String::from_utf8_lossy(&data);
            assert!(text.contains("# Server"));
            assert!(text.contains("ember_version"));
        }
        other => panic!("expected Bulk, got {other:?}"),
    }
}

#[tokio::test]
async fn unknown_command() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let msg = c.err(&["NOTACOMMAND"]).await;
    assert!(msg.contains("unknown command"));
}

// --- EXPIREAT / PEXPIREAT ---

#[tokio::test]
async fn expireat_sets_absolute_expiry() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "k", "v"]).await;

    // timestamp 100 seconds in the future
    let future = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 100;
    let future_str = future.to_string();

    assert_eq!(c.get_int(&["EXPIREAT", "k", &future_str]).await, 1);
    let ttl = c.get_int(&["TTL", "k"]).await;
    assert!(ttl > 0 && ttl <= 100, "expected TTL in (0,100], got {ttl}");
}

#[tokio::test]
async fn expireat_missing_key_returns_zero() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    assert_eq!(c.get_int(&["EXPIREAT", "nope", "9999999999"]).await, 0);
}

#[tokio::test]
async fn pexpireat_sets_absolute_expiry_ms() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "k", "v"]).await;

    let future_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 60_000;
    let future_str = future_ms.to_string();

    assert_eq!(c.get_int(&["PEXPIREAT", "k", &future_str]).await, 1);
    let pttl = c.get_int(&["PTTL", "k"]).await;
    assert!(
        pttl > 0 && pttl <= 60_000,
        "expected PTTL in (0,60000], got {pttl}"
    );
}

// --- GETSET ---

#[tokio::test]
async fn getset_returns_old_value() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "k", "old"]).await;

    let old = c.get_bulk(&["GETSET", "k", "new"]).await;
    assert_eq!(old, Some("old".into()));

    let current = c.get_bulk(&["GET", "k"]).await;
    assert_eq!(current, Some("new".into()));
}

#[tokio::test]
async fn getset_missing_key_returns_nil() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let resp = c.cmd(&["GETSET", "nope", "v"]).await;
    assert!(matches!(resp, Frame::Null));

    // key should now exist
    let current = c.get_bulk(&["GET", "nope"]).await;
    assert_eq!(current, Some("v".into()));
}

// --- MSETNX ---

#[tokio::test]
async fn msetnx_all_new_returns_one() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    assert_eq!(c.get_int(&["MSETNX", "a", "1", "b", "2"]).await, 1);
    assert_eq!(c.get_bulk(&["GET", "a"]).await, Some("1".into()));
    assert_eq!(c.get_bulk(&["GET", "b"]).await, Some("2".into()));
}

#[tokio::test]
async fn msetnx_any_existing_returns_zero_and_no_changes() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "a", "existing"]).await;

    // should fail atomically — neither "a" nor "b" should change
    assert_eq!(c.get_int(&["MSETNX", "a", "new", "b", "2"]).await, 0);

    // "a" keeps its original value
    assert_eq!(c.get_bulk(&["GET", "a"]).await, Some("existing".into()));

    // "b" was not created
    let resp = c.cmd(&["GET", "b"]).await;
    assert!(matches!(resp, Frame::Null));
}

/// Sends each command and checks that it is rejected with an error and that
/// the server still answers PING afterwards. Release builds abort on panic,
/// so a panic here would take the whole server down.
async fn assert_rejected_without_crash(server: &TestServer, commands: &[&[&str]]) {
    let mut c = server.connect().await;
    for command in commands {
        let resp = c.cmd(command).await;
        assert!(matches!(resp, Frame::Error(_)), "{command:?} gave {resp:?}");
    }
    let resp = c.cmd(&["PING"]).await;
    assert!(matches!(resp, Frame::Simple(ref s) if s == "PONG"));
}

#[tokio::test]
async fn hostile_arguments_are_rejected_without_crashing() {
    let server = TestServer::start();
    assert_rejected_without_crash(
        &server,
        &[
            &["ZINTER", "18446744073709551615", "a"],
            &["LMPOP", "18446744073709551615", "a", "LEFT"],
            &["BLPOP", "k", "nan"],
            &["ZCOUNT", "z", "nan", "1"],
            &["SETRANGE", "s", "100000000000", "x"],
            &["SETBIT", "b", "100000000000", "1"],
            &["SRANDMEMBER", "set", "-9223372036854775808"],
            &["DECRBY", "n", "-9223372036854775808"],
        ],
    )
    .await;
}

/// The server parses at most 10,000 frames per batch. The rest must be
/// processed without waiting for the client to send more bytes.
#[tokio::test]
async fn pipeline_longer_than_the_depth_limit_gets_every_reply() {
    const COUNT: usize = 10_050;
    let server = TestServer::start();
    let mut c = server.connect().await;
    c.write_raw(&b"*1\r\n$4\r\nPING\r\n".repeat(COUNT)).await;

    for i in 0..COUNT {
        let resp = tokio::time::timeout(std::time::Duration::from_secs(10), c.read_frame())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for reply {i}"));
        assert!(matches!(resp, Frame::Simple(ref s) if s == "PONG"));
    }
}

/// Sends raw bytes on a fresh connection and returns everything the server
/// writes back before it closes the connection.
async fn send_and_read_to_close(server: &TestServer, request: &[u8]) -> Vec<u8> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", server.port))
        .await
        .unwrap();
    stream.write_all(request).await.unwrap();
    let mut reply = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        stream.read_to_end(&mut reply),
    )
    .await
    .expect("server did not close the connection")
    .unwrap();
    reply
}

#[tokio::test]
async fn quit_replies_and_closes_without_running_later_commands() {
    let server = TestServer::start();
    let request =
        b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nQUIT\r\n*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    let reply = send_and_read_to_close(&server, request).await;
    assert_eq!(reply, b"+PONG\r\n+OK\r\n");

    let mut c = server.connect().await;
    assert_eq!(c.get_bulk(&["GET", "k"]).await, None);
}

#[tokio::test]
async fn unauthenticated_client_cannot_send_large_requests() {
    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("pw".into()),
        ..Default::default()
    });
    let big = vec![b'x'; 100 * 1024];
    let mut request = format!("*2\r\n$4\r\nECHO\r\n${}\r\n", big.len()).into_bytes();
    request.extend_from_slice(&big);
    request.extend_from_slice(b"\r\n");

    let reply = send_and_read_to_close(&server, &request).await;
    assert!(
        reply.starts_with(b"-ERR max buffer size exceeded"),
        "{reply:?}"
    );
}

#[tokio::test]
async fn inline_commands_work_like_resp() {
    let server = TestServer::start();
    let request = b"PING\r\nSET greeting \"hello world\"\r\nGET greeting\r\nQUIT\r\n";
    let reply = send_and_read_to_close(&server, request).await;
    assert_eq!(reply, b"+PONG\r\n+OK\r\n$11\r\nhello world\r\n+OK\r\n");
}

#[tokio::test]
async fn http_request_closes_the_connection() {
    let server = TestServer::start();
    let request = b"POST / HTTP/1.1\r\nHost: localhost\r\n\r\nSET k v\r\n";
    let reply = send_and_read_to_close(&server, request).await;
    assert!(reply.starts_with(b"-ERR protocol error"));

    let mut c = server.connect().await;
    assert_eq!(c.get_bulk(&["GET", "k"]).await, None);
}

/// Encodes a command as a RESP array.
fn resp(args: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend(format!("${}\r\n{arg}\r\n", arg.len()).into_bytes());
    }
    out
}

#[tokio::test]
async fn commands_after_unsubscribe_run_in_order() {
    let server = TestServer::start();
    let request = [
        resp(&["SUBSCRIBE", "ch"]),
        resp(&["UNSUBSCRIBE", "ch"]),
        resp(&["SET", "k", "v"]),
        resp(&["GET", "k"]),
        resp(&["QUIT"]),
    ]
    .concat();
    let reply = send_and_read_to_close(&server, &request).await;
    let reply = String::from_utf8_lossy(&reply);
    let unsubscribed = reply.find("unsubscribe").expect("no unsubscribe reply");
    assert!(unsubscribed < reply.find("+OK").unwrap(), "{reply}");
    assert!(reply.ends_with("+OK\r\n$1\r\nv\r\n+OK\r\n"), "{reply}");
}

#[tokio::test]
async fn blocking_pop_inside_multi_is_queued() {
    let server = TestServer::start();
    let request = [
        resp(&["MULTI"]),
        resp(&["BLPOP", "q", "0"]),
        resp(&["EXEC"]),
        resp(&["QUIT"]),
    ]
    .concat();
    let reply = send_and_read_to_close(&server, &request).await;
    let reply = String::from_utf8_lossy(&reply);
    assert!(reply.starts_with("+OK\r\n+QUEUED\r\n*1\r\n-"), "{reply}");
}

#[tokio::test]
async fn commands_after_blocking_pop_wait_for_it() {
    let server = TestServer::start();
    let request = [
        resp(&["RPUSH", "q", "x"]),
        resp(&["BLPOP", "q", "0"]),
        resp(&["LLEN", "q"]),
        resp(&["QUIT"]),
    ]
    .concat();
    let reply = send_and_read_to_close(&server, &request).await;
    assert_eq!(
        String::from_utf8_lossy(&reply),
        ":1\r\n*2\r\n$1\r\nq\r\n$1\r\nx\r\n:0\r\n+OK\r\n"
    );
}

#[tokio::test]
async fn getex_with_a_huge_ttl_keeps_the_key() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    // in milliseconds this TTL is just past u64::MAX and used to wrap to 384
    c.ok(&["SET", "k", "v"]).await;
    let val = c.get_bulk(&["GETEX", "k", "EX", "18446744073709552"]).await;
    assert_eq!(val, Some("v".into()));
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert_eq!(c.get_int(&["EXISTS", "k"]).await, 1);
    assert!(c.get_int(&["PTTL", "k"]).await > 0);
}

#[tokio::test]
async fn expireat_in_the_past_deletes_the_key_on_a_fresh_server() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    // the first expiry the server sees starts its clock
    c.ok(&["SET", "k", "v"]).await;
    assert_eq!(c.get_int(&["EXPIREAT", "k", "1"]).await, 1);
    assert_eq!(c.get_int(&["EXISTS", "k"]).await, 0);
}

/// Runs every example call in the command table, each on a new connection,
/// and checks that none falls through the dispatch: a command the parser
/// accepts must reach a handler.
#[tokio::test]
async fn every_command_in_the_table_reaches_a_handler() {
    let server = TestServer::start();
    for example in ember_protocol::command::table::examples() {
        let mut c = server.connect().await;
        let args: Vec<&str> = example.split(' ').collect();
        let reply = tokio::time::timeout(std::time::Duration::from_secs(5), c.cmd(&args))
            .await
            .unwrap_or_else(|_| panic!("{example}: no reply"));
        if let Frame::Error(msg) = &reply {
            if msg.contains("not compiled") {
                continue;
            }
            for bad in [
                "not routed",
                "unknown command",
                "internal error",
                "unexpected",
            ] {
                assert!(!msg.contains(bad), "{example}: {msg}");
            }
        }
    }
}

#[tokio::test]
async fn a_transaction_larger_than_a_command_may_be_is_discarded() {
    use ember_protocol::Frame;

    let server = TestServer::start();
    let mut c = server.connect().await;
    c.ok(&["MULTI"]).await;
    // 33 values of 4 MiB pass the 128 MiB a command may hold
    let value = "x".repeat(4 * 1024 * 1024);
    let mut rejected = false;
    for i in 0..33 {
        match c.cmd(&["SET", &format!("k{i}"), &value]).await {
            Frame::Simple(s) if s == "QUEUED" => {}
            Frame::Error(e) if e.contains("too large") => rejected = true,
            other => panic!("unexpected reply: {other:?}"),
        }
    }
    assert!(rejected, "the queue was never cut off");
    assert!(c.err(&["EXEC"]).await.starts_with("EXECABORT"));
    assert_eq!(c.get_int(&["DBSIZE"]).await, 0);
}

#[tokio::test]
async fn unwatch_inside_multi_is_checked_like_other_commands() {
    use ember_protocol::Frame;

    let server = TestServer::start();
    let mut c = server.connect().await;
    c.ok(&["MULTI"]).await;
    assert_eq!(c.cmd(&["UNWATCH"]).await, Frame::Simple("QUEUED".into()));
    assert_eq!(
        c.cmd(&["EXEC"]).await,
        Frame::Array(vec![Frame::Simple("OK".into())])
    );

    // extra arguments used to be queued unchecked, whatever their size
    c.ok(&["MULTI"]).await;
    c.err(&["UNWATCH", &"x".repeat(1024)]).await;
    assert!(c.err(&["EXEC"]).await.starts_with("EXECABORT"));
}

#[tokio::test]
async fn pipelined_multi_key_commands_see_earlier_writes() {
    let server = TestServer::start();
    let request = [
        resp(&["SET", "a", "1"]),
        resp(&["SET", "b", "2"]),
        resp(&["MGET", "a", "b"]),
        resp(&["DEL", "a", "b"]),
        resp(&["GET", "a"]),
        resp(&["QUIT"]),
    ]
    .concat();
    let reply = send_and_read_to_close(&server, &request).await;
    let reply = String::from_utf8_lossy(&reply);
    assert_eq!(
        reply,
        "+OK\r\n+OK\r\n*2\r\n$1\r\n1\r\n$1\r\n2\r\n:2\r\n_\r\n+OK\r\n"
    );
}

#[tokio::test]
async fn watch_sees_a_key_deleted_and_recreated() {
    use ember_protocol::Frame;

    let server = TestServer::start();
    let mut c = server.connect().await;
    let mut other = server.connect().await;
    for setup in [&["SET", "k", "v"][..], &[]] {
        if !setup.is_empty() {
            c.ok(setup).await;
        }
        c.ok(&["WATCH", "k"]).await;
        other.get_int(&["DEL", "k"]).await;
        other.ok(&["SET", "k", "other"]).await;
        other.get_int(&["DEL", "k"]).await;
        c.ok(&["MULTI"]).await;
        c.cmd(&["SET", "k", "mine"]).await;
        assert_eq!(c.cmd(&["EXEC"]).await, Frame::Null, "setup {setup:?}");
    }
}

#[tokio::test]
async fn blpop_on_another_type_is_wrongtype() {
    let server = TestServer::start();
    let mut c = server.connect().await;
    c.cmd(&["SET", "s", "v"]).await;
    // an empty key before it doesn't hide the error
    let resp = c.cmd(&["BLPOP", "empty", "s", "1"]).await;
    assert!(
        matches!(&resp, Frame::Error(e) if e.starts_with("WRONGTYPE")),
        "{resp:?}"
    );
    // a list with an element before it is popped first, as in Redis
    c.cmd(&["RPUSH", "q", "x"]).await;
    let resp = c.cmd(&["BRPOP", "q", "s", "1"]).await;
    assert_eq!(
        resp,
        Frame::Array(vec![Frame::Bulk("q".into()), Frame::Bulk("x".into())])
    );
}

#[tokio::test]
async fn rename_into_a_waited_key_wakes_the_client() {
    let server = TestServer::start();
    let mut blocked = server.connect().await;
    let mut c = server.connect().await;
    let waiting = tokio::spawn(async move { blocked.cmd(&["BLPOP", "q", "5"]).await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // RENAME needs both keys in one shard, and standalone mode ignores
    // hash tags, so try sources until one shares a shard with q
    let mut renamed = false;
    for i in 0..256 {
        let src = format!("src{i}");
        c.cmd(&["RPUSH", &src, "x"]).await;
        if c.cmd(&["RENAME", &src, "q"]).await == Frame::Simple("OK".into()) {
            renamed = true;
            break;
        }
    }
    assert!(renamed, "no source key shares a shard with q");
    let resp = tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
        .await
        .expect("BLPOP was not woken")
        .unwrap();
    assert_eq!(
        resp,
        Frame::Array(vec![Frame::Bulk("q".into()), Frame::Bulk("x".into())])
    );
}

#[tokio::test]
async fn config_set_maxmemory_below_one_byte_per_shard_is_refused() {
    let server = TestServer::start();
    let mut c = server.connect().await;
    let err = c.err(&["CONFIG", "SET", "maxmemory", "1"]).await;
    assert!(err.contains("per shard"), "{err}");
    c.ok(&["CONFIG", "SET", "maxmemory", "0"]).await;
}

#[tokio::test]
async fn bitop_on_missing_keys_deletes_the_destination() {
    let server = TestServer::start();
    let mut c = server.connect().await;
    c.ok(&["SET", "dest", "old"]).await;
    assert_eq!(
        c.get_int(&["BITOP", "AND", "dest", "nope1", "nope2"]).await,
        0
    );
    assert_eq!(c.get_int(&["EXISTS", "dest"]).await, 0);
}

#[tokio::test]
async fn pexpiretime_far_in_the_future_stays_positive() {
    let server = TestServer::start();
    let mut c = server.connect().await;
    c.ok(&["SET", "k", "v"]).await;
    c.get_int(&["PEXPIREAT", "k", "9223372036854775807"]).await;
    assert!(c.get_int(&["PEXPIRETIME", "k"]).await > 0);
}

#[tokio::test]
async fn keys_with_the_same_hash_tag_can_be_renamed_and_copied() {
    let server = TestServer::start();
    let mut c = server.connect().await;
    c.ok(&["SET", "{user:1}:a", "v"]).await;
    c.ok(&["RENAME", "{user:1}:a", "{user:1}:b"]).await;
    assert_eq!(c.get_int(&["COPY", "{user:1}:b", "{user:1}:c"]).await, 1);
    assert_eq!(c.get_bulk(&["GET", "{user:1}:c"]).await, Some("v".into()));
}

/// Parses `CLIENT LIST` lines into `(id, addr, name)` tuples.
fn parse_client_list(raw: &str) -> Vec<(u64, String, String)> {
    raw.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|line| {
            let mut id = 0u64;
            let mut addr = String::new();
            let mut name = String::new();
            for token in line.split_whitespace() {
                if let Some((k, v)) = token.split_once('=') {
                    match k {
                        "id" => id = v.parse().unwrap(),
                        "addr" => addr = v.to_owned(),
                        "name" => name = v.to_owned(),
                        _ => {}
                    }
                }
            }
            (id, addr, name)
        })
        .collect()
}

/// Parses `INFO` `key:value` lines into a map (ignoring `#` headers and blank lines).
fn parse_info_map(raw: &str) -> std::collections::HashMap<String, String> {
    raw.lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
        .collect()
}

#[tokio::test]
async fn client_kill_legacy_and_filter_forms() {
    let server = TestServer::start();
    let mut admin = server.connect().await;
    let mut v1 = server.connect().await;
    let mut v2 = server.connect().await;
    let mut v3 = server.connect().await;

    admin.ok(&["CLIENT", "SETNAME", "admin"]).await;
    v1.ok(&["CLIENT", "SETNAME", "v1"]).await;
    v2.ok(&["CLIENT", "SETNAME", "v2"]).await;
    v3.ok(&["CLIENT", "SETNAME", "v3"]).await;

    let list_raw = admin.get_bulk(&["CLIENT", "LIST"]).await.unwrap();
    let entries = parse_client_list(&list_raw);
    let find = |target: &str| {
        entries
            .iter()
            .find(|(_, _, name)| name == target)
            .cloned()
            .unwrap_or_else(|| panic!("missing client {target} in:\n{list_raw}"))
    };
    let (admin_id, _, _) = find("admin");
    let (_, v1_addr, _) = find("v1");
    let (v2_id, _, _) = find("v2");

    // 1. Legacy form: CLIENT KILL ip:port -> +OK and closes victim immediately.
    admin.ok(&["CLIENT", "KILL", &v1_addr]).await;
    assert!(v1.closed().await, "v1 was not closed by legacy CLIENT KILL");

    // Unknown addr returns error.
    let err = admin.err(&["CLIENT", "KILL", "127.0.0.1:1"]).await;
    assert!(err.contains("No such client"), "{err}");

    // 2. Filter form by ID -> integer count = 1.
    assert_eq!(
        admin
            .get_int(&["CLIENT", "KILL", "ID", &v2_id.to_string()])
            .await,
        1
    );
    assert!(v2.closed().await, "v2 was not closed by CLIENT KILL ID");

    // 3. Filter form TYPE normal skips caller by default (SKIPME yes).
    assert_eq!(
        admin.get_int(&["CLIENT", "KILL", "TYPE", "normal"]).await,
        1
    );
    assert!(v3.closed().await, "v3 was not closed by CLIENT KILL TYPE");
    assert_eq!(admin.cmd(&["PING"]).await, Frame::Simple("PONG".into()));

    // 4. Killing a client blocked in BLPOP or BZPOPMIN closes it cleanly without losing items.
    let mut blocked_list = server.connect().await;
    blocked_list
        .write_raw(&resp(&["BLPOP", "list_killed", "30"]))
        .await;
    let mut blocked_zset = server.connect().await;
    blocked_zset
        .write_raw(&resp(&["BZPOPMIN", "z_killed", "30"]))
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert_eq!(
        admin.get_int(&["CLIENT", "KILL", "TYPE", "normal"]).await,
        2
    );
    assert!(
        blocked_list.closed().await,
        "blocked BLPOP client was not closed by CLIENT KILL"
    );
    assert!(
        blocked_zset.closed().await,
        "blocked BZPOPMIN client was not closed by CLIENT KILL"
    );
    // Elements added afterwards must remain intact (not delivered to killed waiters).
    assert_eq!(admin.get_int(&["RPUSH", "list_killed", "alive"]).await, 1);
    assert_eq!(admin.get_int(&["LLEN", "list_killed"]).await, 1);
    assert_eq!(admin.get_int(&["ZADD", "z_killed", "1", "alive"]).await, 1);
    assert_eq!(admin.get_int(&["ZCARD", "z_killed"]).await, 1);

    // 5. Explicit SKIPME YES skips self; SKIPME NO returns :1 and closes self.
    assert_eq!(
        admin
            .get_int(&[
                "CLIENT",
                "KILL",
                "ID",
                &admin_id.to_string(),
                "SKIPME",
                "YES"
            ])
            .await,
        0
    );
    assert_eq!(
        admin
            .get_int(&[
                "CLIENT",
                "KILL",
                "ID",
                &admin_id.to_string(),
                "SKIPME",
                "NO"
            ])
            .await,
        1
    );
    assert!(
        admin.closed().await,
        "admin connection was not closed after SKIPME NO self-kill"
    );
}

#[tokio::test]
async fn info_stats_and_memory_observability_counters() {
    use tokio::io::AsyncReadExt;

    let server = TestServer::start_with(ServerOptions {
        maxclients: Some(2),
        ..Default::default()
    });

    // Connect c1 first and wait for TestServer's startup readiness probe to
    // release its semaphore permit before opening c2 against maxclients=2.
    let mut c1 = server.connect().await;
    assert_eq!(c1.cmd(&["PING"]).await, Frame::Simple("PONG".into()));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let clients_info = parse_info_map(&c1.get_bulk(&["INFO", "clients"]).await.unwrap());
        if clients_info
            .get("connected_clients")
            .and_then(|v| v.parse::<u64>().ok())
            == Some(1)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "startup readiness probe never closed before maxclients test"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let mut c2 = server.connect().await;
    // Confirm both connections are accepted and active.
    assert_eq!(c2.cmd(&["PING"]).await, Frame::Simple("PONG".into()));

    // 3rd connection exceeds maxclients=2 -> rejected and counter increments.
    let mut rejected = tokio::net::TcpStream::connect(("127.0.0.1", server.port))
        .await
        .unwrap();
    let mut tmp = [0u8; 64];
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), rejected.read(&mut tmp)).await;
    drop(rejected);
    drop(c2);

    // Perform hits, misses, and allocate a large value so memory peak is observable.
    let payload = "x".repeat(64 * 1024);
    c1.ok(&["SET", "bigkey", &payload]).await;
    assert!(c1.get_bulk(&["GET", "bigkey"]).await.is_some());
    assert!(c1.get_bulk(&["GET", "missing_key"]).await.is_none());

    // Wait just past one 1-second ops_rate sampler tick so instantaneous_ops_per_sec
    // is sampled cleanly from the 16-sample ring.
    tokio::time::sleep(std::time::Duration::from_millis(1150)).await;

    let stats_raw = c1.get_bulk(&["INFO", "stats"]).await.unwrap();
    let stats = parse_info_map(&stats_raw);
    for required in [
        "total_connections_received",
        "total_commands_processed",
        "instantaneous_ops_per_sec",
        "rejected_connections",
        "expired_keys",
        "evicted_keys",
        "keyspace_hits",
        "keyspace_misses",
    ] {
        assert!(
            stats.contains_key(required),
            "INFO stats missing '{required}':\n{stats_raw}"
        );
    }
    assert!(stats["total_connections_received"].parse::<u64>().unwrap() >= 2);
    assert!(stats["total_commands_processed"].parse::<u64>().unwrap() >= 4);
    assert!(stats["instantaneous_ops_per_sec"].parse::<u64>().unwrap() >= 1);
    assert!(
        stats["rejected_connections"].parse::<u64>().unwrap() >= 1,
        "expected rejected_connections >= 1:\n{stats_raw}"
    );
    assert!(stats["keyspace_hits"].parse::<u64>().unwrap() >= 1);
    assert!(stats["keyspace_misses"].parse::<u64>().unwrap() >= 1);

    let mem_raw = c1.get_bulk(&["INFO", "memory"]).await.unwrap();
    let mem = parse_info_map(&mem_raw);
    let used_before: u64 = mem["used_memory"].parse().unwrap();
    let peak_before: u64 = mem["used_memory_peak"].parse().unwrap();
    assert!(used_before > 0);
    assert!(peak_before >= used_before);
    assert!(!mem["used_memory_peak_human"].is_empty());
    let frag = &mem["mem_fragmentation_ratio"];
    assert_eq!(
        frag.split('.').nth(1).map(str::len),
        Some(2),
        "mem_fragmentation_ratio should have 2 decimal places, got '{frag}'"
    );
    assert!(frag.parse::<f64>().unwrap() > 0.0);

    // Deleting the big key reduces used_memory, but used_memory_peak stays >= peak_before.
    assert_eq!(c1.get_int(&["DEL", "bigkey"]).await, 1);
    let mem_after = parse_info_map(&c1.get_bulk(&["INFO", "memory"]).await.unwrap());
    let used_after: u64 = mem_after["used_memory"].parse().unwrap();
    let peak_after: u64 = mem_after["used_memory_peak"].parse().unwrap();
    assert!(used_after < used_before);
    assert!(peak_after >= peak_before);
}

#[tokio::test]
async fn renamenx_behavior_and_ttl_preservation() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    // Missing source -> ERR no such key
    let err = c.err(&["RENAMENX", "{rn}:missing", "{rn}:dest"]).await;
    assert!(err.contains("no such key"), "{err}");

    // Rename onto missing target -> 1, preserves value and TTL
    c.ok(&["SET", "{rn}:a", "val-a", "EX", "120"]).await;
    assert_eq!(c.get_int(&["RENAMENX", "{rn}:a", "{rn}:b"]).await, 1);
    assert_eq!(c.get_bulk(&["GET", "{rn}:a"]).await, None);
    assert_eq!(c.get_bulk(&["GET", "{rn}:b"]).await, Some("val-a".into()));
    assert!(c.get_int(&["TTL", "{rn}:b"]).await > 0);

    // Rename onto existing target -> 0, leaves both untouched
    c.ok(&["SET", "{rn}:c", "val-c"]).await;
    assert_eq!(c.get_int(&["RENAMENX", "{rn}:b", "{rn}:c"]).await, 0);
    assert_eq!(c.get_bulk(&["GET", "{rn}:b"]).await, Some("val-a".into()));
    assert_eq!(c.get_bulk(&["GET", "{rn}:c"]).await, Some("val-c".into()));

    // Renaming a key to itself -> 0, key remains intact
    assert_eq!(c.get_int(&["RENAMENX", "{rn}:b", "{rn}:b"]).await, 0);
    assert_eq!(c.get_bulk(&["GET", "{rn}:b"]).await, Some("val-a".into()));
}

#[tokio::test]
async fn monitor_and_pubsub_commands_inside_multi_abort_exec_cleanly() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let cases: &[(&[&str], &str)] = &[
        (&["MONITOR"], "MONITOR"),
        (&["SUBSCRIBE", "news"], "SUBSCRIBE"),
        (&["PSUBSCRIBE", "news.*"], "PSUBSCRIBE"),
        (&["UNSUBSCRIBE", "news"], "UNSUBSCRIBE"),
        (&["UNSUBSCRIBE"], "UNSUBSCRIBE"),
        (&["PUNSUBSCRIBE", "news.*"], "PUNSUBSCRIBE"),
        (&["PUNSUBSCRIBE"], "PUNSUBSCRIBE"),
    ];

    for &(cmd, expected_name) in cases {
        c.ok(&["MULTI"]).await;
        let err = c.err(cmd).await;
        assert!(
            err.contains(&format!("{expected_name} inside MULTI is not allowed")),
            "cmd={cmd:?}: unexpected error {err:?}"
        );
        assert_eq!(
            c.cmd(&["SET", "tx_guard", "nope"]).await,
            Frame::Simple("QUEUED".into())
        );
        let exec_err = c.err(&["EXEC"]).await;
        assert!(
            exec_err.starts_with("EXECABORT"),
            "cmd={cmd:?}: expected EXECABORT, got {exec_err:?}"
        );
        assert_eq!(c.get_bulk(&["GET", "tx_guard"]).await, None);
        assert_eq!(c.cmd(&["PING"]).await, Frame::Simple("PONG".into()));
    }

    // Also verify pipelined [MULTI, MONITOR, SET, EXEC, QUIT] in a single TCP write.
    let request = [
        resp(&["MULTI"]),
        resp(&["MONITOR"]),
        resp(&["SET", "tx_guard", "nope"]),
        resp(&["EXEC"]),
        resp(&["QUIT"]),
    ]
    .concat();
    let reply = send_and_read_to_close(&server, &request).await;
    let reply = String::from_utf8_lossy(&reply);
    assert!(
        reply.contains("-ERR MONITOR inside MULTI is not allowed\r\n")
            && reply.contains("-EXECABORT "),
        "unexpected pipelined reply: {reply:?}"
    );
    assert_eq!(c.get_bulk(&["GET", "tx_guard"]).await, None);
}
