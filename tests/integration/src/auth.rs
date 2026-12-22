//! Integration tests for authentication.

use crate::helpers::{ServerOptions, TestServer};

#[tokio::test]
async fn auth_required() {
    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("secret123".into()),
        ..Default::default()
    });
    let mut c = server.connect().await;

    // commands should be rejected before AUTH
    let msg = c.err(&["SET", "key", "val"]).await;
    assert!(msg.contains("NOAUTH"));

    // wrong password
    let msg = c.err(&["AUTH", "wrongpass"]).await;
    assert!(msg.contains("WRONGPASS"));

    // correct password
    c.ok(&["AUTH", "secret123"]).await;

    // commands work after auth
    c.ok(&["SET", "key", "val"]).await;
    assert_eq!(c.get_bulk(&["GET", "key"]).await, Some("val".into()));
}

#[tokio::test]
async fn ping_allowed_without_auth() {
    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("pass".into()),
        ..Default::default()
    });
    let mut c = server.connect().await;

    // PING should work even without auth
    let resp = c.cmd(&["PING"]).await;
    assert!(matches!(resp, ember_protocol::Frame::Simple(ref s) if s == "PONG"));
}

#[tokio::test]
async fn acl_users_created_at_runtime_are_enforced() {
    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("admin-pass".into()),
        ..Default::default()
    });
    let mut admin = server.connect().await;
    admin.ok(&["AUTH", "admin-pass"]).await;
    admin
        .ok(&[
            "ACL",
            "SETUSER",
            "reader",
            "on",
            ">reader-pass",
            "+get",
            "+acl|whoami",
            "~cache:*",
        ])
        .await;

    let mut reader = server.connect().await;
    reader.ok(&["AUTH", "reader", "reader-pass"]).await;
    assert_eq!(reader.get_bulk(&["GET", "cache:1"]).await, None);

    let err = reader.err(&["GET", "secret:1"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");
    let err = reader.err(&["SET", "cache:1", "v"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");

    let err = server
        .connect()
        .await
        .err(&["AUTH", "reader", "wrong"])
        .await;
    assert!(err.starts_with("WRONGPASS"), "{err}");
}

/// Starts a server with an admin password and a `reader` user limited to
/// GET on `cache:*`. Returns the server and an admin connection.
async fn server_with_reader() -> (TestServer, crate::helpers::TestClient) {
    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("admin-pass".into()),
        ..Default::default()
    });
    let mut admin = server.connect().await;
    admin.ok(&["AUTH", "admin-pass"]).await;
    admin
        .ok(&[
            "ACL",
            "SETUSER",
            "reader",
            "on",
            ">reader-pass",
            "+get",
            "+acl|whoami",
            "~cache:*",
        ])
        .await;
    (server, admin)
}

#[tokio::test]
async fn auth_on_an_authenticated_connection_switches_user() {
    let (server, _admin) = server_with_reader().await;
    let mut c = server.connect().await;
    c.ok(&["AUTH", "admin-pass"]).await;
    c.ok(&["SET", "cache:1", "v"]).await;

    c.ok(&["AUTH", "reader", "reader-pass"]).await;
    assert_eq!(c.get_bulk(&["ACL", "WHOAMI"]).await, Some("reader".into()));
    let err = c.err(&["SET", "cache:1", "v"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");
}

#[tokio::test]
async fn acl_changes_reach_open_connections() {
    let (server, mut admin) = server_with_reader().await;
    let mut reader = server.connect().await;
    reader.ok(&["AUTH", "reader", "reader-pass"]).await;
    assert_eq!(reader.get_bulk(&["GET", "cache:1"]).await, None);

    admin.ok(&["ACL", "SETUSER", "reader", "-get"]).await;
    let err = reader.err(&["GET", "cache:1"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");

    admin.get_int(&["ACL", "DELUSER", "reader"]).await;
    let err = reader.err(&["GET", "cache:1"]).await;
    assert!(err.starts_with("NOAUTH"), "{err}");
}

#[tokio::test]
async fn monitor_needs_permission() {
    let (server, _admin) = server_with_reader().await;
    let mut reader = server.connect().await;
    reader.ok(&["AUTH", "reader", "reader-pass"]).await;

    let err = reader.err(&["MONITOR"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");
    // the connection stays in normal mode
    assert_eq!(reader.get_bulk(&["GET", "cache:1"]).await, None);
}

#[tokio::test]
async fn transaction_commands_need_permission() {
    let (server, mut admin) = server_with_reader().await;
    admin.ok(&["ACL", "SETUSER", "reader", "+watch"]).await;
    let mut reader = server.connect().await;
    reader.ok(&["AUTH", "reader", "reader-pass"]).await;

    let err = reader.err(&["WATCH", "secret:1"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");
    reader.ok(&["WATCH", "cache:1"]).await;
    let err = reader.err(&["MULTI"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");
}

/// Writes `commands` to the connection in one write, so the server reads
/// them as one batch, and returns their replies.
async fn send_batch(
    c: &mut crate::helpers::TestClient,
    commands: &[&[&str]],
) -> Vec<ember_protocol::Frame> {
    let mut out = Vec::new();
    for args in commands {
        out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in *args {
            out.extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
        }
    }
    c.write_raw(&out).await;
    let mut replies = Vec::new();
    for _ in commands {
        replies.push(c.read_frame().await);
    }
    replies
}

#[tokio::test]
async fn a_transaction_in_the_same_batch_as_auth_is_queued() {
    use ember_protocol::Frame;

    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("pass".into()),
        ..Default::default()
    });
    let mut c = server.connect().await;
    let replies = send_batch(
        &mut c,
        &[&["AUTH", "pass"], &["MULTI"], &["SET", "k", "v"], &["EXEC"]],
    )
    .await;
    assert_eq!(replies[2], Frame::Simple("QUEUED".into()), "{replies:?}");
    assert!(
        matches!(&replies[3], Frame::Array(r) if r.len() == 1),
        "{replies:?}"
    );

    // AUTH inside an already-open transaction is rejected at queue time and
    // marks the transaction aborted instead of executing immediately.
    c.ok(&["MULTI"]).await;
    let replies = send_batch(&mut c, &[&["AUTH", "pass"], &["SET", "k", "w"]]).await;
    assert!(
        matches!(&replies[0], Frame::Error(msg) if msg.contains("AUTH inside MULTI is not allowed")),
        "{replies:?}"
    );
    assert_eq!(replies[1], Frame::Simple("QUEUED".into()), "{replies:?}");
    assert_eq!(c.cmd(&["GET", "k"]).await, Frame::Simple("QUEUED".into()));
    assert!(c.err(&["EXEC"]).await.starts_with("EXECABORT"));
    assert_eq!(c.get_bulk(&["GET", "k"]).await, Some("v".into()));
}

#[tokio::test]
async fn auth_inside_multi_does_not_mutate_session_and_post_exec_auth_works() {
    use ember_protocol::Frame;

    let (server, _admin) = server_with_reader().await;
    let mut c = server.connect().await;
    c.ok(&["AUTH", "admin-pass"]).await;
    assert_eq!(c.get_bulk(&["ACL", "WHOAMI"]).await, Some("default".into()));

    // Pipelining MULTI + AUTH + SET + EXEC in one batch must reject AUTH at
    // queue time without switching the connection's user, then abort EXEC.
    let replies = send_batch(
        &mut c,
        &[
            &["MULTI"],
            &["AUTH", "reader", "reader-pass"],
            &["SET", "cache:1", "should-not-write"],
            &["EXEC"],
        ],
    )
    .await;
    assert_eq!(replies[0], Frame::Simple("OK".into()), "{replies:?}");
    assert!(
        matches!(&replies[1], Frame::Error(msg) if msg.contains("AUTH inside MULTI is not allowed")),
        "{replies:?}"
    );
    assert_eq!(replies[2], Frame::Simple("QUEUED".into()), "{replies:?}");
    assert!(
        matches!(&replies[3], Frame::Error(msg) if msg.starts_with("EXECABORT")),
        "{replies:?}"
    );
    assert_eq!(c.get_bulk(&["ACL", "WHOAMI"]).await, Some("default".into()));
    assert_eq!(c.get_bulk(&["GET", "cache:1"]).await, None);

    // AUTH pipelined *after* EXEC in the same batch runs cleanly once the
    // transaction finishes.
    c.ok(&["MULTI"]).await;
    assert_eq!(
        c.cmd(&["SET", "cache:1", "committed"]).await,
        Frame::Simple("QUEUED".into())
    );
    let replies = send_batch(
        &mut c,
        &[
            &["EXEC"],
            &["AUTH", "reader", "reader-pass"],
            &["ACL", "WHOAMI"],
        ],
    )
    .await;
    assert_eq!(
        replies[0],
        Frame::Array(vec![Frame::Simple("OK".into())]),
        "{replies:?}"
    );
    assert_eq!(replies[1], Frame::Simple("OK".into()), "{replies:?}");
    assert_eq!(
        replies[2],
        Frame::Bulk(bytes::Bytes::from_static(b"reader")),
        "{replies:?}"
    );
    assert_eq!(
        c.get_bulk(&["GET", "cache:1"]).await,
        Some("committed".into())
    );
}

#[tokio::test]
async fn deleting_a_user_disconnects_its_subscribers_and_monitors() {
    let (server, mut admin) = server_with_reader().await;
    admin
        .ok(&[
            "ACL",
            "SETUSER",
            "reader",
            "+subscribe",
            "+monitor",
            "&news",
        ])
        .await;
    let mut subscriber = server.connect().await;
    subscriber.ok(&["AUTH", "reader", "reader-pass"]).await;
    subscriber.cmd(&["SUBSCRIBE", "news"]).await;
    let mut monitor = server.connect().await;
    monitor.ok(&["AUTH", "reader", "reader-pass"]).await;
    monitor.ok(&["MONITOR"]).await;

    admin.get_int(&["ACL", "DELUSER", "reader"]).await;
    // the next message or monitored command finds the user gone
    admin.get_int(&["PUBLISH", "news", "hello"]).await;
    assert!(subscriber.closed().await, "subscriber still connected");
    assert!(monitor.closed().await, "monitor still connected");
}

#[tokio::test]
async fn a_read_only_user_from_minus_all_plus_read_can_read() {
    let (server, mut admin) = server_with_reader().await;
    admin
        .ok(&["ACL", "SETUSER", "reader", "-@all", "+@read", "allkeys"])
        .await;
    let mut reader = server.connect().await;
    reader.ok(&["AUTH", "reader", "reader-pass"]).await;
    assert_eq!(reader.get_bulk(&["GET", "k"]).await, None);
    let err = reader.err(&["SET", "k", "v"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");
}

#[tokio::test]
async fn channel_rules_limit_pub_sub() {
    let (server, mut admin) = server_with_reader().await;
    admin
        .ok(&[
            "ACL",
            "SETUSER",
            "reader",
            "+publish",
            "+subscribe",
            "+psubscribe",
            "&news.*",
        ])
        .await;
    let mut reader = server.connect().await;
    reader.ok(&["AUTH", "reader", "reader-pass"]).await;

    let err = reader.err(&["PUBLISH", "secret", "x"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");
    assert_eq!(reader.get_int(&["PUBLISH", "news.sport", "x"]).await, 0);
    // a pattern must be one of the user's patterns, not just overlap them
    let err = reader.err(&["PSUBSCRIBE", "*"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");
    let err = reader.err(&["SUBSCRIBE", "secret"]).await;
    assert!(err.starts_with("NOPERM"), "{err}");
}

#[tokio::test]
async fn losing_a_channel_disconnects_its_subscriber() {
    let (server, mut admin) = server_with_reader().await;
    admin
        .ok(&["ACL", "SETUSER", "reader", "+subscribe", "&news"])
        .await;
    let mut subscriber = server.connect().await;
    subscriber.ok(&["AUTH", "reader", "reader-pass"]).await;
    subscriber.cmd(&["SUBSCRIBE", "news"]).await;

    admin
        .ok(&["ACL", "SETUSER", "reader", "resetchannels"])
        .await;
    admin.get_int(&["PUBLISH", "news", "hello"]).await;
    assert!(subscriber.closed().await, "subscriber still connected");
}

/// Converts a flat RESP field-value array (as returned by `ACL LOG`) into a map.
fn acl_log_entry_map(frame: &ember_protocol::Frame) -> std::collections::HashMap<String, String> {
    use ember_protocol::Frame;
    let Frame::Array(fields) = frame else {
        panic!("expected ACL LOG entry array, got {frame:?}");
    };
    assert_eq!(fields.len() % 2, 0, "odd field count in {fields:?}");
    let mut map = std::collections::HashMap::new();
    for pair in fields.as_chunks::<2>().0 {
        let Frame::Bulk(k) = &pair[0] else {
            panic!("expected bulk key, got {:?}", pair[0]);
        };
        let v = match &pair[1] {
            Frame::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
            Frame::Integer(n) => n.to_string(),
            other => panic!("unexpected value frame {other:?}"),
        };
        map.insert(String::from_utf8_lossy(k).into_owned(), v);
    }
    map
}

#[tokio::test]
async fn acl_log_records_denials_coalesces_counts_and_resets() {
    use ember_protocol::Frame;

    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("admin-pass".into()),
        ..Default::default()
    });
    let mut admin = server.connect().await;
    admin.ok(&["AUTH", "admin-pass"]).await;
    admin
        .ok(&[
            "ACL",
            "SETUSER",
            "restricted",
            "on",
            ">rpass",
            "+get",
            "+publish",
            "~ok:*",
            "&chan:*",
        ])
        .await;

    // 1. Auth failures (repeated twice from the same connection -> coalesced count=2)
    let mut bad_auth = server.connect().await;
    assert!(bad_auth
        .err(&["AUTH", "restricted", "wrong1"])
        .await
        .starts_with("WRONGPASS"));
    assert!(bad_auth
        .err(&["AUTH", "restricted", "wrong2"])
        .await
        .starts_with("WRONGPASS"));

    // 2. Command, key, and channel denials
    let mut client = server.connect().await;
    client.ok(&["AUTH", "restricted", "rpass"]).await;
    assert!(client
        .err(&["SET", "ok:1", "v"])
        .await
        .starts_with("NOPERM"));
    assert!(client.err(&["GET", "secret:1"]).await.starts_with("NOPERM"));
    assert!(client
        .err(&["PUBLISH", "blocked", "hi"])
        .await
        .starts_with("NOPERM"));

    // Read full log: newest first -> channel, key, command, auth.
    let Frame::Array(entries) = admin.cmd(&["ACL", "LOG"]).await else {
        panic!("expected array from ACL LOG");
    };
    assert_eq!(entries.len(), 4, "entries: {entries:?}");

    let e0 = acl_log_entry_map(&entries[0]);
    assert_eq!(e0.get("reason").map(String::as_str), Some("channel"));
    assert_eq!(e0.get("object").map(String::as_str), Some("blocked"));
    assert_eq!(e0.get("username").map(String::as_str), Some("restricted"));
    assert_eq!(e0.get("context").map(String::as_str), Some("toplevel"));
    assert_eq!(e0.get("count").map(String::as_str), Some("1"));
    assert!(
        e0.get("age-seconds")
            .and_then(|s| s.parse::<f64>().ok())
            .is_some_and(|v| v >= 0.0),
        "bad age-seconds: {e0:?}"
    );
    assert!(
        e0.get("client-info")
            .is_some_and(|info| info.contains("user=restricted")),
        "bad client-info: {e0:?}"
    );

    let e1 = acl_log_entry_map(&entries[1]);
    assert_eq!(e1.get("reason").map(String::as_str), Some("key"));
    assert_eq!(e1.get("object").map(String::as_str), Some("secret:1"));
    assert_eq!(e1.get("username").map(String::as_str), Some("restricted"));

    let e2 = acl_log_entry_map(&entries[2]);
    assert_eq!(e2.get("reason").map(String::as_str), Some("command"));
    assert_eq!(e2.get("object").map(String::as_str), Some("set"));
    assert_eq!(e2.get("username").map(String::as_str), Some("restricted"));

    let e3 = acl_log_entry_map(&entries[3]);
    assert_eq!(e3.get("reason").map(String::as_str), Some("auth"));
    assert_eq!(e3.get("object").map(String::as_str), Some("AUTH"));
    assert_eq!(e3.get("username").map(String::as_str), Some("restricted"));
    assert_eq!(e3.get("count").map(String::as_str), Some("2"));

    // Count limit
    let Frame::Array(top2) = admin.cmd(&["ACL", "LOG", "2"]).await else {
        panic!("expected array from ACL LOG 2");
    };
    assert_eq!(top2.len(), 2);
    assert_eq!(
        acl_log_entry_map(&top2[0])
            .get("reason")
            .map(String::as_str),
        Some("channel")
    );
    assert_eq!(
        acl_log_entry_map(&top2[1])
            .get("reason")
            .map(String::as_str),
        Some("key")
    );

    assert_eq!(admin.cmd(&["ACL", "LOG", "0"]).await, Frame::Array(vec![]));

    // Reset clears the log
    admin.ok(&["ACL", "LOG", "RESET"]).await;
    assert_eq!(admin.cmd(&["ACL", "LOG"]).await, Frame::Array(vec![]));
}

#[tokio::test]
async fn acl_save_and_load_error_without_aclfile() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let save_err = c.err(&["ACL", "SAVE"]).await;
    assert!(
        save_err.contains("aclfile") || save_err.contains("ACL file"),
        "unexpected ACL SAVE error: {save_err}"
    );
    let load_err = c.err(&["ACL", "LOAD"]).await;
    assert!(
        load_err.contains("aclfile") || load_err.contains("ACL file"),
        "unexpected ACL LOAD error: {load_err}"
    );
}

/// Minimal subprocess wrapper for spawning `ember-server --aclfile <path>`
/// without modifying shared test harness files.
struct AclFileServer {
    child: std::process::Child,
    port: u16,
}

impl AclFileServer {
    fn start(acl_path: &std::path::Path) -> Self {
        use std::io::{Read, Write};
        use std::process::{Command, Stdio};
        use std::time::{Duration, Instant};

        use std::sync::atomic::{AtomicU16, Ordering};
        static NEXT_OFFSET: AtomicU16 = AtomicU16::new(0);

        let binary = crate::helpers::server_binary();
        // Pick a unique free port outside Linux's default ephemeral range (32768..=60999)
        // and TestServer's cluster range (10000..30000) so parallel tests in this process
        // never collide on SO_REUSEPORT.
        let base = 61_000u16 + (std::process::id() as u16 % 2_000);
        let port = (0..1_000u16)
            .map(|_| base + (NEXT_OFFSET.fetch_add(1, Ordering::Relaxed) % 1_000))
            .find(|&p| std::net::TcpListener::bind(("127.0.0.1", p)).is_ok())
            .expect("failed to find free port for AclFileServer");

        let help = Command::new(&binary).arg("--help").output().unwrap();
        let has_grpc = String::from_utf8_lossy(&help.stdout).contains("--grpc-port");

        let mut cmd = Command::new(&binary);
        cmd.args([
            "--port",
            &port.to_string(),
            "--host",
            "127.0.0.1",
            "--shards",
            "2",
        ]);
        cmd.arg("--aclfile").arg(acl_path);
        if has_grpc {
            cmd.arg("--no-grpc");
        }
        cmd.env("RUST_LOG", "error")
            .stdout(Stdio::null())
            .stderr(Stdio::null());

        let child = cmd.spawn().expect("failed to spawn ember-server --aclfile");

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(
                Instant::now() <= deadline,
                "ember-server --aclfile failed to become ready on port {port}"
            );
            if let Ok(mut s) = std::net::TcpStream::connect(("127.0.0.1", port)) {
                let _ = s.set_read_timeout(Some(Duration::from_millis(500)));
                if s.write_all(b"*1\r\n$4\r\nPING\r\n").is_ok() {
                    let mut buf = [0u8; 64];
                    if let Ok(n) = s.read(&mut buf) {
                        if n > 0 && buf[..n].starts_with(b"+PONG") {
                            break;
                        }
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }

        Self { child, port }
    }

    async fn connect(&self) -> RawRespClient {
        RawRespClient::connect(self.port).await
    }
}

impl Drop for AclFileServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Minimal RESP3 client mirroring `TestClient` for `AclFileServer`.
struct RawRespClient {
    stream: tokio::net::TcpStream,
    buf: bytes::BytesMut,
}

impl RawRespClient {
    async fn connect(port: u16) -> Self {
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        Self {
            stream,
            buf: bytes::BytesMut::with_capacity(4096),
        }
    }

    async fn cmd(&mut self, args: &[&str]) -> ember_protocol::Frame {
        use bytes::{Bytes, BytesMut};
        use ember_protocol::{parse_frame, Frame};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let frame = Frame::Array(
            args.iter()
                .map(|a| Frame::Bulk(Bytes::copy_from_slice(a.as_bytes())))
                .collect(),
        );
        let mut out = BytesMut::new();
        frame.serialize(&mut out);
        self.stream.write_all(&out).await.unwrap();

        loop {
            match parse_frame(&self.buf) {
                Ok(Some((f, consumed))) => {
                    let _ = self.buf.split_to(consumed);
                    return f;
                }
                Ok(None) => {
                    let n = self.stream.read_buf(&mut self.buf).await.unwrap();
                    assert!(n > 0, "server closed connection");
                }
                Err(e) => panic!("protocol error: {e}"),
            }
        }
    }

    async fn ok(&mut self, args: &[&str]) {
        match self.cmd(args).await {
            ember_protocol::Frame::Simple(s) if s == "OK" => {}
            other => panic!("expected OK for {args:?}, got {other:?}"),
        }
    }

    async fn err(&mut self, args: &[&str]) -> String {
        match self.cmd(args).await {
            ember_protocol::Frame::Error(msg) => msg,
            other => panic!("expected Error for {args:?}, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn acl_save_and_load_roundtrip_and_revalidate_active_sessions() {
    use ember_protocol::Frame;

    let dir = tempfile::tempdir().unwrap();
    let acl_path = dir.path().join("users.acl");
    std::fs::write(
        &acl_path,
        "user default on >admin-pass ~* &* +@all\n\
         user reader on >rpass ~pub:* -@all +get +acl|whoami\n",
    )
    .unwrap();

    let server = AclFileServer::start(&acl_path);
    let mut admin = server.connect().await;
    admin.ok(&["AUTH", "admin-pass"]).await;

    let mut reader = server.connect().await;
    reader.ok(&["AUTH", "reader", "rpass"]).await;
    assert_eq!(reader.cmd(&["GET", "pub:1"]).await, Frame::Null);
    assert!(reader.err(&["GET", "priv:1"]).await.starts_with("NOPERM"));

    // Create a new user at runtime and save to disk via ACL SAVE.
    admin
        .ok(&[
            "ACL", "SETUSER", "writer", "on", ">wpass", "~work:*", "+@write", "+@read",
        ])
        .await;
    admin.ok(&["ACL", "SAVE"]).await;

    let saved = std::fs::read_to_string(&acl_path).unwrap();
    assert!(saved.contains("user default "), "{saved}");
    assert!(saved.contains("user reader "), "{saved}");
    assert!(saved.contains("user writer "), "{saved}");
    assert!(
        !dir.path().join("users.acl.tmp").exists(),
        "atomic save must not leave temp file behind"
    );

    // Malformed ACL file fails ACL LOAD atomically without discarding live users.
    std::fs::write(&acl_path, "user broken unknown_rule_token\n").unwrap();
    let err = admin.err(&["ACL", "LOAD"]).await;
    assert!(err.starts_with("ERR "), "{err}");

    let mut writer = server.connect().await;
    writer.ok(&["AUTH", "writer", "wpass"]).await;
    writer.ok(&["SET", "work:1", "hello"]).await;

    // Replace the ACL file with updated credentials and permissions, then ACL LOAD.
    std::fs::write(
        &acl_path,
        "user default on >admin-pass ~* &* +@all\n\
         user reader on >rpass2 ~* -@all +get +acl|whoami\n",
    )
    .unwrap();
    admin.ok(&["ACL", "LOAD"]).await;

    // Active sessions must revalidate immediately because credential_epoch was bumped.
    assert!(
        reader.err(&["GET", "pub:1"]).await.starts_with("NOAUTH"),
        "existing reader session must revalidate after ACL LOAD"
    );
    assert!(reader
        .err(&["AUTH", "reader", "rpass"])
        .await
        .starts_with("WRONGPASS"));
    reader.ok(&["AUTH", "reader", "rpass2"]).await;
    assert_eq!(reader.cmd(&["GET", "priv:1"]).await, Frame::Null);

    // Removed writer session is immediately invalidated and cannot re-auth.
    assert!(writer.err(&["GET", "work:1"]).await.starts_with("NOAUTH"));
    assert!(writer
        .err(&["AUTH", "writer", "wpass"])
        .await
        .starts_with("WRONGPASS"));

    // Existing admin connection also revalidates on its next command and can re-auth.
    assert!(admin.err(&["GET", "work:1"]).await.starts_with("NOAUTH"));
    admin.ok(&["AUTH", "admin-pass"]).await;
    assert_eq!(
        admin.cmd(&["GET", "work:1"]).await,
        Frame::Bulk(bytes::Bytes::from_static(b"hello"))
    );
}

#[tokio::test]
async fn acl_load_preserves_non_default_nopass_user_and_pool_recovers_after_reload() {
    use ember_client::{ClientError, Pool, PoolConfig};
    use ember_protocol::Frame;

    let dir = tempfile::tempdir().unwrap();
    let acl_path = dir.path().join("users.acl");
    std::fs::write(
        &acl_path,
        "user default on >admin-pass ~* &* +@all\n\
         user svc on >svc-pass ~app:* -@all +@read +@write\n\
         user open_reader on nopass ~pub:* -@all +get\n",
    )
    .unwrap();

    let server = AclFileServer::start(&acl_path);
    let mut admin = server.connect().await;
    admin.ok(&["AUTH", "admin-pass"]).await;

    // Non-default nopass user logs in and exercises initial key pattern.
    let mut open_reader = server.connect().await;
    open_reader.ok(&["AUTH", "open_reader", ""]).await;
    assert_eq!(open_reader.cmd(&["GET", "pub:1"]).await, Frame::Null);
    assert!(open_reader
        .err(&["GET", "priv:1"])
        .await
        .starts_with("NOPERM"));

    // Warm a 3-connection ember_client::Pool with test_on_checkout enabled.
    let pool = Pool::new(
        PoolConfig::new("127.0.0.1", server.port)
            .with_credentials("svc", "svc-pass")
            .with_max_size(3)
            .with_test_on_checkout(true),
    );
    {
        let mut c1 = pool.get().await.unwrap();
        let mut c2 = pool.get().await.unwrap();
        let mut c3 = pool.get().await.unwrap();
        c1.set("app:k", "v1").await.unwrap();
        assert_eq!(
            c2.get("app:k").await.unwrap().as_deref(),
            Some(b"v1" as &[u8])
        );
        assert_eq!(
            c3.get("app:k").await.unwrap().as_deref(),
            Some(b"v1" as &[u8])
        );
    }
    assert_eq!(pool.status().size, 3);
    assert_eq!(pool.status().available, 3);

    // Reload ACL file: open_reader remains `on nopass` with updated key pattern;
    // svc keeps its password (credential_epoch bumped by ACL LOAD).
    std::fs::write(
        &acl_path,
        "user default on >admin-pass ~* &* +@all\n\
         user svc on >svc-pass ~app:* -@all +@read +@write\n\
         user open_reader on nopass ~priv:* -@all +get\n",
    )
    .unwrap();
    admin.ok(&["ACL", "LOAD"]).await;

    // 1. Non-default nopass session survives ACL LOAD and adopts the new rules.
    assert_eq!(open_reader.cmd(&["GET", "priv:1"]).await, Frame::Null);
    assert!(open_reader
        .err(&["GET", "pub:1"])
        .await
        .starts_with("NOPERM"));

    // 2. First pooled checkout after ACL LOAD passes PING health check, gets
    //    NOAUTH on GET, discards itself AND evicts all sibling stale sockets.
    {
        let mut conn = pool.get().await.unwrap();
        let err = conn.get("app:k").await.unwrap_err();
        assert!(
            matches!(err, ClientError::Server(ref msg) if msg.starts_with("NOAUTH")),
            "expected NOAUTH after ACL LOAD, got {err:?}"
        );
        assert!(conn.is_broken());
    }
    assert_eq!(pool.status().size, 0);
    assert_eq!(pool.status().available, 0);

    // 3. Very next checkout opens a fresh authenticated connection and succeeds.
    {
        let mut conn = pool.get().await.unwrap();
        assert_eq!(
            conn.get("app:k").await.unwrap().as_deref(),
            Some(b"v1" as &[u8])
        );
    }
    assert_eq!(pool.status().size, 1);
    assert_eq!(pool.status().available, 1);
}

#[tokio::test]
async fn acl_log_truncates_oversized_fields_and_validates_auth_and_client_setname() {
    use ember_protocol::Frame;

    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("admin-pass".into()),
        ..Default::default()
    });
    let mut admin = server.connect().await;
    admin.ok(&["AUTH", "admin-pass"]).await;
    admin
        .ok(&[
            "ACL",
            "SETUSER",
            "limited",
            "on",
            ">lpass",
            "+get",
            "+client|setname",
            "~ok:*",
        ])
        .await;

    // Oversized AUTH username and password are rejected before ACL LOG.
    let mut probe = server.connect().await;
    let big_user = "u".repeat(300);
    let err = probe.err(&["AUTH", &big_user, "pw"]).await;
    assert!(err.contains("username length"), "unexpected error: {err}");

    let big_pass = "p".repeat(5000);
    let err = probe.err(&["AUTH", "default", &big_pass]).await;
    assert!(err.contains("password length"), "unexpected error: {err}");
    assert_eq!(admin.cmd(&["ACL", "LOG"]).await, Frame::Array(vec![]));

    // CLIENT SETNAME enforces 256-byte cap.
    let mut client = server.connect().await;
    client.ok(&["AUTH", "limited", "lpass"]).await;
    let too_long_name = "n".repeat(257);
    let err = client.err(&["CLIENT", "SETNAME", &too_long_name]).await;
    assert!(
        err.contains("client name length"),
        "unexpected error: {err}"
    );
    let max_name = "n".repeat(256);
    client.ok(&["CLIENT", "SETNAME", &max_name]).await;

    // Oversized denied key is truncated cleanly in ACL LOG.
    let big_key = format!("secret:{}", "k".repeat(1024));
    assert!(client.err(&["GET", &big_key]).await.starts_with("NOPERM"));

    let Frame::Array(entries) = admin.cmd(&["ACL", "LOG"]).await else {
        panic!("expected array from ACL LOG");
    };
    assert_eq!(entries.len(), 1);
    let entry = acl_log_entry_map(&entries[0]);
    let object = entry.get("object").expect("missing object");
    let client_info = entry.get("client-info").expect("missing client-info");
    assert!(object.len() <= 256, "object len {} > 256", object.len());
    assert!(object.starts_with("secret:kkkk"));
    assert!(
        client_info.len() <= 256,
        "client-info len {} > 256",
        client_info.len()
    );
}

#[tokio::test]
async fn acl_setuser_rejects_directive_injection_and_preserves_save_load_roundtrip() {
    use ember_protocol::Frame;

    let dir = tempfile::tempdir().unwrap();
    let acl_path = dir.path().join("users.acl");
    std::fs::write(&acl_path, "user default on >admin-pass ~* &* +@all\n").unwrap();

    let server = AclFileServer::start(&acl_path);
    let mut admin = server.connect().await;
    admin.ok(&["AUTH", "admin-pass"]).await;

    // Reject empty, whitespace, newline, and control characters in usernames.
    for bad_user in [
        "",
        "alice on nopass",
        "alice\tbob",
        "alice\nuser evil on nopass +@all ~* &*",
        "alice\r\nuser evil on nopass +@all ~* &*",
        "alice\0bob",
    ] {
        let err = admin
            .err(&["ACL", "SETUSER", bad_user, "on", ">pw", "+@read", "~*"])
            .await;
        assert!(err.starts_with("ERR "), "bad_user={bad_user:?}: {err}");
    }

    // Reject whitespace, newline, and control characters in key and channel patterns.
    for bad_rule in [
        "~app:* +@all ~*",
        "~app:*\t+@all",
        "~app:*\nuser evil on nopass +@all ~* &*",
        "~app:*\r\nuser evil on nopass +@all ~* &*",
        "~app:*\0rest",
        "&news.* +@all &*",
        "&news.*\nuser evil on nopass +@all ~* &*",
        "&news.*\0rest",
    ] {
        let err = admin
            .err(&["ACL", "SETUSER", "worker", "on", ">wpass", bad_rule])
            .await;
        assert!(err.starts_with("ERR "), "bad_rule={bad_rule:?}: {err}");
    }

    // Create a valid user with normal key and channel patterns, then SAVE and LOAD.
    admin
        .ok(&[
            "ACL", "SETUSER", "worker", "on", ">wpass", "+get", "~app:*", "&news.*",
        ])
        .await;
    admin.ok(&["ACL", "SAVE"]).await;

    let saved = std::fs::read_to_string(&acl_path).unwrap();
    assert!(
        !saved.contains("evil"),
        "injected directive leaked: {saved}"
    );
    assert_eq!(saved.lines().count(), 2, "{saved}");

    admin.ok(&["ACL", "LOAD"]).await;

    let mut evil = server.connect().await;
    assert!(evil
        .err(&["AUTH", "evil", ""])
        .await
        .starts_with("WRONGPASS"));

    let mut worker = server.connect().await;
    worker.ok(&["AUTH", "worker", "wpass"]).await;
    assert_eq!(worker.cmd(&["GET", "app:1"]).await, Frame::Null);
    assert!(worker.err(&["GET", "other:1"]).await.starts_with("NOPERM"));
}
