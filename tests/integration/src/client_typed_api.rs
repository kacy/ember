//! Integration tests for the typed ember-client API.
//!
//! Each test spins up a real server subprocess via `TestServer::start()` and
//! connects with the typed `Client`. These tests exercise the full stack —
//! TCP, RESP3 framing, command dispatch, and response decoding.

use std::time::Duration;

use ember_client::{
    Client, ClientError, GetExOption, ListDirection, ListInsertPosition, Pipeline, Pool, PoolConfig,
};

use crate::helpers::{ServerOptions, TestServer};

// Helper: connect a typed client to a freshly started server.
async fn connect() -> (TestServer, Client) {
    let server = TestServer::start();
    let client = Client::connect("127.0.0.1", server.port)
        .await
        .expect("connect failed");
    (server, client)
}

// --- string commands ---

#[tokio::test]
async fn get_set_roundtrip() {
    let (_server, mut client) = connect().await;
    client.set("greeting", "hello").await.unwrap();
    let val = client.get("greeting").await.unwrap();
    assert_eq!(val.as_deref(), Some(b"hello" as &[u8]));
}

#[tokio::test]
async fn get_missing_key_returns_none() {
    let (_server, mut client) = connect().await;
    let val = client.get("no_such_key").await.unwrap();
    assert!(val.is_none());
}

#[tokio::test]
async fn del_removes_keys_and_returns_count() {
    let (_server, mut client) = connect().await;
    client.set("k1", "a").await.unwrap();
    client.set("k2", "b").await.unwrap();
    let removed = client.del(&["k1", "k2", "k3"]).await.unwrap();
    assert_eq!(removed, 2); // k3 did not exist
    assert!(client.get("k1").await.unwrap().is_none());
}

#[tokio::test]
async fn incr_decr_sequencing() {
    let (_server, mut client) = connect().await;
    client.set("counter", "10").await.unwrap();
    assert_eq!(client.incr("counter").await.unwrap(), 11);
    assert_eq!(client.incrby("counter", 4).await.unwrap(), 15);
    assert_eq!(client.decr("counter").await.unwrap(), 14);
    assert_eq!(client.decrby("counter", 4).await.unwrap(), 10);
}

#[tokio::test]
async fn mget_with_missing_key() {
    let (_server, mut client) = connect().await;
    client.set("present", "yes").await.unwrap();
    let vals = client.mget(&["present", "absent"]).await.unwrap();
    assert_eq!(vals.len(), 2);
    assert_eq!(vals[0].as_deref(), Some(b"yes" as &[u8]));
    assert!(vals[1].is_none());
}

#[tokio::test]
async fn mset_then_mget() {
    let (_server, mut client) = connect().await;
    client
        .mset(&[("x", "1"), ("y", "2"), ("z", "3")])
        .await
        .unwrap();
    let vals = client.mget(&["x", "y", "z"]).await.unwrap();
    assert_eq!(vals[0].as_deref(), Some(b"1" as &[u8]));
    assert_eq!(vals[1].as_deref(), Some(b"2" as &[u8]));
    assert_eq!(vals[2].as_deref(), Some(b"3" as &[u8]));
}

#[tokio::test]
async fn getdel_removes_key() {
    let (_server, mut client) = connect().await;
    client.set("temp", "value").await.unwrap();
    let got = client.getdel("temp").await.unwrap();
    assert_eq!(got.as_deref(), Some(b"value" as &[u8]));
    assert!(client.get("temp").await.unwrap().is_none());
}

#[tokio::test]
async fn expire_and_ttl() {
    let (_server, mut client) = connect().await;
    client.set("expiring", "soon").await.unwrap();
    let set = client.expire("expiring", 60).await.unwrap();
    assert!(set);
    let ttl = client.ttl("expiring").await.unwrap();
    assert!(ttl > 0 && ttl <= 60);
}

// --- list commands ---

#[tokio::test]
async fn lpush_rpush_lrange() {
    let (_server, mut client) = connect().await;
    client.rpush("mylist", &["a", "b", "c"]).await.unwrap();
    let items = client.lrange("mylist", 0, -1).await.unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[0].as_ref(), b"a");
    assert_eq!(items[2].as_ref(), b"c");
}

#[tokio::test]
async fn lpop_rpop() {
    let (_server, mut client) = connect().await;
    client.rpush("q", &["first", "second"]).await.unwrap();
    let head = client.lpop("q").await.unwrap();
    let tail = client.rpop("q").await.unwrap();
    assert_eq!(head.as_deref(), Some(b"first" as &[u8]));
    assert_eq!(tail.as_deref(), Some(b"second" as &[u8]));
    assert!(client.lpop("q").await.unwrap().is_none());
}

// --- hash commands ---

#[tokio::test]
async fn hset_hgetall_roundtrip() {
    let (_server, mut client) = connect().await;
    let added = client
        .hset("user:1", &[("name", "alice"), ("age", "30")])
        .await
        .unwrap();
    assert_eq!(added, 2);

    let mut all = client.hgetall("user:1").await.unwrap();
    // order is not guaranteed — sort by field name for comparison
    all.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].0.as_ref(), b"age");
    assert_eq!(all[0].1.as_ref(), b"30");
    assert_eq!(all[1].0.as_ref(), b"name");
    assert_eq!(all[1].1.as_ref(), b"alice");
}

#[tokio::test]
async fn hget_missing_field() {
    let (_server, mut client) = connect().await;
    client.hset("h", &[("exists", "yes")]).await.unwrap();
    assert!(client.hget("h", "missing").await.unwrap().is_none());
}

// --- hincrby ---

#[tokio::test]
async fn hincrby_increments_and_returns_new_value() {
    let (_server, mut client) = connect().await;
    client.hset("counter", &[("hits", "10")]).await.unwrap();
    assert_eq!(client.hincrby("counter", "hits", 5).await.unwrap(), 15);
    assert_eq!(client.hincrby("counter", "hits", -3).await.unwrap(), 12);
    // field created on first call if missing
    assert_eq!(client.hincrby("counter", "new_field", 1).await.unwrap(), 1);
}

// --- sorted set commands ---

#[tokio::test]
async fn zadd_zrange_zscore() {
    let (_server, mut client) = connect().await;
    client
        .zadd("scores", &[(1.0, "alice"), (2.0, "bob"), (3.0, "carol")])
        .await
        .unwrap();

    let members = client.zrange("scores", 0, -1).await.unwrap();
    assert_eq!(members.len(), 3);
    assert_eq!(members[0].as_ref(), b"alice");

    let score = client.zscore("scores", "bob").await.unwrap();
    assert_eq!(score, Some(2.0));
}

#[tokio::test]
async fn zscore_missing_member_returns_none() {
    let (_server, mut client) = connect().await;
    client.zadd("zs", &[(1.0, "only")]).await.unwrap();
    let score = client.zscore("zs", "nobody").await.unwrap();
    assert!(score.is_none());
}

#[tokio::test]
async fn zrank_present_and_absent() {
    let (_server, mut client) = connect().await;
    client
        .zadd("ranking", &[(10.0, "a"), (20.0, "b")])
        .await
        .unwrap();
    assert_eq!(client.zrank("ranking", "a").await.unwrap(), Some(0));
    assert_eq!(client.zrank("ranking", "b").await.unwrap(), Some(1));
    assert!(client.zrank("ranking", "nobody").await.unwrap().is_none());
}

// --- pipeline ---

#[tokio::test]
async fn pipeline_multiple_gets() {
    let (_server, mut client) = connect().await;
    client.set("p1", "v1").await.unwrap();
    client.set("p2", "v2").await.unwrap();
    client.set("p3", "v3").await.unwrap();

    let frames = client
        .execute_pipeline(Pipeline::new().get("p1").get("p2").get("p3"))
        .await
        .unwrap();

    assert_eq!(frames.len(), 3);
}

#[tokio::test]
async fn pipeline_empty_returns_empty_vec() {
    let (_server, mut client) = connect().await;
    let frames = client.execute_pipeline(Pipeline::new()).await.unwrap();
    assert!(frames.is_empty());
}

#[tokio::test]
async fn pipeline_mixed_commands() {
    let (_server, mut client) = connect().await;

    let frames = client
        .execute_pipeline(
            Pipeline::new()
                .set("batch_key", "batch_value")
                .get("batch_key")
                .incr("batch_counter"),
        )
        .await
        .unwrap();

    assert_eq!(frames.len(), 3);
}

// --- strlen ---

#[tokio::test]
async fn strlen_existing_and_missing() {
    let (_server, mut client) = connect().await;
    client.set("slen", "hello").await.unwrap();
    assert_eq!(client.strlen("slen").await.unwrap(), 5);
    assert_eq!(client.strlen("nosuchkey").await.unwrap(), 0);
}

// --- incr_by_float ---

#[tokio::test]
async fn incr_by_float_positive_and_negative() {
    let (_server, mut client) = connect().await;
    client.set("flt", "10.5").await.unwrap();
    let v = client.incr_by_float("flt", 1.5).await.unwrap();
    assert!((v - 12.0).abs() < 1e-9);
    let v2 = client.incr_by_float("flt", -2.0).await.unwrap();
    assert!((v2 - 10.0).abs() < 1e-9);
}

// --- pexpire ---

#[tokio::test]
async fn pexpire_sets_ttl_in_millis() {
    let (_server, mut client) = connect().await;
    client.set("px_key", "v").await.unwrap();
    let set = client.pexpire("px_key", 60_000).await.unwrap();
    assert!(set);
    let pttl = client.pttl("px_key").await.unwrap();
    assert!(pttl > 0 && pttl <= 60_000);
}

// --- hmget ---

#[tokio::test]
async fn hmget_subset_and_missing() {
    let (_server, mut client) = connect().await;
    client
        .hset("hm", &[("a", "1"), ("b", "2"), ("c", "3")])
        .await
        .unwrap();
    let vals = client.hmget("hm", &["a", "c", "missing"]).await.unwrap();
    assert_eq!(vals.len(), 3);
    assert_eq!(vals[0].as_deref(), Some(b"1" as &[u8]));
    assert_eq!(vals[1].as_deref(), Some(b"3" as &[u8]));
    assert!(vals[2].is_none());
}

// --- key_type ---

#[tokio::test]
async fn key_type_returns_correct_types() {
    let (_server, mut client) = connect().await;
    client.set("str_key", "v").await.unwrap();
    assert_eq!(client.key_type("str_key").await.unwrap(), "string");

    client.rpush("lst_key", &["item"]).await.unwrap();
    assert_eq!(client.key_type("lst_key").await.unwrap(), "list");

    assert_eq!(client.key_type("no_such_key").await.unwrap(), "none");
}

// --- keys ---

#[tokio::test]
async fn keys_glob_returns_matching_keys() {
    let (_server, mut client) = connect().await;
    client.set("pfx:a", "1").await.unwrap();
    client.set("pfx:b", "2").await.unwrap();
    client.set("other", "3").await.unwrap();
    let mut matched = client.keys("pfx:*").await.unwrap();
    matched.sort();
    assert_eq!(matched.len(), 2);
    assert_eq!(matched[0].as_ref(), b"pfx:a");
    assert_eq!(matched[1].as_ref(), b"pfx:b");
}

// --- rename ---

#[tokio::test]
async fn rename_then_old_key_gone() {
    let (_server, mut client) = connect().await;
    // Keys must hash to the same shard; "rename_src" and "old_key" both land on shard 0.
    client.set("rename_src", "value").await.unwrap();
    client.rename("rename_src", "old_key").await.unwrap();
    assert!(client.get("rename_src").await.unwrap().is_none());
    assert_eq!(
        client.get("old_key").await.unwrap().as_deref(),
        Some(b"value" as &[u8])
    );
}

// --- scan ---

#[tokio::test]
async fn scan_full_iteration_collects_all_keys() {
    let (_server, mut client) = connect().await;
    let expected_keys = ["scan_a", "scan_b", "scan_c"];
    for k in &expected_keys {
        client.set(k, "v").await.unwrap();
    }

    let mut all_keys = Vec::new();
    let mut cursor = 0u64;
    loop {
        let page = client.scan(cursor, None, Some("scan_*")).await.unwrap();
        all_keys.extend(page.keys);
        cursor = page.cursor;
        if cursor == 0 {
            break;
        }
    }

    all_keys.sort();
    assert_eq!(all_keys.len(), 3);
    assert_eq!(all_keys[0].as_ref(), b"scan_a");
    assert_eq!(all_keys[2].as_ref(), b"scan_c");
}

// --- echo ---

#[tokio::test]
async fn echo_returns_same_bytes() {
    let (_server, mut client) = connect().await;
    let reply = client.echo("hello world").await.unwrap();
    assert_eq!(reply.as_ref(), b"hello world");
}

// --- unlink ---

#[tokio::test]
async fn unlink_returns_count_like_del() {
    let (_server, mut client) = connect().await;
    client.set("ul1", "v").await.unwrap();
    client.set("ul2", "v").await.unwrap();
    let removed = client.unlink(&["ul1", "ul2", "ul_missing"]).await.unwrap();
    assert_eq!(removed, 2);
    assert!(client.get("ul1").await.unwrap().is_none());
}

// --- info ---

#[tokio::test]
async fn info_returns_non_empty_string() {
    let (_server, mut client) = connect().await;
    let output = client.info(None).await.unwrap();
    assert!(!output.is_empty());
}

// --- bgsave ---

#[tokio::test]
async fn bgsave_returns_status_string() {
    let server = TestServer::start_with(ServerOptions {
        appendonly: true,
        ..Default::default()
    });
    let mut client = Client::connect("127.0.0.1", server.port)
        .await
        .expect("connect failed");
    let status = client.bgsave().await.unwrap();
    assert!(!status.is_empty());
}

#[tokio::test]
async fn bgsave_without_a_data_dir_is_an_error() {
    let (_server, mut client) = connect().await;
    assert!(client.bgsave().await.is_err());
}

// --- slowlog ---

#[tokio::test]
async fn slowlog_len_is_non_negative() {
    let (_server, mut client) = connect().await;
    let len = client.slowlog_len().await.unwrap();
    assert!(len >= 0);
}

#[tokio::test]
async fn slowlog_reset_clears_log() {
    let (_server, mut client) = connect().await;
    client.slowlog_reset().await.unwrap();
    assert_eq!(client.slowlog_len().await.unwrap(), 0);
}

// --- pub/sub (request-response) ---

#[tokio::test]
async fn publish_to_channel_with_no_subscribers_returns_zero() {
    let (_server, mut client) = connect().await;
    let count = client.publish("unsubscribed_channel", "msg").await.unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn pubsub_channels_with_pattern_and_none() {
    let (_server, mut client) = connect().await;
    // no subscribers active — both should return empty
    let with_pat = client.pubsub_channels(Some("*")).await.unwrap();
    let all = client.pubsub_channels(None).await.unwrap();
    assert!(with_pat.is_empty());
    assert!(all.is_empty());
}

#[tokio::test]
async fn pubsub_numsub_empty_channels() {
    let (_server, mut client) = connect().await;
    let pairs = client.pubsub_numsub(&["no_one_here"]).await.unwrap();
    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0].0.as_ref(), b"no_one_here");
    assert_eq!(pairs[0].1, 0);
}

#[tokio::test]
async fn pubsub_numpat_is_zero_before_subscriptions() {
    let (_server, mut client) = connect().await;
    let n = client.pubsub_numpat().await.unwrap();
    assert_eq!(n, 0);
}

// --- subscriber ---

#[tokio::test]
async fn subscriber_recv_message() {
    let server = crate::helpers::TestServer::start();
    let sub_conn = Client::connect("127.0.0.1", server.port)
        .await
        .expect("connect failed");
    let mut publisher = Client::connect("127.0.0.1", server.port)
        .await
        .expect("connect failed");

    let mut sub = sub_conn.subscribe(&["typed_events"]).await.unwrap();
    publisher.publish("typed_events", "hello").await.unwrap();

    let msg = sub.recv().await.unwrap();
    assert_eq!(msg.channel.as_ref(), b"typed_events");
    assert_eq!(msg.data.as_ref(), b"hello");
    assert!(msg.pattern.is_none());
}

#[tokio::test]
async fn subscriber_multiple_channels_correct_message() {
    let server = crate::helpers::TestServer::start();
    let sub_conn = Client::connect("127.0.0.1", server.port)
        .await
        .expect("connect failed");
    let mut publisher = Client::connect("127.0.0.1", server.port)
        .await
        .expect("connect failed");

    let mut sub = sub_conn.subscribe(&["ch_a", "ch_b"]).await.unwrap();
    publisher.publish("ch_b", "payload").await.unwrap();

    let msg = sub.recv().await.unwrap();
    assert_eq!(msg.channel.as_ref(), b"ch_b");
    assert_eq!(msg.data.as_ref(), b"payload");
}

#[tokio::test]
async fn psubscriber_pattern_match() {
    let server = crate::helpers::TestServer::start();
    let sub_conn = Client::connect("127.0.0.1", server.port)
        .await
        .expect("connect failed");
    let mut publisher = Client::connect("127.0.0.1", server.port)
        .await
        .expect("connect failed");

    let mut sub = sub_conn.psubscribe(&["typed:*"]).await.unwrap();
    publisher.publish("typed:update", "data").await.unwrap();

    let msg = sub.recv().await.unwrap();
    assert_eq!(msg.channel.as_ref(), b"typed:update");
    assert_eq!(msg.data.as_ref(), b"data");
    assert_eq!(msg.pattern.as_deref(), Some(b"typed:*" as &[u8]));
}

// --- error surfacing ---

#[tokio::test]
async fn wrongtype_error_surfaces_as_server_error() {
    let (_server, mut client) = connect().await;

    // Store a list then try to GET it — server returns WRONGTYPE
    client.rpush("mylist", &["item"]).await.unwrap();

    let err = client.get("mylist").await.unwrap_err();
    assert!(
        matches!(err, ClientError::Server(_)),
        "expected Server error, got {err:?}"
    );
}

// --- connection handling ---

#[tokio::test]
async fn replies_larger_than_64_kib_are_read() {
    let (_server, mut client) = connect().await;
    let value = vec![b'x'; 1024 * 1024];
    client.set("big", &value[..]).await.unwrap();
    let got = client.get("big").await.unwrap();
    assert_eq!(got.as_deref(), Some(&value[..]));
    // the connection is still usable afterwards
    client.set("small", "v").await.unwrap();
    assert_eq!(
        client.get("small").await.unwrap().as_deref(),
        Some(b"v" as &[u8])
    );
}

#[tokio::test]
async fn a_malformed_reply_breaks_the_connection() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // a server that answers every command with bytes that aren't RESP
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 1024];
        while sock.read(&mut buf).await.unwrap_or(0) > 0 {
            let _ = sock.write_all(b"?not resp\r\n").await;
        }
    });

    let mut client = Client::connect("127.0.0.1", port).await.unwrap();
    assert!(matches!(
        client.send(&["PING"]).await,
        Err(ClientError::Protocol(_))
    ));
    assert!(client.is_broken());
    // later commands fail instead of reading what's left of the bad reply
    assert!(matches!(
        client.send(&["PING"]).await,
        Err(ClientError::Disconnected)
    ));
}

#[tokio::test]
async fn a_message_during_subscribe_is_kept_and_unsubscribe_all_returns_the_client() {
    let (server, mut publisher) = connect().await;
    let conn = Client::connect("127.0.0.1", server.port).await.unwrap();
    let mut sub = conn.subscribe(&["a"]).await.unwrap();

    // the message reaches the subscriber's socket before the confirmation
    // of the next SUBSCRIBE
    assert_eq!(publisher.publish("a", "first").await.unwrap(), 1);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    sub.subscribe(&["b"]).await.unwrap();
    let msg = tokio::time::timeout(std::time::Duration::from_secs(2), sub.recv())
        .await
        .expect("the message was lost")
        .unwrap();
    assert_eq!(&msg.data[..], b"first");

    let mut client = sub.into_client().await.unwrap();
    client.ping().await.unwrap();
}

// --- newly added typed command parity ---

#[tokio::test]
async fn string_parity_set_nx_xx_px_getex_and_ranges() {
    let (_server, mut client) = connect().await;

    assert!(client.set_nx("nx_key", "first").await.unwrap());
    assert!(!client.set_nx("nx_key", "second").await.unwrap());
    assert_eq!(
        client.get("nx_key").await.unwrap().as_deref(),
        Some(b"first" as &[u8])
    );

    assert!(!client.set_xx("missing_xx", "v").await.unwrap());
    assert!(client.set_xx("nx_key", "updated").await.unwrap());
    assert_eq!(
        client.get("nx_key").await.unwrap().as_deref(),
        Some(b"updated" as &[u8])
    );

    client.set_px("px_only", "ephemeral", 30_000).await.unwrap();
    let pttl = client.pttl("px_only").await.unwrap();
    assert!(pttl > 0 && pttl <= 30_000);

    // GETEX sets expiry, then PERSIST clears it.
    let val = client
        .getex("nx_key", Some(GetExOption::Ex(60)))
        .await
        .unwrap();
    assert_eq!(val.as_deref(), Some(b"updated" as &[u8]));
    assert!(client.ttl("nx_key").await.unwrap() > 0);
    let _ = client
        .getex("nx_key", Some(GetExOption::Persist))
        .await
        .unwrap();
    assert_eq!(client.ttl("nx_key").await.unwrap(), -1);

    // GETRANGE / SETRANGE
    client.set("msg", "hello world").await.unwrap();
    assert_eq!(
        client.getrange("msg", 0, 4).await.unwrap().as_ref(),
        b"hello"
    );
    let new_len = client.setrange("msg", 6, "ember").await.unwrap();
    assert_eq!(new_len, 11);
    assert_eq!(
        client.get("msg").await.unwrap().as_deref(),
        Some(b"hello ember" as &[u8])
    );
}

#[tokio::test]
async fn keyspace_parity_copy_touch_randomkey_memory_and_encoding() {
    let server = TestServer::start_with(ServerOptions {
        shards: Some(1),
        ..Default::default()
    });
    let mut client = Client::connect("127.0.0.1", server.port).await.unwrap();

    assert!(client.randomkey().await.unwrap().is_none());

    client.set("src_key", "payload").await.unwrap();
    assert!(client.copy("src_key", "dst_key", false).await.unwrap());
    assert!(!client.copy("src_key", "dst_key", false).await.unwrap());
    client.set("src_key", "updated").await.unwrap();
    assert!(client.copy("src_key", "dst_key", true).await.unwrap());
    assert_eq!(
        client.get("dst_key").await.unwrap().as_deref(),
        Some(b"updated" as &[u8])
    );

    assert_eq!(
        client
            .touch(&["src_key", "dst_key", "missing"])
            .await
            .unwrap(),
        2
    );
    assert!(client.randomkey().await.unwrap().is_some());
    assert!(client.memory_usage("src_key").await.unwrap().is_some());
    assert!(client.memory_usage("missing").await.unwrap().is_none());
    assert!(client.object_encoding("src_key").await.unwrap().is_some());
    assert!(client.object_encoding("missing").await.unwrap().is_none());
}

#[tokio::test]
async fn hash_parity_hincrbyfloat_and_hscan() {
    let (_server, mut client) = connect().await;
    client
        .hset("metrics", &[("lat", "1.5"), ("cpu", "2.0"), ("mem", "3.0")])
        .await
        .unwrap();

    let updated = client.hincrbyfloat("metrics", "lat", 0.25).await.unwrap();
    assert!((updated - 1.75).abs() < 1e-9);
    assert_eq!(client.hlen("metrics").await.unwrap(), 3);
    assert!(client.hexists("metrics", "cpu").await.unwrap());

    let mut collected = Vec::new();
    let mut cursor = 0u64;
    loop {
        let page = client
            .hscan("metrics", cursor, Some(2), None)
            .await
            .unwrap();
        collected.extend(page.fields);
        cursor = page.cursor;
        if cursor == 0 {
            break;
        }
    }
    collected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(collected.len(), 3);
    assert_eq!(collected[0].0.as_ref(), b"cpu");
    assert_eq!(collected[1].0.as_ref(), b"lat");
    assert_eq!(collected[2].0.as_ref(), b"mem");
}

#[tokio::test]
async fn list_parity_index_set_trim_rem_pos_insert_move_and_pop_count() {
    let (_server, mut client) = connect().await;
    client
        .rpush("items", &["a", "b", "c", "b", "d"])
        .await
        .unwrap();

    assert_eq!(
        client.lindex("items", 2).await.unwrap().as_deref(),
        Some(b"c" as &[u8])
    );
    assert_eq!(client.lpos("items", "b").await.unwrap(), Some(1));

    client.lset("items", 2, "C").await.unwrap();
    assert_eq!(
        client.lindex("items", 2).await.unwrap().as_deref(),
        Some(b"C" as &[u8])
    );

    let len = client
        .linsert("items", ListInsertPosition::Before, "C", "B2")
        .await
        .unwrap();
    assert_eq!(len, 6);

    assert_eq!(client.lrem("items", 1, "b").await.unwrap(), 1);
    client.ltrim("items", 0, 3).await.unwrap();
    assert_eq!(client.llen("items").await.unwrap(), 4);

    let moved = client
        .lmove(
            "items",
            "dest_items",
            ListDirection::Right,
            ListDirection::Left,
        )
        .await
        .unwrap();
    assert!(moved.is_some());
    assert_eq!(client.llen("dest_items").await.unwrap(), 1);

    let popped_l = client.lpop_count("items", 2).await.unwrap();
    assert_eq!(popped_l.len(), 2);
    let popped_r = client.rpop_count("items", 5).await.unwrap();
    assert_eq!(popped_r.len(), 1);
}

#[tokio::test]
async fn set_parity_ops_store_pop_rand_mismember_and_sscan() {
    let (_server, mut client) = connect().await;
    client.sadd("s1", &["a", "b", "c"]).await.unwrap();
    client.sadd("s2", &["b", "c", "d"]).await.unwrap();

    assert_eq!(
        client.smismember("s1", &["a", "z", "c"]).await.unwrap(),
        vec![true, false, true]
    );

    let mut union = client.sunion(&["s1", "s2"]).await.unwrap();
    union.sort();
    assert_eq!(union.len(), 4);

    let mut inter = client.sinter(&["s1", "s2"]).await.unwrap();
    inter.sort();
    assert_eq!(inter.len(), 2);

    let diff = client.sdiff(&["s1", "s2"]).await.unwrap();
    assert_eq!(diff.len(), 1);
    assert_eq!(diff[0].as_ref(), b"a");

    assert_eq!(client.sunionstore("su", &["s1", "s2"]).await.unwrap(), 4);
    assert_eq!(client.sinterstore("si", &["s1", "s2"]).await.unwrap(), 2);
    assert_eq!(client.sdiffstore("sd", &["s1", "s2"]).await.unwrap(), 1);

    let sample = client.srandmember("s1", Some(2)).await.unwrap();
    assert_eq!(sample.len(), 2);

    let mut scanned = Vec::new();
    let mut cursor = 0u64;
    loop {
        let page = client.sscan("s1", cursor, Some(2), None).await.unwrap();
        scanned.extend(page.members);
        cursor = page.cursor;
        if cursor == 0 {
            break;
        }
    }
    scanned.sort();
    assert_eq!(scanned.len(), 3);

    let popped = client.spop("s1", Some(2)).await.unwrap();
    assert_eq!(popped.len(), 2);
    assert_eq!(client.scard("s1").await.unwrap(), 1);
}

#[tokio::test]
async fn sorted_set_parity_reverse_score_ranges_pop_incr_and_zscan() {
    let (_server, mut client) = connect().await;
    client
        .zadd(
            "lb",
            &[
                (10.0, "alice"),
                (20.0, "bob"),
                (30.0, "carol"),
                (40.0, "dave"),
            ],
        )
        .await
        .unwrap();

    assert_eq!(client.zrevrank("lb", "dave").await.unwrap(), Some(0));
    assert_eq!(client.zrevrank("lb", "alice").await.unwrap(), Some(3));
    assert_eq!(client.zrevrank("lb", "nobody").await.unwrap(), None);

    let rev = client.zrevrange("lb", 0, 1).await.unwrap();
    assert_eq!(rev[0].as_ref(), b"dave");
    assert_eq!(rev[1].as_ref(), b"carol");

    let rev_scored = client.zrevrange_withscores("lb", 0, 1).await.unwrap();
    assert_eq!(rev_scored[0].1, 40.0);
    assert_eq!(rev_scored[1].1, 30.0);

    assert_eq!(client.zcount("lb", "15", "35").await.unwrap(), 2);
    let new_score = client.zincrby("lb", 5.5, "alice").await.unwrap();
    assert!((new_score - 15.5).abs() < 1e-9);

    let by_score = client.zrangebyscore("lb", "15", "30").await.unwrap();
    assert_eq!(by_score.len(), 3);
    let by_score_s = client
        .zrangebyscore_withscores("lb", "20", "30")
        .await
        .unwrap();
    assert_eq!(by_score_s.len(), 2);

    let rev_by_score = client.zrevrangebyscore("lb", "40", "25").await.unwrap();
    assert_eq!(rev_by_score[0].as_ref(), b"dave");
    assert_eq!(rev_by_score[1].as_ref(), b"carol");
    let rev_by_score_s = client
        .zrevrangebyscore_withscores("lb", "40", "30")
        .await
        .unwrap();
    assert_eq!(rev_by_score_s.len(), 2);

    let mut scanned = Vec::new();
    let mut cursor = 0u64;
    loop {
        let page = client.zscan("lb", cursor, Some(2), None).await.unwrap();
        scanned.extend(page.members);
        cursor = page.cursor;
        if cursor == 0 {
            break;
        }
    }
    assert_eq!(scanned.len(), 4);

    let popped_min = client.zpopmin("lb", Some(1)).await.unwrap();
    assert_eq!(popped_min.len(), 1);
    assert_eq!(popped_min[0].0.as_ref(), b"alice");
    let popped_max = client.zpopmax("lb", Some(1)).await.unwrap();
    assert_eq!(popped_max.len(), 1);
    assert_eq!(popped_max[0].0.as_ref(), b"dave");
}

#[tokio::test]
async fn server_acl_client_and_config_typed_methods() {
    let (_server, mut client) = connect().await;

    assert_eq!(client.acl_whoami().await.unwrap(), "default");
    assert!(client
        .acl_list()
        .await
        .unwrap()
        .iter()
        .any(|line| line.starts_with("user default ")));
    assert!(client
        .acl_users()
        .await
        .unwrap()
        .iter()
        .any(|u| u == "default"));

    let id = client.client_id().await.unwrap();
    assert!(id > 0);
    assert_eq!(client.client_getname().await.unwrap(), None);
    client.client_setname("typed-test").await.unwrap();
    assert_eq!(
        client.client_getname().await.unwrap().as_deref(),
        Some("typed-test")
    );

    let (secs, micros) = client.time().await.unwrap();
    assert!(secs > 1_600_000_000);
    assert!(micros < 1_000_000);
    assert!(client.lastsave().await.unwrap() >= 0);

    client
        .config_set("slowlog-log-slower-than", "5000")
        .await
        .unwrap();
    let cfg = client.config_get("slowlog-log-slower-than").await.unwrap();
    assert_eq!(
        cfg,
        vec![("slowlog-log-slower-than".to_string(), "5000".to_string())]
    );

    client.set("to_flush", "1").await.unwrap();
    assert_eq!(client.dbsize().await.unwrap(), 1);
    client.flushall().await.unwrap();
    assert_eq!(client.dbsize().await.unwrap(), 0);
}

#[tokio::test]
async fn extended_pipeline_roundtrip() {
    let (_server, mut client) = connect().await;
    let frames = client
        .execute_pipeline(
            Pipeline::new()
                .set_ex("pk", "hello", 60)
                .append("pk", " world")
                .get("pk")
                .persist("pk")
                .hset("ph", &[("f", "1")])
                .hgetall("ph")
                .sadd("ps", &["m1", "m2"])
                .smembers("ps")
                .zadd("pz", &[(1.0, "a"), (2.0, "b")])
                .zrevrange("pz", 0, -1)
                .dbsize(),
        )
        .await
        .unwrap();

    assert_eq!(frames.len(), 11);
    assert_eq!(frames[1], ember_client::Frame::Integer(11));
    assert_eq!(
        frames[2],
        ember_client::Frame::Bulk(bytes::Bytes::from_static(b"hello world"))
    );
    assert_eq!(frames[3], ember_client::Frame::Integer(1));
}

// --- async connection pool ---

#[tokio::test]
async fn pool_handles_20_concurrent_tasks_with_max_size_4() {
    let server = TestServer::start();
    let pool = Pool::new(
        PoolConfig::new("127.0.0.1", server.port)
            .with_max_size(4)
            .with_acquire_timeout(Duration::from_secs(5)),
    );

    let mut handles = Vec::new();
    for task_id in 0..20usize {
        let pool = pool.clone();
        handles.push(tokio::spawn(async move {
            for iter in 0..5usize {
                let mut conn = pool.get().await.expect("pool get failed");
                let key = format!("pool:t{task_id}:i{iter}");
                let val = format!("v{task_id}:{iter}");
                conn.set(&key, &val).await.unwrap();
                let got = conn.get(&key).await.unwrap();
                assert_eq!(got.as_deref(), Some(val.as_bytes()));
                conn.incr("pool:total_ops").await.unwrap();
                assert!(pool.status().size <= 4);
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    let status = pool.status();
    assert_eq!(status.max_size, 4);
    assert!(status.size >= 1 && status.size <= 4);
    assert_eq!(status.available, status.size);

    let mut conn = pool.get().await.unwrap();
    let total = conn.get("pool:total_ops").await.unwrap();
    assert_eq!(total.as_deref(), Some(b"100" as &[u8]));
}

#[tokio::test]
async fn pool_acquire_timeout_under_exhaustion() {
    let server = TestServer::start();
    let pool = Pool::new(
        PoolConfig::new("127.0.0.1", server.port)
            .with_max_size(2)
            .with_acquire_timeout(Duration::from_millis(80)),
    );

    let mut c1 = pool.get().await.unwrap();
    let mut c2 = pool.get().await.unwrap();
    c1.ping().await.unwrap();
    c2.ping().await.unwrap();
    assert_eq!(pool.status().size, 2);
    assert_eq!(pool.status().available, 0);

    let err = pool.get().await.unwrap_err();
    assert!(
        matches!(err, ClientError::Timeout),
        "expected Timeout under pool exhaustion, got {err:?}"
    );

    drop(c1);
    let mut c3 = pool.get().await.unwrap();
    c3.ping().await.unwrap();
}

#[tokio::test]
async fn pool_recovers_after_connection_drop_and_server_idle_close() {
    let server = TestServer::start_with(ServerOptions {
        idle_timeout_secs: Some(1),
        ..Default::default()
    });
    let pool = Pool::new(
        PoolConfig::new("127.0.0.1", server.port)
            .with_max_size(2)
            .with_test_on_checkout(true),
    );

    // 1. Explicitly disconnect a checked-out connection -> discarded on drop.
    {
        let mut conn = pool.get().await.unwrap();
        conn.set("before_drop", "ok").await.unwrap();
        conn.disconnect().await;
        assert!(conn.is_broken());
    }
    assert_eq!(pool.status().size, 0);

    // 2. Pool transparently opens a fresh connection.
    {
        let mut conn = pool.get().await.unwrap();
        assert_eq!(
            conn.get("before_drop").await.unwrap().as_deref(),
            Some(b"ok" as &[u8])
        );
    }
    assert_eq!(pool.status().available, 1);

    // 3. Wait for the server's 1s idle timeout to close the idle socket;
    //    test_on_checkout detects the dead socket and reconnects transparently.
    tokio::time::sleep(Duration::from_millis(1400)).await;
    let mut conn = pool.get().await.unwrap();
    conn.set("after_idle_drop", "recovered").await.unwrap();
    assert_eq!(
        conn.get("after_idle_drop").await.unwrap().as_deref(),
        Some(b"recovered" as &[u8])
    );
}

#[tokio::test]
async fn pool_authenticates_against_password_protected_server() {
    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("pool-secret".into()),
        ..Default::default()
    });
    let pool = Pool::new(
        PoolConfig::new("127.0.0.1", server.port)
            .with_password("pool-secret")
            .with_max_size(2),
    );

    let mut conn = pool.get().await.unwrap();
    conn.set("auth_key", "yes").await.unwrap();
    assert_eq!(
        conn.get("auth_key").await.unwrap().as_deref(),
        Some(b"yes" as &[u8])
    );
}

// --- hyperloglog ---

#[tokio::test]
async fn hyperloglog_typed_and_pipeline_roundtrip() {
    let (_server, mut client) = connect().await;

    assert!(client.pfadd("hll:a", &["e1", "e2", "e3"]).await.unwrap());
    assert!(!client.pfadd("hll:a", &["e1", "e2"]).await.unwrap());
    assert_eq!(client.pfcount(&["hll:a"]).await.unwrap(), 3);

    // Empty PFADD creates an empty HyperLogLog if the key does not exist.
    assert!(client.pfadd::<&str>("hll:empty", &[]).await.unwrap());
    assert_eq!(client.pfcount(&["hll:empty"]).await.unwrap(), 0);

    // Multi-key PFCOUNT and PFMERGE.
    assert!(client.pfadd("hll:b", &["e3", "e4", "e5"]).await.unwrap());
    assert_eq!(client.pfcount(&["hll:a", "hll:b"]).await.unwrap(), 5);

    client
        .pfmerge("hll:merged", &["hll:a", "hll:b"])
        .await
        .unwrap();
    assert_eq!(client.pfcount(&["hll:merged"]).await.unwrap(), 5);

    // Pipeline HyperLogLog commands.
    let frames = client
        .execute_pipeline(
            Pipeline::new()
                .pfadd("hll:pipe1", &["x", "y"])
                .pfadd("hll:pipe2", &["y", "z"])
                .pfmerge("hll:pipe_merged", &["hll:pipe1", "hll:pipe2"])
                .pfcount(&["hll:pipe_merged"]),
        )
        .await
        .unwrap();
    assert_eq!(frames.len(), 4);
    assert_eq!(frames[0], ember_client::Frame::Integer(1));
    assert_eq!(frames[1], ember_client::Frame::Integer(1));
    assert_eq!(frames[2], ember_client::Frame::Simple("OK".into()));
    assert_eq!(frames[3], ember_client::Frame::Integer(3));
}
