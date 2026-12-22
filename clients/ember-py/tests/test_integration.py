"""Live-server end-to-end integration tests for the ember Python client.

Skipped cleanly unless EMBER_TEST_ADDR is set (e.g. 127.0.0.1:6380).
"""

from __future__ import annotations

import os
import threading
import time
import unittest

import grpc

from ember import EmberClient, EmberError, EmberPool, PipelineError, WrongTypeError
from ember.proto.ember.v1 import ember_pb2

TEST_ADDR = os.environ.get("EMBER_TEST_ADDR", "")


@unittest.skipUnless(TEST_ADDR, "EMBER_TEST_ADDR not set")
class TestLiveServerIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.client = EmberClient(TEST_ADDR)
        self.client.flushdb()

    def tearDown(self) -> None:
        self.client.close()

    def test_strings_and_keys(self) -> None:
        c = self.client
        self.assertTrue(c.set("py:s:k1", b"hello", ex=60))
        self.assertFalse(c.set("py:s:k1", b"nope", nx=True))
        self.assertEqual(c.get("py:s:k1"), b"hello")
        self.assertGreater(c.ttl("py:s:k1"), 0)
        self.assertGreater(c.pttl("py:s:k1"), 0)
        self.assertTrue(c.persist("py:s:k1"))
        self.assertEqual(c.ttl("py:s:k1"), -1)

        c.mset({"py:s:a": b"alpha", "{py:s}:b": b"beta"})
        self.assertEqual(
            c.mget("py:s:a", "py:s:missing", "{py:s}:b"),
            [b"alpha", None, b"beta"],
        )
        self.assertEqual(c.append("py:s:a", b"!"), 6)
        self.assertEqual(c.strlen("py:s:a"), 6)
        self.assertEqual(c.getrange("py:s:a", 0, 2), b"alp")
        self.assertEqual(c.setrange("py:s:a", 5, b"?"), 6)
        self.assertEqual(c.getset("py:s:a", b"gamma"), b"alpha?")
        self.assertEqual(c.getex("py:s:a", ex=30), b"gamma")
        self.assertEqual(c.getdel("py:s:a"), b"gamma")
        self.assertIsNone(c.get("py:s:a"))

        self.assertEqual(c.incr("py:s:cnt"), 1)
        self.assertEqual(c.incr_by("py:s:cnt", 9), 10)
        self.assertEqual(c.decr("py:s:cnt"), 9)
        self.assertEqual(c.decr_by("py:s:cnt", 4), 5)
        self.assertAlmostEqual(c.incr_by_float("py:s:cnt", 2.5), 7.5)

        self.assertEqual(c.exists("py:s:k1", "{py:s}:b", "py:s:nope"), 2)
        self.assertEqual(c.type("py:s:k1"), "string")
        self.assertTrue(c.copy("{py:s}:b", "{py:s}:b2"))
        c.rename("{py:s}:b2", "{py:s}:b3")
        self.assertEqual(c.touch("py:s:k1", "{py:s}:b3"), 2)
        self.assertIsNotNone(c.randomkey())

        found: set[str] = set()
        cursor = 0
        while True:
            cursor, keys = c.scan(cursor, pattern="*py:s*", count=10)
            found.update(keys)
            if cursor == 0:
                break
        self.assertIn("py:s:k1", found)
        self.assertIn("{py:s}:b3", found)
        self.assertEqual(c.delete("{py:s}:b3", "py:s:missing"), 1)

    def test_lists_hashes_sets_zsets_bitmaps(self) -> None:
        c = self.client

        # Lists
        self.assertEqual(c.lpush("{py:l}:1", b"b", b"a"), 2)
        self.assertEqual(c.rpush("{py:l}:1", b"c"), 3)
        self.assertEqual(c.lrange("{py:l}:1", 0, -1), [b"a", b"b", b"c"])
        self.assertEqual(c.lindex("{py:l}:1", 1), b"b")
        self.assertEqual(c.lpos("{py:l}:1", b"b"), 1)
        self.assertEqual(c.rpop("{py:l}:1"), b"c")
        self.assertEqual(c.lmove("{py:l}:1", "{py:l}:2", True, False), b"a")

        # Hashes
        self.assertEqual(c.hset("py:h", {"name": b"alice", "score": b"10"}), 2)
        self.assertEqual(c.hincrby("py:h", "score", 5), 15)
        self.assertEqual(c.hgetall("py:h"), {"name": b"alice", "score": b"15"})
        self.assertTrue(c.hexists("py:h", "name"))
        self.assertEqual(c.hlen("py:h"), 2)
        self.assertEqual(c.hmget("py:h", "name", "missing"), [b"alice", None])
        _, hfields = c.hscan("py:h", 0, count=10)
        self.assertEqual(hfields, {"name": b"alice", "score": b"15"})

        # Sets
        self.assertEqual(c.sadd("py:set1", "a", "b", "c"), 3)
        self.assertEqual(c.sadd("py:set2", "b", "c", "d"), 3)
        self.assertEqual(c.smembers("py:set1"), {"a", "b", "c"})
        self.assertEqual(c.sinter("py:set1", "py:set2"), {"b", "c"})
        self.assertEqual(c.smismember("py:set1", "a", "z"), [True, False])

        # Sorted sets
        self.assertEqual(
            c.zadd("py:z", {"alice": 100.0, "bob": 200.0, "carol": 150.0}), 3
        )
        self.assertEqual(
            c.zrange("py:z", 0, -1, with_scores=True),
            [("alice", 100.0), ("carol", 150.0), ("bob", 200.0)],
        )
        self.assertEqual(
            c.zrevrange("py:z", 0, 1, with_scores=True),
            [("bob", 200.0), ("carol", 150.0)],
        )
        self.assertEqual(c.zscore("py:z", "carol"), 150.0)
        self.assertEqual(c.zincrby("py:z", 25.0, "carol"), 175.0)
        self.assertEqual(
            c.zrangebyscore("py:z", "150", "250", with_scores=True),
            [("carol", 175.0), ("bob", 200.0)],
        )

        # Bitmaps
        self.assertEqual(c.setbit("py:bm", 3, 1), 0)
        self.assertEqual(c.setbit("py:bm", 7, 1), 0)
        self.assertEqual(c.getbit("py:bm", 3), 1)
        self.assertEqual(c.bitcount("py:bm"), 2)

    def test_vectors(self) -> None:
        c = self.client
        self.assertTrue(c.vadd("py:vecs", "v1", [1.0, 0.0, 0.0], metric="cosine"))
        self.assertEqual(
            c.vadd_batch(
                "py:vecs",
                [("v2", [0.0, 1.0, 0.0]), ("v3", [0.9, 0.1, 0.0])],
            ),
            2,
        )
        self.assertEqual(c.vcard("py:vecs"), 3)
        self.assertEqual(c.vdim("py:vecs"), 3)
        vec = c.vget("py:vecs", "v1")
        self.assertIsNotNone(vec)
        self.assertEqual(len(vec), 3)
        info = c.vinfo("py:vecs")
        self.assertIsNotNone(info)
        hits = c.vsim("py:vecs", [1.0, 0.0, 0.0], count=2)
        self.assertEqual(len(hits), 2)
        self.assertEqual(hits[0][0], "v1")
        self.assertTrue(c.vrem("py:vecs", "v2"))
        self.assertEqual(c.vcard("py:vecs"), 2)

    def test_pubsub(self) -> None:
        c = self.client
        received: list[dict] = []
        sub_client = EmberClient(TEST_ADDR)

        def reader() -> None:
            try:
                for evt in sub_client.subscribe(
                    channels=["py:news"], patterns=["py:alerts:*"]
                ):
                    received.append(evt)
                    if len(received) >= 2:
                        break
            except (EmberError, grpc.RpcError):
                pass

        thread = threading.Thread(target=reader, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                if c.pubsub_numsub("py:news").get("py:news", 0) >= 1:
                    break
                time.sleep(0.01)
            self.assertGreaterEqual(c.pubsub_numpat(), 1)
            self.assertGreaterEqual(c.publish("py:news", b"breaking"), 1)
            self.assertGreaterEqual(c.publish("py:alerts:cpu", b"hot"), 1)
            thread.join(timeout=3.0)
        finally:
            sub_client.close()

        self.assertEqual(len(received), 2)
        self.assertEqual(
            received[0],
            {"kind": "message", "channel": "py:news", "data": b"breaking", "pattern": None},
        )
        self.assertEqual(
            received[1],
            {
                "kind": "pmessage",
                "channel": "py:alerts:cpu",
                "data": b"hot",
                "pattern": "py:alerts:*",
            },
        )

    def test_pipeline_server_and_errors(self) -> None:
        c = self.client

        with c.pipeline() as pipe:
            pipe.set("{py:p}:k", b"v1")
            pipe.get("{py:p}:k")
            pipe.incr("py:p:n")
            pipe.hset("py:p:h", {"f": b"val"})
            pipe.hget("py:p:h", "f")
            pipe.lpush("py:p:l", b"x")
            pipe.sadd("py:p:s", "m1")
            pipe.zadd("py:p:z", {"p1": 99.0})
            pipe.ping()
            pipe.add(
                ember_pb2.PipelineRequest(
                    copy=ember_pb2.CopyRequest(
                        source="{py:p}:k", destination="{py:p}:k2", replace=True
                    )
                )
            )
            results = pipe.execute()

        self.assertEqual(
            results[:9],
            [True, b"v1", 1, 1, b"val", 1, 1, 1, "PONG"],
        )
        self.assertTrue(results[9].bool_val.value)

        # Large batch (> 256)
        big = c.pipeline()
        for _ in range(320):
            big.incr("py:p:big")
        big_results = big.execute()
        self.assertEqual(big_results[-1], 320)

        # Per-command WRONGTYPE error inside pipeline
        inline = (
            c.pipeline()
            .lpush("{py:p}:k", b"wrong")
            .get("{py:p}:k")
            .execute(raise_on_error=False)
        )
        self.assertIsInstance(inline[0], PipelineError)
        self.assertEqual(inline[0].kind, ember_pb2.ERROR_KIND_WRONG_TYPE)
        self.assertEqual(inline[1], b"v1")

        # Server & SlowLog
        self.assertEqual(c.ping(), "PONG")
        self.assertEqual(c.echo("hello-ember"), "hello-ember")
        self.assertGreaterEqual(c.dbsize(), 1)
        self.assertTrue(len(c.info()) > 0)
        secs, _ = c.time()
        self.assertGreater(secs, 0)
        c.slowlog_reset()
        self.assertGreaterEqual(c.slowlog_len(), 0)
        self.assertIsInstance(c.slowlog_get(), list)

        # Unary typed error handling
        with self.assertRaises(WrongTypeError) as wt_ctx:
            c.lpush("{py:p}:k", b"boom")
        self.assertEqual(wt_ctx.exception.code, grpc.StatusCode.FAILED_PRECONDITION)
        self.assertIsInstance(wt_ctx.exception.__cause__, grpc.RpcError)

        with self.assertRaises(EmberError) as nf_ctx:
            c.rename("{py:missing}:key", "{py:missing}:dst")
        self.assertNotIsInstance(nf_ctx.exception, WrongTypeError)
        self.assertEqual(nf_ctx.exception.code, grpc.StatusCode.NOT_FOUND)

    def test_pool_concurrent_operations(self) -> None:
        workers = 8
        per_worker = 20
        errors: list[BaseException] = []
        lock = threading.Lock()

        with EmberPool(TEST_ADDR, size=4) as pool:
            self.assertEqual(len(pool), 4)
            pool.client().flushdb()

            def run_worker(worker_id: int) -> None:
                try:
                    for i in range(per_worker):
                        key = f"py:pool:{worker_id}:{i}"
                        val = f"v-{worker_id}-{i}".encode()
                        self.assertTrue(pool.client().set(key, val))
                        self.assertEqual(pool.client().get(key), val)
                        pool.client().incr("py:pool:counter")
                except BaseException as exc:  # pragma: no cover - surfaced below
                    with lock:
                        errors.append(exc)

            threads = [
                threading.Thread(target=run_worker, args=(w,)) for w in range(workers)
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            self.assertEqual(errors, [])
            self.assertEqual(
                pool.client().get("py:pool:counter"),
                str(workers * per_worker).encode(),
            )

            # Typed error classification through pooled client
            with self.assertRaises(WrongTypeError):
                pool.client().lpush("py:pool:counter", b"x")


if __name__ == "__main__":
    unittest.main()
