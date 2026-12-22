"""Unit tests for the ember Python client against a mocked gRPC stub."""

import unittest
from unittest.mock import MagicMock, patch

import grpc

from ember import EmberClient, PipelineError, UnavailableError
from ember.proto.ember.v1 import ember_pb2


def _make_client(**kwargs) -> tuple[EmberClient, MagicMock]:
    with patch("grpc.insecure_channel", return_value=MagicMock()), patch(
        "grpc.secure_channel", return_value=MagicMock()
    ), patch("grpc.ssl_channel_credentials", return_value=MagicMock()):
        client = EmberClient(**kwargs)
    stub = MagicMock()
    client._stub = stub
    return client, stub


class TestConstructionAndTransport(unittest.TestCase):
    def test_default_addr_uses_insecure_channel(self):
        with patch("grpc.insecure_channel", return_value=MagicMock()) as mock_ch:
            client = EmberClient()
            mock_ch.assert_called_once_with("localhost:6380")
            client.close()

    def test_custom_addr(self):
        with patch("grpc.insecure_channel", return_value=MagicMock()) as mock_ch:
            client = EmberClient("10.0.0.1:9999")
            mock_ch.assert_called_once_with("10.0.0.1:9999")
            client.close()

    def test_context_manager_closes_channel(self):
        chan = MagicMock()
        with patch("grpc.insecure_channel", return_value=chan):
            with EmberClient() as client:
                self.assertIsNotNone(client)
            chan.close.assert_called_once()

    def test_tls_flag_selects_secure_channel(self):
        creds = MagicMock()
        with patch("grpc.ssl_channel_credentials", return_value=creds) as mock_creds, patch(
            "grpc.secure_channel", return_value=MagicMock()
        ) as mock_sec, patch("grpc.insecure_channel") as mock_insec:
            client = EmberClient("cache.internal:6380", tls=True)
            mock_creds.assert_called_once_with(
                root_certificates=None,
                private_key=None,
                certificate_chain=None,
            )
            mock_sec.assert_called_once_with("cache.internal:6380", creds)
            mock_insec.assert_not_called()
            client.close()

    def test_root_certificates_enables_tls(self):
        creds = MagicMock()
        ca_pem = b"-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n"
        with patch("grpc.ssl_channel_credentials", return_value=creds) as mock_creds, patch(
            "grpc.secure_channel", return_value=MagicMock()
        ) as mock_sec, patch("grpc.insecure_channel") as mock_insec:
            client = EmberClient("cache.internal:6380", root_certificates=ca_pem)
            mock_creds.assert_called_once_with(
                root_certificates=ca_pem,
                private_key=None,
                certificate_chain=None,
            )
            mock_sec.assert_called_once_with("cache.internal:6380", creds)
            mock_insec.assert_not_called()
            client.close()

    def test_mtls_client_cert_and_key_enable_tls_and_require_both(self):
        creds = MagicMock()
        ca_pem = b"CA-PEM"
        cert_pem = b"CLIENT-CERT-PEM"
        key_pem = b"CLIENT-KEY-PEM"
        with patch("grpc.ssl_channel_credentials", return_value=creds) as mock_creds, patch(
            "grpc.secure_channel", return_value=MagicMock()
        ) as mock_sec, patch("grpc.insecure_channel") as mock_insec:
            client = EmberClient(
                "cache.internal:6380",
                root_certificates=ca_pem,
                client_cert=cert_pem,
                client_key=key_pem,
            )
            mock_creds.assert_called_once_with(
                root_certificates=ca_pem,
                private_key=key_pem,
                certificate_chain=cert_pem,
            )
            mock_sec.assert_called_once_with("cache.internal:6380", creds)
            mock_insec.assert_not_called()
            client.close()

        # Client cert + key without root_certificates still enables TLS.
        with patch("grpc.ssl_channel_credentials", return_value=creds) as mock_creds, patch(
            "grpc.secure_channel", return_value=MagicMock()
        ) as mock_sec:
            client = EmberClient(
                "cache.internal:6380",
                client_cert=cert_pem,
                client_key=key_pem,
            )
            mock_creds.assert_called_once_with(
                root_certificates=None,
                private_key=key_pem,
                certificate_chain=cert_pem,
            )
            mock_sec.assert_called_once_with("cache.internal:6380", creds)
            client.close()

        with self.assertRaises(ValueError):
            EmberClient("cache.internal:6380", client_cert=cert_pem)
        with self.assertRaises(ValueError):
            EmberClient("cache.internal:6380", client_key=key_pem)


class TestAuthMetadata(unittest.TestCase):
    def test_no_password_metadata_empty(self):
        client, _ = _make_client()
        self.assertEqual(client._metadata(), [])

    def test_username_without_password_sends_username_metadata(self):
        for pw in (None, ""):
            with self.subTest(password=pw):
                client, stub = _make_client(username="alice", password=pw)
                self.assertEqual(client._metadata(), [("username", "alice")])
                stub.Ping.return_value = ember_pb2.PingResponse(message="PONG")
                self.assertEqual(client.ping(), "PONG")
                _, kwargs = stub.Ping.call_args
                self.assertEqual(kwargs["metadata"], [("username", "alice")])

    def test_password_only_metadata(self):
        client, stub = _make_client(password="secret")
        stub.Ping.return_value = ember_pb2.PingResponse(message="PONG")
        self.assertEqual(client.ping(), "PONG")
        _, kwargs = stub.Ping.call_args
        self.assertEqual(kwargs["metadata"], [("authorization", "secret")])

    def test_username_and_password_metadata(self):
        client, stub = _make_client(username="alice", password="secret")
        stub.Ping.return_value = ember_pb2.PingResponse(message="PONG")
        client.ping()
        _, kwargs = stub.Ping.call_args
        self.assertEqual(
            kwargs["metadata"],
            [("username", "alice"), ("authorization", "secret")],
        )


class TestTimeouts(unittest.TestCase):
    def test_invalid_timeout_rejected(self):
        for bad in (0, -1.0, float("nan"), float("inf"), True, False, "5"):
            with self.subTest(timeout=bad):
                with self.assertRaises(ValueError):
                    _make_client(timeout=bad)  # type: ignore[arg-type]

    def test_default_timeout_propagates_to_unary_and_pipeline_but_not_subscribe(self):
        client, stub = _make_client(timeout=2.5)
        self.assertEqual(client.timeout, 2.5)

        stub.Ping.return_value = ember_pb2.PingResponse(message="PONG")
        client.ping()
        self.assertEqual(stub.Ping.call_args.kwargs["timeout"], 2.5)

        # Pipeline inherits client default timeout and supports per-call override.
        stub.Pipeline.side_effect = lambda req_iter, **kw: (
            list(req_iter),
            iter([ember_pb2.PipelineResponse(id=1, ping=ember_pb2.PingResponse(message="PONG"))]),
        )[1]
        client.pipeline().ping().execute()
        self.assertEqual(stub.Pipeline.call_args.kwargs["timeout"], 2.5)

        client.pipeline().ping().execute(timeout=0.75)
        self.assertEqual(stub.Pipeline.call_args.kwargs["timeout"], 0.75)

        # Long-lived subscribe does NOT inherit client default timeout unless explicitly passed.
        stub.Subscribe.return_value = iter([])
        list(client.subscribe(channels=["news"]))
        self.assertNotIn("timeout", stub.Subscribe.call_args.kwargs)

        stub.Subscribe.return_value = iter([])
        list(client.subscribe(channels=["news"], timeout=10.0))
        self.assertEqual(stub.Subscribe.call_args.kwargs["timeout"], 10.0)

    def test_with_timeout_overrides_or_clears_without_closing_parent_channel(self):
        client, stub = _make_client(timeout=5.0)
        stub.Ping.return_value = ember_pb2.PingResponse(message="PONG")

        fast = client.with_timeout(0.5)
        fast.ping()
        self.assertEqual(stub.Ping.call_args.kwargs["timeout"], 0.5)

        unbounded = client.with_timeout(None)
        unbounded.ping()
        self.assertNotIn("timeout", stub.Ping.call_args.kwargs)

        # Closing a derived view must not close the parent's channel.
        fast.close()
        client._channel.close.assert_not_called()
        client.close()
        client._channel.close.assert_called_once()


class TestVectorCommands(unittest.TestCase):
    def test_vadd_metric_mapping(self):
        cases = [
            ("cosine", ember_pb2.VECTOR_METRIC_COSINE),
            ("euclidean", ember_pb2.VECTOR_METRIC_EUCLIDEAN),
            ("ip", ember_pb2.VECTOR_METRIC_INNER_PRODUCT),
        ]
        for metric_name, expected_enum in cases:
            with self.subTest(metric=metric_name):
                client, stub = _make_client()
                stub.VAdd.return_value = ember_pb2.BoolResponse(value=True)
                added = client.vadd(
                    "vecs", "doc1", [0.1, 0.2], metric=metric_name, m=32, ef=128
                )
                self.assertTrue(added)
                req = stub.VAdd.call_args.args[0]
                self.assertEqual(req.key, "vecs")
                self.assertEqual(req.element, "doc1")
                self.assertEqual(req.metric, expected_enum)
                self.assertEqual(req.connectivity, 32)
                self.assertEqual(req.ef_construction, 128)

    def test_vadd_unknown_metric_raises_value_error(self):
        client, stub = _make_client()
        with self.assertRaises(ValueError):
            client.vadd("vecs", "doc1", [1.0, 2.0], metric="manhattan")
        stub.VAdd.assert_not_called()

    def test_vadd_batch_metric_mapping_and_validation(self):
        client, stub = _make_client()
        stub.VAddBatch.return_value = ember_pb2.IntResponse(value=2)
        count = client.vadd_batch(
            "vecs",
            [("a", [1.0, 0.0]), ("b", [0.0, 1.0])],
            metric="ip",
            m=24,
            ef=96,
        )
        self.assertEqual(count, 2)
        req = stub.VAddBatch.call_args.args[0]
        self.assertEqual(req.metric, ember_pb2.VECTOR_METRIC_INNER_PRODUCT)
        self.assertEqual([e.element for e in req.entries], ["a", "b"])

        with self.assertRaises(ValueError):
            client.vadd_batch("vecs", [("a", [1.0])], metric="unknown")

    def test_vget_vinfo_vrem_vcard_vdim(self):
        client, stub = _make_client()
        stub.VGet.side_effect = [
            ember_pb2.VGetResponse(exists=True, vector=[1.0, 2.0]),
            ember_pb2.VGetResponse(exists=False),
        ]
        self.assertEqual(client.vget("v", "a"), [1.0, 2.0])
        self.assertIsNone(client.vget("v", "missing"))

        stub.VInfo.side_effect = [
            ember_pb2.VInfoResponse(
                exists=True,
                info=[ember_pb2.FieldValue(field="dim", value=b"2")],
            ),
            ember_pb2.VInfoResponse(exists=False),
        ]
        self.assertEqual(client.vinfo("v"), {"dim": "2"})
        self.assertIsNone(client.vinfo("missing"))

        stub.VRem.return_value = ember_pb2.BoolResponse(value=True)
        stub.VCard.return_value = ember_pb2.IntResponse(value=5)
        stub.VDim.return_value = ember_pb2.IntResponse(value=128)
        self.assertTrue(client.vrem("v", "a"))
        self.assertEqual(client.vcard("v"), 5)
        self.assertEqual(client.vdim("v"), 128)


class TestClientMethods(unittest.TestCase):
    def test_get_and_set(self):
        client, stub = _make_client()
        stub.Get.side_effect = [
            ember_pb2.GetResponse(value=b"hello"),
            ember_pb2.GetResponse(),
        ]
        self.assertEqual(client.get("k1"), b"hello")
        self.assertIsNone(client.get("missing"))

        stub.Set.return_value = ember_pb2.SetResponse(ok=True)
        self.assertTrue(client.set("k1", b"v", ex=10, px=500, nx=True))
        req = stub.Set.call_args.args[0]
        self.assertEqual(req.expire_millis, 500)
        self.assertEqual(req.expire_seconds, 0)
        self.assertTrue(req.nx)

    def test_hgetall(self):
        client, stub = _make_client()
        stub.HGetAll.return_value = ember_pb2.HashResponse(
            fields=[
                ember_pb2.FieldValue(field="name", value=b"alice"),
                ember_pb2.FieldValue(field="role", value=b"admin"),
            ]
        )
        self.assertEqual(client.hgetall("user:1"), {"name": b"alice", "role": b"admin"})
        req = stub.HGetAll.call_args.args[0]
        self.assertEqual(req.key, "user:1")

    def test_bitcount_with_and_without_range(self):
        client, stub = _make_client()
        stub.Bitcount.return_value = ember_pb2.IntResponse(value=4)

        self.assertEqual(client.bitcount("bm"), 4)
        req_all = stub.Bitcount.call_args.args[0]
        self.assertEqual(req_all.key, "bm")
        self.assertFalse(req_all.has_range)

        self.assertEqual(
            client.bitcount("bm", start=1, end=3, unit="BIT", has_range=True), 4
        )
        req_range = stub.Bitcount.call_args.args[0]
        self.assertTrue(req_range.has_range)
        self.assertEqual(req_range.start, 1)
        self.assertEqual(req_range.end, 3)
        self.assertEqual(req_range.unit, "BIT")

    def test_flushdb_async_flag(self):
        client, stub = _make_client()
        client.flushdb()
        req_sync = stub.FlushDb.call_args.args[0]
        self.assertFalse(getattr(req_sync, "async"))

        client.flushdb(async_mode=True)
        req_async = stub.FlushDb.call_args.args[0]
        self.assertTrue(getattr(req_async, "async"))

    def test_subscribe_yields_exact_and_pattern_events(self):
        client, stub = _make_client(password="pw")
        stub.Subscribe.return_value = iter(
            [
                ember_pb2.SubscribeEvent(kind="message", channel="news", data=b"hi"),
                ember_pb2.SubscribeEvent(
                    kind="pmessage", channel="u:1", data=b"yo", pattern="u:*"
                ),
            ]
        )

        events = list(client.subscribe(channels=["news"], patterns=["u:*"]))
        self.assertEqual(
            events,
            [
                {"kind": "message", "channel": "news", "data": b"hi", "pattern": None},
                {"kind": "pmessage", "channel": "u:1", "data": b"yo", "pattern": "u:*"},
            ],
        )
        req = stub.Subscribe.call_args.args[0]
        self.assertEqual(list(req.channels), ["news"])
        self.assertEqual(list(req.patterns), ["u:*"])
        self.assertEqual(
            stub.Subscribe.call_args.kwargs["metadata"], [("authorization", "pw")]
        )

    def test_subscribe_cancels_stream_on_early_exit(self):
        class _CancellableStream:
            def __init__(self, items):
                self._it = iter(items)
                self.cancelled = False

            def __iter__(self):
                return self

            def __next__(self):
                return next(self._it)

            def cancel(self):
                self.cancelled = True

        events = [
            ember_pb2.SubscribeEvent(kind="message", channel="news", data=b"one"),
            ember_pb2.SubscribeEvent(kind="message", channel="news", data=b"two"),
        ]

        # Early break / close must cancel the underlying gRPC stream.
        client, stub = _make_client()
        early_stream = _CancellableStream(events)
        stub.Subscribe.return_value = early_stream
        gen = client.subscribe(channels=["news"])
        first = next(gen)
        self.assertEqual(first["data"], b"one")
        self.assertFalse(early_stream.cancelled)
        gen.close()
        self.assertTrue(early_stream.cancelled)

        # Normal exhaustion must not cancel the completed stream.
        full_stream = _CancellableStream(events)
        stub.Subscribe.return_value = full_stream
        received = list(client.subscribe(channels=["news"]))
        self.assertEqual(len(received), 2)
        self.assertFalse(full_stream.cancelled)

    def test_lmpop_and_zmpop_found_and_empty(self):
        client, stub = _make_client()
        stub.Lmpop.side_effect = [
            ember_pb2.LmpopResponse(found=False),
            ember_pb2.LmpopResponse(found=True, key="q", elements=[b"a", b"b"]),
        ]
        self.assertIsNone(client.lmpop("q"))
        self.assertEqual(client.lmpop("q", left=False, count=2), ("q", [b"a", b"b"]))

        stub.Zmpop.side_effect = [
            ember_pb2.ZmpopResponse(found=False),
            ember_pb2.ZmpopResponse(
                found=True,
                key="z",
                members=[ember_pb2.ScoreMember(member="m1", score=2.5)],
            ),
        ]
        self.assertIsNone(client.zmpop("z"))
        self.assertEqual(client.zmpop("z", min=False, count=1), ("z", [("m1", 2.5)]))

    def test_extended_parity_rpcs(self):
        client, stub = _make_client()

        stub.MGet.return_value = ember_pb2.MGetResponse(
            values=[ember_pb2.OptionalValue(value=b"a"), ember_pb2.OptionalValue()]
        )
        self.assertEqual(client.mget("k1", "k2"), [b"a", None])

        stub.IncrByFloat.return_value = ember_pb2.FloatResponse(value="3.25")
        self.assertAlmostEqual(client.incr_by_float("f", 0.25), 3.25)

        stub.Scan.return_value = ember_pb2.ScanResponse(cursor=7, keys=["a", "b"])
        self.assertEqual(client.scan(0, pattern="a*", count=10), (7, ["a", "b"]))

        stub.HScan.return_value = ember_pb2.HScanResponse(
            cursor=0, fields=[ember_pb2.FieldValue(field="k", value=b"v")]
        )
        self.assertEqual(client.hscan("h", 0), (0, {"k": b"v"}))

        stub.ZScore.side_effect = [
            ember_pb2.OptionalFloatResponse(value=9.5),
            ember_pb2.OptionalFloatResponse(),
        ]
        self.assertEqual(client.zscore("z", "a"), 9.5)
        self.assertIsNone(client.zscore("z", "missing"))

        stub.Time.return_value = ember_pb2.TimeResponse(seconds=1700, microseconds=55)
        self.assertEqual(client.time(), (1700, 55))

        stub.Info.return_value = ember_pb2.InfoResponse(info="# Server\n")
        self.assertEqual(client.info("server"), "# Server\n")


class TestPipeline(unittest.TestCase):
    def test_empty_pipeline_noop(self):
        client, stub = _make_client()
        self.assertEqual(client.pipeline().execute(), [])
        stub.Pipeline.assert_not_called()

    def test_pipeline_batch_chaining_and_context_manager(self):
        client, stub = _make_client(password="pw")
        captured_reqs = []

        def fake_pipeline(req_iter, metadata=None):
            captured_reqs.extend(list(req_iter))
            self.assertEqual(metadata, [("authorization", "pw")])
            return iter(
                [
                    ember_pb2.PipelineResponse(
                        id=1, set=ember_pb2.SetResponse(ok=True)
                    ),
                    ember_pb2.PipelineResponse(
                        id=2, get=ember_pb2.GetResponse(value=b"v1")
                    ),
                    ember_pb2.PipelineResponse(
                        id=3, int_val=ember_pb2.IntResponse(value=2)
                    ),
                    ember_pb2.PipelineResponse(
                        id=4, **{"del": ember_pb2.DelResponse(deleted=1)}
                    ),
                    ember_pb2.PipelineResponse(
                        id=5, bool_val=ember_pb2.BoolResponse(value=True)
                    ),
                ]
            )

        stub.Pipeline.side_effect = fake_pipeline

        with client.pipeline() as pipe:
            pipe.set("k", b"v1", ex=30).get("k").incr("c").delete("k").add(
                ember_pb2.PipelineRequest(
                    copy=ember_pb2.CopyRequest(source="a", destination="b", replace=True)
                )
            )
            self.assertEqual(len(pipe), 5)
            results = pipe.execute()
            self.assertEqual(len(pipe), 0)

        self.assertEqual([r.id for r in captured_reqs], [1, 2, 3, 4, 5])
        self.assertEqual(results[:4], [True, b"v1", 2, 1])
        self.assertTrue(results[4].bool_val.value)

    def test_pipeline_error_raise_and_inline_modes(self):
        client, stub = _make_client()

        def make_responses(_req_iter, metadata=None):
            list(_req_iter)
            # Out-of-order response ids to verify id matching.
            return iter(
                [
                    ember_pb2.PipelineResponse(
                        id=2,
                        error=ember_pb2.ErrorResponse(
                            kind=ember_pb2.ERROR_KIND_WRONG_TYPE,
                            message="WRONGTYPE",
                        ),
                    ),
                    ember_pb2.PipelineResponse(
                        id=1, get=ember_pb2.GetResponse(value=b"ok")
                    ),
                ]
            )

        stub.Pipeline.side_effect = make_responses
        with self.assertRaises(PipelineError) as ctx:
            client.pipeline().get("k").lpush("k", b"x").execute()
        self.assertEqual(ctx.exception.kind, ember_pb2.ERROR_KIND_WRONG_TYPE)

        stub.Pipeline.side_effect = make_responses
        results = client.pipeline().get("k").lpush("k", b"x").execute(
            raise_on_error=False
        )
        self.assertEqual(results[0], b"ok")
        self.assertIsInstance(results[1], PipelineError)
        self.assertEqual(results[1].kind, ember_pb2.ERROR_KIND_WRONG_TYPE)

    def test_pipeline_cancels_stream_on_iteration_errors_only(self):
        class _FakeRpcError(grpc.RpcError):
            def __init__(self, code: grpc.StatusCode, details: str) -> None:
                super().__init__(details)
                self._code = code
                self._details = details

            def code(self) -> grpc.StatusCode:
                return self._code

            def details(self) -> str:
                return self._details

        class _CancellablePipelineStream:
            def __init__(self, items, raise_after: Exception | None = None) -> None:
                self._it = iter(items)
                self._raise_after = raise_after
                self.cancelled = False

            def __iter__(self):
                return self

            def __next__(self):
                try:
                    return next(self._it)
                except StopIteration:
                    if self._raise_after is not None:
                        err = self._raise_after
                        self._raise_after = None
                        raise err
                    raise

            def cancel(self) -> None:
                self.cancelled = True

        # 1. Unexpected response id cancels the stream.
        client, stub = _make_client()
        bad_id_stream = _CancellablePipelineStream(
            [
                ember_pb2.PipelineResponse(
                    id=99, get=ember_pb2.GetResponse(value=b"bad")
                ),
            ]
        )
        stub.Pipeline.return_value = bad_id_stream
        with self.assertRaisesRegex(RuntimeError, "unexpected response id 99"):
            client.pipeline().get("k").execute()
        self.assertTrue(bad_id_stream.cancelled)

        # 2. Mid-iteration RpcError cancels the stream and wraps the error.
        rpc_err = _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "stream broken")
        err_stream = _CancellablePipelineStream(
            [
                ember_pb2.PipelineResponse(
                    id=1, get=ember_pb2.GetResponse(value=b"ok")
                ),
            ],
            raise_after=rpc_err,
        )
        stub.Pipeline.return_value = err_stream
        with self.assertRaises(UnavailableError) as ctx:
            client.pipeline().get("k1").get("k2").execute()
        self.assertIs(ctx.exception.cause, rpc_err)
        self.assertTrue(err_stream.cancelled)

        # 3. Decoder mismatch error cancels the stream.
        bad_decode_stream = _CancellablePipelineStream(
            [
                ember_pb2.PipelineResponse(
                    id=1, int_val=ember_pb2.IntResponse(value=42)
                ),
            ]
        )
        stub.Pipeline.return_value = bad_decode_stream
        with self.assertRaisesRegex(RuntimeError, "expected 'get' response"):
            client.pipeline().get("k").execute()
        self.assertTrue(bad_decode_stream.cancelled)

        # 4. Normal completion does not cancel the stream.
        ok_stream = _CancellablePipelineStream(
            [
                ember_pb2.PipelineResponse(
                    id=1, get=ember_pb2.GetResponse(value=b"ok")
                ),
            ]
        )
        stub.Pipeline.return_value = ok_stream
        self.assertEqual(client.pipeline().get("k").execute(), [b"ok"])
        self.assertFalse(ok_stream.cancelled)


if __name__ == "__main__":
    unittest.main()
