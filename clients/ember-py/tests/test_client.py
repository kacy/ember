"""Unit tests for the ember Python client against a mocked gRPC stub."""

import unittest
from unittest.mock import MagicMock, patch

from ember.client import EmberClient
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
            mock_creds.assert_called_once_with(None)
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
            mock_creds.assert_called_once_with(ca_pem)
            mock_sec.assert_called_once_with("cache.internal:6380", creds)
            mock_insec.assert_not_called()
            client.close()


class TestAuthMetadata(unittest.TestCase):
    def test_no_password_metadata_empty(self):
        client, _ = _make_client()
        self.assertEqual(client._metadata(), [])

    def test_username_without_password_metadata_empty(self):
        client, _ = _make_client(username="alice")
        self.assertEqual(client._metadata(), [])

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


if __name__ == "__main__":
    unittest.main()
