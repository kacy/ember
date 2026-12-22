"""Unit tests for EmberPool round-robin gRPC channel pooling."""

from __future__ import annotations

from collections import Counter
import threading
import unittest
from unittest.mock import MagicMock, patch

from ember import EmberClient, EmberPool


class TestEmberPool(unittest.TestCase):
    def test_size_validation(self) -> None:
        for bad_size in (0, -1, -10, False, True, 1.5, "4"):
            with self.subTest(size=bad_size):
                with self.assertRaises(ValueError):
                    EmberPool("localhost:6380", size=bad_size)  # type: ignore[arg-type]

    def test_default_size_and_round_robin(self) -> None:
        channels = [MagicMock(name=f"ch-{i}") for i in range(4)]
        with patch("grpc.insecure_channel", side_effect=channels) as mock_ch:
            pool = EmberPool("localhost:6380", password="pw", username="alice")
            self.assertEqual(len(pool), 4)
            self.assertEqual(mock_ch.call_count, 4)

            first_cycle = [pool.client() for _ in range(4)]
            self.assertEqual(len({id(c) for c in first_cycle}), 4)
            for client in first_cycle:
                self.assertIsInstance(client, EmberClient)
                self.assertEqual(
                    client._metadata(),
                    [("username", "alice"), ("authorization", "pw")],
                )

            # Subsequent cycles repeat in exact round-robin order.
            for _ in range(3):
                for expected in first_cycle:
                    self.assertIs(pool.client(), expected)

            pool.close()
            for ch in channels:
                ch.close.assert_called_once()

    def test_context_manager_closes_all_clients(self) -> None:
        channels = [MagicMock() for _ in range(3)]
        with patch("grpc.insecure_channel", side_effect=channels):
            with EmberPool("localhost:6380", size=3) as pool:
                self.assertEqual(len(pool), 3)
                self.assertIsNotNone(pool.client())
            for ch in channels:
                ch.close.assert_called_once()

    def test_close_is_idempotent_and_rejects_subsequent_client_calls(self) -> None:
        channels = [MagicMock() for _ in range(2)]
        with patch("grpc.insecure_channel", side_effect=channels):
            pool = EmberPool("localhost:6380", size=2)
            pool.close()
            pool.close()
            for ch in channels:
                ch.close.assert_called_once()
            with self.assertRaises(RuntimeError):
                pool.client()

    def test_close_attempts_all_channels_even_when_one_raises(self) -> None:
        ch0, ch1, ch2 = MagicMock(), MagicMock(), MagicMock()
        ch0.close.side_effect = OSError("boom")
        with patch("grpc.insecure_channel", side_effect=[ch0, ch1, ch2]):
            pool = EmberPool("localhost:6380", size=3)
            with self.assertRaises(OSError):
                pool.close()
            ch0.close.assert_called_once()
            ch1.close.assert_called_once()
            ch2.close.assert_called_once()

    def test_partial_init_failure_closes_already_opened_channels(self) -> None:
        ch0, ch1 = MagicMock(), MagicMock()
        with patch(
            "grpc.insecure_channel",
            side_effect=[ch0, ch1, RuntimeError("dial failed")],
        ):
            with self.assertRaises(RuntimeError):
                EmberPool("localhost:6380", size=4)
        ch0.close.assert_called_once()
        ch1.close.assert_called_once()

    def test_thread_safe_round_robin_distribution(self) -> None:
        pool_size = 4
        threads_count = 8
        per_thread = 200
        channels = [MagicMock() for _ in range(pool_size)]

        with patch("grpc.insecure_channel", side_effect=channels):
            with EmberPool("localhost:6380", size=pool_size) as pool:
                lock = threading.Lock()
                counts: Counter[int] = Counter()

                def worker() -> None:
                    local: Counter[int] = Counter()
                    for _ in range(per_thread):
                        local[id(pool.client())] += 1
                    with lock:
                        counts.update(local)

                threads = [
                    threading.Thread(target=worker) for _ in range(threads_count)
                ]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join()

                self.assertEqual(len(counts), pool_size)
                expected = (threads_count * per_thread) // pool_size
                for cnt in counts.values():
                    self.assertEqual(cnt, expected)

    def test_channel_options_forwarded_and_overridable(self) -> None:
        channels = [MagicMock() for _ in range(2)]
        with patch("grpc.insecure_channel", side_effect=channels) as mock_ch:
            with EmberPool(
                "localhost:6380",
                size=2,
                channel_options=[("grpc.max_receive_message_length", 1024)],
            ):
                pass
            for call in mock_ch.call_args_list:
                self.assertEqual(
                    call.kwargs["options"],
                    [
                        ("grpc.use_local_subchannel_pool", 1),
                        ("grpc.max_receive_message_length", 1024),
                    ],
                )

        channels2 = [MagicMock() for _ in range(2)]
        with patch("grpc.insecure_channel", side_effect=channels2) as mock_ch:
            with EmberPool(
                "localhost:6380",
                size=2,
                channel_options=[("grpc.use_local_subchannel_pool", 0)],
            ):
                pass
            for call in mock_ch.call_args_list:
                self.assertEqual(
                    call.kwargs["options"],
                    [("grpc.use_local_subchannel_pool", 0)],
                )

    def test_mtls_and_timeout_forwarded_to_pooled_clients(self) -> None:
        channels = [MagicMock() for _ in range(2)]
        creds = MagicMock()
        with patch("grpc.ssl_channel_credentials", return_value=creds) as mock_creds, patch(
            "grpc.secure_channel", side_effect=channels
        ) as mock_sec:
            with EmberPool(
                "cache.internal:6380",
                size=2,
                root_certificates=b"CA",
                client_cert=b"CERT",
                client_key=b"KEY",
                timeout=3.5,
            ) as pool:
                self.assertEqual(mock_creds.call_count, 2)
                for call in mock_creds.call_args_list:
                    self.assertEqual(
                        call.kwargs,
                        {
                            "root_certificates": b"CA",
                            "private_key": b"KEY",
                            "certificate_chain": b"CERT",
                        },
                    )
                self.assertEqual(mock_sec.call_count, 2)
                for _ in range(2):
                    self.assertEqual(pool.client().timeout, 3.5)


if __name__ == "__main__":
    unittest.main()
