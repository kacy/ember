"""Thread-safe round-robin gRPC channel pool for ember-py."""

from __future__ import annotations

from collections.abc import Sequence
import threading
from typing import Any

from ember.client import EmberClient


class EmberPool:
    """Manages a fixed-size pool of independent :class:`EmberClient` channels
    and selects a client per call using thread-safe round-robin scheduling.

    Using multiple gRPC channels avoids HTTP/2 single-connection stream
    contention under high multi-threaded concurrency.
    """

    def __init__(
        self,
        addr: str = "localhost:6380",
        size: int = 4,
        password: str | None = None,
        username: str | None = None,
        tls: bool = False,
        root_certificates: bytes | None = None,
        client_cert: bytes | None = None,
        client_key: bytes | None = None,
        timeout: float | None = None,
        channel_options: Sequence[tuple[str, Any]] | None = None,
    ) -> None:
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise ValueError(f"pool size must be a positive integer, got {size!r}")

        self._lock = threading.Lock()
        self._next = 0
        self._closed = False
        self._clients: list[EmberClient] = []

        user_opts = list(channel_options) if channel_options is not None else []
        has_subchannel_opt = any(
            k == "grpc.use_local_subchannel_pool" for k, _ in user_opts
        )
        effective_options = (
            user_opts
            if has_subchannel_opt
            else [("grpc.use_local_subchannel_pool", 1), *user_opts]
        )

        try:
            for _ in range(size):
                self._clients.append(
                    EmberClient(
                        addr,
                        password=password,
                        username=username,
                        tls=tls,
                        root_certificates=root_certificates,
                        client_cert=client_cert,
                        client_key=client_key,
                        timeout=timeout,
                        channel_options=effective_options,
                    )
                )
        except Exception:
            for c in self._clients:
                try:
                    c.close()
                except Exception:
                    pass
            self._clients.clear()
            raise

    def __enter__(self) -> EmberPool:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def __len__(self) -> int:
        return len(self._clients)

    def client(self) -> EmberClient:
        """Return the next :class:`EmberClient` in round-robin order."""
        with self._lock:
            if self._closed:
                raise RuntimeError("EmberPool is closed")
            idx = self._next % len(self._clients)
            self._next += 1
            return self._clients[idx]

    def close(self) -> None:
        """Close all underlying gRPC channels. Safe to call multiple times."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            clients = list(self._clients)

        first_err: Exception | None = None
        for c in clients:
            try:
                c.close()
            except Exception as exc:
                if first_err is None:
                    first_err = exc
        if first_err is not None:
            raise first_err
