"""Unit tests for typed error classification in ember-py."""

from __future__ import annotations

import builtins
import unittest
from unittest.mock import MagicMock, patch

import grpc

import ember
from ember import (
    AclError,
    AuthError,
    EmberClient,
    EmberError,
    InvalidArgumentError,
    OutOfMemoryError,
    PipelineError,
    TimeoutError as EmberTimeoutError,
    UnavailableError,
    WrongTypeError,
    wrap_grpc_error,
)
from ember.proto.ember.v1 import ember_pb2


class _FakeRpcError(grpc.RpcError):
    """Lightweight offline stand-in for grpc.Call / grpc.RpcError."""

    def __init__(self, code: grpc.StatusCode | None, details: str | None) -> None:
        super().__init__(details or "")
        self._code = code
        self._details = details

    def code(self) -> grpc.StatusCode | None:
        return self._code

    def details(self) -> str | None:
        return self._details


def _make_client() -> tuple[EmberClient, MagicMock]:
    with patch("grpc.insecure_channel", return_value=MagicMock()):
        client = EmberClient("localhost:6380")
    stub = MagicMock()
    client._stub = stub
    return client, stub


class TestErrorHierarchyAndExports(unittest.TestCase):
    def test_does_not_shadow_builtin_permission_error(self) -> None:
        self.assertFalse(hasattr(ember, "PermissionError"))
        self.assertFalse(hasattr(ember.errors, "PermissionError"))
        self.assertIsNot(AclError, builtins.PermissionError)
        self.assertTrue(issubclass(AclError, EmberError))

    def test_all_subclasses_inherit_from_ember_error(self) -> None:
        for cls in (
            WrongTypeError,
            AuthError,
            AclError,
            OutOfMemoryError,
            InvalidArgumentError,
            UnavailableError,
            EmberTimeoutError,
            PipelineError,
        ):
            with self.subTest(cls=cls.__name__):
                self.assertTrue(issubclass(cls, EmberError))

    def test_wrap_grpc_error_is_idempotent(self) -> None:
        err = WrongTypeError(
            "WRONGTYPE",
            code=grpc.StatusCode.FAILED_PRECONDITION,
            details="WRONGTYPE",
        )
        self.assertIs(wrap_grpc_error(err), err)


class TestWrapGrpcErrorClassification(unittest.TestCase):
    def test_status_code_and_message_mapping(self) -> None:
        cases = [
            (
                "WRONGTYPE FailedPrecondition",
                grpc.StatusCode.FAILED_PRECONDITION,
                "WRONGTYPE Operation against a key holding the wrong kind of value",
                WrongTypeError,
            ),
            (
                "bare WRONGTYPE FailedPrecondition",
                grpc.StatusCode.FAILED_PRECONDITION,
                "WRONGTYPE",
                WrongTypeError,
            ),
            (
                "MOVED FailedPrecondition stays base EmberError",
                grpc.StatusCode.FAILED_PRECONDITION,
                "MOVED 3999 127.0.0.1:6379",
                EmberError,
            ),
            (
                "ASK FailedPrecondition stays base EmberError",
                grpc.StatusCode.FAILED_PRECONDITION,
                "ASK 3999 127.0.0.1:6379",
                EmberError,
            ),
            (
                "READONLY FailedPrecondition stays base EmberError",
                grpc.StatusCode.FAILED_PRECONDITION,
                "READONLY You can't write against a read only replica",
                EmberError,
            ),
            (
                "CROSSSLOT FailedPrecondition stays base EmberError",
                grpc.StatusCode.FAILED_PRECONDITION,
                "CROSSSLOT Keys in request don't hash to the same slot",
                EmberError,
            ),
            (
                "NOAUTH Unauthenticated",
                grpc.StatusCode.UNAUTHENTICATED,
                "NOAUTH Authentication required",
                AuthError,
            ),
            (
                "WRONGPASS Unauthenticated",
                grpc.StatusCode.UNAUTHENTICATED,
                "WRONGPASS invalid username-password pair",
                AuthError,
            ),
            (
                "NOPERM PermissionDenied",
                grpc.StatusCode.PERMISSION_DENIED,
                "NOPERM this user has no permissions",
                AclError,
            ),
            (
                "protected mode PermissionDenied",
                grpc.StatusCode.PERMISSION_DENIED,
                "protected mode: no password is set, so only loopback clients may connect",
                AclError,
            ),
            (
                "OOM ResourceExhausted",
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                "OOM command not allowed when used memory > 'maxmemory'",
                OutOfMemoryError,
            ),
            (
                "bare OOM ResourceExhausted",
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                "OOM",
                OutOfMemoryError,
            ),
            (
                "OOMFOO non-word-prefix ResourceExhausted stays base EmberError",
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                "OOMFOO",
                EmberError,
            ),
            (
                "gRPC max message size ResourceExhausted stays base EmberError",
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                "grpc: received message larger than max (5242880 vs. 4194304)",
                EmberError,
            ),
            (
                "generic ResourceExhausted stays base EmberError",
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                "memory exhausted",
                EmberError,
            ),
            (
                "auth lockout ResourceExhausted stays base EmberError",
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                "too many authentication failures; try again later",
                EmberError,
            ),
            (
                "InvalidArgument",
                grpc.StatusCode.INVALID_ARGUMENT,
                "ERR value is not an integer or out of range",
                InvalidArgumentError,
            ),
            (
                "CLUSTERDOWN Unavailable",
                grpc.StatusCode.UNAVAILABLE,
                "CLUSTERDOWN The cluster is down",
                UnavailableError,
            ),
            (
                "TRYAGAIN Unavailable",
                grpc.StatusCode.UNAVAILABLE,
                "TRYAGAIN Multiple keys request during rehashing",
                UnavailableError,
            ),
            (
                "LOADING Unavailable",
                grpc.StatusCode.UNAVAILABLE,
                "LOADING Ember is loading the dataset in memory",
                UnavailableError,
            ),
            (
                "DeadlineExceeded",
                grpc.StatusCode.DEADLINE_EXCEEDED,
                "Deadline Exceeded",
                EmberTimeoutError,
            ),
            (
                "NotFound no such key",
                grpc.StatusCode.NOT_FOUND,
                "ERR no such key",
                EmberError,
            ),
            (
                "Unimplemented unknown command",
                grpc.StatusCode.UNIMPLEMENTED,
                "ERR unknown command 'FOO'",
                EmberError,
            ),
            (
                "Internal",
                grpc.StatusCode.INTERNAL,
                "unexpected reply",
                EmberError,
            ),
            (
                "Cancelled",
                grpc.StatusCode.CANCELLED,
                "Cancelled",
                EmberError,
            ),
            (
                "Unknown",
                grpc.StatusCode.UNKNOWN,
                "unknown error",
                EmberError,
            ),
            (
                "AlreadyExists",
                grpc.StatusCode.ALREADY_EXISTS,
                "already exists",
                EmberError,
            ),
            (
                "Aborted",
                grpc.StatusCode.ABORTED,
                "aborted",
                EmberError,
            ),
            (
                "OutOfRange",
                grpc.StatusCode.OUT_OF_RANGE,
                "out of range",
                EmberError,
            ),
            (
                "DataLoss",
                grpc.StatusCode.DATA_LOSS,
                "data loss",
                EmberError,
            ),
        ]

        for name, code, details, expected_cls in cases:
            with self.subTest(name=name):
                raw = _FakeRpcError(code, details)
                wrapped = wrap_grpc_error(raw)
                self.assertIs(type(wrapped), expected_cls)
                self.assertIsInstance(wrapped, EmberError)
                self.assertEqual(wrapped.code, code)
                self.assertEqual(wrapped.details, details)
                self.assertIs(wrapped.cause, raw)
                self.assertIn(details, str(wrapped))

    def test_empty_details_falls_back_to_code_name(self) -> None:
        raw = _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "")
        wrapped = wrap_grpc_error(raw)
        self.assertIsInstance(wrapped, UnavailableError)
        self.assertEqual(wrapped.code, grpc.StatusCode.UNAVAILABLE)
        self.assertEqual(wrapped.details, "")
        self.assertEqual(str(wrapped), "UNAVAILABLE")


class TestClientAndPipelineErrorWrapping(unittest.TestCase):
    def test_unary_rpc_wraps_error_and_preserves_cause(self) -> None:
        client, stub = _make_client()
        raw = _FakeRpcError(
            grpc.StatusCode.FAILED_PRECONDITION,
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        )
        stub.LPush.side_effect = raw

        with self.assertRaises(WrongTypeError) as ctx:
            client.lpush("str-key", b"x")

        self.assertIs(ctx.exception.cause, raw)
        self.assertIs(ctx.exception.__cause__, raw)
        self.assertEqual(ctx.exception.code, grpc.StatusCode.FAILED_PRECONDITION)

    def test_subscribe_wraps_open_and_stream_errors(self) -> None:
        client, stub = _make_client()
        raw_open = _FakeRpcError(
            grpc.StatusCode.UNAUTHENTICATED, "NOAUTH Authentication required"
        )
        stub.Subscribe.side_effect = raw_open

        with self.assertRaises(AuthError) as ctx:
            list(client.subscribe(channels=["news"]))
        self.assertIs(ctx.exception.__cause__, raw_open)

        raw_mid = _FakeRpcError(
            grpc.StatusCode.PERMISSION_DENIED, "NOPERM subscription revoked"
        )

        def failing_stream():
            yield ember_pb2.SubscribeEvent(kind="message", channel="news", data=b"hi")
            raise raw_mid

        stub.Subscribe.side_effect = None
        stub.Subscribe.return_value = failing_stream()
        it = client.subscribe(channels=["news"])
        self.assertEqual(next(it)["data"], b"hi")
        with self.assertRaises(AclError) as ctx2:
            next(it)
        self.assertIs(ctx2.exception.__cause__, raw_mid)

    def test_pipeline_stream_error_wraps_grpc_error(self) -> None:
        client, stub = _make_client()
        raw = _FakeRpcError(
            grpc.StatusCode.DEADLINE_EXCEEDED, "context deadline exceeded"
        )
        stub.Pipeline.side_effect = raw

        with self.assertRaises(EmberTimeoutError) as ctx:
            client.pipeline().ping().execute()
        self.assertIs(ctx.exception.cause, raw)
        self.assertIs(ctx.exception.__cause__, raw)

    def test_pipeline_error_populates_status_code(self) -> None:
        pe = PipelineError("WRONGTYPE", kind=ember_pb2.ERROR_KIND_WRONG_TYPE)
        self.assertIsInstance(pe, EmberError)
        self.assertEqual(pe.code, grpc.StatusCode.FAILED_PRECONDITION)
        self.assertEqual(pe.details, "WRONGTYPE")


if __name__ == "__main__":
    unittest.main()
