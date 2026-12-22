"""Typed error hierarchy and gRPC status classification for ember-py."""

from __future__ import annotations

import grpc


class EmberError(Exception):
    """Base exception for errors returned by the ember server or gRPC transport."""

    def __init__(
        self,
        message: str,
        *,
        code: grpc.StatusCode | None = None,
        details: str | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.details = details if details is not None else message
        self.cause = cause


class WrongTypeError(EmberError):
    """Raised when a command targets a key holding a different data type (WRONGTYPE)."""


class AuthError(EmberError):
    """Raised when authentication is required or credentials are invalid (NOAUTH / WRONGPASS)."""


class AclError(EmberError):
    """Raised when an ACL user lacks permission or protected mode rejects the request (NOPERM).

    Named ``AclError`` rather than ``PermissionError`` to avoid shadowing Python's
    built-in ``PermissionError``.
    """


class OutOfMemoryError(EmberError):
    """Raised when the server rejects a write due to maxmemory limits (OOM)."""


class InvalidArgumentError(EmberError):
    """Raised on invalid command arguments, syntax errors, or out-of-range values."""


class UnavailableError(EmberError):
    """Raised when the server or cluster is unreachable, loading, or temporarily unavailable."""


class TimeoutError(EmberError):  # noqa: A001
    """Raised when an RPC exceeds its deadline (DEADLINE_EXCEEDED)."""


def _has_word_prefix(msg: str, prefix: str) -> bool:
    if not msg.startswith(prefix):
        return False
    if len(msg) == len(prefix):
        return True
    return msg[len(prefix)] in (" ", "\t", ":", ";", ",", "\r", "\n")


_STATUS_TO_ERROR: dict[grpc.StatusCode, type[EmberError]] = {
    grpc.StatusCode.UNAUTHENTICATED: AuthError,
    grpc.StatusCode.PERMISSION_DENIED: AclError,
    grpc.StatusCode.INVALID_ARGUMENT: InvalidArgumentError,
    grpc.StatusCode.UNAVAILABLE: UnavailableError,
    grpc.StatusCode.DEADLINE_EXCEEDED: TimeoutError,
}


def _classify_status(code: grpc.StatusCode | None, details: str) -> type[EmberError]:
    """Map a gRPC StatusCode and server details to an EmberError subclass.

    Matches the status mapping in ``crates/ember-server/src/grpc/mod.rs``.
    """
    if code is None:
        return EmberError
    if code == grpc.StatusCode.FAILED_PRECONDITION:
        # FailedPrecondition is shared by WRONGTYPE and cluster/replica errors
        # (MOVED, ASK, READONLY, CROSSSLOT). Only WRONGTYPE maps to WrongTypeError.
        return WrongTypeError if _has_word_prefix(details, "WRONGTYPE") else EmberError
    if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        # ResourceExhausted is shared by server OOM replies, auth failure lockouts,
        # and gRPC transport limits (e.g. max message size). Only OOM maps to
        # OutOfMemoryError.
        return OutOfMemoryError if _has_word_prefix(details, "OOM") else EmberError
    return _STATUS_TO_ERROR.get(code, EmberError)


def wrap_grpc_error(exc: BaseException) -> EmberError:
    """Convert a ``grpc.RpcError`` into the corresponding :class:`EmberError` subclass."""
    if isinstance(exc, EmberError):
        return exc

    code_fn = getattr(exc, "code", None)
    details_fn = getattr(exc, "details", None)
    code: grpc.StatusCode | None = code_fn() if callable(code_fn) else None
    raw_details = details_fn() if callable(details_fn) else None
    details = raw_details if isinstance(raw_details, str) else str(exc)
    message = details or (code.name if code is not None else str(exc))

    cls = _classify_status(code, details)
    return cls(message, code=code, details=details, cause=exc)
