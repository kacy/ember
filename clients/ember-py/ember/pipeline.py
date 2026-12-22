"""Bidirectional streaming pipeline for the ember Python gRPC client."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import grpc

from ember._proto import (
    _build_ping_request,
    _build_set_request,
    _build_vadd_request,
    _build_vsim_request,
    _build_zadd_request,
    _field_values,
    _hash_dict,
    _kv_pairs,
    _opt_value,
    _opt_values,
    _score_pairs,
    _vsim_results,
)
from ember.errors import EmberError, wrap_grpc_error
from ember.proto.ember.v1 import ember_pb2

if TYPE_CHECKING:
    from ember.client import EmberClient

_PIPELINE_KIND_TO_STATUS: dict[int, grpc.StatusCode] = {
    ember_pb2.ERROR_KIND_WRONG_TYPE: grpc.StatusCode.FAILED_PRECONDITION,
    ember_pb2.ERROR_KIND_OUT_OF_MEMORY: grpc.StatusCode.RESOURCE_EXHAUSTED,
    ember_pb2.ERROR_KIND_INVALID_ARGUMENT: grpc.StatusCode.INVALID_ARGUMENT,
    ember_pb2.ERROR_KIND_INTERNAL: grpc.StatusCode.INTERNAL,
}


class PipelineError(EmberError):
    """Application-level error returned for a single command inside a pipeline."""

    def __init__(self, message: str, kind: int = 0) -> None:
        super().__init__(
            message,
            code=_PIPELINE_KIND_TO_STATUS.get(kind),
            details=message,
        )
        self.message = message
        self.kind = kind


def _expect_field(resp: ember_pb2.PipelineResponse, expected: str) -> Any:
    actual = resp.WhichOneof("result")
    if actual != expected:
        raise RuntimeError(
            f"ember pipeline: expected {expected!r} response, got {actual!r}"
        )
    return getattr(resp, expected)


def _decode_int(resp: ember_pb2.PipelineResponse) -> int:
    return _expect_field(resp, "int_val").value


def _decode_bool(resp: ember_pb2.PipelineResponse) -> bool:
    return _expect_field(resp, "bool_val").value


def _decode_get(resp: ember_pb2.PipelineResponse) -> bytes | None:
    return _opt_value(_expect_field(resp, "get"))


def _decode_del(resp: ember_pb2.PipelineResponse) -> int:
    return _expect_field(resp, "del").deleted


def _decode_ttl(resp: ember_pb2.PipelineResponse) -> int:
    return _expect_field(resp, "ttl").value


def _decode_void(field: str) -> Callable[[ember_pb2.PipelineResponse], None]:
    def _decode(resp: ember_pb2.PipelineResponse) -> None:
        _expect_field(resp, field)
        return None

    return _decode


_decode_mset = _decode_void("mset")


class Pipeline:
    """Batches commands over a single bidirectional gRPC Pipeline stream.

    Usage::

        with client.pipeline() as pipe:
            pipe.set("k1", b"v1")
            pipe.get("k1")
            pipe.incr("counter")
            results = pipe.execute()

    Or fluent chaining::

        results = client.pipeline().set("k1", b"v1").get("k1").execute()
    """

    def __init__(self, client: EmberClient) -> None:
        self._client = client
        self._entries: list[
            tuple[ember_pb2.PipelineRequest, Callable[[ember_pb2.PipelineResponse], Any]]
        ] = []

    def __enter__(self) -> Pipeline:
        return self

    def __exit__(self, *_: Any) -> None:
        self.reset()

    def __len__(self) -> int:
        return len(self._entries)

    def reset(self) -> None:
        """Discard any queued commands without executing them."""
        self._entries.clear()

    def _queue(
        self,
        req: ember_pb2.PipelineRequest,
        decoder: Callable[[ember_pb2.PipelineResponse], Any],
    ) -> Pipeline:
        self._entries.append((req, decoder))
        return self

    def add(self, request: ember_pb2.PipelineRequest) -> Pipeline:
        """Queue any raw protobuf PipelineRequest; its result is the raw PipelineResponse."""
        cloned = ember_pb2.PipelineRequest()
        cloned.CopyFrom(request)
        return self._queue(cloned, lambda resp: resp)

    def execute(
        self,
        raise_on_error: bool = True,
        *,
        timeout: float | None = None,
    ) -> list[Any]:
        """Send all queued commands on a single Pipeline stream and return results in order.

        If ``raise_on_error`` is True (default), raises the first :class:`PipelineError`
        after draining the response stream. If False, :class:`PipelineError` instances
        are placed directly into the corresponding slots of the returned list.
        ``timeout`` overrides the client's default timeout (in seconds) for this batch.
        """
        effective_timeout = self._client._resolve_timeout(timeout)
        entries = self._entries
        self._entries = []
        if not entries:
            return []

        requests: list[ember_pb2.PipelineRequest] = []
        for idx, (req, _) in enumerate(entries):
            req.id = idx + 1
            requests.append(req)

        results: list[Any] = [None] * len(entries)
        seen = [False] * len(entries)
        first_error: PipelineError | None = None

        call_kwargs: dict[str, Any] = {"metadata": self._client._metadata()}
        if effective_timeout is not None:
            call_kwargs["timeout"] = effective_timeout

        stream = None
        completed = False
        try:
            stream = self._client._stub.Pipeline(iter(requests), **call_kwargs)
            for resp in stream:
                if resp.id == 0 or resp.id > len(entries):
                    raise RuntimeError(f"ember pipeline: unexpected response id {resp.id}")
                idx = resp.id - 1
                seen[idx] = True
                if resp.WhichOneof("result") == "error":
                    err = PipelineError(resp.error.message, kind=resp.error.kind)
                    results[idx] = err
                    if first_error is None:
                        first_error = err
                else:
                    _, decoder = entries[idx]
                    results[idx] = decoder(resp)
            completed = True
        except grpc.RpcError as exc:
            raise wrap_grpc_error(exc) from exc
        finally:
            if not completed and stream is not None:
                cancel = getattr(stream, "cancel", None)
                if callable(cancel):
                    cancel()

        for idx, ok in enumerate(seen):
            if not ok:
                raise RuntimeError(
                    f"ember pipeline: missing response for command {idx + 1}"
                )

        if raise_on_error and first_error is not None:
            raise first_error
        return results

    # --- strings ---

    def get(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(get=ember_pb2.GetRequest(key=key)),
            _decode_get,
        )

    def set(
        self,
        key: str,
        value: bytes,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                set=_build_set_request(key, value, ex=ex, px=px, nx=nx, xx=xx)
            ),
            lambda r: _expect_field(r, "set").ok,
        )

    def mget(self, *keys: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(mget=ember_pb2.MGetRequest(keys=list(keys))),
            lambda r: _opt_values(_expect_field(r, "mget").values),
        )

    def mset(self, pairs: dict[str, bytes]) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                mset=ember_pb2.MSetRequest(pairs=_kv_pairs(pairs))
            ),
            _decode_mset,
        )

    def incr(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(incr=ember_pb2.IncrRequest(key=key)),
            _decode_int,
        )

    def incr_by(self, key: str, delta: int) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                incr_by=ember_pb2.IncrByRequest(key=key, delta=delta)
            ),
            _decode_int,
        )

    def decr(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(decr=ember_pb2.DecrRequest(key=key)),
            _decode_int,
        )

    def decr_by(self, key: str, delta: int) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                decr_by=ember_pb2.DecrByRequest(key=key, delta=delta)
            ),
            _decode_int,
        )

    def incr_by_float(self, key: str, delta: float) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                incr_by_float=ember_pb2.IncrByFloatRequest(key=key, delta=delta)
            ),
            lambda r: float(_expect_field(r, "float_val").value),
        )

    def append(self, key: str, value: bytes) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                append=ember_pb2.AppendRequest(key=key, value=value)
            ),
            _decode_int,
        )

    def strlen(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(strlen=ember_pb2.StrlenRequest(key=key)),
            _decode_int,
        )

    # --- keys ---

    def delete(self, *keys: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(**{"del": ember_pb2.DelRequest(keys=list(keys))}),
            _decode_del,
        )

    def unlink(self, *keys: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(unlink=ember_pb2.UnlinkRequest(keys=list(keys))),
            _decode_del,
        )

    def exists(self, *keys: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(exists=ember_pb2.ExistsRequest(keys=list(keys))),
            _decode_int,
        )

    def expire(self, key: str, seconds: int) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                expire=ember_pb2.ExpireRequest(key=key, seconds=seconds)
            ),
            _decode_bool,
        )

    def pexpire(self, key: str, milliseconds: int) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                pexpire=ember_pb2.PExpireRequest(key=key, milliseconds=milliseconds)
            ),
            _decode_bool,
        )

    def persist(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(persist=ember_pb2.PersistRequest(key=key)),
            _decode_bool,
        )

    def ttl(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(ttl=ember_pb2.TtlRequest(key=key)),
            _decode_ttl,
        )

    def pttl(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(pttl=ember_pb2.PTtlRequest(key=key)),
            _decode_ttl,
        )

    def type(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(type=ember_pb2.TypeRequest(key=key)),
            lambda r: _expect_field(r, "type").type_name,
        )

    # --- lists ---

    def lpush(self, key: str, *values: bytes) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                lpush=ember_pb2.LPushRequest(key=key, values=list(values))
            ),
            _decode_int,
        )

    def rpush(self, key: str, *values: bytes) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                rpush=ember_pb2.RPushRequest(key=key, values=list(values))
            ),
            _decode_int,
        )

    def lpop(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(lpop=ember_pb2.LPopRequest(key=key)),
            _decode_get,
        )

    def rpop(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(rpop=ember_pb2.RPopRequest(key=key)),
            _decode_get,
        )

    def lrange(self, key: str, start: int, stop: int) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                lrange=ember_pb2.LRangeRequest(key=key, start=start, stop=stop)
            ),
            lambda r: list(_expect_field(r, "array").values),
        )

    def llen(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(llen=ember_pb2.LLenRequest(key=key)),
            _decode_int,
        )

    # --- hashes ---

    def hset(self, key: str, fields: dict[str, bytes]) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                hset=ember_pb2.HSetRequest(key=key, fields=_field_values(fields))
            ),
            _decode_int,
        )

    def hget(self, key: str, field: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(hget=ember_pb2.HGetRequest(key=key, field=field)),
            _decode_get,
        )

    def hgetall(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(hgetall=ember_pb2.HGetAllRequest(key=key)),
            lambda r: _hash_dict(_expect_field(r, "hash").fields),
        )

    def hdel(self, key: str, *fields: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                hdel=ember_pb2.HDelRequest(key=key, fields=list(fields))
            ),
            _decode_int,
        )

    def hincrby(self, key: str, field: str, delta: int) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                hincr_by=ember_pb2.HIncrByRequest(key=key, field=field, delta=delta)
            ),
            _decode_int,
        )

    # --- sets ---

    def sadd(self, key: str, *members: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                sadd=ember_pb2.SAddRequest(key=key, members=list(members))
            ),
            _decode_int,
        )

    def srem(self, key: str, *members: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                srem=ember_pb2.SRemRequest(key=key, members=list(members))
            ),
            _decode_int,
        )

    def smembers(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(smembers=ember_pb2.SMembersRequest(key=key)),
            lambda r: set(_expect_field(r, "keys").keys),
        )

    def sismember(self, key: str, member: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                sismember=ember_pb2.SIsMemberRequest(key=key, member=member)
            ),
            _decode_bool,
        )

    def scard(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(scard=ember_pb2.SCardRequest(key=key)),
            _decode_int,
        )

    # --- sorted sets ---

    def zadd(
        self,
        key: str,
        members: dict[str, float],
        nx: bool = False,
        xx: bool = False,
        gt: bool = False,
        lt: bool = False,
        ch: bool = False,
    ) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                zadd=_build_zadd_request(
                    key, members, nx=nx, xx=xx, gt=gt, lt=lt, ch=ch
                )
            ),
            _decode_int,
        )

    def zrem(self, key: str, *members: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                zrem=ember_pb2.ZRemRequest(key=key, members=list(members))
            ),
            _decode_int,
        )

    def zscore(self, key: str, member: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                zscore=ember_pb2.ZScoreRequest(key=key, member=member)
            ),
            lambda r: _opt_value(_expect_field(r, "optional_float")),
        )

    def zrank(self, key: str, member: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                zrank=ember_pb2.ZRankRequest(key=key, member=member)
            ),
            lambda r: _opt_value(_expect_field(r, "optional_int")),
        )

    def zcard(self, key: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(zcard=ember_pb2.ZCardRequest(key=key)),
            _decode_int,
        )

    def zrange(
        self, key: str, start: int, stop: int, with_scores: bool = False
    ) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                zrange=ember_pb2.ZRangeRequest(
                    key=key, start=start, stop=stop, with_scores=with_scores
                )
            ),
            lambda r: _score_pairs(_expect_field(r, "zrange").members),
        )

    # --- vectors ---

    def vadd(
        self,
        key: str,
        element: str,
        vector: list[float],
        metric: str = "cosine",
        m: int = 16,
        ef: int = 64,
        quantization: str = "none",
    ) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                vadd=_build_vadd_request(
                    key,
                    element,
                    vector,
                    metric=metric,
                    m=m,
                    ef=ef,
                    quantization=quantization,
                )
            ),
            _decode_bool,
        )

    def vsim(
        self,
        key: str,
        query: list[float],
        count: int = 10,
        ef_search: int | None = None,
    ) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                vsim=_build_vsim_request(key, query, count=count, ef_search=ef_search)
            ),
            lambda r: _vsim_results(_expect_field(r, "vsim").results),
        )

    # --- pub/sub & server ---

    def publish(self, channel: str, message: bytes) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(
                publish=ember_pb2.PublishRequest(channel=channel, message=message)
            ),
            _decode_int,
        )

    def ping(self, message: str | None = None) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(ping=_build_ping_request(message)),
            lambda r: _expect_field(r, "ping").message,
        )

    def echo(self, message: str) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(echo=ember_pb2.EchoRequest(message=message)),
            lambda r: _expect_field(r, "echo").message,
        )

    def dbsize(self) -> Pipeline:
        return self._queue(
            ember_pb2.PipelineRequest(dbsize=ember_pb2.DbSizeRequest()),
            _decode_int,
        )
