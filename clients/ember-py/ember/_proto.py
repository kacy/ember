"""Internal protobuf conversion and request-builder helpers shared by client and pipeline."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from ember.proto.ember.v1 import ember_pb2

_METRIC_MAP: dict[str, int] = {
    "cosine": ember_pb2.VECTOR_METRIC_COSINE,
    "euclidean": ember_pb2.VECTOR_METRIC_EUCLIDEAN,
    "ip": ember_pb2.VECTOR_METRIC_INNER_PRODUCT,
}

_QUANTIZATION_MAP: dict[str, int] = {
    "none": ember_pb2.VECTOR_QUANTIZATION_NONE,
    "f16": ember_pb2.VECTOR_QUANTIZATION_F16,
    "i8": ember_pb2.VECTOR_QUANTIZATION_I8,
}


def _resolve_enum(name: str, value: str, mapping: dict[str, int]) -> int:
    if value not in mapping:
        expected = ", ".join(mapping)
        raise ValueError(f"unknown {name} {value!r}; expected one of: {expected}")
    return mapping[value]


def _resolve_metric(metric: str) -> int:
    return _resolve_enum("metric", metric, _METRIC_MAP)


def _resolve_quantization(quantization: str) -> int:
    return _resolve_enum("quantization", quantization, _QUANTIZATION_MAP)


def _opt_value(resp: Any) -> Any:
    return resp.value if resp.HasField("value") else None


def _opt_values(values: Iterable[Any]) -> list[bytes | None]:
    return [v.value if v.HasField("value") else None for v in values]


def _kv_pairs(pairs: dict[str, bytes]) -> list[ember_pb2.KeyValue]:
    return [ember_pb2.KeyValue(key=k, value=v) for k, v in pairs.items()]


def _field_values(fields: dict[str, bytes]) -> list[ember_pb2.FieldValue]:
    return [ember_pb2.FieldValue(field=f, value=v) for f, v in fields.items()]


def _hash_dict(fields: Iterable[Any]) -> dict[str, bytes]:
    return {fv.field: fv.value for fv in fields}


def _score_members(members: dict[str, float]) -> list[ember_pb2.ScoreMember]:
    return [
        ember_pb2.ScoreMember(score=score, member=member)
        for member, score in members.items()
    ]


def _score_pairs(members: Iterable[Any]) -> list[tuple[str, float]]:
    return [(m.member, m.score) for m in members]


def _vsim_results(results: Iterable[Any]) -> list[tuple[str, float]]:
    return [(r.element, r.distance) for r in results]


def _build_set_request(
    key: str,
    value: bytes,
    ex: int | None = None,
    px: int | None = None,
    nx: bool = False,
    xx: bool = False,
) -> ember_pb2.SetRequest:
    req = ember_pb2.SetRequest(key=key, value=value, nx=nx, xx=xx)
    if px is not None:
        req.expire_millis = px
    elif ex is not None:
        req.expire_seconds = ex
    return req


def _build_zadd_request(
    key: str,
    members: dict[str, float],
    nx: bool = False,
    xx: bool = False,
    gt: bool = False,
    lt: bool = False,
    ch: bool = False,
) -> ember_pb2.ZAddRequest:
    return ember_pb2.ZAddRequest(
        key=key,
        members=_score_members(members),
        nx=nx,
        xx=xx,
        gt=gt,
        lt=lt,
        ch=ch,
    )


def _build_vadd_request(
    key: str,
    element: str,
    vector: list[float],
    metric: str = "cosine",
    m: int = 16,
    ef: int = 64,
    quantization: str = "none",
) -> ember_pb2.VAddRequest:
    return ember_pb2.VAddRequest(
        key=key,
        element=element,
        vector=vector,
        metric=_resolve_metric(metric),
        quantization=_resolve_quantization(quantization),
        connectivity=m,
        ef_construction=ef,
    )


def _build_vsim_request(
    key: str,
    query: list[float],
    count: int = 10,
    ef_search: int | None = None,
) -> ember_pb2.VSimRequest:
    req = ember_pb2.VSimRequest(key=key, query=query, count=count)
    if ef_search is not None:
        req.ef_search = ef_search
    return req


def _build_ping_request(message: str | None = None) -> ember_pb2.PingRequest:
    req = ember_pb2.PingRequest()
    if message is not None:
        req.message = message
    return req


def _build_scan_request(
    req_cls: type[Any],
    cursor: int = 0,
    pattern: str | None = None,
    count: int = 0,
    *,
    key: str | None = None,
) -> Any:
    kwargs: dict[str, Any] = {"cursor": cursor, "count": count}
    if key is not None:
        kwargs["key"] = key
    req = req_cls(**kwargs)
    if pattern is not None:
        req.pattern = pattern
    return req


def _build_zrangebyscore_request(
    req_cls: type[Any],
    key: str,
    min_score: str,
    max_score: str,
    offset: int | None = None,
    count: int | None = None,
    with_scores: bool = False,
) -> Any:
    req = req_cls(key=key, min=min_score, max=max_score, with_scores=with_scores)
    if offset is not None:
        req.offset = offset
    if count is not None:
        req.count = count
    return req


def _build_rand_count_request(
    req_cls: type[Any],
    key: str,
    count: int | None = None,
    **extra: Any,
) -> Any:
    req = req_cls(key=key, **extra)
    if count is not None:
        req.has_count = True
        req.count = count
    return req
