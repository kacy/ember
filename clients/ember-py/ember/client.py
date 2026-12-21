"""High-level ember gRPC client for Python."""

from __future__ import annotations

from typing import TYPE_CHECKING

import grpc

from ember.proto.ember.v1 import ember_pb2, ember_pb2_grpc

if TYPE_CHECKING:
    from ember.pipeline import Pipeline

_METRIC_MAP = {
    "cosine": ember_pb2.VECTOR_METRIC_COSINE,
    "euclidean": ember_pb2.VECTOR_METRIC_EUCLIDEAN,
    "ip": ember_pb2.VECTOR_METRIC_INNER_PRODUCT,
}

_QUANTIZATION_MAP = {
    "none": ember_pb2.VECTOR_QUANTIZATION_NONE,
    "f16": ember_pb2.VECTOR_QUANTIZATION_F16,
    "i8": ember_pb2.VECTOR_QUANTIZATION_I8,
}


def _resolve_metric(metric: str) -> int:
    if metric not in _METRIC_MAP:
        raise ValueError(
            f"unknown metric {metric!r}; expected one of: cosine, euclidean, ip"
        )
    return _METRIC_MAP[metric]


def _resolve_quantization(quantization: str) -> int:
    if quantization not in _QUANTIZATION_MAP:
        raise ValueError(
            f"unknown quantization {quantization!r}; expected one of: none, f16, i8"
        )
    return _QUANTIZATION_MAP[quantization]


def _opt_bytes(resp) -> bytes | None:
    return resp.value if resp.HasField("value") else None


def _opt_values(values) -> list[bytes | None]:
    return [v.value if v.HasField("value") else None for v in values]


def _opt_scalar(resp):
    return resp.value if resp.HasField("value") else None


def _kv_pairs(pairs: dict[str, bytes]) -> list[ember_pb2.KeyValue]:
    return [ember_pb2.KeyValue(key=k, value=v) for k, v in pairs.items()]


def _field_values(fields: dict[str, bytes]) -> list[ember_pb2.FieldValue]:
    return [ember_pb2.FieldValue(field=f, value=v) for f, v in fields.items()]


def _hash_dict(fields) -> dict[str, bytes]:
    return {fv.field: fv.value for fv in fields}


def _score_members(members: dict[str, float]) -> list[ember_pb2.ScoreMember]:
    return [
        ember_pb2.ScoreMember(score=score, member=member)
        for member, score in members.items()
    ]


def _score_pairs(members) -> list[tuple[str, float]]:
    return [(m.member, m.score) for m in members]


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


class EmberClient:
    """A gRPC client for the ember cache server.

    Usage::

        client = EmberClient("localhost:6380")
        client.set("key", b"value")
        value = client.get("key")
        client.close()

    Or as a context manager::

        with EmberClient("localhost:6380") as client:
            client.set("key", b"value")
    """

    def __init__(
        self,
        addr: str = "localhost:6380",
        password: str | None = None,
        username: str | None = None,
        tls: bool = False,
        root_certificates: bytes | None = None,
    ):
        """Connects to ``addr``.

        ``username`` picks the ACL user the password belongs to; without it
        the password is checked against the default user. ``tls`` connects
        over TLS, which a server with ``tls-port`` set requires for gRPC.
        ``root_certificates`` are PEM CA certificates to trust, and turn TLS
        on; without them the system's are used.
        """
        if tls or root_certificates is not None:
            credentials = grpc.ssl_channel_credentials(root_certificates)
            self._channel = grpc.secure_channel(addr, credentials)
        else:
            self._channel = grpc.insecure_channel(addr)
        self._stub = ember_pb2_grpc.EmberCacheStub(self._channel)
        self._password = password
        self._username = username

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        """Close the underlying gRPC channel."""
        self._channel.close()

    def _metadata(self) -> list[tuple[str, str]]:
        if not self._password:
            return []
        if self._username:
            return [("username", self._username), ("authorization", self._password)]
        return [("authorization", self._password)]

    def pipeline(self) -> Pipeline:
        """Create a bidirectional streaming pipeline for batching commands."""
        from ember.pipeline import Pipeline

        return Pipeline(self)

    # --- strings ---

    def get(self, key: str) -> bytes | None:
        """Get the value for a key, or None if it doesn't exist."""
        resp = self._stub.Get(
            ember_pb2.GetRequest(key=key),
            metadata=self._metadata(),
        )
        return _opt_bytes(resp)

    def set(
        self,
        key: str,
        value: bytes,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        """Set a key-value pair. Returns True if the key was set."""
        req = _build_set_request(key, value, ex=ex, px=px, nx=nx, xx=xx)
        resp = self._stub.Set(req, metadata=self._metadata())
        return resp.ok

    def mget(self, *keys: str) -> list[bytes | None]:
        """Get values for multiple keys; missing keys are None."""
        resp = self._stub.MGet(
            ember_pb2.MGetRequest(keys=list(keys)),
            metadata=self._metadata(),
        )
        return _opt_values(resp.values)

    def mset(self, pairs: dict[str, bytes]) -> None:
        """Set multiple key-value pairs atomically."""
        self._stub.MSet(
            ember_pb2.MSetRequest(pairs=_kv_pairs(pairs)),
            metadata=self._metadata(),
        )

    def getset(self, key: str, value: bytes) -> bytes | None:
        """Set key to value and return the old value, or None if the key didn't exist."""
        resp = self._stub.Getset(
            ember_pb2.GetsetRequest(key=key, value=value),
            metadata=self._metadata(),
        )
        return _opt_bytes(resp)

    def msetnx(self, pairs: dict[str, bytes]) -> bool:
        """Set multiple keys only if none exist. Returns True if all were set."""
        resp = self._stub.Msetnx(
            ember_pb2.MsetnxRequest(pairs=_kv_pairs(pairs)),
            metadata=self._metadata(),
        )
        return resp.value

    def incr(self, key: str) -> int:
        """Increment a key by 1. Returns the new value."""
        resp = self._stub.Incr(
            ember_pb2.IncrRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def incr_by(self, key: str, delta: int) -> int:
        """Increment a key by delta. Returns the new value."""
        resp = self._stub.IncrBy(
            ember_pb2.IncrByRequest(key=key, delta=delta),
            metadata=self._metadata(),
        )
        return resp.value

    def decr(self, key: str) -> int:
        """Decrement a key by 1. Returns the new value."""
        resp = self._stub.Decr(
            ember_pb2.DecrRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def decr_by(self, key: str, delta: int) -> int:
        """Decrement a key by delta. Returns the new value."""
        resp = self._stub.DecrBy(
            ember_pb2.DecrByRequest(key=key, delta=delta),
            metadata=self._metadata(),
        )
        return resp.value

    def incr_by_float(self, key: str, delta: float) -> float:
        """Increment a key by a floating-point delta. Returns the new value."""
        resp = self._stub.IncrByFloat(
            ember_pb2.IncrByFloatRequest(key=key, delta=delta),
            metadata=self._metadata(),
        )
        return float(resp.value)

    def append(self, key: str, value: bytes) -> int:
        """Append bytes to a string key. Returns the new byte length."""
        resp = self._stub.Append(
            ember_pb2.AppendRequest(key=key, value=value),
            metadata=self._metadata(),
        )
        return resp.value

    def strlen(self, key: str) -> int:
        """Return the byte length of the string at key, or 0 if absent."""
        resp = self._stub.Strlen(
            ember_pb2.StrlenRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def getdel(self, key: str) -> bytes | None:
        """Atomically get and delete key, or return None if absent."""
        resp = self._stub.GetDel(
            ember_pb2.GetDelRequest(key=key),
            metadata=self._metadata(),
        )
        return _opt_bytes(resp)

    def getex(
        self,
        key: str,
        ex: int | None = None,
        px: int | None = None,
        persist: bool = False,
    ) -> bytes | None:
        """Get key and optionally update or clear its expiration."""
        req = ember_pb2.GetExRequest(key=key, persist=persist)
        if px is not None:
            req.expire_millis = px
        elif ex is not None:
            req.expire_seconds = ex
        resp = self._stub.GetEx(req, metadata=self._metadata())
        return _opt_bytes(resp)

    def getrange(self, key: str, start: int, end: int) -> bytes:
        """Return the byte substring [start, end] of key."""
        resp = self._stub.GetRange(
            ember_pb2.GetRangeRequest(key=key, start=start, end=end),
            metadata=self._metadata(),
        )
        return resp.value if resp.HasField("value") else b""

    def setrange(self, key: str, offset: int, value: bytes) -> int:
        """Overwrite bytes of key starting at offset. Returns the new byte length."""
        resp = self._stub.SetRange(
            ember_pb2.SetRangeRequest(key=key, offset=offset, value=value),
            metadata=self._metadata(),
        )
        return resp.value

    # --- keys ---

    def delete(self, *keys: str) -> int:
        """Delete keys. Returns the number of keys removed."""
        resp = self._stub.Del(
            ember_pb2.DelRequest(keys=list(keys)),
            metadata=self._metadata(),
        )
        return resp.deleted

    def unlink(self, *keys: str) -> int:
        """Async delete keys (background deallocation). Returns count removed."""
        resp = self._stub.Unlink(
            ember_pb2.UnlinkRequest(keys=list(keys)),
            metadata=self._metadata(),
        )
        return resp.deleted

    def exists(self, *keys: str) -> int:
        """Returns the number of keys that exist."""
        resp = self._stub.Exists(
            ember_pb2.ExistsRequest(keys=list(keys)),
            metadata=self._metadata(),
        )
        return resp.value

    def expire(self, key: str, seconds: int) -> bool:
        """Set a timeout on a key in seconds. Returns True if the timeout was set."""
        resp = self._stub.Expire(
            ember_pb2.ExpireRequest(key=key, seconds=seconds),
            metadata=self._metadata(),
        )
        return resp.value

    def pexpire(self, key: str, milliseconds: int) -> bool:
        """Set a timeout on a key in milliseconds. Returns True if set."""
        resp = self._stub.PExpire(
            ember_pb2.PExpireRequest(key=key, milliseconds=milliseconds),
            metadata=self._metadata(),
        )
        return resp.value

    def persist(self, key: str) -> bool:
        """Remove the expiry from a key. Returns True if an expiry was removed."""
        resp = self._stub.Persist(
            ember_pb2.PersistRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def ttl(self, key: str) -> int:
        """Returns remaining TTL in seconds. -1 = no expiry, -2 = not found."""
        resp = self._stub.Ttl(
            ember_pb2.TtlRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def pttl(self, key: str) -> int:
        """Returns remaining TTL in milliseconds. -1 = no expiry, -2 = not found."""
        resp = self._stub.PTtl(
            ember_pb2.PTtlRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def expiretime(self, key: str) -> int:
        """Get the absolute unix expiry timestamp in seconds (-1 = no expiry, -2 = missing)."""
        resp = self._stub.Expiretime(
            ember_pb2.ExpiretimeRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def pexpiretime(self, key: str) -> int:
        """Get the absolute unix expiry timestamp in milliseconds."""
        resp = self._stub.Pexpiretime(
            ember_pb2.PexpiretimeRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def expireat(self, key: str, timestamp: int) -> bool:
        """Set expiry at an absolute unix timestamp (seconds)."""
        resp = self._stub.Expireat(
            ember_pb2.ExpireatRequest(key=key, timestamp=timestamp),
            metadata=self._metadata(),
        )
        return resp.value

    def pexpireat(self, key: str, timestamp_ms: int) -> bool:
        """Set expiry at an absolute unix timestamp (milliseconds)."""
        resp = self._stub.Pexpireat(
            ember_pb2.PexpireatRequest(key=key, timestamp_ms=timestamp_ms),
            metadata=self._metadata(),
        )
        return resp.value

    def type(self, key: str) -> str:
        """Return the type stored at key ('string', 'list', 'set', 'zset', 'hash', or 'none')."""
        resp = self._stub.Type(
            ember_pb2.TypeRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.type_name

    def keys(self, pattern: str = "*") -> list[str]:
        """Return all keys matching glob pattern."""
        resp = self._stub.Keys(
            ember_pb2.KeysRequest(pattern=pattern),
            metadata=self._metadata(),
        )
        return list(resp.keys)

    def rename(self, key: str, new_key: str) -> None:
        """Rename key to new_key."""
        self._stub.Rename(
            ember_pb2.RenameRequest(key=key, new_key=new_key),
            metadata=self._metadata(),
        )

    def scan(
        self,
        cursor: int = 0,
        pattern: str | None = None,
        count: int = 0,
    ) -> tuple[int, list[str]]:
        """Iterate over the keyspace. Returns (next_cursor, keys); 0 means complete."""
        req = ember_pb2.ScanRequest(cursor=cursor, count=count)
        if pattern is not None:
            req.pattern = pattern
        resp = self._stub.Scan(req, metadata=self._metadata())
        return resp.cursor, list(resp.keys)

    def copy(self, source: str, destination: str, replace: bool = False) -> bool:
        """Copy source key to destination. Pass replace=True to overwrite."""
        resp = self._stub.Copy(
            ember_pb2.CopyRequest(
                source=source, destination=destination, replace=replace
            ),
            metadata=self._metadata(),
        )
        return resp.value

    def randomkey(self) -> str | None:
        """Return a random key from the database, or None if empty."""
        resp = self._stub.RandomKey(
            ember_pb2.RandomKeyRequest(),
            metadata=self._metadata(),
        )
        raw = _opt_bytes(resp)
        return raw.decode() if raw is not None else None

    def touch(self, *keys: str) -> int:
        """Update last-access time for keys. Returns how many exist."""
        resp = self._stub.Touch(
            ember_pb2.TouchRequest(keys=list(keys)),
            metadata=self._metadata(),
        )
        return resp.value

    # --- bitmaps ---

    def getbit(self, key: str, offset: int) -> int:
        """Return the bit at offset in the string stored at key."""
        resp = self._stub.Getbit(
            ember_pb2.GetbitRequest(key=key, offset=offset),
            metadata=self._metadata(),
        )
        return resp.value

    def setbit(self, key: str, offset: int, value: int) -> int:
        """Set or clear the bit at offset. Returns the original bit value."""
        resp = self._stub.Setbit(
            ember_pb2.SetbitRequest(key=key, offset=offset, value=value),
            metadata=self._metadata(),
        )
        return resp.value

    def bitcount(
        self,
        key: str,
        start: int = 0,
        end: int = -1,
        unit: str = "BYTE",
        has_range: bool = False,
    ) -> int:
        """Count set bits in the string. Set has_range=True to use start/end/unit."""
        resp = self._stub.Bitcount(
            ember_pb2.BitcountRequest(
                key=key, has_range=has_range, start=start, end=end, unit=unit
            ),
            metadata=self._metadata(),
        )
        return resp.value

    def bitpos(
        self,
        key: str,
        bit: int,
        start: int = 0,
        end: int = -1,
        unit: str = "BYTE",
        has_range: bool = False,
    ) -> int:
        """Find the first set or clear bit. Set has_range=True to use start/end/unit."""
        resp = self._stub.Bitpos(
            ember_pb2.BitposRequest(
                key=key, bit=bit, has_range=has_range, start=start, end=end, unit=unit
            ),
            metadata=self._metadata(),
        )
        return resp.value

    def bitop(self, op: str, dest: str, *keys: str) -> int:
        """Perform a bitwise operation. op is 'AND', 'OR', 'XOR', or 'NOT'."""
        resp = self._stub.Bitop(
            ember_pb2.BitopRequest(op=op, dest=dest, keys=list(keys)),
            metadata=self._metadata(),
        )
        return resp.value

    # --- lists ---

    def lpush(self, key: str, *values: bytes) -> int:
        """Prepend values to a list. Returns the new length."""
        resp = self._stub.LPush(
            ember_pb2.LPushRequest(key=key, values=list(values)),
            metadata=self._metadata(),
        )
        return resp.value

    def rpush(self, key: str, *values: bytes) -> int:
        """Append values to a list. Returns the new length."""
        resp = self._stub.RPush(
            ember_pb2.RPushRequest(key=key, values=list(values)),
            metadata=self._metadata(),
        )
        return resp.value

    def lpop(self, key: str) -> bytes | None:
        """Remove and return the first element, or None if empty."""
        resp = self._stub.LPop(
            ember_pb2.LPopRequest(key=key),
            metadata=self._metadata(),
        )
        return _opt_bytes(resp)

    def rpop(self, key: str) -> bytes | None:
        """Remove and return the last element, or None if empty."""
        resp = self._stub.RPop(
            ember_pb2.RPopRequest(key=key),
            metadata=self._metadata(),
        )
        return _opt_bytes(resp)

    def lrange(self, key: str, start: int, stop: int) -> list[bytes]:
        """Return elements in the given range."""
        resp = self._stub.LRange(
            ember_pb2.LRangeRequest(key=key, start=start, stop=stop),
            metadata=self._metadata(),
        )
        return list(resp.values)

    def llen(self, key: str) -> int:
        """Return the length of a list."""
        resp = self._stub.LLen(
            ember_pb2.LLenRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def lindex(self, key: str, index: int) -> bytes | None:
        """Return the element at index, or None if out of range."""
        resp = self._stub.LIndex(
            ember_pb2.LIndexRequest(key=key, index=index),
            metadata=self._metadata(),
        )
        return _opt_bytes(resp)

    def lset(self, key: str, index: int, value: bytes) -> None:
        """Set the list element at index to value."""
        self._stub.LSet(
            ember_pb2.LSetRequest(key=key, index=index, value=value),
            metadata=self._metadata(),
        )

    def ltrim(self, key: str, start: int, stop: int) -> None:
        """Trim the list to contain only elements in [start, stop]."""
        self._stub.LTrim(
            ember_pb2.LTrimRequest(key=key, start=start, stop=stop),
            metadata=self._metadata(),
        )

    def linsert(
        self, key: str, before: bool, pivot: bytes, value: bytes
    ) -> int:
        """Insert value before or after pivot. Returns new length, or -1 if pivot not found."""
        resp = self._stub.LInsert(
            ember_pb2.LInsertRequest(
                key=key, before=before, pivot=pivot, value=value
            ),
            metadata=self._metadata(),
        )
        return resp.value

    def lrem(self, key: str, count: int, value: bytes) -> int:
        """Remove occurrences of value from list. Returns count removed."""
        resp = self._stub.LRem(
            ember_pb2.LRemRequest(key=key, count=count, value=value),
            metadata=self._metadata(),
        )
        return resp.value

    def lpos(
        self, key: str, value: bytes, count: int | None = None
    ) -> int | None:
        """Return the index of the first matching element, or None if absent."""
        req = ember_pb2.LPosRequest(key=key, value=value)
        if count is not None:
            req.count = count
        resp = self._stub.LPos(req, metadata=self._metadata())
        return _opt_scalar(resp)

    def lmove(
        self, source: str, destination: str, src_left: bool, dst_left: bool
    ) -> bytes | None:
        """Atomically pop from source and push to destination. Returns moved element or None."""
        resp = self._stub.LMove(
            ember_pb2.LMoveRequest(
                source=source,
                destination=destination,
                src_left=src_left,
                dst_left=dst_left,
            ),
            metadata=self._metadata(),
        )
        return _opt_bytes(resp)

    def lmpop(
        self, *keys: str, left: bool = True, count: int = 1
    ) -> tuple[str, list[bytes]] | None:
        """Pop elements from the first non-empty list. Returns (key, elements) or None."""
        resp = self._stub.Lmpop(
            ember_pb2.LmpopRequest(keys=list(keys), left=left, count=count),
            metadata=self._metadata(),
        )
        if not resp.found:
            return None
        return resp.key, list(resp.elements)

    # --- hashes ---

    def hset(self, key: str, fields: dict[str, bytes]) -> int:
        """Set fields in a hash. Returns the number of new fields."""
        resp = self._stub.HSet(
            ember_pb2.HSetRequest(key=key, fields=_field_values(fields)),
            metadata=self._metadata(),
        )
        return resp.value

    def hget(self, key: str, field: str) -> bytes | None:
        """Get a field from a hash, or None if it doesn't exist."""
        resp = self._stub.HGet(
            ember_pb2.HGetRequest(key=key, field=field),
            metadata=self._metadata(),
        )
        return _opt_bytes(resp)

    def hgetall(self, key: str) -> dict[str, bytes]:
        """Return all fields and values in a hash."""
        resp = self._stub.HGetAll(
            ember_pb2.HGetAllRequest(key=key),
            metadata=self._metadata(),
        )
        return _hash_dict(resp.fields)

    def hdel(self, key: str, *fields: str) -> int:
        """Remove fields from a hash. Returns the number removed."""
        resp = self._stub.HDel(
            ember_pb2.HDelRequest(key=key, fields=list(fields)),
            metadata=self._metadata(),
        )
        return resp.value

    def hexists(self, key: str, field: str) -> bool:
        """Return True if field exists in the hash at key."""
        resp = self._stub.HExists(
            ember_pb2.HExistsRequest(key=key, field=field),
            metadata=self._metadata(),
        )
        return resp.value

    def hlen(self, key: str) -> int:
        """Return the number of fields in a hash."""
        resp = self._stub.HLen(
            ember_pb2.HLenRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def hincrby(self, key: str, field: str, delta: int) -> int:
        """Increment the integer value of a hash field by delta."""
        resp = self._stub.HIncrBy(
            ember_pb2.HIncrByRequest(key=key, field=field, delta=delta),
            metadata=self._metadata(),
        )
        return resp.value

    def hkeys(self, key: str) -> list[str]:
        """Return all field names in a hash."""
        resp = self._stub.HKeys(
            ember_pb2.HKeysRequest(key=key),
            metadata=self._metadata(),
        )
        return list(resp.keys)

    def hvals(self, key: str) -> list[bytes]:
        """Return all field values in a hash."""
        resp = self._stub.HVals(
            ember_pb2.HValsRequest(key=key),
            metadata=self._metadata(),
        )
        return list(resp.values)

    def hmget(self, key: str, *fields: str) -> list[bytes | None]:
        """Return values for multiple hash fields; missing fields are None."""
        resp = self._stub.HMGet(
            ember_pb2.HMGetRequest(key=key, fields=list(fields)),
            metadata=self._metadata(),
        )
        return _opt_values(resp.values)

    def hscan(
        self,
        key: str,
        cursor: int = 0,
        pattern: str | None = None,
        count: int = 0,
    ) -> tuple[int, dict[str, bytes]]:
        """Iterate over fields in a hash. Returns (next_cursor, fields)."""
        req = ember_pb2.HScanRequest(key=key, cursor=cursor, count=count)
        if pattern is not None:
            req.pattern = pattern
        resp = self._stub.HScan(req, metadata=self._metadata())
        return resp.cursor, _hash_dict(resp.fields)

    def hrandfield(
        self, key: str, count: int | None = None, with_values: bool = False
    ) -> list[bytes]:
        """Get random field(s) from the hash. Returns a flat list (interleaved with values if with_values=True)."""
        req = ember_pb2.HrandfieldRequest(key=key, with_values=with_values)
        if count is not None:
            req.has_count = True
            req.count = count
        resp = self._stub.Hrandfield(req, metadata=self._metadata())
        return list(resp.values)

    # --- sets ---

    def sadd(self, key: str, *members: str) -> int:
        """Add members to a set. Returns the number of new members."""
        resp = self._stub.SAdd(
            ember_pb2.SAddRequest(key=key, members=list(members)),
            metadata=self._metadata(),
        )
        return resp.value

    def srem(self, key: str, *members: str) -> int:
        """Remove members from a set. Returns the number removed."""
        resp = self._stub.SRem(
            ember_pb2.SRemRequest(key=key, members=list(members)),
            metadata=self._metadata(),
        )
        return resp.value

    def smembers(self, key: str) -> set[str]:
        """Return all members of a set."""
        resp = self._stub.SMembers(
            ember_pb2.SMembersRequest(key=key),
            metadata=self._metadata(),
        )
        return set(resp.keys)

    def sismember(self, key: str, member: str) -> bool:
        """Return True if member belongs to the set."""
        resp = self._stub.SIsMember(
            ember_pb2.SIsMemberRequest(key=key, member=member),
            metadata=self._metadata(),
        )
        return resp.value

    def scard(self, key: str) -> int:
        """Return the number of members in a set."""
        resp = self._stub.SCard(
            ember_pb2.SCardRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def sunion(self, *keys: str) -> set[str]:
        """Return the union of the given sets."""
        resp = self._stub.SUnion(
            ember_pb2.SUnionRequest(keys=list(keys)),
            metadata=self._metadata(),
        )
        return set(resp.keys)

    def sinter(self, *keys: str) -> set[str]:
        """Return the intersection of the given sets."""
        resp = self._stub.SInter(
            ember_pb2.SInterRequest(keys=list(keys)),
            metadata=self._metadata(),
        )
        return set(resp.keys)

    def sdiff(self, *keys: str) -> set[str]:
        """Return members in the first set that are not in any subsequent set."""
        resp = self._stub.SDiff(
            ember_pb2.SDiffRequest(keys=list(keys)),
            metadata=self._metadata(),
        )
        return set(resp.keys)

    def sunionstore(self, destination: str, *keys: str) -> int:
        """Store the union of keys at destination. Returns resulting set size."""
        resp = self._stub.SUnionStore(
            ember_pb2.SUnionStoreRequest(destination=destination, keys=list(keys)),
            metadata=self._metadata(),
        )
        return resp.value

    def sinterstore(self, destination: str, *keys: str) -> int:
        """Store the intersection of keys at destination. Returns resulting set size."""
        resp = self._stub.SInterStore(
            ember_pb2.SInterStoreRequest(destination=destination, keys=list(keys)),
            metadata=self._metadata(),
        )
        return resp.value

    def sdiffstore(self, destination: str, *keys: str) -> int:
        """Store the difference of keys at destination. Returns resulting set size."""
        resp = self._stub.SDiffStore(
            ember_pb2.SDiffStoreRequest(destination=destination, keys=list(keys)),
            metadata=self._metadata(),
        )
        return resp.value

    def srandmember(self, key: str, count: int = 1) -> list[str]:
        """Return count random members (positive: unique, negative: repeats allowed)."""
        resp = self._stub.SRandMember(
            ember_pb2.SRandMemberRequest(key=key, count=count),
            metadata=self._metadata(),
        )
        return [v.decode() for v in resp.values]

    def spop(self, key: str, count: int = 1) -> list[str]:
        """Remove and return up to count random members from a set."""
        resp = self._stub.SPop(
            ember_pb2.SPopRequest(key=key, count=count),
            metadata=self._metadata(),
        )
        return [v.decode() for v in resp.values]

    def smismember(self, key: str, *members: str) -> list[bool]:
        """Return a list of booleans indicating membership for each member."""
        resp = self._stub.SMisMember(
            ember_pb2.SMisMemberRequest(key=key, members=list(members)),
            metadata=self._metadata(),
        )
        return list(resp.values)

    def sscan(
        self,
        key: str,
        cursor: int = 0,
        pattern: str | None = None,
        count: int = 0,
    ) -> tuple[int, list[str]]:
        """Iterate over members of a set. Returns (next_cursor, members)."""
        req = ember_pb2.SScanRequest(key=key, cursor=cursor, count=count)
        if pattern is not None:
            req.pattern = pattern
        resp = self._stub.SScan(req, metadata=self._metadata())
        return resp.cursor, list(resp.members)

    def smove(self, source: str, destination: str, member: str) -> bool:
        """Atomically move member from source to destination."""
        resp = self._stub.Smove(
            ember_pb2.SmoveRequest(
                source=source, destination=destination, member=member
            ),
            metadata=self._metadata(),
        )
        return resp.value

    def sintercard(self, *keys: str, limit: int = 0) -> int:
        """Return the cardinality of the set intersection. limit=0 means no limit."""
        resp = self._stub.Sintercard(
            ember_pb2.SintercardRequest(keys=list(keys), limit=limit),
            metadata=self._metadata(),
        )
        return resp.value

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
    ) -> int:
        """Add members with scores to a sorted set. Returns the number added (or changed if ch=True)."""
        resp = self._stub.ZAdd(
            _build_zadd_request(key, members, nx=nx, xx=xx, gt=gt, lt=lt, ch=ch),
            metadata=self._metadata(),
        )
        return resp.value

    def zrem(self, key: str, *members: str) -> int:
        """Remove members from a sorted set. Returns the number removed."""
        resp = self._stub.ZRem(
            ember_pb2.ZRemRequest(key=key, members=list(members)),
            metadata=self._metadata(),
        )
        return resp.value

    def zscore(self, key: str, member: str) -> float | None:
        """Return the score of member in a sorted set, or None if absent."""
        resp = self._stub.ZScore(
            ember_pb2.ZScoreRequest(key=key, member=member),
            metadata=self._metadata(),
        )
        return _opt_scalar(resp)

    def zrank(self, key: str, member: str) -> int | None:
        """Return the 0-based ascending rank of member, or None if absent."""
        resp = self._stub.ZRank(
            ember_pb2.ZRankRequest(key=key, member=member),
            metadata=self._metadata(),
        )
        return _opt_scalar(resp)

    def zrevrank(self, key: str, member: str) -> int | None:
        """Return the 0-based descending rank of member, or None if absent."""
        resp = self._stub.ZRevRank(
            ember_pb2.ZRevRankRequest(key=key, member=member),
            metadata=self._metadata(),
        )
        return _opt_scalar(resp)

    def zcard(self, key: str) -> int:
        """Return the number of members in a sorted set."""
        resp = self._stub.ZCard(
            ember_pb2.ZCardRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def zrange(
        self, key: str, start: int, stop: int, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return members in a sorted set within the given rank range (ascending)."""
        resp = self._stub.ZRange(
            ember_pb2.ZRangeRequest(
                key=key, start=start, stop=stop, with_scores=with_scores
            ),
            metadata=self._metadata(),
        )
        return _score_pairs(resp.members)

    def zrevrange(
        self, key: str, start: int, stop: int, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return members in a sorted set within the given rank range (descending)."""
        resp = self._stub.ZRevRange(
            ember_pb2.ZRevRangeRequest(
                key=key, start=start, stop=stop, with_scores=with_scores
            ),
            metadata=self._metadata(),
        )
        return _score_pairs(resp.members)

    def zcount(self, key: str, min_score: str, max_score: str) -> int:
        """Count members with scores in [min_score, max_score]."""
        resp = self._stub.ZCount(
            ember_pb2.ZCountRequest(key=key, min=min_score, max=max_score),
            metadata=self._metadata(),
        )
        return resp.value

    def zincrby(self, key: str, delta: float, member: str) -> float:
        """Increment the score of member by delta and return the new score."""
        resp = self._stub.ZIncrBy(
            ember_pb2.ZIncrByRequest(key=key, delta=delta, member=member),
            metadata=self._metadata(),
        )
        return float(resp.value)

    def zrangebyscore(
        self,
        key: str,
        min_score: str,
        max_score: str,
        offset: int | None = None,
        count: int | None = None,
        with_scores: bool = False,
    ) -> list[tuple[str, float]]:
        """Return members with scores in [min_score, max_score] (ascending)."""
        req = ember_pb2.ZRangeByScoreRequest(
            key=key, min=min_score, max=max_score, with_scores=with_scores
        )
        if offset is not None:
            req.offset = offset
        if count is not None:
            req.count = count
        resp = self._stub.ZRangeByScore(req, metadata=self._metadata())
        return _score_pairs(resp.members)

    def zrevrangebyscore(
        self,
        key: str,
        max_score: str,
        min_score: str,
        offset: int | None = None,
        count: int | None = None,
        with_scores: bool = False,
    ) -> list[tuple[str, float]]:
        """Return members with scores in [min_score, max_score] (descending, max before min)."""
        req = ember_pb2.ZRevRangeByScoreRequest(
            key=key, max=max_score, min=min_score, with_scores=with_scores
        )
        if offset is not None:
            req.offset = offset
        if count is not None:
            req.count = count
        resp = self._stub.ZRevRangeByScore(req, metadata=self._metadata())
        return _score_pairs(resp.members)

    def zpopmin(self, key: str, count: int = 1) -> list[tuple[str, float]]:
        """Remove and return up to count members with the lowest scores."""
        resp = self._stub.ZPopMin(
            ember_pb2.ZPopMinRequest(key=key, count=count),
            metadata=self._metadata(),
        )
        return _score_pairs(resp.members)

    def zpopmax(self, key: str, count: int = 1) -> list[tuple[str, float]]:
        """Remove and return up to count members with the highest scores."""
        resp = self._stub.ZPopMax(
            ember_pb2.ZPopMaxRequest(key=key, count=count),
            metadata=self._metadata(),
        )
        return _score_pairs(resp.members)

    def zdiff(
        self, *keys: str, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return members in the first sorted set not in any subsequent set."""
        resp = self._stub.ZDiff(
            ember_pb2.ZDiffRequest(keys=list(keys), with_scores=with_scores),
            metadata=self._metadata(),
        )
        return _score_pairs(resp.members)

    def zinter(
        self, *keys: str, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return the intersection of the given sorted sets."""
        resp = self._stub.ZInter(
            ember_pb2.ZInterRequest(keys=list(keys), with_scores=with_scores),
            metadata=self._metadata(),
        )
        return _score_pairs(resp.members)

    def zunion(
        self, *keys: str, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return the union of the given sorted sets."""
        resp = self._stub.ZUnion(
            ember_pb2.ZUnionRequest(keys=list(keys), with_scores=with_scores),
            metadata=self._metadata(),
        )
        return _score_pairs(resp.members)

    def zscan(
        self,
        key: str,
        cursor: int = 0,
        pattern: str | None = None,
        count: int = 0,
    ) -> tuple[int, list[tuple[str, float]]]:
        """Iterate over members of a sorted set. Returns (next_cursor, [(member, score)])."""
        req = ember_pb2.ZScanRequest(key=key, cursor=cursor, count=count)
        if pattern is not None:
            req.pattern = pattern
        resp = self._stub.ZScan(req, metadata=self._metadata())
        return resp.cursor, _score_pairs(resp.members)

    def zmpop(
        self, *keys: str, min: bool = True, count: int = 1
    ) -> tuple[str, list[tuple[str, float]]] | None:
        """Pop elements from the first non-empty sorted set. Returns (key, [(member, score)]) or None."""
        resp = self._stub.Zmpop(
            ember_pb2.ZmpopRequest(keys=list(keys), min=min, count=count),
            metadata=self._metadata(),
        )
        if not resp.found:
            return None
        return resp.key, _score_pairs(resp.members)

    def zrandmember(
        self, key: str, count: int | None = None, with_scores: bool = False
    ) -> list[bytes]:
        """Get random member(s) from the sorted set. Returns a flat list (interleaved with scores if with_scores=True)."""
        req = ember_pb2.ZrandmemberRequest(key=key, with_scores=with_scores)
        if count is not None:
            req.has_count = True
            req.count = count
        resp = self._stub.Zrandmember(req, metadata=self._metadata())
        return list(resp.values)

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
    ) -> bool:
        """Add a vector to a vector set. Returns True if newly added.

        The vector is sent as packed IEEE 754 floats — no string parsing.
        """
        req = _build_vadd_request(
            key, element, vector, metric=metric, m=m, ef=ef, quantization=quantization
        )
        resp = self._stub.VAdd(req, metadata=self._metadata())
        return resp.value

    def vadd_batch(
        self,
        key: str,
        entries: list[tuple[str, list[float]]],
        metric: str = "cosine",
        m: int = 16,
        ef: int = 64,
        quantization: str = "none",
    ) -> int:
        """Add multiple vectors to a vector set. Returns count of newly added elements.

        entries: list of (element, vector) tuples. All vectors must have the
        same dimensionality.
        """
        proto_metric = _resolve_metric(metric)
        proto_quant = _resolve_quantization(quantization)
        batch_entries = [
            ember_pb2.VAddBatchEntry(element=elem, vector=vec)
            for elem, vec in entries
        ]
        resp = self._stub.VAddBatch(
            ember_pb2.VAddBatchRequest(
                key=key,
                entries=batch_entries,
                metric=proto_metric,
                quantization=proto_quant,
                connectivity=m,
                ef_construction=ef,
            ),
            metadata=self._metadata(),
        )
        return resp.value

    def vsim(
        self,
        key: str,
        query: list[float],
        count: int = 10,
        ef_search: int | None = None,
    ) -> list[tuple[str, float]]:
        """Search for nearest neighbors. Returns (element, distance) pairs."""
        req = ember_pb2.VSimRequest(key=key, query=query, count=count)
        if ef_search is not None:
            req.ef_search = ef_search
        resp = self._stub.VSim(req, metadata=self._metadata())
        return [(r.element, r.distance) for r in resp.results]

    def vrem(self, key: str, element: str) -> bool:
        """Remove an element from a vector set. Returns True if removed."""
        resp = self._stub.VRem(
            ember_pb2.VRemRequest(key=key, element=element),
            metadata=self._metadata(),
        )
        return resp.value

    def vget(self, key: str, element: str) -> list[float] | None:
        """Return the stored vector for element, or None if not found."""
        resp = self._stub.VGet(
            ember_pb2.VGetRequest(key=key, element=element),
            metadata=self._metadata(),
        )
        if not resp.exists:
            return None
        return list(resp.vector)

    def vcard(self, key: str) -> int:
        """Return the number of elements in a vector set."""
        resp = self._stub.VCard(
            ember_pb2.VCardRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def vdim(self, key: str) -> int:
        """Return the dimensionality of vectors in a vector set."""
        resp = self._stub.VDim(
            ember_pb2.VDimRequest(key=key),
            metadata=self._metadata(),
        )
        return resp.value

    def vinfo(self, key: str) -> dict[str, str] | None:
        """Return metadata about a vector set, or None if the key does not exist."""
        resp = self._stub.VInfo(
            ember_pb2.VInfoRequest(key=key),
            metadata=self._metadata(),
        )
        if not resp.exists:
            return None
        return {fv.field: fv.value.decode() for fv in resp.info}

    # --- pub/sub ---

    def publish(self, channel: str, message: bytes) -> int:
        """Publish a message to a channel. Returns subscriber count."""
        resp = self._stub.Publish(
            ember_pb2.PublishRequest(channel=channel, message=message),
            metadata=self._metadata(),
        )
        return resp.value

    def subscribe(
        self,
        channels: list[str] | None = None,
        patterns: list[str] | None = None,
    ):
        """Subscribe to channels/patterns. Returns an iterator of events.

        Each event is a dict with keys: kind, channel, data, pattern.
        """
        req = ember_pb2.SubscribeRequest(
            channels=channels or [],
            patterns=patterns or [],
        )
        stream = self._stub.Subscribe(req, metadata=self._metadata())
        for event in stream:
            yield {
                "kind": event.kind,
                "channel": event.channel,
                "data": event.data,
                "pattern": event.pattern if event.HasField("pattern") else None,
            }

    def pubsub_channels(self, pattern: str | None = None) -> list[str]:
        """List active channels, optionally filtered by glob pattern."""
        req = ember_pb2.PubSubChannelsRequest()
        if pattern is not None:
            req.pattern = pattern
        resp = self._stub.PubSubChannels(req, metadata=self._metadata())
        return list(resp.keys)

    def pubsub_numsub(self, *channels: str) -> dict[str, int]:
        """Get subscriber counts for channels."""
        resp = self._stub.PubSubNumSub(
            ember_pb2.PubSubNumSubRequest(channels=list(channels)),
            metadata=self._metadata(),
        )
        return {c.channel: c.count for c in resp.counts}

    def pubsub_numpat(self) -> int:
        """Get the number of active pattern subscriptions."""
        resp = self._stub.PubSubNumPat(
            ember_pb2.PubSubNumPatRequest(),
            metadata=self._metadata(),
        )
        return resp.value

    # --- server ---

    def ping(self, message: str | None = None) -> str:
        """Send PING and return the server's reply (typically 'PONG')."""
        req = ember_pb2.PingRequest()
        if message is not None:
            req.message = message
        resp = self._stub.Ping(req, metadata=self._metadata())
        return resp.message

    def echo(self, message: str) -> str:
        """Echo a message back."""
        resp = self._stub.Echo(
            ember_pb2.EchoRequest(message=message),
            metadata=self._metadata(),
        )
        return resp.message

    def flushdb(self, async_mode: bool = False) -> None:
        """Remove all keys."""
        # `async` is a Python keyword, so pass it via kwargs.
        self._stub.FlushDb(
            ember_pb2.FlushDbRequest(**{"async": async_mode}),
            metadata=self._metadata(),
        )

    def dbsize(self) -> int:
        """Return the total number of keys."""
        resp = self._stub.DbSize(
            ember_pb2.DbSizeRequest(),
            metadata=self._metadata(),
        )
        return resp.value

    def info(self, section: str | None = None) -> str:
        """Return server statistics, optionally filtered by section."""
        req = ember_pb2.InfoRequest()
        if section is not None:
            req.section = section
        resp = self._stub.Info(req, metadata=self._metadata())
        return resp.info

    def bgsave(self) -> str:
        """Trigger a background snapshot."""
        resp = self._stub.BgSave(
            ember_pb2.BgSaveRequest(),
            metadata=self._metadata(),
        )
        return resp.status

    def bgrewriteaof(self) -> str:
        """Trigger a background AOF rewrite."""
        resp = self._stub.BgRewriteAof(
            ember_pb2.BgRewriteAofRequest(),
            metadata=self._metadata(),
        )
        return resp.status

    def time(self) -> tuple[int, int]:
        """Return the current server time as (seconds, microseconds)."""
        resp = self._stub.Time(
            ember_pb2.TimeRequest(),
            metadata=self._metadata(),
        )
        return resp.seconds, resp.microseconds

    def lastsave(self) -> int:
        """Return the Unix timestamp of the last successful BGSAVE."""
        resp = self._stub.LastSave(
            ember_pb2.LastSaveRequest(),
            metadata=self._metadata(),
        )
        return resp.value

    # --- slowlog ---

    def slowlog_get(self, count: int | None = None) -> list[dict]:
        """Get slow log entries."""
        req = ember_pb2.SlowLogGetRequest()
        if count is not None:
            req.count = count
        resp = self._stub.SlowLogGet(req, metadata=self._metadata())
        return [
            {
                "id": e.id,
                "timestamp": e.timestamp_unix,
                "duration_micros": e.duration_micros,
                "command": e.command,
            }
            for e in resp.entries
        ]

    def slowlog_len(self) -> int:
        """Get the number of slow log entries."""
        resp = self._stub.SlowLogLen(
            ember_pb2.SlowLogLenRequest(),
            metadata=self._metadata(),
        )
        return resp.value

    def slowlog_reset(self) -> None:
        """Clear the slow log."""
        self._stub.SlowLogReset(
            ember_pb2.SlowLogResetRequest(),
            metadata=self._metadata(),
        )
