"""High-level ember gRPC client for Python."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
import math
from typing import Any

import grpc

from ember._proto import (
    _build_ping_request,
    _build_rand_count_request,
    _build_scan_request,
    _build_set_request,
    _build_vadd_request,
    _build_vsim_request,
    _build_zadd_request,
    _build_zrangebyscore_request,
    _field_values,
    _hash_dict,
    _kv_pairs,
    _opt_value,
    _opt_values,
    _resolve_metric,
    _resolve_quantization,
    _score_pairs,
    _vsim_results,
)
from ember.errors import wrap_grpc_error
from ember.pipeline import Pipeline
from ember.proto.ember.v1 import ember_pb2, ember_pb2_grpc


def _validate_timeout(timeout: float | None) -> float | None:
    if timeout is None:
        return None
    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or not math.isfinite(timeout)
        or timeout <= 0
    ):
        raise ValueError(f"timeout must be a positive finite number, got {timeout!r}")
    return float(timeout)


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
        client_cert: bytes | None = None,
        client_key: bytes | None = None,
        timeout: float | None = None,
        channel_options: Sequence[tuple[str, Any]] | None = None,
    ) -> None:
        """Connects to ``addr``.

        ``username`` picks the ACL user to authenticate as (sent whenever
        non-empty, including for passwordless ``nopass`` ACL users). ``tls``
        connects over TLS, which a server with ``tls-port`` set requires for
        gRPC. ``root_certificates`` are PEM CA certificates to trust, and turn
        TLS on; without them the system's are used. ``client_cert`` and
        ``client_key`` provide PEM-encoded mTLS client credentials (must be
        passed together; implies TLS). ``timeout`` sets the default per-RPC
        timeout in seconds for unary and pipeline calls (not applied to
        long-lived ``subscribe`` streams unless explicitly passed).
        ``channel_options`` forwards optional gRPC channel arguments to
        ``grpc.insecure_channel`` / ``grpc.secure_channel``.
        """
        if (client_cert is None) != (client_key is None):
            raise ValueError("client_cert and client_key must both be provided")
        validated_timeout = _validate_timeout(timeout)

        kwargs: dict[str, Any] = (
            {"options": list(channel_options)} if channel_options is not None else {}
        )
        if tls or root_certificates is not None or client_cert is not None:
            credentials = grpc.ssl_channel_credentials(
                root_certificates=root_certificates,
                private_key=client_key,
                certificate_chain=client_cert,
            )
            self._channel = grpc.secure_channel(addr, credentials, **kwargs)
        else:
            self._channel = grpc.insecure_channel(addr, **kwargs)
        self._stub = ember_pb2_grpc.EmberCacheStub(self._channel)
        self._password = password
        self._username = username
        self._timeout = validated_timeout
        self._owns_channel = True

    def __enter__(self) -> EmberClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying gRPC channel."""
        if self._owns_channel:
            self._channel.close()

    @property
    def timeout(self) -> float | None:
        """Default per-RPC timeout in seconds, or ``None`` if unset."""
        return self._timeout

    def with_timeout(self, timeout: float | None) -> EmberClient:
        """Return a lightweight view sharing this channel with a different timeout.

        Pass ``None`` to disable the default timeout for a single slow call.
        Closing the returned view is a no-op and leaves the parent channel open.
        """
        validated = _validate_timeout(timeout)
        view = EmberClient.__new__(EmberClient)
        view._channel = self._channel
        view._stub = self._stub
        view._password = self._password
        view._username = self._username
        view._timeout = validated
        view._owns_channel = False
        return view

    def _resolve_timeout(self, timeout: float | None) -> float | None:
        if timeout is not None:
            return _validate_timeout(timeout)
        return self._timeout

    def _metadata(self) -> list[tuple[str, str]]:
        md: list[tuple[str, str]] = []
        if self._username:
            md.append(("username", self._username))
        if self._password:
            md.append(("authorization", self._password))
        return md

    def _call(
        self,
        rpc: Callable[..., Any],
        req: Any,
        *,
        timeout: float | None = None,
    ) -> Any:
        call_kwargs: dict[str, Any] = {"metadata": self._metadata()}
        effective_timeout = self._resolve_timeout(timeout)
        if effective_timeout is not None:
            call_kwargs["timeout"] = effective_timeout
        try:
            return rpc(req, **call_kwargs)
        except grpc.RpcError as exc:
            raise wrap_grpc_error(exc) from exc

    def pipeline(self) -> Pipeline:
        """Create a bidirectional streaming pipeline for batching commands."""
        return Pipeline(self)

    # --- strings ---

    def get(self, key: str) -> bytes | None:
        """Get the value for a key, or None if it doesn't exist."""
        return _opt_value(self._call(self._stub.Get, ember_pb2.GetRequest(key=key)))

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
        return self._call(self._stub.Set, req).ok

    def mget(self, *keys: str) -> list[bytes | None]:
        """Get values for multiple keys; missing keys are None."""
        return _opt_values(
            self._call(self._stub.MGet, ember_pb2.MGetRequest(keys=list(keys))).values
        )

    def mset(self, pairs: dict[str, bytes]) -> None:
        """Set multiple key-value pairs atomically."""
        self._call(self._stub.MSet, ember_pb2.MSetRequest(pairs=_kv_pairs(pairs)))

    def getset(self, key: str, value: bytes) -> bytes | None:
        """Set key to value and return the old value, or None if the key didn't exist."""
        return _opt_value(
            self._call(self._stub.Getset, ember_pb2.GetsetRequest(key=key, value=value))
        )

    def msetnx(self, pairs: dict[str, bytes]) -> bool:
        """Set multiple keys only if none exist. Returns True if all were set."""
        return self._call(
            self._stub.Msetnx, ember_pb2.MsetnxRequest(pairs=_kv_pairs(pairs))
        ).value

    def incr(self, key: str) -> int:
        """Increment a key by 1. Returns the new value."""
        return self._call(self._stub.Incr, ember_pb2.IncrRequest(key=key)).value

    def incr_by(self, key: str, delta: int) -> int:
        """Increment a key by delta. Returns the new value."""
        return self._call(
            self._stub.IncrBy, ember_pb2.IncrByRequest(key=key, delta=delta)
        ).value

    def decr(self, key: str) -> int:
        """Decrement a key by 1. Returns the new value."""
        return self._call(self._stub.Decr, ember_pb2.DecrRequest(key=key)).value

    def decr_by(self, key: str, delta: int) -> int:
        """Decrement a key by delta. Returns the new value."""
        return self._call(
            self._stub.DecrBy, ember_pb2.DecrByRequest(key=key, delta=delta)
        ).value

    def incr_by_float(self, key: str, delta: float) -> float:
        """Increment a key by a floating-point delta. Returns the new value."""
        return float(
            self._call(
                self._stub.IncrByFloat,
                ember_pb2.IncrByFloatRequest(key=key, delta=delta),
            ).value
        )

    def append(self, key: str, value: bytes) -> int:
        """Append bytes to a string key. Returns the new byte length."""
        return self._call(
            self._stub.Append, ember_pb2.AppendRequest(key=key, value=value)
        ).value

    def strlen(self, key: str) -> int:
        """Return the byte length of the string at key, or 0 if absent."""
        return self._call(self._stub.Strlen, ember_pb2.StrlenRequest(key=key)).value

    def getdel(self, key: str) -> bytes | None:
        """Atomically get and delete key, or return None if absent."""
        return _opt_value(
            self._call(self._stub.GetDel, ember_pb2.GetDelRequest(key=key))
        )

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
        return _opt_value(self._call(self._stub.GetEx, req))

    def getrange(self, key: str, start: int, end: int) -> bytes:
        """Return the byte substring [start, end] of key."""
        resp = self._call(
            self._stub.GetRange,
            ember_pb2.GetRangeRequest(key=key, start=start, end=end),
        )
        return resp.value if resp.HasField("value") else b""

    def setrange(self, key: str, offset: int, value: bytes) -> int:
        """Overwrite bytes of key starting at offset. Returns the new byte length."""
        return self._call(
            self._stub.SetRange,
            ember_pb2.SetRangeRequest(key=key, offset=offset, value=value),
        ).value

    # --- keys ---

    def delete(self, *keys: str) -> int:
        """Delete keys. Returns the number of keys removed."""
        return self._call(self._stub.Del, ember_pb2.DelRequest(keys=list(keys))).deleted

    def unlink(self, *keys: str) -> int:
        """Async delete keys (background deallocation). Returns count removed."""
        return self._call(
            self._stub.Unlink, ember_pb2.UnlinkRequest(keys=list(keys))
        ).deleted

    def exists(self, *keys: str) -> int:
        """Returns the number of keys that exist."""
        return self._call(
            self._stub.Exists, ember_pb2.ExistsRequest(keys=list(keys))
        ).value

    def expire(self, key: str, seconds: int) -> bool:
        """Set a timeout on a key in seconds. Returns True if the timeout was set."""
        return self._call(
            self._stub.Expire, ember_pb2.ExpireRequest(key=key, seconds=seconds)
        ).value

    def pexpire(self, key: str, milliseconds: int) -> bool:
        """Set a timeout on a key in milliseconds. Returns True if set."""
        return self._call(
            self._stub.PExpire,
            ember_pb2.PExpireRequest(key=key, milliseconds=milliseconds),
        ).value

    def persist(self, key: str) -> bool:
        """Remove the expiry from a key. Returns True if an expiry was removed."""
        return self._call(self._stub.Persist, ember_pb2.PersistRequest(key=key)).value

    def ttl(self, key: str) -> int:
        """Returns remaining TTL in seconds. -1 = no expiry, -2 = not found."""
        return self._call(self._stub.Ttl, ember_pb2.TtlRequest(key=key)).value

    def pttl(self, key: str) -> int:
        """Returns remaining TTL in milliseconds. -1 = no expiry, -2 = not found."""
        return self._call(self._stub.PTtl, ember_pb2.PTtlRequest(key=key)).value

    def expiretime(self, key: str) -> int:
        """Get the absolute unix expiry timestamp in seconds (-1 = no expiry, -2 = missing)."""
        return self._call(
            self._stub.Expiretime, ember_pb2.ExpiretimeRequest(key=key)
        ).value

    def pexpiretime(self, key: str) -> int:
        """Get the absolute unix expiry timestamp in milliseconds."""
        return self._call(
            self._stub.Pexpiretime, ember_pb2.PexpiretimeRequest(key=key)
        ).value

    def expireat(self, key: str, timestamp: int) -> bool:
        """Set expiry at an absolute unix timestamp (seconds)."""
        return self._call(
            self._stub.Expireat,
            ember_pb2.ExpireatRequest(key=key, timestamp=timestamp),
        ).value

    def pexpireat(self, key: str, timestamp_ms: int) -> bool:
        """Set expiry at an absolute unix timestamp (milliseconds)."""
        return self._call(
            self._stub.Pexpireat,
            ember_pb2.PexpireatRequest(key=key, timestamp_ms=timestamp_ms),
        ).value

    def type(self, key: str) -> str:
        """Return the type stored at key ('string', 'list', 'set', 'zset', 'hash', or 'none')."""
        return self._call(self._stub.Type, ember_pb2.TypeRequest(key=key)).type_name

    def keys(self, pattern: str = "*") -> list[str]:
        """Return all keys matching glob pattern."""
        return list(
            self._call(self._stub.Keys, ember_pb2.KeysRequest(pattern=pattern)).keys
        )

    def rename(self, key: str, new_key: str) -> None:
        """Rename key to new_key."""
        self._call(
            self._stub.Rename, ember_pb2.RenameRequest(key=key, new_key=new_key)
        )

    def scan(
        self,
        cursor: int = 0,
        pattern: str | None = None,
        count: int = 0,
    ) -> tuple[int, list[str]]:
        """Iterate over the keyspace. Returns (next_cursor, keys); 0 means complete."""
        req = _build_scan_request(
            ember_pb2.ScanRequest, cursor=cursor, pattern=pattern, count=count
        )
        resp = self._call(self._stub.Scan, req)
        return resp.cursor, list(resp.keys)

    def copy(self, source: str, destination: str, replace: bool = False) -> bool:
        """Copy source key to destination. Pass replace=True to overwrite."""
        return self._call(
            self._stub.Copy,
            ember_pb2.CopyRequest(
                source=source, destination=destination, replace=replace
            ),
        ).value

    def randomkey(self) -> str | None:
        """Return a random key from the database, or None if empty."""
        raw = _opt_value(self._call(self._stub.RandomKey, ember_pb2.RandomKeyRequest()))
        return raw.decode() if raw is not None else None

    def touch(self, *keys: str) -> int:
        """Update last-access time for keys. Returns how many exist."""
        return self._call(self._stub.Touch, ember_pb2.TouchRequest(keys=list(keys))).value

    # --- bitmaps ---

    def getbit(self, key: str, offset: int) -> int:
        """Return the bit at offset in the string stored at key."""
        return self._call(
            self._stub.Getbit, ember_pb2.GetbitRequest(key=key, offset=offset)
        ).value

    def setbit(self, key: str, offset: int, value: int) -> int:
        """Set or clear the bit at offset. Returns the original bit value."""
        return self._call(
            self._stub.Setbit,
            ember_pb2.SetbitRequest(key=key, offset=offset, value=value),
        ).value

    def bitcount(
        self,
        key: str,
        start: int = 0,
        end: int = -1,
        unit: str = "BYTE",
        has_range: bool = False,
    ) -> int:
        """Count set bits in the string. Set has_range=True to use start/end/unit."""
        return self._call(
            self._stub.Bitcount,
            ember_pb2.BitcountRequest(
                key=key, has_range=has_range, start=start, end=end, unit=unit
            ),
        ).value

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
        return self._call(
            self._stub.Bitpos,
            ember_pb2.BitposRequest(
                key=key, bit=bit, has_range=has_range, start=start, end=end, unit=unit
            ),
        ).value

    def bitop(self, op: str, dest: str, *keys: str) -> int:
        """Perform a bitwise operation. op is 'AND', 'OR', 'XOR', or 'NOT'."""
        return self._call(
            self._stub.Bitop,
            ember_pb2.BitopRequest(op=op, dest=dest, keys=list(keys)),
        ).value

    # --- lists ---

    def lpush(self, key: str, *values: bytes) -> int:
        """Prepend values to a list. Returns the new length."""
        return self._call(
            self._stub.LPush, ember_pb2.LPushRequest(key=key, values=list(values))
        ).value

    def rpush(self, key: str, *values: bytes) -> int:
        """Append values to a list. Returns the new length."""
        return self._call(
            self._stub.RPush, ember_pb2.RPushRequest(key=key, values=list(values))
        ).value

    def lpop(self, key: str) -> bytes | None:
        """Remove and return the first element, or None if empty."""
        return _opt_value(self._call(self._stub.LPop, ember_pb2.LPopRequest(key=key)))

    def rpop(self, key: str) -> bytes | None:
        """Remove and return the last element, or None if empty."""
        return _opt_value(self._call(self._stub.RPop, ember_pb2.RPopRequest(key=key)))

    def lrange(self, key: str, start: int, stop: int) -> list[bytes]:
        """Return elements in the given range."""
        return list(
            self._call(
                self._stub.LRange,
                ember_pb2.LRangeRequest(key=key, start=start, stop=stop),
            ).values
        )

    def llen(self, key: str) -> int:
        """Return the length of a list."""
        return self._call(self._stub.LLen, ember_pb2.LLenRequest(key=key)).value

    def lindex(self, key: str, index: int) -> bytes | None:
        """Return the element at index, or None if out of range."""
        return _opt_value(
            self._call(self._stub.LIndex, ember_pb2.LIndexRequest(key=key, index=index))
        )

    def lset(self, key: str, index: int, value: bytes) -> None:
        """Set the list element at index to value."""
        self._call(
            self._stub.LSet,
            ember_pb2.LSetRequest(key=key, index=index, value=value),
        )

    def ltrim(self, key: str, start: int, stop: int) -> None:
        """Trim the list to contain only elements in [start, stop]."""
        self._call(
            self._stub.LTrim,
            ember_pb2.LTrimRequest(key=key, start=start, stop=stop),
        )

    def linsert(self, key: str, before: bool, pivot: bytes, value: bytes) -> int:
        """Insert value before or after pivot. Returns new length, or -1 if pivot not found."""
        return self._call(
            self._stub.LInsert,
            ember_pb2.LInsertRequest(key=key, before=before, pivot=pivot, value=value),
        ).value

    def lrem(self, key: str, count: int, value: bytes) -> int:
        """Remove occurrences of value from list. Returns count removed."""
        return self._call(
            self._stub.LRem,
            ember_pb2.LRemRequest(key=key, count=count, value=value),
        ).value

    def lpos(self, key: str, value: bytes, count: int | None = None) -> int | None:
        """Return the index of the first matching element, or None if absent."""
        req = ember_pb2.LPosRequest(key=key, value=value)
        if count is not None:
            req.count = count
        return _opt_value(self._call(self._stub.LPos, req))

    def lmove(
        self, source: str, destination: str, src_left: bool, dst_left: bool
    ) -> bytes | None:
        """Atomically pop from source and push to destination. Returns moved element or None."""
        return _opt_value(
            self._call(
                self._stub.LMove,
                ember_pb2.LMoveRequest(
                    source=source,
                    destination=destination,
                    src_left=src_left,
                    dst_left=dst_left,
                ),
            )
        )

    def lmpop(
        self, *keys: str, left: bool = True, count: int = 1
    ) -> tuple[str, list[bytes]] | None:
        """Pop elements from the first non-empty list. Returns (key, elements) or None."""
        resp = self._call(
            self._stub.Lmpop,
            ember_pb2.LmpopRequest(keys=list(keys), left=left, count=count),
        )
        return (resp.key, list(resp.elements)) if resp.found else None

    # --- hashes ---

    def hset(self, key: str, fields: dict[str, bytes]) -> int:
        """Set fields in a hash. Returns the number of new fields."""
        return self._call(
            self._stub.HSet,
            ember_pb2.HSetRequest(key=key, fields=_field_values(fields)),
        ).value

    def hget(self, key: str, field: str) -> bytes | None:
        """Get a field from a hash, or None if it doesn't exist."""
        return _opt_value(
            self._call(self._stub.HGet, ember_pb2.HGetRequest(key=key, field=field))
        )

    def hgetall(self, key: str) -> dict[str, bytes]:
        """Return all fields and values in a hash."""
        return _hash_dict(
            self._call(self._stub.HGetAll, ember_pb2.HGetAllRequest(key=key)).fields
        )

    def hdel(self, key: str, *fields: str) -> int:
        """Remove fields from a hash. Returns the number removed."""
        return self._call(
            self._stub.HDel, ember_pb2.HDelRequest(key=key, fields=list(fields))
        ).value

    def hexists(self, key: str, field: str) -> bool:
        """Return True if field exists in the hash at key."""
        return self._call(
            self._stub.HExists, ember_pb2.HExistsRequest(key=key, field=field)
        ).value

    def hlen(self, key: str) -> int:
        """Return the number of fields in a hash."""
        return self._call(self._stub.HLen, ember_pb2.HLenRequest(key=key)).value

    def hincrby(self, key: str, field: str, delta: int) -> int:
        """Increment the integer value of a hash field by delta."""
        return self._call(
            self._stub.HIncrBy,
            ember_pb2.HIncrByRequest(key=key, field=field, delta=delta),
        ).value

    def hkeys(self, key: str) -> list[str]:
        """Return all field names in a hash."""
        return list(self._call(self._stub.HKeys, ember_pb2.HKeysRequest(key=key)).keys)

    def hvals(self, key: str) -> list[bytes]:
        """Return all field values in a hash."""
        return list(
            self._call(self._stub.HVals, ember_pb2.HValsRequest(key=key)).values
        )

    def hmget(self, key: str, *fields: str) -> list[bytes | None]:
        """Return values for multiple hash fields; missing fields are None."""
        return _opt_values(
            self._call(
                self._stub.HMGet, ember_pb2.HMGetRequest(key=key, fields=list(fields))
            ).values
        )

    def hscan(
        self,
        key: str,
        cursor: int = 0,
        pattern: str | None = None,
        count: int = 0,
    ) -> tuple[int, dict[str, bytes]]:
        """Iterate over fields in a hash. Returns (next_cursor, fields)."""
        req = _build_scan_request(
            ember_pb2.HScanRequest, key=key, cursor=cursor, pattern=pattern, count=count
        )
        resp = self._call(self._stub.HScan, req)
        return resp.cursor, _hash_dict(resp.fields)

    def hrandfield(
        self, key: str, count: int | None = None, with_values: bool = False
    ) -> list[bytes]:
        """Get random field(s) from the hash. Returns a flat list (interleaved with values if with_values=True)."""
        req = _build_rand_count_request(
            ember_pb2.HrandfieldRequest, key, count=count, with_values=with_values
        )
        return list(self._call(self._stub.Hrandfield, req).values)

    # --- sets ---

    def sadd(self, key: str, *members: str) -> int:
        """Add members to a set. Returns the number of new members."""
        return self._call(
            self._stub.SAdd, ember_pb2.SAddRequest(key=key, members=list(members))
        ).value

    def srem(self, key: str, *members: str) -> int:
        """Remove members from a set. Returns the number removed."""
        return self._call(
            self._stub.SRem, ember_pb2.SRemRequest(key=key, members=list(members))
        ).value

    def smembers(self, key: str) -> set[str]:
        """Return all members of a set."""
        return set(
            self._call(self._stub.SMembers, ember_pb2.SMembersRequest(key=key)).keys
        )

    def sismember(self, key: str, member: str) -> bool:
        """Return True if member belongs to the set."""
        return self._call(
            self._stub.SIsMember, ember_pb2.SIsMemberRequest(key=key, member=member)
        ).value

    def scard(self, key: str) -> int:
        """Return the number of members in a set."""
        return self._call(self._stub.SCard, ember_pb2.SCardRequest(key=key)).value

    def sunion(self, *keys: str) -> set[str]:
        """Return the union of the given sets."""
        return set(
            self._call(self._stub.SUnion, ember_pb2.SUnionRequest(keys=list(keys))).keys
        )

    def sinter(self, *keys: str) -> set[str]:
        """Return the intersection of the given sets."""
        return set(
            self._call(self._stub.SInter, ember_pb2.SInterRequest(keys=list(keys))).keys
        )

    def sdiff(self, *keys: str) -> set[str]:
        """Return members in the first set that are not in any subsequent set."""
        return set(
            self._call(self._stub.SDiff, ember_pb2.SDiffRequest(keys=list(keys))).keys
        )

    def sunionstore(self, destination: str, *keys: str) -> int:
        """Store the union of keys at destination. Returns resulting set size."""
        return self._call(
            self._stub.SUnionStore,
            ember_pb2.SUnionStoreRequest(destination=destination, keys=list(keys)),
        ).value

    def sinterstore(self, destination: str, *keys: str) -> int:
        """Store the intersection of keys at destination. Returns resulting set size."""
        return self._call(
            self._stub.SInterStore,
            ember_pb2.SInterStoreRequest(destination=destination, keys=list(keys)),
        ).value

    def sdiffstore(self, destination: str, *keys: str) -> int:
        """Store the difference of keys at destination. Returns resulting set size."""
        return self._call(
            self._stub.SDiffStore,
            ember_pb2.SDiffStoreRequest(destination=destination, keys=list(keys)),
        ).value

    def srandmember(self, key: str, count: int = 1) -> list[str]:
        """Return count random members (positive: unique, negative: repeats allowed)."""
        resp = self._call(
            self._stub.SRandMember,
            ember_pb2.SRandMemberRequest(key=key, count=count),
        )
        return [v.decode() for v in resp.values]

    def spop(self, key: str, count: int = 1) -> list[str]:
        """Remove and return up to count random members from a set."""
        resp = self._call(self._stub.SPop, ember_pb2.SPopRequest(key=key, count=count))
        return [v.decode() for v in resp.values]

    def smismember(self, key: str, *members: str) -> list[bool]:
        """Return a list of booleans indicating membership for each member."""
        return list(
            self._call(
                self._stub.SMisMember,
                ember_pb2.SMisMemberRequest(key=key, members=list(members)),
            ).values
        )

    def sscan(
        self,
        key: str,
        cursor: int = 0,
        pattern: str | None = None,
        count: int = 0,
    ) -> tuple[int, list[str]]:
        """Iterate over members of a set. Returns (next_cursor, members)."""
        req = _build_scan_request(
            ember_pb2.SScanRequest, key=key, cursor=cursor, pattern=pattern, count=count
        )
        resp = self._call(self._stub.SScan, req)
        return resp.cursor, list(resp.members)

    def smove(self, source: str, destination: str, member: str) -> bool:
        """Atomically move member from source to destination."""
        return self._call(
            self._stub.Smove,
            ember_pb2.SmoveRequest(
                source=source, destination=destination, member=member
            ),
        ).value

    def sintercard(self, *keys: str, limit: int = 0) -> int:
        """Return the cardinality of the set intersection. limit=0 means no limit."""
        return self._call(
            self._stub.Sintercard,
            ember_pb2.SintercardRequest(keys=list(keys), limit=limit),
        ).value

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
        return self._call(
            self._stub.ZAdd,
            _build_zadd_request(key, members, nx=nx, xx=xx, gt=gt, lt=lt, ch=ch),
        ).value

    def zrem(self, key: str, *members: str) -> int:
        """Remove members from a sorted set. Returns the number removed."""
        return self._call(
            self._stub.ZRem, ember_pb2.ZRemRequest(key=key, members=list(members))
        ).value

    def zscore(self, key: str, member: str) -> float | None:
        """Return the score of member in a sorted set, or None if absent."""
        return _opt_value(
            self._call(self._stub.ZScore, ember_pb2.ZScoreRequest(key=key, member=member))
        )

    def zrank(self, key: str, member: str) -> int | None:
        """Return the 0-based ascending rank of member, or None if absent."""
        return _opt_value(
            self._call(self._stub.ZRank, ember_pb2.ZRankRequest(key=key, member=member))
        )

    def zrevrank(self, key: str, member: str) -> int | None:
        """Return the 0-based descending rank of member, or None if absent."""
        return _opt_value(
            self._call(
                self._stub.ZRevRank, ember_pb2.ZRevRankRequest(key=key, member=member)
            )
        )

    def zcard(self, key: str) -> int:
        """Return the number of members in a sorted set."""
        return self._call(self._stub.ZCard, ember_pb2.ZCardRequest(key=key)).value

    def zrange(
        self, key: str, start: int, stop: int, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return members in a sorted set within the given rank range (ascending)."""
        return _score_pairs(
            self._call(
                self._stub.ZRange,
                ember_pb2.ZRangeRequest(
                    key=key, start=start, stop=stop, with_scores=with_scores
                ),
            ).members
        )

    def zrevrange(
        self, key: str, start: int, stop: int, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return members in a sorted set within the given rank range (descending)."""
        return _score_pairs(
            self._call(
                self._stub.ZRevRange,
                ember_pb2.ZRevRangeRequest(
                    key=key, start=start, stop=stop, with_scores=with_scores
                ),
            ).members
        )

    def zcount(self, key: str, min_score: str, max_score: str) -> int:
        """Count members with scores in [min_score, max_score]."""
        return self._call(
            self._stub.ZCount,
            ember_pb2.ZCountRequest(key=key, min=min_score, max=max_score),
        ).value

    def zincrby(self, key: str, delta: float, member: str) -> float:
        """Increment the score of member by delta and return the new score."""
        return float(
            self._call(
                self._stub.ZIncrBy,
                ember_pb2.ZIncrByRequest(key=key, delta=delta, member=member),
            ).value
        )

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
        req = _build_zrangebyscore_request(
            ember_pb2.ZRangeByScoreRequest,
            key,
            min_score,
            max_score,
            offset=offset,
            count=count,
            with_scores=with_scores,
        )
        return _score_pairs(self._call(self._stub.ZRangeByScore, req).members)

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
        req = _build_zrangebyscore_request(
            ember_pb2.ZRevRangeByScoreRequest,
            key,
            min_score,
            max_score,
            offset=offset,
            count=count,
            with_scores=with_scores,
        )
        return _score_pairs(self._call(self._stub.ZRevRangeByScore, req).members)

    def zpopmin(self, key: str, count: int = 1) -> list[tuple[str, float]]:
        """Remove and return up to count members with the lowest scores."""
        return _score_pairs(
            self._call(
                self._stub.ZPopMin, ember_pb2.ZPopMinRequest(key=key, count=count)
            ).members
        )

    def zpopmax(self, key: str, count: int = 1) -> list[tuple[str, float]]:
        """Remove and return up to count members with the highest scores."""
        return _score_pairs(
            self._call(
                self._stub.ZPopMax, ember_pb2.ZPopMaxRequest(key=key, count=count)
            ).members
        )

    def zdiff(
        self, *keys: str, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return members in the first sorted set not in any subsequent set."""
        return _score_pairs(
            self._call(
                self._stub.ZDiff,
                ember_pb2.ZDiffRequest(keys=list(keys), with_scores=with_scores),
            ).members
        )

    def zinter(
        self, *keys: str, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return the intersection of the given sorted sets."""
        return _score_pairs(
            self._call(
                self._stub.ZInter,
                ember_pb2.ZInterRequest(keys=list(keys), with_scores=with_scores),
            ).members
        )

    def zunion(
        self, *keys: str, with_scores: bool = False
    ) -> list[tuple[str, float]]:
        """Return the union of the given sorted sets."""
        return _score_pairs(
            self._call(
                self._stub.ZUnion,
                ember_pb2.ZUnionRequest(keys=list(keys), with_scores=with_scores),
            ).members
        )

    def zscan(
        self,
        key: str,
        cursor: int = 0,
        pattern: str | None = None,
        count: int = 0,
    ) -> tuple[int, list[tuple[str, float]]]:
        """Iterate over members of a sorted set. Returns (next_cursor, [(member, score)])."""
        req = _build_scan_request(
            ember_pb2.ZScanRequest, key=key, cursor=cursor, pattern=pattern, count=count
        )
        resp = self._call(self._stub.ZScan, req)
        return resp.cursor, _score_pairs(resp.members)

    def zmpop(
        self, *keys: str, min: bool = True, count: int = 1
    ) -> tuple[str, list[tuple[str, float]]] | None:
        """Pop elements from the first non-empty sorted set. Returns (key, [(member, score)]) or None."""
        resp = self._call(
            self._stub.Zmpop,
            ember_pb2.ZmpopRequest(keys=list(keys), min=min, count=count),
        )
        return (resp.key, _score_pairs(resp.members)) if resp.found else None

    def zrandmember(
        self, key: str, count: int | None = None, with_scores: bool = False
    ) -> list[bytes]:
        """Get random member(s) from the sorted set. Returns a flat list (interleaved with scores if with_scores=True)."""
        req = _build_rand_count_request(
            ember_pb2.ZrandmemberRequest, key, count=count, with_scores=with_scores
        )
        return list(self._call(self._stub.Zrandmember, req).values)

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

        The vector is sent as packed IEEE 754 floats, with no string parsing.
        """
        req = _build_vadd_request(
            key, element, vector, metric=metric, m=m, ef=ef, quantization=quantization
        )
        return self._call(self._stub.VAdd, req).value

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
        return self._call(
            self._stub.VAddBatch,
            ember_pb2.VAddBatchRequest(
                key=key,
                entries=batch_entries,
                metric=proto_metric,
                quantization=proto_quant,
                connectivity=m,
                ef_construction=ef,
            ),
        ).value

    def vsim(
        self,
        key: str,
        query: list[float],
        count: int = 10,
        ef_search: int | None = None,
    ) -> list[tuple[str, float]]:
        """Search for nearest neighbors. Returns (element, distance) pairs."""
        req = _build_vsim_request(key, query, count=count, ef_search=ef_search)
        return _vsim_results(self._call(self._stub.VSim, req).results)

    def vrem(self, key: str, element: str) -> bool:
        """Remove an element from a vector set. Returns True if removed."""
        return self._call(
            self._stub.VRem, ember_pb2.VRemRequest(key=key, element=element)
        ).value

    def vget(self, key: str, element: str) -> list[float] | None:
        """Return the stored vector for element, or None if not found."""
        resp = self._call(
            self._stub.VGet, ember_pb2.VGetRequest(key=key, element=element)
        )
        return list(resp.vector) if resp.exists else None

    def vcard(self, key: str) -> int:
        """Return the number of elements in a vector set."""
        return self._call(self._stub.VCard, ember_pb2.VCardRequest(key=key)).value

    def vdim(self, key: str) -> int:
        """Return the dimensionality of vectors in a vector set."""
        return self._call(self._stub.VDim, ember_pb2.VDimRequest(key=key)).value

    def vinfo(self, key: str) -> dict[str, str] | None:
        """Return metadata about a vector set, or None if the key does not exist."""
        resp = self._call(self._stub.VInfo, ember_pb2.VInfoRequest(key=key))
        if not resp.exists:
            return None
        return {fv.field: fv.value.decode() for fv in resp.info}

    # --- pub/sub ---

    def publish(self, channel: str, message: bytes) -> int:
        """Publish a message to a channel. Returns subscriber count."""
        return self._call(
            self._stub.Publish,
            ember_pb2.PublishRequest(channel=channel, message=message),
        ).value

    def subscribe(
        self,
        channels: list[str] | None = None,
        patterns: list[str] | None = None,
        *,
        timeout: float | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Subscribe to channels/patterns. Returns an iterator of events.

        Each event is a dict with keys: kind, channel, data, pattern.
        Long-lived subscriptions do not inherit the client's default timeout;
        pass ``timeout`` explicitly to bound the stream lifetime.
        """
        validated_timeout = _validate_timeout(timeout)
        req = ember_pb2.SubscribeRequest(
            channels=channels or [],
            patterns=patterns or [],
        )
        call_kwargs: dict[str, Any] = {"metadata": self._metadata()}
        if validated_timeout is not None:
            call_kwargs["timeout"] = validated_timeout
        stream = None
        exhausted = False
        try:
            stream = self._stub.Subscribe(req, **call_kwargs)
            for event in stream:
                yield {
                    "kind": event.kind,
                    "channel": event.channel,
                    "data": event.data,
                    "pattern": event.pattern if event.HasField("pattern") else None,
                }
            exhausted = True
        except grpc.RpcError as exc:
            raise wrap_grpc_error(exc) from exc
        finally:
            if not exhausted and stream is not None and hasattr(stream, "cancel"):
                stream.cancel()

    def pubsub_channels(self, pattern: str | None = None) -> list[str]:
        """List active channels, optionally filtered by glob pattern."""
        req = ember_pb2.PubSubChannelsRequest()
        if pattern is not None:
            req.pattern = pattern
        return list(self._call(self._stub.PubSubChannels, req).keys)

    def pubsub_numsub(self, *channels: str) -> dict[str, int]:
        """Get subscriber counts for channels."""
        resp = self._call(
            self._stub.PubSubNumSub,
            ember_pb2.PubSubNumSubRequest(channels=list(channels)),
        )
        return {c.channel: c.count for c in resp.counts}

    def pubsub_numpat(self) -> int:
        """Get the number of active pattern subscriptions."""
        return self._call(
            self._stub.PubSubNumPat, ember_pb2.PubSubNumPatRequest()
        ).value

    # --- server ---

    def ping(self, message: str | None = None) -> str:
        """Send PING and return the server's reply (typically 'PONG')."""
        return self._call(self._stub.Ping, _build_ping_request(message)).message

    def echo(self, message: str) -> str:
        """Echo a message back."""
        return self._call(
            self._stub.Echo, ember_pb2.EchoRequest(message=message)
        ).message

    def flushdb(self, async_mode: bool = False) -> None:
        """Remove all keys."""
        # `async` is a Python keyword, so pass it via kwargs.
        self._call(
            self._stub.FlushDb,
            ember_pb2.FlushDbRequest(**{"async": async_mode}),
        )

    def dbsize(self) -> int:
        """Return the total number of keys."""
        return self._call(self._stub.DbSize, ember_pb2.DbSizeRequest()).value

    def info(self, section: str | None = None) -> str:
        """Return server statistics, optionally filtered by section."""
        req = ember_pb2.InfoRequest()
        if section is not None:
            req.section = section
        return self._call(self._stub.Info, req).info

    def bgsave(self) -> str:
        """Trigger a background snapshot."""
        return self._call(self._stub.BgSave, ember_pb2.BgSaveRequest()).status

    def bgrewriteaof(self) -> str:
        """Trigger a background AOF rewrite."""
        return self._call(
            self._stub.BgRewriteAof, ember_pb2.BgRewriteAofRequest()
        ).status

    def time(self) -> tuple[int, int]:
        """Return the current server time as (seconds, microseconds)."""
        resp = self._call(self._stub.Time, ember_pb2.TimeRequest())
        return resp.seconds, resp.microseconds

    def lastsave(self) -> int:
        """Return the Unix timestamp of the last successful BGSAVE."""
        return self._call(self._stub.LastSave, ember_pb2.LastSaveRequest()).value

    # --- slowlog ---

    def slowlog_get(self, count: int | None = None) -> list[dict[str, Any]]:
        """Get slow log entries."""
        req = ember_pb2.SlowLogGetRequest()
        if count is not None:
            req.count = count
        resp = self._call(self._stub.SlowLogGet, req)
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
        return self._call(self._stub.SlowLogLen, ember_pb2.SlowLogLenRequest()).value

    def slowlog_reset(self) -> None:
        """Clear the slow log."""
        self._call(self._stub.SlowLogReset, ember_pb2.SlowLogResetRequest())
