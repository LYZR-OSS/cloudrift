from abc import ABC, abstractmethod
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
from redis.asyncio.cluster import RedisCluster
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import (
    MovedError,
    ReadOnlyError,
    RedisClusterException,
    RedisError,
    ResponseError,
)
from redis.exceptions import TimeoutError as RedisTimeoutError

from cloudrift.core.exceptions import CacheError

# Defaults for every Redis-backed cache client.
#
# redis-py ships with `health_check_interval=0` and `Retry(NoBackoff(), 0)` —
# i.e. no health checks and no retries. Managed Redis (Azure Cache for Redis,
# ElastiCache) reaps idle connections and drops every connection during
# maintenance, failover, and scale operations, so those defaults surface
# `ConnectionError: Connection closed by server.` to the caller on the first
# command after the server hangs up. These values make a pooled client ride
# through a sub-second disruption instead. Override per call site by passing the
# same keyword to any factory.
#
# `ReadOnlyError` is in the retry set for Azure Cache for Redis specifically:
# failover promotes the replica, and a pooled connection can still be pointed at
# the node that just became read-only, which answers writes with `-READONLY`.
# redis-py raises that as a `ResponseError` subclass, not a `ConnectionError`,
# so it is only retried if listed. Retrying disconnects and reconnects, which
# re-resolves DNS to the newly promoted primary.
DEFAULT_HEALTH_CHECK_INTERVAL = 30
DEFAULT_MAX_RETRIES = 3
DEFAULT_SOCKET_TIMEOUT = 5.0
DEFAULT_SOCKET_CONNECT_TIMEOUT = 5.0
DEFAULT_MAX_CONNECTIONS = 100


def resilient_client_kwargs(**overrides) -> dict:
    """Return `aioredis.Redis` kwargs that survive managed-Redis disruptions.

    Backoff is 0.1s, 0.2s, 0.4s — roughly 0.7s of retry budget per command,
    enough for a fast failover without stalling a request behind a hard outage.
    `Retry` is deep-copied per connection by redis-py, so sharing one instance
    across a pool is safe.

    The cache API exposes no blocking commands, so a socket read timeout cannot
    cut short a legitimately long call.
    """
    kwargs = {
        "retry": Retry(ExponentialBackoff(cap=1.0, base=0.1), DEFAULT_MAX_RETRIES),
        "retry_on_error": [RedisConnectionError, RedisTimeoutError, ReadOnlyError],
        "health_check_interval": DEFAULT_HEALTH_CHECK_INTERVAL,
        "socket_keepalive": True,
        "socket_timeout": DEFAULT_SOCKET_TIMEOUT,
        "socket_connect_timeout": DEFAULT_SOCKET_CONNECT_TIMEOUT,
        "max_connections": DEFAULT_MAX_CONNECTIONS,
    }
    kwargs.update(overrides)
    return kwargs


def redis_client(
    *, cluster: bool = False, db: int = 0, **kwargs
) -> "aioredis.Redis | RedisCluster":
    """Build the redis-py client a Redis backend wraps.

    ``cluster=False`` gives a plain ``redis.asyncio.Redis``: right for a single
    node, a primary with replicas, and a managed Redis that hides its shards
    behind one proxy endpoint (Azure Managed Redis with the Enterprise or
    non-clustered policy, ElastiCache with cluster mode disabled).

    ``cluster=True`` gives a ``redis.asyncio.cluster.RedisCluster``, which a
    Redis Cluster needs: it discovers the nodes from the one address it is
    given and sends each key to the node that owns its slot. That covers Azure
    Managed Redis with the OSS policy, ElastiCache with cluster mode enabled
    (the ``clustercfg`` endpoint) and self-hosted Redis Cluster. A cluster has
    only database 0, so any other ``db`` is refused rather than ignored.

    Every other keyword argument goes to the client unchanged, so auth, TLS and
    ``resilient_client_kwargs`` work the same way for both.
    """
    if not cluster:
        return aioredis.Redis(db=db, **kwargs)
    if db:
        raise ValueError(f"a Redis Cluster has only database 0, got db={db}")
    return RedisCluster(**kwargs)


def redis_client_from_url(
    url: str, *, cluster: bool = False, **kwargs
) -> "aioredis.Redis | RedisCluster":
    """``redis_client`` for a ``redis://`` / ``rediss://`` URL."""
    if not cluster:
        return aioredis.from_url(url, **kwargs)
    return RedisCluster.from_url(url, **kwargs)


# What a redis-py call can raise. The cluster client's own errors (slots not
# covered, no reachable startup node, the keys of one command in different
# slots) derive from ``RedisClusterException``, which is not a ``RedisError``,
# so both are caught at the backend boundary.
_REDIS_ERRORS = (RedisError, RedisClusterException)


class CacheBackend(ABC):
    """Abstract base class for cloud cache backends."""

    @abstractmethod
    async def get(self, key: str) -> bytes | None:
        """Return the value for *key*, or ``None`` if it does not exist."""

    @abstractmethod
    async def set(self, key: str, value: bytes | str, ttl: int | None = None) -> None:
        """Set *key* to *value*. *ttl* is the expiry in seconds (``None`` = no expiry)."""

    @abstractmethod
    async def delete(self, *keys: str) -> int:
        """Delete one or more keys. Returns the number of keys removed."""

    @abstractmethod
    async def exists(self, key: str) -> bool:
        """Return ``True`` if *key* exists."""

    @abstractmethod
    async def expire(
        self,
        key: str,
        seconds: int,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        """Set a timeout on *key*. Returns ``True`` if the timeout was set.

        Args:
            key: Target key.
            seconds: TTL in seconds.
            nx: Only set the TTL if the key has no existing TTL.
            xx: Only set the TTL if the key already has a TTL.

        ``nx`` and ``xx`` are mutually exclusive. Backends that don't support
        these flags natively should emulate them via ``ttl(key)`` and document
        that the operation is not atomic.
        """

    @abstractmethod
    async def ttl(self, key: str) -> int:
        """Return remaining TTL in seconds. -1 = no expiry, -2 = key missing."""

    @abstractmethod
    async def keys(self, pattern: str = "*") -> list[str]:
        """Return all keys matching *pattern*. Avoid on large keyspaces in production."""

    @abstractmethod
    async def scan(
        self,
        cursor: int = 0,
        match: str | None = None,
        count: int | None = None,
    ) -> tuple[int, list[bytes]]:
        """Incremental keyspace iteration.

        Returns ``(next_cursor, keys)``. Iterate until ``next_cursor == 0``.
        Preferred over :meth:`keys` in production: bounded per-call work.
        """

    @abstractmethod
    async def getdel(self, key: str) -> bytes | None:
        """Atomically get and delete *key*. Returns the value, or ``None``
        if the key did not exist. Requires Redis ≥ 6.2."""

    @abstractmethod
    async def hget(self, key: str, field: str) -> bytes | None:
        """Return the value of *field* in the hash stored at *key*."""

    @abstractmethod
    async def hset(self, key: str, field: str, value: bytes | str) -> int:
        """Set *field* in the hash at *key*. Returns 1 if new, 0 if updated."""

    @abstractmethod
    async def hgetall(self, key: str) -> dict[bytes, bytes]:
        """Return all fields and values of the hash at *key*."""

    @abstractmethod
    async def hdel(self, key: str, *fields: str) -> int:
        """Delete fields from the hash at *key*. Returns number of fields removed."""

    @abstractmethod
    async def sadd(self, key: str, *members: bytes | str) -> int:
        """Add one or more *members* to the set at *key*.

        Returns the number of members that were newly added (i.e. not already
        present). This "was-new" signal is the foundation of unique-element
        deduplication patterns (e.g. DAU/MAU tracking).
        """

    @abstractmethod
    async def srem(self, key: str, *members: bytes | str) -> int:
        """Remove one or more *members* from the set at *key*. Returns the number removed."""

    @abstractmethod
    async def scard(self, key: str) -> int:
        """Return the number of elements in the set at *key*."""

    @abstractmethod
    async def sismember(self, key: str, member: bytes | str) -> bool:
        """Return ``True`` if *member* is in the set at *key*."""

    @abstractmethod
    async def smembers(self, key: str) -> "set[bytes]":
        """Return all members of the set at *key*."""

    @abstractmethod
    async def sinter(self, *keys: str) -> "set[bytes]":
        """Return the members common to all sets at *keys* (set intersection).

        With a single key this is equivalent to :meth:`smembers`. A missing key
        is treated as an empty set, so any missing key yields an empty result.
        """

    @abstractmethod
    async def lpush(self, key: str, *values: bytes | str) -> int:
        """Prepend values to the list at *key*. Returns new list length."""

    @abstractmethod
    async def rpush(self, key: str, *values: bytes | str) -> int:
        """Append values to the list at *key*. Returns new list length."""

    @abstractmethod
    async def lrange(self, key: str, start: int, stop: int) -> list[bytes]:
        """Return the slice [*start*, *stop*] of the list at *key*."""

    @abstractmethod
    async def llen(self, key: str) -> int:
        """Return the length of the list at *key*."""

    @abstractmethod
    async def incr(self, key: str) -> int:
        """Increment the integer value of *key* by 1. Returns the new value."""

    @abstractmethod
    async def decr(self, key: str) -> int:
        """Decrement the integer value of *key* by 1. Returns the new value."""

    @abstractmethod
    async def ping(self) -> bool:
        """Return ``True`` if the cache server is reachable."""

    @abstractmethod
    async def flush(self) -> None:
        """Flush all keys from the current database. Use with caution."""

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying connection pool."""

    @abstractmethod
    async def mget(self, *keys: str) -> list[bytes | None]:
        """Return values for multiple keys at once."""

    @abstractmethod
    async def mset(self, mapping: dict[str, bytes | str]) -> None:
        """Set multiple key-value pairs at once."""

    async def setex(self, key: str, value: bytes | str, ttl: int) -> None:
        """Atomic set-with-TTL. Default delegates to ``set(key, value, ttl=ttl)``."""
        await self.set(key, value, ttl=ttl)

    @asynccontextmanager
    async def pipeline(self):
        """Batch multiple commands.

        Usage:
            async with cache.pipeline() as pipe:
                pipe.sadd("k", "m")
                pipe.expire("k", 60)
            # commands execute on context exit

        The default implementation queues calls and replays them sequentially
        on exit — it provides no atomicity and no round-trip savings. Redis
        backends override this with a true server-side pipeline. Callers that
        depend on atomicity or batching performance must check the backend.
        """
        pipe = _SequentialPipeline(self)
        try:
            yield pipe
        finally:
            await pipe.execute()

    async def health_check(self) -> bool:
        """Return True if the cache server is reachable."""
        try:
            return await self.ping()
        except Exception:
            return False

    async def __aenter__(self) -> "CacheBackend":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()


class _SequentialPipeline:
    """Default pipeline that records calls and replays them sequentially on execute.

    Provides no atomicity and no round-trip savings — exists so the
    ``pipeline()`` API works on every backend. Redis backends bypass this with
    a true server-side pipeline.
    """

    def __init__(self, backend: "CacheBackend") -> None:
        self._backend = backend
        self._ops: list[tuple[str, tuple, dict]] = []

    def __getattr__(self, name: str):
        def queue(*args, **kwargs):
            self._ops.append((name, args, kwargs))
            return self
        return queue

    async def execute(self) -> list:
        results = []
        ops, self._ops = self._ops, []
        for name, args, kwargs in ops:
            method = getattr(self._backend, name)
            results.append(await method(*args, **kwargs))
        return results


class _RedisMixin:
    """Concrete Redis implementation shared by all Redis-backed cache backends.

    Subclasses must set ``self._client`` to an ``aioredis.Redis`` or, for a
    Redis Cluster, a ``redis.asyncio.cluster.RedisCluster`` (see
    :func:`redis_client`). The cluster client sends each key to the node that
    owns it, so single-key operations need nothing extra. The operations that
    span keys or nodes check ``_is_cluster``:

    - ``mget`` / ``mset`` issue one command per slot, so they are not atomic
      across slots on a cluster;
    - ``delete`` is split by slot inside redis-py;
    - ``keys`` and ``scan`` cover every primary;
    - ``sinter`` and ``pipeline`` keep their atomic, single-command meaning, so
      on a cluster their keys must share a slot: give them one ``{hash tag}``.
    """

    _client: "aioredis.Redis | RedisCluster"

    @property
    def _is_cluster(self) -> bool:
        return isinstance(self._client, RedisCluster)

    def _error(self, e: BaseException) -> CacheError:
        """Translate a redis-py error into ``CacheError``.

        A plain client pointed at a Redis Cluster gets ``MOVED`` for every key
        held by another node, so say what fixes it rather than only that.
        redis-py 7 raises ``MovedError`` for it; older releases raise a plain
        ``ResponseError`` whose message starts with ``MOVED``.
        """
        moved = isinstance(e, MovedError) or (
            isinstance(e, ResponseError) and str(e).startswith("MOVED ")
        )
        if moved and not self._is_cluster:
            return CacheError(
                f"{e} (this Redis is a cluster: build the backend with cluster=True)"
            )
        return CacheError(str(e))

    async def get(self, key: str) -> bytes | None:
        try:
            return await self._client.get(key)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def set(self, key: str, value: bytes | str, ttl: int | None = None) -> None:
        try:
            await self._client.set(key, value, ex=ttl)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def delete(self, *keys: str) -> int:
        try:
            return await self._client.delete(*keys)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def exists(self, key: str) -> bool:
        try:
            return bool(await self._client.exists(key))
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def expire(
        self,
        key: str,
        seconds: int,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        if nx and xx:
            raise ValueError("expire() flags `nx` and `xx` are mutually exclusive")
        try:
            return bool(await self._client.expire(key, seconds, nx=nx, xx=xx))
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def sadd(self, key: str, *members: bytes | str) -> int:
        try:
            return await self._client.sadd(key, *members)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def srem(self, key: str, *members: bytes | str) -> int:
        try:
            return await self._client.srem(key, *members)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def scard(self, key: str) -> int:
        try:
            return await self._client.scard(key)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def sismember(self, key: str, member: bytes | str) -> bool:
        try:
            return bool(await self._client.sismember(key, member))
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def smembers(self, key: str) -> "set[bytes]":
        try:
            return await self._client.smembers(key)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def sinter(self, *keys: str) -> "set[bytes]":
        if not keys:
            raise ValueError("sinter() requires at least one key")
        try:
            return set(await self._client.sinter(*keys))
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def ttl(self, key: str) -> int:
        try:
            return await self._client.ttl(key)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def scan(
        self,
        cursor: int = 0,
        match: str | None = None,
        count: int | None = None,
    ) -> tuple[int, list[bytes]]:
        kwargs: dict = {}
        if match is not None:
            kwargs["match"] = match
        if count is not None:
            kwargs["count"] = count
        try:
            if self._is_cluster:
                return await self._scan_cluster(cursor, kwargs)
            next_cursor, keys = await self._client.scan(cursor=cursor, **kwargs)
            return int(next_cursor), keys
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def _scan_cluster(self, cursor: int, kwargs: dict) -> tuple[int, list[bytes]]:
        """One step of a scan across every primary, one node after another.

        Each node has its own SCAN cursor, so the cursor handed back packs two
        numbers: ``node_cursor * len(primaries) + node_index``. A scan that
        starts at 0 therefore returns 0 only after the last primary is done.
        Nodes are taken in name order, so the order is the same on every call;
        a scan that spans a resharding can repeat or miss keys that moved.
        """
        await self._client.initialize()
        primaries = sorted(self._client.get_primaries(), key=lambda node: node.name)
        if not primaries:
            return 0, []
        index, node_cursor = cursor % len(primaries), cursor // len(primaries)
        node = primaries[index]
        result = await self._client.scan(cursor=node_cursor, target_nodes=node, **kwargs)
        next_node_cursor, keys = result
        if isinstance(next_node_cursor, dict):
            next_node_cursor = next_node_cursor[node.name]
        next_node_cursor = int(next_node_cursor)
        if next_node_cursor:
            return next_node_cursor * len(primaries) + index, keys
        if index + 1 < len(primaries):
            return index + 1, keys
        return 0, keys

    async def getdel(self, key: str) -> bytes | None:
        try:
            return await self._client.getdel(key)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def keys(self, pattern: str = "*") -> list[str]:
        try:
            if self._is_cluster:
                # KEYS answers for one node only; SCAN every primary instead.
                result = [k async for k in self._client.scan_iter(match=pattern)]
            else:
                result = await self._client.keys(pattern)
            return [k.decode() if isinstance(k, bytes) else k for k in result]
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def hget(self, key: str, field: str) -> bytes | None:
        try:
            return await self._client.hget(key, field)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def hset(self, key: str, field: str, value: bytes | str) -> int:
        try:
            return await self._client.hset(key, field, value)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def hgetall(self, key: str) -> dict[bytes, bytes]:
        try:
            return await self._client.hgetall(key)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def hdel(self, key: str, *fields: str) -> int:
        try:
            return await self._client.hdel(key, *fields)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def lpush(self, key: str, *values: bytes | str) -> int:
        try:
            return await self._client.lpush(key, *values)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def rpush(self, key: str, *values: bytes | str) -> int:
        try:
            return await self._client.rpush(key, *values)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def lrange(self, key: str, start: int, stop: int) -> list[bytes]:
        try:
            return await self._client.lrange(key, start, stop)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def llen(self, key: str) -> int:
        try:
            return await self._client.llen(key)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def incr(self, key: str) -> int:
        try:
            return await self._client.incr(key)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def decr(self, key: str) -> int:
        try:
            return await self._client.decr(key)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def ping(self) -> bool:
        try:
            return await self._client.ping()
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def flush(self) -> None:
        try:
            await self._client.flushdb()
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def close(self) -> None:
        try:
            await self._client.aclose()
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def mget(self, *keys: str) -> list[bytes | None]:
        try:
            if self._is_cluster:
                # The keys may live on different nodes: one MGET per slot,
                # results back in the order asked for. Unpacked like the plain
                # path, so a caller passing one list (mget(keys)) is flattened
                # by redis-py the same way on both.
                return await self._client.mget_nonatomic(*keys)
            return await self._client.mget(*keys)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    async def mset(self, mapping: dict[str, bytes | str]) -> None:
        try:
            if self._is_cluster:
                await self._client.mset_nonatomic(mapping)
                return
            await self._client.mset(mapping)
        except _REDIS_ERRORS as e:
            raise self._error(e) from e

    @asynccontextmanager
    async def pipeline(self):
        """Return a transactional Redis pipeline. It is executed on exit.

        On a Redis Cluster the transaction runs on one node, so every key in
        it must hash to the same slot (share a ``{hash tag}``); a pipeline
        whose keys span slots raises ``CacheError``. Cluster transactions need
        redis-py 6.2 or later: on an older redis-py this raises
        ``NotImplementedError`` rather than quietly dropping the atomicity.
        """
        try:
            pipe = self._client.pipeline(transaction=True)
        except RedisClusterException as e:
            raise NotImplementedError(
                "transactional pipelines on a Redis Cluster need redis-py 6.2 or later"
            ) from e
        try:
            yield pipe
            await pipe.execute()
        except _REDIS_ERRORS as e:
            raise self._error(e) from e
        finally:
            await pipe.reset()
