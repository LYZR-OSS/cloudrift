"""Read-through caching that stays correct when the source changes.

:meth:`CachedLoader.get_or_load` serves a value from the cache or, on a miss,
loads it from the source of truth and caches it. The hard part of caching data
that changes is invalidation. Deleting the key after a write is not enough: a
reader that loaded the *old* value just before the write can store it just
after the delete, and every later reader then gets stale data until the TTL
runs out.

``CachedLoader`` closes that window with generation tokens. Each key, and the
whole namespace, has a token; a cached value records the tokens it was loaded
under and is served only while they are still current. :meth:`~CachedLoader.invalidate`
replaces the key's token, so a value loaded before the write may still be
stored, but it is never served::

    from bson import json_util
    from cloudrift.cache.loader import CachedLoader

    agents = CachedLoader(cache, "agent", ttl=300,
                          encode=json_util.dumps, decode=json_util.loads)

    agent = await agents.get_or_load(
        agent_id, lambda: db.agents.find_one({"_id": agent_id}))

    await db.agents.update_one({"_id": agent_id}, {"$set": changes})
    await agents.invalidate(agent_id)    # after the write, never before it

Use one loader per read path (agent by id, API key to org, ...), each with the
TTL that path can tolerate, and invalidate it on every write path that changes
what it returns.

* A hit is one ``MGET`` of the two tokens and the value: one round trip on a
  single Redis. On a Redis Cluster (a backend built with ``cluster=True``) the
  three keys can sit in different slots, and the backend sends one read per
  slot. That is still safe, because the reads don't need to be atomic: a reader
  that starts after ``invalidate`` returns sees the new key token, whatever
  order its reads run in, so it never accepts a value stamped with the old one.
* Concurrent misses for one key in one process share a single load.
* Every caller gets its own decoded copy, on a miss as on a hit, so mutating
  a returned value never changes what another caller sees.
* ``None`` is not cached unless ``cache_none=True``: caching "not found" hides
  a document created later until its key is invalidated.
* The cache is an optimization, never the reason a request fails. If it is
  unreachable, reads go straight to the loader, and ``invalidate`` logs and
  returns ``False`` rather than failing a write that already committed; a
  value cached before the outage can then be served until its TTL runs out.
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
from collections.abc import Awaitable, Callable
from typing import Any, Generic, TypeVar

from cloudrift.cache.base import CacheBackend
from cloudrift.core.exceptions import CacheError

__all__ = ["CachedLoader"]

logger = logging.getLogger(__name__)

T = TypeVar("T")

_NO_TOKEN = b"0"
_MISS = object()


def _json_encode(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"))


def _as_bytes(value: bytes | str) -> bytes:
    return value.encode() if isinstance(value, str) else value


class CachedLoader(Generic[T]):
    """Cache-aside reads for one namespace of keys, with safe invalidation.

    Args:
        cache: Any :class:`~cloudrift.cache.base.CacheBackend`.
        namespace: Prefix for every Redis key this loader uses, e.g. ``"agent"``.
        ttl: Seconds a cached value lives. This bounds how stale a value can be
            if an invalidation is missed or the cache was unreachable for it.
        encode: Turns a loaded value into ``str`` or ``bytes``. Defaults to
            JSON; for Mongo documents use ``bson.json_util.dumps``, which keeps
            ``datetime`` and ``ObjectId``.
        decode: Turns those ``bytes`` back into a value. Defaults to JSON; pair
            ``bson.json_util.loads`` with ``json_util.dumps``.
        cache_none: Also cache a loader result of ``None``.
    """

    def __init__(
        self,
        cache: CacheBackend,
        namespace: str,
        *,
        ttl: int,
        encode: Callable[[T], bytes | str] = _json_encode,
        decode: Callable[[bytes], T] = json.loads,
        cache_none: bool = False,
    ) -> None:
        if not namespace:
            raise ValueError("namespace must not be empty")
        if ttl <= 0:
            raise ValueError("ttl must be a positive number of seconds")
        self._cache = cache
        self._namespace = namespace
        self._ttl = int(ttl)
        # When a key's token expires its values fall back to the "0" stamp,
        # which only values stored before the key was first invalidated carry.
        # The token outlives those by far more than any load takes, so none is
        # still cached by then.
        self._token_ttl = 2 * self._ttl + 3600
        self._encode = encode
        self._decode = decode
        self._cache_none = cache_none
        self._loads: dict[tuple[str, bytes], asyncio.Future[bytes | None]] = {}

    @property
    def namespace(self) -> str:
        return self._namespace

    def _namespace_token_key(self) -> str:
        return f"{self._namespace}:gen"

    def _token_key(self, key: str) -> str:
        return f"{self._namespace}:gen:{key}"

    def _value_key(self, key: str) -> str:
        return f"{self._namespace}:val:{key}"

    async def get_or_load(self, key: str, loader: Callable[[], Awaitable[T]]) -> T:
        """Return the cached value for ``key``, or ``await loader()`` and cache it.

        Concurrent calls for the same ``key`` that miss together run only the
        first caller's ``loader``, so every call for a key must load the same
        thing.
        """
        try:
            namespace_token, key_token, cached = await self._cache.mget(
                self._namespace_token_key(), self._token_key(key), self._value_key(key)
            )
        except CacheError as e:
            logger.warning(
                "cache read for %s:%s failed, loading directly: %s", self._namespace, key, e
            )
            return await loader()

        stamp = _as_bytes(namespace_token or _NO_TOKEN) + b"." + _as_bytes(key_token or _NO_TOKEN)
        if cached is not None:
            value = self._unpack(key, _as_bytes(cached), stamp)
            if value is not _MISS:
                return value

        flight = (key, stamp)
        load = self._loads.get(flight)
        if load is None:
            load = asyncio.ensure_future(self._load_and_store(key, stamp, loader))
            self._loads[flight] = load
            load.add_done_callback(lambda _: self._loads.pop(flight, None))
        # Shielded: one caller being cancelled must not cancel the load the
        # others are waiting on.
        body = await asyncio.shield(load)
        return None if body is None else self._decode(body)  # type: ignore[return-value]

    async def invalidate(self, *keys: str) -> bool:
        """Stop serving what is cached for ``keys``. Call it after the write.

        Returns ``False`` (and logs) if the cache could not be updated.
        """
        if not keys:
            return True
        try:
            for key in keys:
                await self._cache.set(
                    self._token_key(key), secrets.token_hex(8), ttl=self._token_ttl
                )
            # Not needed for correctness (the stamps no longer match), just
            # frees the memory now instead of at expiry.
            await self._cache.delete(*(self._value_key(key) for key in keys))
        except CacheError as e:
            logger.error("cache invalidation for %s %s failed: %s", self._namespace, keys, e)
            return False
        return True

    async def invalidate_all(self) -> bool:
        """Stop serving everything cached in this namespace.

        Returns ``False`` (and logs) if the cache could not be updated.
        """
        try:
            await self._cache.set(self._namespace_token_key(), secrets.token_hex(8))
        except CacheError as e:
            logger.error("cache invalidation for namespace %s failed: %s", self._namespace, e)
            return False
        return True

    def _unpack(self, key: str, cached: bytes, stamp: bytes) -> Any:
        found_stamp, separator, body = cached.partition(b"|")
        if not separator or found_stamp != stamp:
            return _MISS
        try:
            return self._decode(body)
        except Exception:
            logger.warning("ignoring undecodable cached value for %s:%s", self._namespace, key)
            return _MISS

    async def _load_and_store(
        self, key: str, stamp: bytes, loader: Callable[[], Awaitable[T]]
    ) -> bytes | None:
        value = await loader()
        if value is None and not self._cache_none:
            return None
        body = _as_bytes(self._encode(value))
        try:
            await self._cache.set(self._value_key(key), stamp + b"|" + body, ttl=self._ttl)
        except CacheError as e:
            logger.warning("cache write for %s:%s failed: %s", self._namespace, key, e)
        return body
