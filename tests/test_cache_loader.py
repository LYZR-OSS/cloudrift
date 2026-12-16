import asyncio
import logging
from datetime import datetime, timezone

import fakeredis.aioredis
import pytest
from bson import ObjectId, json_util

from cloudrift.cache.loader import CachedLoader
from cloudrift.cache.redis_standalone import StandaloneRedisBackend
from cloudrift.core.exceptions import CacheError


@pytest.fixture
async def cache():
    backend = StandaloneRedisBackend(fakeredis.aioredis.FakeRedis())
    yield backend
    await backend.flush()
    await backend.close()


class Source:
    """A stand-in for the database: counts loads, can be changed and slowed down."""

    def __init__(self, **values):
        self.values = dict(values)
        self.loads = 0
        self.gate: asyncio.Event | None = None
        self.started = asyncio.Event()

    def loader(self, key):
        async def load():
            self.loads += 1
            value = self.values.get(key)  # read before the gate: the "old" value
            self.started.set()
            if self.gate is not None:
                await self.gate.wait()
            return None if value is None else dict(value)

        return load


async def test_a_miss_loads_and_caches_and_a_hit_does_not_load(cache):
    source = Source(a={"name": "one"})
    agents = CachedLoader(cache, "agent", ttl=60)
    assert await agents.get_or_load("a", source.loader("a")) == {"name": "one"}
    assert await agents.get_or_load("a", source.loader("a")) == {"name": "one"}
    assert source.loads == 1
    assert 0 < await cache.ttl("agent:val:a") <= 60


async def test_invalidate_reloads_only_that_key(cache):
    source = Source(a={"n": 1}, b={"n": 1})
    agents = CachedLoader(cache, "agent", ttl=60)
    for key in "ab":
        await agents.get_or_load(key, source.loader(key))
    source.values["a"] = {"n": 2}
    assert await agents.invalidate("a") is True
    assert await agents.get_or_load("a", source.loader("a")) == {"n": 2}
    assert await agents.get_or_load("b", source.loader("b")) == {"n": 1}
    assert source.loads == 3


async def test_invalidate_all_reloads_every_key(cache):
    source = Source(a={"n": 1}, b={"n": 1})
    agents = CachedLoader(cache, "agent", ttl=60)
    for key in "ab":
        await agents.get_or_load(key, source.loader(key))
    assert await agents.invalidate_all() is True
    for key in "ab":
        await agents.get_or_load(key, source.loader(key))
    assert source.loads == 4


async def test_a_value_loaded_before_a_write_is_never_served_after_it(cache):
    # The race that plain "delete the key on write" loses: a reader loads the
    # old value, the writer writes and invalidates, then the reader stores the
    # old value. It must not be served afterwards.
    source = Source(a={"n": 1})
    source.gate = asyncio.Event()
    agents = CachedLoader(cache, "agent", ttl=60)

    slow_reader = asyncio.create_task(agents.get_or_load("a", source.loader("a")))
    await source.started.wait()  # it has read {"n": 1}
    source.values["a"] = {"n": 2}  # the write
    await agents.invalidate("a")
    source.gate.set()
    assert await slow_reader == {"n": 1}  # it was the current value when read
    assert await cache.exists("agent:val:a")  # and it did get stored ...

    source.gate = None
    assert await agents.get_or_load("a", source.loader("a")) == {"n": 2}  # ... but is not served


async def test_concurrent_misses_share_one_load_and_get_their_own_copies(cache):
    source = Source(a={"tags": []})
    source.gate = asyncio.Event()
    agents = CachedLoader(cache, "agent", ttl=60)

    readers = [asyncio.create_task(agents.get_or_load("a", source.loader("a"))) for _ in range(10)]
    await source.started.wait()
    source.gate.set()
    values = await asyncio.gather(*readers)
    assert source.loads == 1
    values[0]["tags"].append("mutated")
    assert all(v == {"tags": []} for v in values[1:])


async def test_a_cancelled_caller_does_not_cancel_the_shared_load(cache):
    source = Source(a={"n": 1})
    source.gate = asyncio.Event()
    agents = CachedLoader(cache, "agent", ttl=60)

    first = asyncio.create_task(agents.get_or_load("a", source.loader("a")))
    second = asyncio.create_task(agents.get_or_load("a", source.loader("a")))
    await source.started.wait()
    first.cancel()
    source.gate.set()
    assert await second == {"n": 1}
    assert first.cancelled()
    assert source.loads == 1


async def test_a_failed_load_reaches_every_waiter_and_caches_nothing(cache):
    agents = CachedLoader(cache, "agent", ttl=60)

    async def broken():
        raise KeyError("db down")

    with pytest.raises(KeyError):
        await agents.get_or_load("a", broken)
    assert not await cache.exists("agent:val:a")
    assert await agents.get_or_load("a", Source(a={"n": 1}).loader("a")) == {"n": 1}


async def test_none_is_cached_only_when_asked(cache):
    source = Source()
    plain = CachedLoader(cache, "plain", ttl=60)
    negative = CachedLoader(cache, "negative", ttl=60, cache_none=True)
    for _ in range(2):
        assert await plain.get_or_load("missing", source.loader("missing")) is None
    assert source.loads == 2
    for _ in range(2):
        assert await negative.get_or_load("missing", source.loader("missing")) is None
    assert source.loads == 3


async def test_bson_json_util_round_trips_mongo_documents(cache):
    oid = ObjectId()
    created = datetime(2026, 12, 16, 9, 30, tzinfo=timezone.utc)
    agents = CachedLoader(cache, "agent", ttl=60, encode=json_util.dumps, decode=json_util.loads)

    async def load():
        return {"_id": oid, "created_at": created}

    for _ in range(2):  # miss, then hit: same types either way
        doc = await agents.get_or_load("a", load)
        assert doc["_id"] == oid
        assert doc["created_at"].replace(tzinfo=timezone.utc) == created


async def test_an_undecodable_cached_value_is_a_miss(cache, caplog):
    source = Source(a={"n": 1})
    agents = CachedLoader(cache, "agent", ttl=60)
    await cache.set("agent:val:a", b"0.0|{not json")
    assert await agents.get_or_load("a", source.loader("a")) == {"n": 1}
    assert source.loads == 1
    assert "undecodable" in caplog.text


async def test_tokens_outlive_the_values_stamped_with_them(cache):
    agents = CachedLoader(cache, "agent", ttl=300)
    await agents.invalidate("a")
    assert await cache.ttl("agent:gen:a") > 2 * 300


class _Unreachable(StandaloneRedisBackend):
    async def mget(self, *keys):
        raise CacheError("connection refused")

    async def set(self, key, value, ttl=None):
        raise CacheError("connection refused")


async def test_an_unreachable_cache_falls_back_to_the_loader_and_reports_invalidation(caplog):
    cache = _Unreachable(fakeredis.aioredis.FakeRedis())
    source = Source(a={"n": 1})
    agents = CachedLoader(cache, "agent", ttl=60)
    with caplog.at_level(logging.WARNING, logger="cloudrift.cache.loader"):
        assert await agents.get_or_load("a", source.loader("a")) == {"n": 1}
        assert await agents.invalidate("a") is False
        assert await agents.invalidate_all() is False
    assert "loading directly" in caplog.text
    assert "invalidation" in caplog.text


async def test_a_failed_cache_write_still_returns_the_value(cache, caplog):
    class ReadOnly(StandaloneRedisBackend):
        async def set(self, key, value, ttl=None):
            raise CacheError("READONLY")

    agents = CachedLoader(ReadOnly(fakeredis.aioredis.FakeRedis()), "agent", ttl=60)
    assert await agents.get_or_load("a", Source(a={"n": 1}).loader("a")) == {"n": 1}
    assert "cache write" in caplog.text


@pytest.mark.parametrize("kwargs", [{"namespace": "", "ttl": 60}, {"namespace": "a", "ttl": 0}])
def test_rejects_bad_settings(cache, kwargs):
    with pytest.raises(ValueError):
        CachedLoader(cache, **kwargs)
