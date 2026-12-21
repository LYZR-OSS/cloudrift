"""Redis Cluster support in the cache backends and ``CachedLoader``.

CI has no Redis Cluster, so most tests drive the cluster code paths through
``FakeCluster``: a ``RedisCluster`` subclass (so the backend takes its cluster
branches) that serves commands from fakeredis and records which cluster-only
entry points were used.

The tests at the end run against a real cluster when one is given:

    CLOUDRIFT_TEST_REDIS_CLUSTER=127.0.0.1:7201 uv run pytest tests/test_cache_cluster.py
"""

import asyncio
import inspect
import os
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
from redis.asyncio.cluster import RedisCluster
from redis.cluster import key_slot
from redis.commands.helpers import list_or_args
from redis.exceptions import MovedError, RedisClusterException, ResponseError

from cloudrift.cache import get_cache
from cloudrift.cache.loader import CachedLoader
from cloudrift.cache.redis_azure import AzureRedisCacheBackend
from cloudrift.cache.redis_elasticache import AWSElastiCacheBackend
from cloudrift.cache.redis_memorystore import GCPMemorystoreBackend
from cloudrift.cache.redis_standalone import StandaloneRedisBackend
from cloudrift.core.exceptions import CacheConnectionError, CacheError


class FakeCluster(RedisCluster):
    """A ``RedisCluster`` with nothing to connect to, backed by fakeredis."""

    def __init__(self, *, transactions: bool = True) -> None:  # no super(): no nodes
        self.fake = fakeredis.aioredis.FakeRedis()
        self.used: list[str] = []
        self.transactions = transactions

    async def execute_command(self, *args, **kwargs):
        kwargs.pop("target_nodes", None)
        return await self.fake.execute_command(*args, **kwargs)

    async def mget_nonatomic(self, keys, *args):
        # The real signature and argument handling, so a call shape that
        # redis-py would mangle is mangled here too.
        self.used.append("mget_nonatomic")
        return await self.fake.mget(list_or_args(keys, args))

    async def mset_nonatomic(self, mapping):
        self.used.append("mset_nonatomic")
        await self.fake.mset(mapping)
        return [True]

    async def delete(self, *keys):
        return await self.fake.delete(*keys)

    async def scan_iter(self, match=None, count=None, _type=None, **kwargs):
        self.used.append("scan_iter")
        async for key in self.fake.scan_iter(match=match, count=count):
            yield key

    def pipeline(self, transaction=None, shard_hint=None):
        if transaction and not self.transactions:
            # What redis-py before 6.2 does.
            raise RedisClusterException("transaction is deprecated in cluster mode")
        return self.fake.pipeline(transaction=transaction)

    async def aclose(self) -> None:
        await self.fake.aclose()

    def __del__(self) -> None:
        pass


@pytest.fixture
async def cluster_cache():
    backend = StandaloneRedisBackend(FakeCluster())
    yield backend
    await backend.close()


@pytest.fixture
async def plain_cache():
    backend = StandaloneRedisBackend(fakeredis.aioredis.FakeRedis())
    yield backend
    await backend.close()


# ---------------------------------------------------------------------------
# Construction
# ---------------------------------------------------------------------------

_FACTORIES = [
    ("redis", "from_url", {"url": "redis://localhost:7000"}),
    ("redis", "from_credentials", {"host": "localhost"}),
    ("redis", "from_tls_cert", {"host": "localhost"}),
    ("elasticache", "from_auth_token", {"host": "clustercfg.ec.example.com", "auth_token": "t"}),
    ("elasticache", "from_tls_cert", {"host": "clustercfg.ec.example.com"}),
    (
        "azure_redis",
        "from_access_key",
        {"host": "az.example.com", "access_key": "k", "port": 10000},
    ),
    ("memorystore", "from_auth_string", {"host": "10.0.0.3", "auth_string": "s"}),
]


def _retries(client: RedisCluster) -> int:
    # redis-py 7 keeps the retry policy on the cluster client; 5.x passes it to
    # each node connection. Either way it must be the resilient one.
    retry = client.nodes_manager.connection_kwargs.get("retry") or client.retry
    return retry._retries  # get_retries() only exists from redis-py 6


@pytest.mark.parametrize("provider,auth_method,kwargs", _FACTORIES)
def test_cluster_flag_builds_a_cluster_client_with_the_same_settings(provider, auth_method, kwargs):
    backend = get_cache(provider, auth_method, cluster=True, **kwargs)

    assert isinstance(backend._client, RedisCluster)
    node_kwargs = backend._client.nodes_manager.connection_kwargs
    assert node_kwargs["health_check_interval"] == 30
    assert node_kwargs["max_connections"] == 100
    assert _retries(backend._client) == 3


@pytest.mark.parametrize("provider,auth_method,kwargs", _FACTORIES)
def test_without_the_flag_the_client_is_plain(provider, auth_method, kwargs):
    backend = get_cache(provider, auth_method, **kwargs)
    assert not isinstance(backend._client, RedisCluster)


def test_a_cluster_has_only_database_0():
    with pytest.raises(CacheConnectionError, match="database 0"):
        get_cache("redis", "from_credentials", host="localhost", db=1, cluster=True)


def test_managed_identity_on_a_cluster_keeps_token_auth():
    with patch("cloudrift.core.azure_credentials.build_credential", return_value=MagicMock()):
        backend = AzureRedisCacheBackend.from_managed_identity(
            host="amr.example.redis.azure.net", username="object-id", port=10000, cluster=True
        )
    provider = backend._client.nodes_manager.connection_kwargs["credential_provider"]
    assert type(provider).__name__ == "_AzureEntraCredentialProvider"
    assert provider._username == "object-id"


@pytest.mark.parametrize(
    "backend_cls",
    [StandaloneRedisBackend, AWSElastiCacheBackend, AzureRedisCacheBackend, GCPMemorystoreBackend],
)
def test_every_factory_takes_cluster(backend_cls):
    """A new auth method must offer cluster mode too, defaulting to off."""
    factories = [
        name
        for name in dir(backend_cls)
        if name.startswith("from_")
        and isinstance(inspect.getattr_static(backend_cls, name), classmethod)
    ]
    assert factories
    for name in factories:
        params = inspect.signature(getattr(backend_cls, name)).parameters
        assert "cluster" in params, f"{backend_cls.__name__}.{name} has no cluster option"
        assert params["cluster"].default is False


# ---------------------------------------------------------------------------
# Operations that differ on a cluster
# ---------------------------------------------------------------------------


async def test_mget_reads_per_slot_and_keeps_the_order(cluster_cache):
    await cluster_cache.set("alpha", "1")
    await cluster_cache.set("charlie", "3")
    assert len({key_slot(k) for k in (b"alpha", b"bravo", b"charlie")}) == 3

    assert await cluster_cache.mget("alpha", "bravo", "charlie") == [b"1", None, b"3"]
    assert cluster_cache._client.used == ["mget_nonatomic"]


async def test_mget_takes_one_list_like_the_plain_client(cluster_cache, plain_cache):
    # lyzr_authz calls mget(keys) with a single list; redis-py flattens it on a
    # plain client, so the cluster path must not turn it into one list-valued key.
    for cache in (cluster_cache, plain_cache):
        await cache.set("alpha", "1")
        assert await cache.mget(["alpha", "bravo"]) == [b"1", None]


async def test_mset_writes_per_slot(cluster_cache):
    await cluster_cache.mset({"alpha": "1", "bravo": "2"})
    assert cluster_cache._client.used == ["mset_nonatomic"]
    assert await cluster_cache.get("bravo") == b"2"


async def test_keys_scans_every_node_instead_of_keys(cluster_cache):
    await cluster_cache.mset({"a:1": "x", "a:2": "x", "b:1": "x"})
    assert sorted(await cluster_cache.keys("a:*")) == ["a:1", "a:2"]
    assert "scan_iter" in cluster_cache._client.used


class _Node:
    def __init__(self, name):
        self.name = name


class ScanCluster(FakeCluster):
    """Each node holds its own SCAN cursor, as on a real cluster."""

    def __init__(self, pages):
        super().__init__()
        self.pages = pages  # {node name: {cursor: (next cursor, keys)}}
        self.initialize = AsyncMock()

    def get_primaries(self):
        return [_Node(name) for name in reversed(sorted(self.pages))]  # out of order

    async def scan(self, cursor=0, match=None, count=None, target_nodes=None, **kwargs):
        next_cursor, keys = self.pages[target_nodes.name][cursor]
        if next_cursor == "dict":  # the shape some redis-py releases return
            return {target_nodes.name: 0}, keys
        return next_cursor, keys


async def test_scan_walks_every_primary_with_one_cursor():
    pages = {
        "10.0.0.1:6379": {0: (17, [b"a1"]), 17: (0, [b"a2"])},
        "10.0.0.2:6379": {0: ("dict", [b"b1"])},
    }
    backend = StandaloneRedisBackend(ScanCluster(pages))

    steps, keys, cursor = [], [], 0
    while True:
        cursor, batch = await backend.scan(cursor, match="*")
        steps.append(cursor)
        keys.extend(batch)
        if cursor == 0:
            break

    assert keys == [b"a1", b"a2", b"b1"]  # node order is by name, not discovery order
    # 17 on node 0 of 2 -> 34; node 0 done -> node 1 at cursor 0 -> 1; last node done -> 0.
    assert steps == [34, 1, 0]


async def test_pipeline_is_a_transaction_on_a_cluster(cluster_cache):
    async with cluster_cache.pipeline() as pipe:
        pipe.set("{user:1}:a", "1")
        pipe.incr("{user:1}:n")
    assert await cluster_cache.get("{user:1}:n") == b"1"


async def test_pipeline_without_cluster_transactions_fails_loudly():
    backend = StandaloneRedisBackend(FakeCluster(transactions=False))
    with pytest.raises(NotImplementedError, match="redis-py 6.2"):
        async with backend.pipeline() as pipe:
            pipe.set("a", "1")
    assert await backend.get("a") is None


async def test_cluster_client_errors_become_cache_errors(cluster_cache):
    error = RedisClusterException("Keys in request don't hash to the same slot")
    with patch.object(FakeCluster, "execute_command", AsyncMock(side_effect=error)):
        with pytest.raises(CacheError, match="same slot"):
            await cluster_cache.sinter("set-one", "set-two")


@pytest.mark.parametrize(
    "error",
    [MovedError("8623 127.0.0.1:7202"), ResponseError("MOVED 8623 127.0.0.1:7202")],
    ids=["redis-py 7", "redis-py 5"],
)
async def test_a_plain_client_on_a_cluster_is_told_to_use_cluster_mode(error):
    fake = fakeredis.aioredis.FakeRedis()
    backend = StandaloneRedisBackend(fake)
    with patch.object(fake, "get", AsyncMock(side_effect=error)):
        with pytest.raises(CacheError, match=r"cluster=True"):
            await backend.get("k")


async def test_a_cluster_client_is_not_told_to_use_cluster_mode(cluster_cache):
    with patch.object(FakeCluster, "execute_command", AsyncMock(side_effect=MovedError("1 h:1"))):
        with pytest.raises(CacheError) as caught:
            await cluster_cache.get("k")
    assert "cluster=True" not in str(caught.value)


# ---------------------------------------------------------------------------
# CachedLoader on a cluster
# ---------------------------------------------------------------------------


async def test_loader_reads_through_the_cluster_path(cluster_cache):
    loader = CachedLoader(cluster_cache, "agent", ttl=60)
    source = {"a1": {"v": 1}}
    loads = 0

    async def load():
        nonlocal loads
        loads += 1
        return dict(source["a1"])

    assert await loader.get_or_load("a1", load) == {"v": 1}
    assert await loader.get_or_load("a1", load) == {"v": 1}
    assert loads == 1
    assert "mget_nonatomic" in cluster_cache._client.used

    source["a1"] = {"v": 2}
    assert await loader.invalidate("a1")
    assert await loader.get_or_load("a1", load) == {"v": 2}


# ---------------------------------------------------------------------------
# Against a real Redis Cluster (skipped unless one is given)
# ---------------------------------------------------------------------------

_LIVE = os.environ.get("CLOUDRIFT_TEST_REDIS_CLUSTER")
live = pytest.mark.skipif(not _LIVE, reason="set CLOUDRIFT_TEST_REDIS_CLUSTER=host:port")


@pytest.fixture
async def live_cluster():
    host, port = _LIVE.rsplit(":", 1)
    backend = get_cache("redis", "from_credentials", host=host, port=int(port), cluster=True)
    await backend.flush()
    yield backend
    await backend.flush()
    await backend.close()


_SPREAD = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"]


@live
async def test_live_multi_key_operations_span_slots(live_cluster):
    assert len({key_slot(k.encode()) for k in _SPREAD}) > 2
    await live_cluster.mset({k: k for k in _SPREAD})
    assert await live_cluster.mget(*_SPREAD, "missing") == [k.encode() for k in _SPREAD] + [None]
    assert await live_cluster.delete(*_SPREAD) == len(_SPREAD)


@live
async def test_live_keys_and_scan_see_every_node(live_cluster):
    keys = [f"scan:{i}" for i in range(200)]
    await live_cluster.mset({k: "v" for k in keys})
    assert sorted(await live_cluster.keys("scan:*")) == sorted(keys)

    seen, cursor = set(), 0
    while True:
        cursor, batch = await live_cluster.scan(cursor, match="scan:*", count=25)
        seen.update(k.decode() for k in batch)
        if cursor == 0:
            break
    assert seen == set(keys)


@live
async def test_live_pipeline_is_atomic_within_one_slot(live_cluster):
    try:
        async with live_cluster.pipeline() as pipe:
            pipe.incr("{p}:n")
            pipe.set("{p}:s", "1")
    except NotImplementedError:
        pytest.skip("this redis-py has no cluster transactions")
    assert await live_cluster.get("{p}:n") == b"1"
    with pytest.raises(CacheError):
        async with live_cluster.pipeline() as pipe:
            pipe.set("alpha", "1")
            pipe.set("bravo", "1")


@live
async def test_live_loader_never_serves_a_value_loaded_before_invalidate(live_cluster):
    loader = CachedLoader(live_cluster, "agent", ttl=60)
    source = {"value": "old"}
    gate = asyncio.Event()

    async def slow_old():
        value = source["value"]
        await gate.wait()
        return value

    reader = asyncio.create_task(loader.get_or_load("a", slow_old))
    await asyncio.sleep(0.05)
    source["value"] = "new"
    assert await loader.invalidate("a")
    gate.set()
    await reader  # stores the old value after the invalidation

    async def load():
        return source["value"]

    assert await loader.get_or_load("a", load) == "new"
