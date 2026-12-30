"""Self-hosted providers: routing, defaults and URL signing. No server needed.

Behavior against real servers is covered by ``test_self_hosted_live.py``.
"""

from urllib.parse import parse_qs, urlsplit

import pytest
from pymongo import MongoClient

from cloudrift.cache import cache_broker_url, get_cache
from cloudrift.core.exceptions import CacheConnectionError
from cloudrift.document import get_mongodb, get_mongodb_sync
from cloudrift.messaging import get_queue
from cloudrift.storage import get_storage, get_storage_client

QUEUE_URL = "http://elasticmq:9324/000000000000/jobs"
S3 = {
    "endpoint_url": "http://seaweedfs:8333",
    "aws_access_key_id": "key",
    "aws_secret_access_key": "secret",
}


# --- ElasticMQ ---


async def test_elasticmq_needs_only_a_queue_url_and_ignores_ambient_credentials(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAREAL")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "real-secret")
    async with get_queue("elasticmq", queue_url=QUEUE_URL) as queue:
        client = await queue._ensure()
        assert client.meta.endpoint_url == "http://elasticmq:9324"
        credentials = await queue._session.get_credentials()
        assert credentials.access_key == "elasticmq"


async def test_elasticmq_explicit_endpoint_wins():
    async with get_queue(
        "elasticmq", queue_url="http://host/mq/000000000000/jobs", endpoint_url="http://host/mq"
    ) as queue:
        assert (await queue._ensure()).meta.endpoint_url == "http://host/mq"


@pytest.mark.parametrize("queue_url", ["jobs", "", "elasticmq:9324/000000000000/jobs"])
def test_elasticmq_rejects_a_queue_url_without_an_origin(queue_url):
    with pytest.raises(ValueError, match="full http"):
        get_queue("elasticmq", queue_url=queue_url)


# --- S3-compatible storage ---


@pytest.mark.parametrize("missing", list(S3))
def test_s3_compatible_requires_endpoint_and_credentials(missing):
    config = {**S3, missing: ""}
    with pytest.raises(ValueError, match="requires"):
        get_storage("s3_compatible", bucket="b", **config)


async def test_s3_compatible_presigns_path_style_sigv4():
    async with get_storage("s3_compatible", bucket="files", **S3) as storage:
        url = urlsplit(await storage.presigned_url("a/b.txt"))
    assert (url.netloc, url.path) == ("seaweedfs:8333", "/files/a/b.txt")
    assert parse_qs(url.query)["X-Amz-Algorithm"] == ["AWS4-HMAC-SHA256"]


async def test_public_endpoint_is_used_only_for_presigned_urls():
    async with get_storage_client(
        "s3_compatible", public_endpoint_url="https://files.example.com", **S3
    ) as client:
        url = await client.bucket("files").presigned_url("k")
        assert url.startswith("https://files.example.com/files/k?X-Amz-Algorithm=AWS4-HMAC-SHA256")
        assert (await client._ensure()).meta.endpoint_url == "http://seaweedfs:8333"
        assert await client._ensure_presigner() is await client._ensure_presigner()
    assert client._presign_client is None and client._client is None


async def test_plain_s3_with_a_custom_endpoint_also_presigns_with_sigv4():
    async with get_storage("s3", bucket="files", **S3) as storage:
        assert "X-Amz-Signature" in await storage.presigned_url("k")


async def test_config_overrides_win():
    async with get_storage_client(
        "s3_compatible", config_overrides={"signature_version": "s3"}, **S3
    ) as client:
        assert "X-Amz-Signature" not in await client.bucket("files").presigned_url("k")


# --- MongoDB ---


def _mongo_options(client):
    # Not getattr(): a MongoClient answers any attribute with a Database.
    return (client if isinstance(client, MongoClient) else client.delegate).options


@pytest.mark.parametrize("factory", [get_mongodb, get_mongodb_sync])
def test_mongodb_hosts(factory):
    client = factory(
        "mongodb",
        host="m1,m2:27018",
        port=27020,
        username="u",
        password="p w+/@",
        replica_set="rs0",
        auth_source="app",
        connect=False,
    )
    options = _mongo_options(client)
    assert options._options["username"] == "u"
    assert options._options["password"] == "p w+/@"
    assert options._options["authSource"] == "app"
    assert options.replica_set_name == "rs0"
    client.close()


@pytest.mark.parametrize("factory", [get_mongodb, get_mongodb_sync])
def test_mongodb_needs_no_credentials_and_leaves_tls_off(factory):
    client = factory("mongodb", host="m1", connect=False)
    options = _mongo_options(client)
    assert "username" not in options._options
    assert options.pool_options._ssl_context is None
    client.close()


@pytest.mark.parametrize("factory", [get_mongodb, get_mongodb_sync])
def test_mongodb_password_without_username_is_rejected(factory):
    with pytest.raises(ValueError, match="without username"):
        factory("mongodb", host="m1", password="p")


@pytest.mark.parametrize("factory", [get_mongodb, get_mongodb_sync])
def test_mongodb_uri_passes_options_through(factory):
    client = factory(
        "mongodb", uri="mongodb://u:p@m1,m2/?replicaSet=rs0", max_pool_size=7, connect=False
    )
    options = _mongo_options(client)
    assert options.replica_set_name == "rs0"
    assert options.pool_options.max_pool_size == 7
    client.close()


# --- Redis ---


async def test_sentinel_builds_a_client_and_closes_the_sentinel_connections():
    cache = get_cache(
        "redis",
        "from_sentinel",
        sentinels="s1, s2:26380,[::1]:26381",
        service_name="mymaster",
        password="data",
        sentinel_password="watch",
        db=2,
        ssl=True,
        ssl_ca_certs="/ca.pem",
    )
    addresses = []
    for sentinel in cache._sentinel.sentinels:
        kwargs = sentinel.connection_pool.connection_kwargs
        assert (kwargs["password"], kwargs["ssl_ca_certs"]) == ("watch", "/ca.pem")
        addresses.append((kwargs["host"], kwargs["port"]))
    assert addresses == [("s1", 26379), ("s2", 26380), ("::1", 26381)]
    data = cache._client.connection_pool.connection_kwargs
    assert (data["password"], data["db"], data["ssl_ca_certs"]) == ("data", 2, "/ca.pem")

    calls = []
    for sentinel in cache._sentinel.sentinels:

        async def aclose(s=sentinel):
            calls.append(s)

        sentinel.aclose = aclose
    await cache.close()
    assert calls == cache._sentinel.sentinels


@pytest.mark.parametrize("sentinels", ["", " , ", [], ":26379"])
def test_sentinel_rejects_bad_addresses(sentinels):
    with pytest.raises(CacheConnectionError):
        get_cache("redis", "from_sentinel", sentinels=sentinels, service_name="m")


def test_broker_url_self_hosted_tls_verifies_by_default():
    assert cache_broker_url("redis", "h", 6379) == "redis://h:6379/0"
    assert (
        cache_broker_url("redis", "h", 6380, "p", ssl=True)
        == "rediss://default:p@h:6380/0?ssl_cert_reqs=CERT_REQUIRED"
    )
    assert cache_broker_url("elasticache", "h", 6379).endswith("ssl_cert_reqs=CERT_NONE")


def test_broker_url_refuses_plaintext_for_cloud_providers():
    with pytest.raises(ValueError, match="always TLS"):
        cache_broker_url("elasticache", "h", 6379, ssl=False)
