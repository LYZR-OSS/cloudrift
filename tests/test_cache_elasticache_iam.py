"""ElastiCache IAM auth.

The token format follows
https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/auth-iam.html: a presigned
request to the *cache name* (lowercase replication group ID or serverless cache name),
not the endpoint.
"""

import asyncio
import threading
import time
from contextlib import asynccontextmanager
from urllib.parse import parse_qs, urlsplit

import botocore.session
import pytest
import redis.asyncio as aioredis
from botocore.credentials import Credentials
from botocore.model import ServiceId
from botocore.signers import RequestSigner
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import AuthenticationError

from cloudrift.cache import get_cache
from cloudrift.cache.redis_elasticache import (
    AWSElastiCacheBackend,
    _ElastiCacheIAMProvider,
)
from cloudrift.core.exceptions import CacheError

PRIMARY = "master.lyzr-uat-valkey.abc123.use1.cache.amazonaws.com"
CACHE = "lyzr-uat-valkey"
KEYS = {"aws_access_key_id": "AKIAEXAMPLE", "aws_secret_access_key": "secret"}


def _provider(**overrides) -> _ElastiCacheIAMProvider:
    kwargs = {"cache_name": CACHE, "username": "app-user", "region": "us-east-1", **KEYS}
    return _ElastiCacheIAMProvider(**(kwargs | overrides))


def _signed_name(provider) -> str:
    return provider.get_credentials()[1].split("/?", 1)[0]


# ---------------------------------------------------------------------------
# Token format
# ---------------------------------------------------------------------------


def test_token_is_signed_for_the_cache_name():
    username, token = _provider().get_credentials()

    assert username == "app-user"
    assert token.startswith("lyzr-uat-valkey/?")
    query = parse_qs(urlsplit("https://" + token).query)
    assert query["Action"] == ["connect"]
    assert query["User"] == ["app-user"]
    assert query["X-Amz-Expires"] == ["900"]
    assert "/us-east-1/elasticache/aws4_request" in query["X-Amz-Credential"][0]
    # ElastiCache rejects a replication group's token that carries this.
    assert "ResourceType" not in query


def test_serverless_token_names_its_resource_type():
    _, token = _provider(serverless=True).get_credentials()
    assert parse_qs(urlsplit("https://" + token).query)["ResourceType"] == ["ServerlessCache"]


def test_names_are_lowercased():
    """ElastiCache stores both in lowercase and matches on that."""
    username, token = _provider(cache_name="My-Cache", username="App-User").get_credentials()
    assert username == "app-user"
    assert token.startswith("my-cache/?Action=connect&User=app-user&")


def test_temporary_credentials_are_signed_in():
    _, token = _provider(aws_session_token="sts-token").get_credentials()
    assert parse_qs(urlsplit("https://" + token).query)["X-Amz-Security-Token"] == ["sts-token"]


@pytest.mark.parametrize("serverless,extra", [(False, ""), (True, "&ResourceType=ServerlessCache")])
def test_token_matches_botocores_own_presigner(serverless, extra):
    """AWS's documented Python example presigns with RequestSigner; ours must agree."""
    session = botocore.session.Session()  # RequestSigner only keeps a weak reference to it
    signer = RequestSigner(
        ServiceId("elasticache"),
        "us-east-1",
        "elasticache",
        "v4",
        Credentials("AKIAEXAMPLE", "secret"),
        session.get_component("event_emitter"),
    )

    def _signature_and_date(token):
        query = parse_qs(urlsplit("https://" + token).query)
        return query["X-Amz-Date"], query["X-Amz-Signature"]

    # Signatures embed a one-second timestamp; retry if the clock ticks between.
    for _ in range(5):
        expected = signer.generate_presigned_url(
            {
                "method": "GET",
                "url": f"http://{CACHE}/?Action=connect&User=app-user{extra}",
                "body": {},
                "headers": {},
                "context": {},
            },
            operation_name="connect",
            expires_in=900,
            region_name="us-east-1",
        ).removeprefix("http://")
        actual = _provider(serverless=serverless).get_credentials()[1]
        if _signature_and_date(expected)[0] == _signature_and_date(actual)[0]:
            break
    assert _signature_and_date(actual) == _signature_and_date(expected)


# ---------------------------------------------------------------------------
# from_iam_auth
# ---------------------------------------------------------------------------


def _iam_auth(**overrides) -> AWSElastiCacheBackend:
    kwargs = {"host": PRIMARY, "username": "u", "region": "us-east-1", "cache_name": CACHE, **KEYS}
    return get_cache("elasticache", "from_iam_auth", **(kwargs | overrides))


@pytest.mark.parametrize("serverless", [False, True])
def test_from_iam_auth_wires_the_provider(serverless):
    """The host is only connected to; the token is signed for cache_name."""
    backend = _iam_auth(host="redis.internal", cache_name="my-cache", serverless=serverless)
    kwargs = backend._client.connection_pool.connection_kwargs
    assert kwargs["host"] == "redis.internal"
    assert kwargs["health_check_interval"] == 30
    provider = kwargs["credential_provider"]
    assert isinstance(provider, _ElastiCacheIAMProvider)
    assert _signed_name(provider) == "my-cache"
    assert ("ServerlessCache" in provider.get_credentials()[1]) is serverless


@pytest.mark.parametrize(
    "overrides,match",
    [
        ({"ssl": False}, "TLS"),
        ({"cache_name": ""}, "cache_name"),
        ({"cache_name": PRIMARY}, "'cache_name'"),  # the endpoint, not the ID
        ({"cache_name": PRIMARY, "serverless": True}, "'cache_name'"),
        ({"username": "not a user"}, "'username'"),
        ({"aws_secret_access_key": None}, "aws_secret_access_key"),
        ({"aws_access_key_id": None}, "aws_access_key_id"),
        (
            {"aws_access_key_id": None, "aws_secret_access_key": None, "aws_session_token": "t"},
            "aws_session_token",
        ),
    ],
)
def test_from_iam_auth_rejects_unusable_config(overrides, match):
    with pytest.raises(ValueError, match=match):
        _iam_auth(**overrides)


def test_cache_name_is_a_required_argument():
    with pytest.raises(TypeError, match="cache_name"):
        get_cache("elasticache", "from_iam_auth", host=PRIMARY, username="u", region="us-east-1")


def test_arguments_after_region_are_keyword_only():
    """A positional port from before cache_name existed must not be taken as the name."""
    with pytest.raises(TypeError, match="positional"):
        AWSElastiCacheBackend.from_iam_auth(PRIMARY, "u", "us-east-1", 6380, cache_name=CACHE)


# ---------------------------------------------------------------------------
# AWS credential resolution
# ---------------------------------------------------------------------------


def test_aws_credentials_are_resolved_once_per_provider(monkeypatch):
    """Under IRSA each resolution is an STS call, so it must not repeat per connection."""
    calls = []

    def _resolve(self):
        calls.append(1)
        return Credentials("AKIAEXAMPLE", "secret")

    monkeypatch.setattr("botocore.credentials.CredentialResolver.load_credentials", _resolve)
    provider = _provider(aws_access_key_id=None, aws_secret_access_key=None)
    provider.get_credentials()
    provider.get_credentials()
    assert len(calls) == 1


async def test_async_credentials_do_not_block_the_loop_and_resolve_once(monkeypatch, caplog):
    """Resolving is blocking HTTP under IRSA, and a pool can open connections together."""
    threads = []

    def _resolve(self):
        threads.append(threading.current_thread())
        time.sleep(0.1)  # let the other connections catch up
        return Credentials("AKIAEXAMPLE", "secret")

    monkeypatch.setattr("botocore.credentials.CredentialResolver.load_credentials", _resolve)
    provider = _provider(aws_access_key_id=None, aws_secret_access_key=None)
    results = await asyncio.gather(*(provider.get_credentials_async() for _ in range(4)))

    assert {username for username, _ in results} == {"app-user"}
    assert len(threads) == 1
    assert threads[0] is not threading.main_thread()
    assert caplog.records == []  # redis-py's own fallback warns on every connection


def test_missing_aws_credentials_have_a_clear_error(monkeypatch):
    monkeypatch.setattr(
        "botocore.credentials.CredentialResolver.load_credentials", lambda self: None
    )
    provider = _provider(aws_access_key_id=None, aws_secret_access_key=None)
    with pytest.raises(AuthenticationError, match="No AWS credentials"):
        provider.get_credentials()


# ---------------------------------------------------------------------------
# Connecting, against a real socket
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _server():
    """Tiny RESP server: records commands and answers each with +OK."""
    commands: list[list[bytes]] = []

    async def _handle(reader, writer):
        try:
            while header := await reader.readline():
                args = []
                for _ in range(int(header[1:])):
                    size = int((await reader.readline())[1:])
                    args.append((await reader.readexactly(size + 2))[:-2])
                commands.append(args)
                writer.write(b"+OK\r\n")
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(_handle, "127.0.0.1", 0)
    try:
        yield server.sockets[0].getsockname()[1], commands
    finally:
        server.close()


def _client(port, provider) -> aioredis.Redis:
    """One immediate retry: still exercises the retry path, without the backoff."""
    return aioredis.Redis(
        host="127.0.0.1",
        port=port,
        credential_provider=provider,
        retry=Retry(NoBackoff(), 1),
        protocol=2,  # redis-py 8 defaults to RESP3, whose HELLO this server can't answer
    )


async def test_credential_failure_never_reuses_the_unauthenticated_socket(monkeypatch):
    """A half-open connection back in the pool would run commands as the default user."""

    def _fail(self):
        raise RuntimeError("identity down")

    monkeypatch.setattr("botocore.session.Session.get_credentials", _fail)
    provider = _provider()
    async with _server() as (port, commands):
        async with AWSElastiCacheBackend(_client(port, provider)) as backend:
            for _ in range(2):
                with pytest.raises(CacheError, match="identity down"):
                    await backend.get("k")
    assert commands == []


async def test_connection_authenticates_with_the_token(caplog):
    async with _server() as (port, commands):
        async with AWSElastiCacheBackend(_client(port, _provider())) as backend:
            await backend.ping()
    command, username, token = commands[0]
    assert (command, username) == (b"AUTH", b"app-user")
    assert token.startswith(b"lyzr-uat-valkey/?Action=connect")
    assert caplog.records == []  # redis-py used get_credentials_async, not its fallback
