from urllib.parse import urlsplit

import redis.asyncio as aioredis
from redis.asyncio.sentinel import Sentinel

from cloudrift.cache.base import CacheBackend, _RedisMixin, resilient_client_kwargs
from cloudrift.core.exceptions import CacheConnectionError


def _parse_sentinels(sentinels: str | list[str]) -> list[tuple[str, int]]:
    """Parse ``host[:port]`` entries, from a list or a comma-separated string."""
    entries = sentinels.split(",") if isinstance(sentinels, str) else sentinels
    parsed = []
    for entry in (e.strip() for e in entries):
        if not entry:
            continue
        parts = urlsplit(f"//{entry}")
        if not parts.hostname:
            raise ValueError(f"Invalid sentinel address: {entry!r}")
        parsed.append((parts.hostname, parts.port or 26379))
    if not parsed:
        raise ValueError("At least one sentinel address is required")
    return parsed


class StandaloneRedisBackend(_RedisMixin, CacheBackend):
    """Redis backend for self-hosted Redis (e.g. on EC2 or bare-metal).

    Use one of the class methods to construct:
    - ``from_url``         — full Redis URL (most flexible)
    - ``from_credentials`` — host/port + optional password/username/TLS
    - ``from_tls_cert``    — mTLS with client certificate and key files
    - ``from_sentinel``    — current master of a Sentinel-managed group (failover)
    """

    def __init__(self, client: aioredis.Redis, *, sentinel: Sentinel | None = None) -> None:
        self._client = client
        self._sentinel = sentinel

    async def close(self) -> None:
        try:
            await super().close()
        finally:
            # The master client does not own the connections to the sentinels.
            if self._sentinel is not None:
                for client in self._sentinel.sentinels:
                    await client.aclose()

    # ------------------------------------------------------------------
    # Factory constructors
    # ------------------------------------------------------------------

    @classmethod
    def from_url(
        cls,
        url: str,
        ssl_ca_certs: str | None = None,
        decode_responses: bool = False,
        **client_kwargs,
    ) -> "StandaloneRedisBackend":
        """Connect using a Redis URL.

        Args:
            url: e.g. ``redis://user:pass@localhost:6379/0`` or
                 ``rediss://user:pass@localhost:6380/0`` (TLS).
            ssl_ca_certs: Optional path to the CA certificate bundle (PEM) for TLS.
            decode_responses: When ``True``, read operations return ``str`` instead
                of ``bytes`` (mirrors redis-py's ``decode_responses``). Default
                ``False`` keeps the cache-backend contract of returning ``bytes``.
            **client_kwargs: Overrides for the connection-resilience defaults
                documented on ``resilient_client_kwargs``.
        """
        try:
            kwargs = resilient_client_kwargs(
                decode_responses=decode_responses, **client_kwargs
            )
            if ssl_ca_certs:
                kwargs["ssl_ca_certs"] = ssl_ca_certs
            return cls(aioredis.from_url(url, **kwargs))
        except Exception as e:
            raise CacheConnectionError(f"Failed to connect to Redis: {e}") from e

    @classmethod
    def from_credentials(
        cls,
        host: str,
        port: int = 6379,
        password: str | None = None,
        username: str | None = None,
        db: int = 0,
        ssl: bool = False,
        ssl_cert_reqs: str = "required",
        ssl_ca_certs: str | None = None,
        decode_responses: bool = False,
        **client_kwargs,
    ) -> "StandaloneRedisBackend":
        """Connect using explicit host, port, and optional credentials.

        Args:
            host: Redis server hostname or IP.
            port: Redis port (default 6379).
            password: Optional AUTH password.
            username: Optional ACL username (Redis 6+).
            db: Database index (default 0).
            ssl: Enable TLS (default ``False``). Required by managed Redis that
                only exposes a TLS port — e.g. Azure Managed Redis on 10000 or
                Azure Cache for Redis on 6380. Connecting in plaintext to a
                TLS-only port gets the connection closed by the server, which
                surfaces as ``ConnectionError: Connection closed by server.``
            ssl_cert_reqs: Server-certificate policy: ``"required"`` (default),
                ``"optional"``, or ``"none"``. Ignored unless ``ssl`` is true.
                Do not pass ``None`` — redis-py resolves that to ``CERT_NONE``,
                silently disabling verification.
            ssl_ca_certs: Optional path to the CA certificate bundle (PEM).
            decode_responses: When ``True``, read operations return ``str`` instead
                of ``bytes`` (mirrors redis-py's ``decode_responses``).
            **client_kwargs: Overrides for the connection-resilience defaults
                documented on ``resilient_client_kwargs``.
        """
        try:
            client = aioredis.Redis(
                host=host,
                port=port,
                password=password,
                username=username,
                db=db,
                ssl=ssl,
                ssl_cert_reqs=ssl_cert_reqs,
                ssl_ca_certs=ssl_ca_certs,
                **resilient_client_kwargs(
                    decode_responses=decode_responses, **client_kwargs
                ),
            )
            return cls(client)
        except Exception as e:
            raise CacheConnectionError(f"Failed to connect to Redis: {e}") from e

    @classmethod
    def from_tls_cert(
        cls,
        host: str,
        port: int = 6380,
        password: str | None = None,
        username: str | None = None,
        db: int = 0,
        ssl_certfile: str | None = None,
        ssl_keyfile: str | None = None,
        ssl_ca_certs: str | None = None,
        decode_responses: bool = False,
        **client_kwargs,
    ) -> "StandaloneRedisBackend":
        """Connect using mutual TLS (mTLS) with client certificate and key files.

        Args:
            host: Redis server hostname or IP.
            port: Redis TLS port (default 6380).
            password: Optional AUTH password.
            username: Optional ACL username (Redis 6+).
            db: Database index (default 0).
            ssl_certfile: Path to the client certificate PEM file.
            ssl_keyfile: Path to the client private key PEM file.
            ssl_ca_certs: Path to the CA certificate bundle (PEM) for server verification.
            decode_responses: When ``True``, read operations return ``str`` instead
                of ``bytes`` (mirrors redis-py's ``decode_responses``).
            **client_kwargs: Overrides for the connection-resilience defaults
                documented on ``resilient_client_kwargs``.
        """
        try:
            client = aioredis.Redis(
                host=host,
                port=port,
                password=password,
                username=username,
                db=db,
                ssl=True,
                ssl_certfile=ssl_certfile,
                ssl_keyfile=ssl_keyfile,
                ssl_ca_certs=ssl_ca_certs,
                **resilient_client_kwargs(
                    decode_responses=decode_responses, **client_kwargs
                ),
            )
            return cls(client)
        except Exception as e:
            raise CacheConnectionError(f"Failed to connect to Redis (mTLS): {e}") from e

    @classmethod
    def from_sentinel(
        cls,
        sentinels: str | list[str],
        service_name: str,
        password: str | None = None,
        username: str | None = None,
        db: int = 0,
        sentinel_password: str | None = None,
        sentinel_username: str | None = None,
        ssl: bool = False,
        ssl_cert_reqs: str = "required",
        ssl_ca_certs: str | None = None,
        decode_responses: bool = False,
        **client_kwargs,
    ) -> "StandaloneRedisBackend":
        """Connect to the current master of a Sentinel-managed Redis group.

        The master is looked up on each new connection, so the client follows a
        failover. Commands issued while one is in progress can still fail.

        Args:
            sentinels: Sentinel addresses as ``"host:port,host:port"`` or a list
                of ``"host:port"`` (default port 26379).
            service_name: The master's name in the Sentinel config (``mymaster``).
            password: Optional AUTH password of the Redis servers.
            username: Optional ACL username of the Redis servers.
            db: Database index (default 0).
            sentinel_password: Optional AUTH password of the sentinels themselves.
            sentinel_username: Optional ACL username of the sentinels.
            ssl: Enable TLS to both the sentinels and the Redis servers.
            ssl_cert_reqs: As in :meth:`from_credentials`.
            ssl_ca_certs: Optional path to the CA certificate bundle (PEM).
            decode_responses: When ``True``, read operations return ``str`` instead
                of ``bytes`` (mirrors redis-py's ``decode_responses``).
            **client_kwargs: Overrides for the connection-resilience defaults
                documented on ``resilient_client_kwargs``.
        """
        try:
            common = resilient_client_kwargs(**client_kwargs)
            if ssl:
                common.update(ssl=True, ssl_cert_reqs=ssl_cert_reqs, ssl_ca_certs=ssl_ca_certs)
            sentinel = Sentinel(
                _parse_sentinels(sentinels),
                sentinel_kwargs={
                    **common,
                    "username": sentinel_username,
                    "password": sentinel_password,
                },
            )
            client = sentinel.master_for(
                service_name,
                username=username,
                password=password,
                db=db,
                decode_responses=decode_responses,
                **common,
            )
            return cls(client, sentinel=sentinel)
        except Exception as e:
            raise CacheConnectionError(f"Failed to connect to Redis Sentinel: {e}") from e
