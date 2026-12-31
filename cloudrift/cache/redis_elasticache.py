import asyncio
import threading

import redis.asyncio as aioredis
from redis.credentials import CredentialProvider
from redis.exceptions import AuthenticationError

from cloudrift.cache.base import CacheBackend, _RedisMixin, resilient_client_kwargs
from cloudrift.core.exceptions import CacheConnectionError


class AWSElastiCacheBackend(_RedisMixin, CacheBackend):
    """AWS ElastiCache (Redis) backend.

    Use one of the class methods to construct:
    - ``from_auth_token`` — Redis AUTH token (ElastiCache auth token / password)
    - ``from_iam_auth``   — IAM-based authentication (Valkey 7.2+ / Redis OSS 7.0+, SigV4)
    - ``from_tls_cert``   — mTLS with client certificate and key files
    """

    def __init__(self, client: aioredis.Redis) -> None:
        self._client = client

    # ------------------------------------------------------------------
    # Factory constructors
    # ------------------------------------------------------------------

    @classmethod
    def from_auth_token(
        cls,
        host: str,
        port: int = 6379,
        auth_token: str | None = None,
        db: int = 0,
        ssl: bool = True,
        ssl_ca_certs: str | None = None,
        decode_responses: bool = False,
        **client_kwargs,
    ) -> "AWSElastiCacheBackend":
        """Connect using an ElastiCache AUTH token (shared secret).

        For ElastiCache clusters with *Transit Encryption* enabled, set ``ssl=True``
        (the default). ``auth_token`` maps to the Redis ``AUTH`` password.

        Args:
            host: ElastiCache primary endpoint hostname.
            port: Redis port (default 6379).
            auth_token: ElastiCache auth token configured on the cluster.
            db: Database index (default 0).
            ssl: Enable TLS in-transit encryption (default ``True``).
            ssl_ca_certs: Optional path to the CA bundle (PEM) for server verification.
            decode_responses: When ``True``, reads return ``str`` instead of ``bytes``.
            **client_kwargs: Overrides for the connection-resilience defaults
                documented on ``resilient_client_kwargs``.
        """
        try:
            client = aioredis.Redis(
                host=host,
                port=port,
                password=auth_token,
                db=db,
                ssl=ssl,
                ssl_ca_certs=ssl_ca_certs,
                **resilient_client_kwargs(
                    decode_responses=decode_responses, **client_kwargs
                ),
            )
            return cls(client)
        except Exception as e:
            raise CacheConnectionError(f"Failed to connect to ElastiCache: {e}") from e

    @classmethod
    def from_iam_auth(
        cls,
        host: str,
        username: str,
        region: str,
        *,
        cache_name: str,
        port: int = 6379,
        db: int = 0,
        ssl: bool = True,
        ssl_ca_certs: str | None = None,
        aws_access_key_id: str | None = None,
        aws_secret_access_key: str | None = None,
        aws_session_token: str | None = None,
        profile_name: str | None = None,
        decode_responses: bool = False,
        serverless: bool = False,
        **client_kwargs,
    ) -> "AWSElastiCacheBackend":
        """Connect using IAM authentication (Valkey 7.2+ or Redis OSS 7.0+).

        A short-lived SigV4 token is generated at connection time and refreshed
        automatically on reconnect via :class:`_ElastiCacheIAMProvider`.
        The caller's AWS identity needs ``elasticache:Connect`` on both the
        cache and the ElastiCache user.

        Args:
            host: ElastiCache endpoint hostname. Only connected to, never signed.
            username: ElastiCache IAM-enabled user (its name and ID must be identical).
            region: AWS region (e.g. ``us-east-1``).
            cache_name: Replication group ID, or the cache name if *serverless*.
                This is what the token is signed for.
            port: Redis port (default 6379).
            db: Database index (default 0).
            ssl: Must stay ``True`` — ElastiCache requires TLS for IAM auth.
            ssl_ca_certs: Optional path to the CA bundle (PEM).
            aws_access_key_id: Optional explicit AWS access key.
            aws_secret_access_key: Optional explicit AWS secret key; set both or neither.
            aws_session_token: Optional STS session token for that key pair.
            profile_name: Optional named AWS credentials profile.
            serverless: Set for a serverless cache; its token differs. Serverless
                runs in cluster mode and this client does not, so commands and
                pipelines spanning several keys can fail with ``CROSSSLOT``.
            **client_kwargs: Overrides for the connection-resilience defaults
                documented on ``resilient_client_kwargs``.

        Raises:
            ValueError: ``ssl`` is false, ``cache_name`` or ``username`` is invalid,
                or the explicit AWS credentials are incomplete.
        """
        if not ssl:
            raise ValueError("ElastiCache IAM auth requires TLS; ssl=False is not supported.")
        try:
            provider = _ElastiCacheIAMProvider(
                cache_name=cache_name,
                serverless=serverless,
                username=username,
                region=region,
                aws_access_key_id=aws_access_key_id,
                aws_secret_access_key=aws_secret_access_key,
                aws_session_token=aws_session_token,
                profile_name=profile_name,
            )
            client = aioredis.Redis(
                host=host,
                port=port,
                db=db,
                ssl=ssl,
                ssl_ca_certs=ssl_ca_certs,
                credential_provider=provider,
                **resilient_client_kwargs(
                    decode_responses=decode_responses, **client_kwargs
                ),
            )
            return cls(client)
        except ValueError:
            raise  # caller misconfiguration, already explained
        except Exception as e:
            raise CacheConnectionError(f"Failed to connect to ElastiCache (IAM): {e}") from e

    @classmethod
    def from_tls_cert(
        cls,
        host: str,
        port: int = 6380,
        auth_token: str | None = None,
        db: int = 0,
        ssl_certfile: str | None = None,
        ssl_keyfile: str | None = None,
        ssl_ca_certs: str | None = None,
        decode_responses: bool = False,
        **client_kwargs,
    ) -> "AWSElastiCacheBackend":
        """Connect using mutual TLS (mTLS) with a client certificate and key.

        Args:
            host: ElastiCache primary endpoint hostname.
            port: Redis TLS port (default 6380).
            auth_token: Optional ElastiCache AUTH token.
            db: Database index (default 0).
            ssl_certfile: Path to the client certificate PEM file.
            ssl_keyfile: Path to the client private key PEM file.
            ssl_ca_certs: Path to the CA certificate bundle (PEM) for server verification.
            decode_responses: When ``True``, reads return ``str`` instead of ``bytes``.
            **client_kwargs: Overrides for the connection-resilience defaults
                documented on ``resilient_client_kwargs``.
        """
        try:
            client = aioredis.Redis(
                host=host,
                port=port,
                password=auth_token,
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
            raise CacheConnectionError(f"Failed to connect to ElastiCache (mTLS): {e}") from e


# ---------------------------------------------------------------------------
# IAM token credentials
# ---------------------------------------------------------------------------


class _ElastiCacheIAMProvider(CredentialProvider):
    """Feeds redis-py a fresh ElastiCache IAM token for each new connection.

    AWS's toolkit does the signing. The botocore session is built once, so AWS
    credentials are resolved once and then refreshed only when they near expiry.
    """

    def __init__(
        self,
        *,
        cache_name: str,
        username: str,
        region: str,
        serverless: bool = False,
        aws_access_key_id: str | None = None,
        aws_secret_access_key: str | None = None,
        aws_session_token: str | None = None,
        profile_name: str | None = None,
    ) -> None:
        from botocore.session import Session
        from developer_toolkit_elasticache import ElastiCacheIAMAuthTokenProvider

        if not cache_name:
            raise ValueError("ElastiCache IAM auth requires cache_name.")
        explicit = aws_access_key_id or aws_secret_access_key or aws_session_token
        if explicit and not (aws_access_key_id and aws_secret_access_key):
            raise ValueError(
                "Explicit AWS credentials need both aws_access_key_id and aws_secret_access_key"
                " (aws_session_token is optional and cannot be used alone)."
            )

        self._session = Session(profile=profile_name)
        self._resolve_lock = threading.Lock()
        if explicit:
            self._session.set_credentials(
                aws_access_key_id, aws_secret_access_key, aws_session_token
            )
        name_arg = "serverless_cache_name" if serverless else "replication_group_id"
        try:
            self._tokens = ElastiCacheIAMAuthTokenProvider(
                user_id=username, region=region, session=self._session, **{name_arg: cache_name}
            )
        except ValueError as e:
            # The toolkit names its own parameters; name the ones our caller passed.
            message = str(e).replace(name_arg, "cache_name").replace("user_id", "username")
            raise ValueError(message) from e

    async def get_credentials_async(self) -> tuple[str, str]:
        # In a thread: resolving or refreshing AWS credentials is blocking HTTP.
        return await asyncio.to_thread(self.get_credentials)

    def get_credentials(self) -> tuple[str, str]:
        try:
            # botocore locks refreshes but not the first resolution, which
            # connections opened together would otherwise each repeat.
            with self._resolve_lock:
                self._session.get_credentials()
            return self._tokens.user_id, self._tokens.get_token()
        except Exception as e:
            # Must be a redis-py exception: on any other type redis-py keeps the
            # connected but unauthenticated socket in the pool, and the next
            # command runs on it as the default user.
            raise AuthenticationError(f"Failed to generate ElastiCache IAM token: {e}") from e
