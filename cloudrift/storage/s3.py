import asyncio

from aiobotocore.session import AioSession
from botocore.config import Config
from botocore.exceptions import ClientError

from cloudrift.core.aws_session import build_session
from cloudrift.core.exceptions import ObjectNotFoundError, StorageError, StoragePermissionError
from cloudrift.storage.base import StorageBackend


class AWSS3Client:
    """Account-scoped AWS S3 client.

    Owns one ``aiobotocore`` session and one async S3 client (lazily created on
    first use). The same client serves every bucket in the account, so
    callers using multiple buckets share a single connection pool.

    Use ``client.bucket(name)`` to get a per-bucket :class:`StorageBackend`
    handle. Call ``await client.close()`` (or ``async with client:``) once
    when you're done — that tears down the SDK client for every view that
    was issued from it.

    Use one of the class methods to construct:
    - ``from_access_key``  — static credentials (+ optional session token for assumed roles)
    - ``from_iam_role``    — instance profile / environment / ECS task role
    - ``from_profile``     — named profile from ``~/.aws/credentials``
    - ``from_assume_role`` — STS AssumeRole into a target role (cross-account)
    - ``from_endpoint``    — self-hosted S3-compatible store (SeaweedFS, Ceph, ...)

    ``public_endpoint_url`` is the address presigned URLs point at, for when
    clients outside the network cannot reach ``endpoint_url``. The host is part
    of the signature, so the URL cannot be rewritten after signing.

    ``config_overrides`` is passed to botocore's ``Config`` and wins over the
    defaults set here.
    """

    def __init__(
        self,
        session: AioSession,
        *,
        endpoint_url: str | None = None,
        public_endpoint_url: str | None = None,
        max_pool_connections: int = 50,
        connect_timeout: float = 10.0,
        read_timeout: float = 60.0,
        client_kwargs: dict | None = None,
        config_overrides: dict | None = None,
    ) -> None:
        self._session = session
        self._endpoint_url = endpoint_url
        self._public_endpoint_url = public_endpoint_url
        config: dict = {
            "max_pool_connections": max_pool_connections,
            "connect_timeout": connect_timeout,
            "read_timeout": read_timeout,
        }
        if endpoint_url or public_endpoint_url:
            # botocore presigns with legacy SigV2 in us-east-1 unless told
            # otherwise, and many S3-compatible stores accept only SigV4.
            config["signature_version"] = "s3v4"
        config.update(config_overrides or {})
        self._config = Config(**config)
        self._client_kwargs = client_kwargs or {}
        self._client_cm = None
        self._client = None
        # Signs URLs for public_endpoint_url; never opens a connection.
        self._presign_cm = None
        self._presign_client = None
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------
    # Factory constructors
    # ------------------------------------------------------------------

    @classmethod
    def from_access_key(
        cls,
        aws_access_key_id: str,
        aws_secret_access_key: str,
        region: str = "us-east-1",
        aws_session_token: str | None = None,
        endpoint_url: str | None = None,
        **kwargs,
    ) -> "AWSS3Client":
        """Authenticate with explicit access key / secret (+ optional STS session token)."""
        session = build_session(
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            aws_session_token=aws_session_token,
            region=region,
        )
        return cls(session, endpoint_url=endpoint_url, **kwargs)

    @classmethod
    def from_iam_role(
        cls,
        region: str = "us-east-1",
        endpoint_url: str | None = None,
        **kwargs,
    ) -> "AWSS3Client":
        """Authenticate via IAM role / instance profile / environment variables."""
        session = build_session(region=region)
        return cls(session, endpoint_url=endpoint_url, **kwargs)

    @classmethod
    def from_profile(
        cls,
        profile_name: str,
        region: str = "us-east-1",
        endpoint_url: str | None = None,
        **kwargs,
    ) -> "AWSS3Client":
        """Authenticate using a named profile from ``~/.aws/credentials``."""
        session = build_session(profile_name=profile_name, region=region)
        return cls(session, endpoint_url=endpoint_url, **kwargs)

    @classmethod
    def from_assume_role(
        cls,
        role_arn: str,
        external_id: str | None = None,
        region: str = "us-east-1",
        session_name: str = "cloudrift-s3",
        endpoint_url: str | None = None,
        **kwargs,
    ) -> "AWSS3Client":
        """Authenticate by assuming an IAM role via STS (cross-account access).

        Calls ``sts:AssumeRole`` (optionally with ``ExternalId``) using the
        ambient credential chain, then builds the S3 session from the returned
        temporary credentials. Note: the temporary credentials are not
        auto-refreshed; construct a new client if the session expires.
        """
        import boto3

        sts = boto3.client("sts", region_name=region)
        params: dict = {"RoleArn": role_arn, "RoleSessionName": session_name}
        if external_id:
            params["ExternalId"] = external_id
        creds = sts.assume_role(**params)["Credentials"]
        session = build_session(
            aws_access_key_id=creds["AccessKeyId"],
            aws_secret_access_key=creds["SecretAccessKey"],
            aws_session_token=creds["SessionToken"],
            region=region,
        )
        return cls(session, endpoint_url=endpoint_url, **kwargs)

    @classmethod
    def from_endpoint(
        cls,
        endpoint_url: str,
        aws_access_key_id: str,
        aws_secret_access_key: str,
        region: str = "us-east-1",
        public_endpoint_url: str | None = None,
        addressing_style: str = "path",
        config_overrides: dict | None = None,
        **kwargs,
    ) -> "AWSS3Client":
        """Connect to a self-hosted S3-compatible store.

        Unlike the other constructors, the endpoint and credentials are required,
        so a missing setting fails here instead of falling through to AWS.

        Args:
            endpoint_url: Address this service uses, e.g. ``http://seaweedfs:8333``.
            region: Must match the store's configured region if it checks one.
            public_endpoint_url: Address to put in presigned URLs, if different.
            addressing_style: ``"path"`` (default) or ``"virtual"``, which needs
                wildcard DNS for the buckets.
        """
        if not endpoint_url or not aws_access_key_id or not aws_secret_access_key:
            raise ValueError(
                "s3_compatible requires endpoint_url, aws_access_key_id and aws_secret_access_key"
            )
        config = {
            "s3": {"addressing_style": addressing_style},
            # Current SDKs add CRC32 trailers to every upload, which a number of
            # S3-compatible stores reject or store as part of the object.
            "request_checksum_calculation": "when_required",
            "response_checksum_validation": "when_required",
            **(config_overrides or {}),
        }
        return cls.from_access_key(
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            region=region,
            endpoint_url=endpoint_url,
            public_endpoint_url=public_endpoint_url,
            config_overrides=config,
            **kwargs,
        )

    # ------------------------------------------------------------------
    # Bucket view factory
    # ------------------------------------------------------------------

    def bucket(self, name: str) -> "AWSS3Backend":
        """Return a :class:`StorageBackend` view bound to ``name``.

        The view shares this client's connection pool. ``await view.close()``
        is a no-op — call ``await client.close()`` to release sockets.
        """
        return AWSS3Backend(name, self)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def _ensure(self):
        if self._client is not None:
            return self._client
        async with self._lock:
            if self._client is None:
                self._client_cm = self._session.create_client(
                    "s3",
                    endpoint_url=self._endpoint_url,
                    config=self._config,
                    **self._client_kwargs,
                )
                try:
                    self._client = await self._client_cm.__aenter__()
                except Exception:
                    self._client_cm = None
                    raise
        return self._client

    async def _ensure_presigner(self):
        """The client that signs URLs: the main one unless a public endpoint is set."""
        if not self._public_endpoint_url:
            return await self._ensure()
        if self._presign_client is not None:
            return self._presign_client
        async with self._lock:
            if self._presign_client is None:
                self._presign_cm = self._session.create_client(
                    "s3",
                    endpoint_url=self._public_endpoint_url,
                    config=self._config,
                    **self._client_kwargs,
                )
                try:
                    self._presign_client = await self._presign_cm.__aenter__()
                except Exception:
                    self._presign_cm = None
                    raise
        return self._presign_client

    async def close(self) -> None:
        client_cm, self._client_cm = self._client_cm, None
        presign_cm, self._presign_cm = self._presign_cm, None
        self._client = None
        self._presign_client = None
        try:
            if client_cm is not None:
                await client_cm.__aexit__(None, None, None)
        finally:
            if presign_cm is not None:
                await presign_cm.__aexit__(None, None, None)

    async def __aenter__(self) -> "AWSS3Client":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()


class AWSS3Backend(StorageBackend):
    """Per-bucket :class:`StorageBackend` view over an :class:`AWSS3Client`.

    Holds only ``(client, bucket)`` — all I/O delegates to the shared
    client. ``close()`` is a no-op for views obtained from
    ``client.bucket(...)``; the account client owns the socket lifecycle.

    Views obtained from :func:`cloudrift.storage.get_storage` own their
    underlying client and *do* tear it down on ``close()`` (preserves the
    historical single-bucket contract).
    """

    def __init__(
        self,
        bucket: str,
        client: AWSS3Client,
        *,
        owns_client: bool = False,
    ) -> None:
        self.bucket = bucket
        self._client = client
        self._owns_client = owns_client

    # ------------------------------------------------------------------
    # Backwards-compatible factory constructors
    # ------------------------------------------------------------------
    # These build a one-shot client that the returned view owns. Prefer
    # ``AWSS3Client.from_*`` + ``client.bucket(...)`` when you want to
    # share a connection pool across buckets.

    @classmethod
    def from_access_key(
        cls,
        bucket: str,
        aws_access_key_id: str,
        aws_secret_access_key: str,
        region: str = "us-east-1",
        aws_session_token: str | None = None,
        endpoint_url: str | None = None,
        **kwargs,
    ) -> "AWSS3Backend":
        client = AWSS3Client.from_access_key(
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            region=region,
            aws_session_token=aws_session_token,
            endpoint_url=endpoint_url,
            **kwargs,
        )
        return cls(bucket, client, owns_client=True)

    @classmethod
    def from_iam_role(
        cls,
        bucket: str,
        region: str = "us-east-1",
        endpoint_url: str | None = None,
        **kwargs,
    ) -> "AWSS3Backend":
        client = AWSS3Client.from_iam_role(region=region, endpoint_url=endpoint_url, **kwargs)
        return cls(bucket, client, owns_client=True)

    @classmethod
    def from_profile(
        cls,
        bucket: str,
        profile_name: str,
        region: str = "us-east-1",
        endpoint_url: str | None = None,
        **kwargs,
    ) -> "AWSS3Backend":
        client = AWSS3Client.from_profile(
            profile_name=profile_name, region=region, endpoint_url=endpoint_url, **kwargs
        )
        return cls(bucket, client, owns_client=True)

    @classmethod
    def from_assume_role(
        cls,
        bucket: str,
        role_arn: str,
        external_id: str | None = None,
        region: str = "us-east-1",
        session_name: str = "cloudrift-s3",
        endpoint_url: str | None = None,
        **kwargs,
    ) -> "AWSS3Backend":
        client = AWSS3Client.from_assume_role(
            role_arn=role_arn,
            external_id=external_id,
            region=region,
            session_name=session_name,
            endpoint_url=endpoint_url,
            **kwargs,
        )
        return cls(bucket, client, owns_client=True)

    @classmethod
    def from_endpoint(cls, bucket: str, **kwargs) -> "AWSS3Backend":
        """Self-hosted S3-compatible store; see :meth:`AWSS3Client.from_endpoint`."""
        return cls(bucket, AWSS3Client.from_endpoint(**kwargs), owns_client=True)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def close(self) -> None:
        if self._owns_client:
            await self._client.close()

    # ------------------------------------------------------------------
    # StorageBackend implementation
    # ------------------------------------------------------------------

    async def upload(self, key: str, data: bytes, content_type: str | None = None) -> str:
        client = await self._client._ensure()
        extra = {"ContentType": content_type} if content_type else {}
        try:
            await client.put_object(Bucket=self.bucket, Key=key, Body=data, **extra)
        except ClientError as e:
            self._raise(e, key)
        return key

    async def download(self, key: str) -> bytes:
        client = await self._client._ensure()
        try:
            response = await client.get_object(Bucket=self.bucket, Key=key)
            async with response["Body"] as stream:
                return await stream.read()
        except ClientError as e:
            self._raise(e, key)

    async def delete(self, key: str) -> None:
        client = await self._client._ensure()
        try:
            await client.delete_object(Bucket=self.bucket, Key=key)
        except ClientError as e:
            self._raise(e, key)

    async def exists(self, key: str) -> bool:
        client = await self._client._ensure()
        try:
            await client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey"):
                return False
            self._raise(e, key)

    async def list(self, prefix: str = "") -> list[str]:
        client = await self._client._ensure()
        try:
            keys: list[str] = []
            paginator = client.get_paginator("list_objects_v2")
            async for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    keys.append(obj["Key"])
            return keys
        except ClientError as e:
            self._raise(e, prefix)

    async def presigned_url(self, key: str, expires_in: int = 3600) -> str:
        client = await self._client._ensure_presigner()
        try:
            return await client.generate_presigned_url(
                "get_object",
                Params={"Bucket": self.bucket, "Key": key},
                ExpiresIn=expires_in,
            )
        except ClientError as e:
            self._raise(e, key)

    async def copy(self, src_key: str, dst_key: str, *, dst_bucket: str | None = None) -> str:
        client = await self._client._ensure()
        target_bucket = dst_bucket or self.bucket
        try:
            await client.copy_object(
                Bucket=target_bucket,
                CopySource={"Bucket": self.bucket, "Key": src_key},
                Key=dst_key,
            )
        except ClientError as e:
            self._raise(e, src_key)
        return dst_key

    async def get_metadata(self, key: str) -> dict:
        client = await self._client._ensure()
        try:
            response = await client.head_object(Bucket=self.bucket, Key=key)
            return {
                "content_type": response.get("ContentType"),
                "size": response.get("ContentLength"),
                "last_modified": response.get("LastModified"),
                "etag": response.get("ETag"),
                "metadata": response.get("Metadata", {}),
            }
        except ClientError as e:
            self._raise(e, key)

    async def upload_stream(self, key, stream, content_type=None):
        """Upload from an async byte stream by accumulating chunks."""
        chunks = []
        async for chunk in stream:
            chunks.append(chunk)
        data = b"".join(chunks)
        return await self.upload(key, data, content_type=content_type)

    async def list_iter(self, prefix: str = ""):
        """Yield object keys lazily using S3 paginator (true pagination)."""
        client = await self._client._ensure()
        try:
            paginator = client.get_paginator("list_objects_v2")
            async for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    yield obj["Key"]
        except ClientError as e:
            self._raise(e, prefix)

    def _raise(self, exc: ClientError, key: str):
        code = exc.response["Error"]["Code"]
        if code in ("404", "NoSuchKey"):
            raise ObjectNotFoundError(f"Object not found: {key}") from exc
        if code in ("403", "AccessDenied"):
            raise StoragePermissionError(f"Access denied for key: {key}") from exc
        raise StorageError(str(exc)) from exc
