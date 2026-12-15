import asyncio
import json
import time

from aiobotocore.session import AioSession
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, ReadTimeoutError

from cloudrift.core.aws_session import build_session
from cloudrift.core.exceptions import FunctionInvokeError, FunctionThrottled, FunctionTimeout
from cloudrift.functions.base import FunctionBackend, InvokeResult

_THROTTLE_CODES = frozenset(
    {"TooManyRequestsException", "EC2ThrottledException", "ThrottlingException"}
)


class AWSLambdaBackend(FunctionBackend):
    """AWS Lambda backend (``Invoke`` with ``RequestResponse``, native async via ``aiobotocore``).

    Retries are disabled by default: a retried ``Invoke`` after a read timeout
    runs the function twice, which callers must opt into explicitly.

    Use one of the class methods to construct:
    - ``from_access_key`` — static credentials (+ optional session token)
    - ``from_iam_role``   — instance profile / environment / ECS task role
    - ``from_profile``    — named profile from ``~/.aws/credentials``
    """

    def __init__(
        self,
        session: AioSession,
        *,
        endpoint_url: str | None = None,
        max_pool_connections: int = 25,
        connect_timeout: float = 10.0,
        read_timeout: float = 900.0,
        max_attempts: int = 1,
        client_kwargs: dict | None = None,
    ) -> None:
        self._session = session
        self._endpoint_url = endpoint_url
        self._config = Config(
            max_pool_connections=max_pool_connections,
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
            retries={"total_max_attempts": max_attempts, "mode": "standard"},
        )
        self._client_kwargs = client_kwargs or {}
        self._client_cm = None
        self._client = None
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
    ) -> "AWSLambdaBackend":
        """Authenticate with explicit access key / secret."""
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
    ) -> "AWSLambdaBackend":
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
    ) -> "AWSLambdaBackend":
        """Authenticate using a named profile from ``~/.aws/credentials``."""
        session = build_session(profile_name=profile_name, region=region)
        return cls(session, endpoint_url=endpoint_url, **kwargs)

    # ------------------------------------------------------------------
    # Internal lifecycle
    # ------------------------------------------------------------------

    async def _ensure(self):
        if self._client is not None:
            return self._client
        async with self._lock:
            if self._client is None:
                self._client_cm = self._session.create_client(
                    "lambda",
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

    async def close(self) -> None:
        client_cm, self._client_cm = self._client_cm, None
        self._client = None
        if client_cm is not None:
            await client_cm.__aexit__(None, None, None)

    # ------------------------------------------------------------------
    # FunctionBackend implementation
    # ------------------------------------------------------------------

    async def invoke(self, name: str, payload: dict, *, timeout: float = 30) -> InvokeResult:
        body = json.dumps(payload).encode("utf-8")
        client = await self._ensure()
        start = time.monotonic()
        try:
            async with asyncio.timeout(timeout):
                response = await client.invoke(
                    FunctionName=name, InvocationType="RequestResponse", Payload=body
                )
                async with response["Payload"] as stream:
                    raw = await stream.read()
        except TimeoutError as e:
            raise FunctionTimeout(f"Function {name!r} timed out after {timeout}s") from e
        except ReadTimeoutError as e:
            raise FunctionTimeout(f"Function {name!r} timed out: {e}") from e
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            if code in _THROTTLE_CODES:
                raise FunctionThrottled(f"Function {name!r} throttled: {code}") from e
            raise FunctionInvokeError(f"Function {name!r} invoke failed: {code}") from e
        except BotoCoreError as e:
            raise FunctionInvokeError(f"Function {name!r} invoke failed: {e}") from e
        duration_ms = int((time.monotonic() - start) * 1000)
        status = int(response.get("StatusCode", 200))

        try:
            decoded = json.loads(raw) if raw else None
        except (json.JSONDecodeError, UnicodeDecodeError):
            decoded = None
            if not response.get("FunctionError"):
                return InvokeResult(None, "Function returned invalid JSON", status, duration_ms)

        function_error = response.get("FunctionError")
        if function_error:
            message = None
            if isinstance(decoded, dict):
                message = decoded.get("errorMessage") or decoded.get("errorType")
            return InvokeResult(None, str(message or function_error), status, duration_ms)
        if not isinstance(decoded, dict):
            return InvokeResult(None, "Function returned a non-object payload", status, duration_ms)
        return InvokeResult(decoded, None, status, duration_ms)
