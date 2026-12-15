from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class InvokeResult:
    """Outcome of one synchronous function invocation.

    ``payload`` is the function's JSON-object response, or ``None`` when the
    function itself failed — in that case ``error`` carries the function's
    error message. Transport-level failures (throttling, timeout, permission,
    missing function) are raised as ``FunctionError`` subclasses rather
    than returned here, so a result always means the function ran.
    """

    payload: dict | None
    error: str | None
    status_code: int
    duration_ms: int


class FunctionBackend(ABC):
    """Provider-neutral interface for invoking a serverless function synchronously."""

    @abstractmethod
    async def invoke(
        self, name: str, payload: dict, *, timeout: float | None = None
    ) -> InvokeResult:
        """Invoke ``name`` with a JSON-serializable ``payload`` and wait for its response.

        ``timeout=None`` uses the backend's own default (the Lambda client's
        ``read_timeout``; ``default_timeout`` for ``local``). A timeout only
        abandons the wait — a remote invocation keeps running server-side, so
        retrying on ``FunctionTimeoutError`` may execute the function twice.
        A payload that is not JSON-serializable raises ``TypeError`` (a caller
        bug, like messaging's ``to_json``), not a ``FunctionError``.

        Raises:
            FunctionThrottledError: the provider rejected the call for capacity/rate reasons.
            FunctionTimeoutError: no response within the timeout.
            FunctionNotFoundError: the function does not exist.
            FunctionPermissionError: the caller may not invoke the function.
            FunctionInvokeError: any other invocation failure.
        """

    @abstractmethod
    async def close(self) -> None:
        """Release underlying clients."""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()
