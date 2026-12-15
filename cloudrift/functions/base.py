from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class InvokeResult:
    """Outcome of one synchronous function invocation.

    ``payload`` is the function's JSON-object response, or ``None`` when the
    function itself failed — in that case ``error`` carries the function's
    error message. Transport-level failures (throttling, timeout, permission,
    missing function) are raised as ``FunctionInvokeError`` subclasses rather
    than returned here, so a result always means the function ran.
    """

    payload: dict | None
    error: str | None
    status_code: int
    duration_ms: int


class FunctionBackend(ABC):
    """Provider-neutral interface for invoking a serverless function synchronously."""

    @abstractmethod
    async def invoke(self, name: str, payload: dict, *, timeout: float = 30) -> InvokeResult:
        """Invoke ``name`` with a JSON-serializable ``payload`` and wait for its response.

        Raises:
            FunctionThrottled: the provider rejected the call for capacity/rate reasons.
            FunctionTimeout: no response within ``timeout`` seconds.
            FunctionInvokeError: any other invocation failure.
        """

    @abstractmethod
    async def close(self) -> None:
        """Release underlying clients."""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()
