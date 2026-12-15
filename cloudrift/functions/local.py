import asyncio
import json
import os
import signal
import sys
import time

from cloudrift.core.exceptions import FunctionInvokeError, FunctionTimeoutError
from cloudrift.functions.base import FunctionBackend, InvokeResult

# Runs inside the child interpreter. The handler's own prints are redirected to
# stderr so they cannot corrupt the JSON response written to the real stdout.
_RUNNER = """
import asyncio, importlib, inspect, json, os, sys
out = os.fdopen(os.dup(1), "w", encoding="utf-8")
os.dup2(2, 1)
sys.stdout = sys.stderr
try:
    module_name, _, attr = sys.argv[1].partition(":")
    fn = getattr(importlib.import_module(module_name), attr)
    result = fn(json.load(sys.stdin))
    if inspect.isawaitable(result):
        async def _await(r):
            return await r
        result = asyncio.run(_await(result))
    if not isinstance(result, dict):
        raise TypeError("handler must return a dict, got " + type(result).__name__)
    response = json.dumps({"payload": result})
except BaseException as exc:
    response = json.dumps({"error": f"{type(exc).__name__}: {exc}"})
out.write(response)
out.flush()
"""

_STDERR_TAIL = 2048


class LocalFunctionBackend(FunctionBackend):
    """Runs a Python callable in a fresh subprocess per invocation.

    ``handler`` is ``"module:callable"``; the callable receives the event dict
    and returns a dict (it may be ``async``). It is the local stand-in for a
    deployed function, so ``invoke``'s ``name`` is accepted for interface
    parity and otherwise ignored. A call without ``timeout`` waits up to
    ``default_timeout``. A timed-out invocation kills the child's whole
    process group before raising ``FunctionTimeoutError``.

    This is process isolation only, not a sandbox: the child runs with this
    process's privileges and, unless ``env`` is given, its environment.
    """

    def __init__(
        self,
        handler: str,
        *,
        python: str | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        default_timeout: float = 30.0,
    ) -> None:
        module_name, sep, attr = handler.partition(":")
        if not (module_name and sep and attr):
            raise ValueError(f"handler must be 'module:callable', got {handler!r}")
        self._handler = handler
        self._python = python or sys.executable
        self._cwd = cwd
        self._env = env
        self._default_timeout = default_timeout

    async def invoke(
        self, name: str, payload: dict, *, timeout: float | None = None
    ) -> InvokeResult:
        """Run the handler on ``payload``; a non-JSON-serializable payload raises ``TypeError``."""
        if timeout is None:
            timeout = self._default_timeout
        body = json.dumps(payload).encode("utf-8")
        start = time.monotonic()
        proc = await asyncio.create_subprocess_exec(
            self._python,
            "-c",
            _RUNNER,
            self._handler,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=self._cwd,
            env=self._env,
            start_new_session=os.name == "posix",
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(body), timeout)
        except BaseException as e:
            # Timeout or caller cancellation: never leave the child running.
            self._kill(proc)
            await proc.wait()
            if isinstance(e, TimeoutError):
                raise FunctionTimeoutError(f"Function {name!r} timed out after {timeout}s") from e
            raise
        duration_ms = int((time.monotonic() - start) * 1000)

        try:
            decoded = json.loads(stdout)
        except (json.JSONDecodeError, UnicodeDecodeError):
            decoded = None
        if not isinstance(decoded, dict) or proc.returncode != 0:
            tail = stderr[-_STDERR_TAIL:].decode("utf-8", "replace").strip()
            raise FunctionInvokeError(
                f"Function {name!r} process exited with code {proc.returncode}: {tail}"
            )
        if "error" in decoded:
            return InvokeResult(None, str(decoded["error"]), 200, duration_ms)
        return InvokeResult(decoded.get("payload"), None, 200, duration_ms)

    @staticmethod
    def _kill(proc: asyncio.subprocess.Process) -> None:
        if proc.returncode is not None:
            return
        try:
            if os.name == "posix":
                os.killpg(proc.pid, signal.SIGKILL)
            else:
                proc.kill()
        except ProcessLookupError:
            pass

    async def close(self) -> None:
        """Nothing to release: each invocation owns and reaps its own process."""
