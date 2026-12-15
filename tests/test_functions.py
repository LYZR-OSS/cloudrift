"""Functions category: Lambda against a mocked aiobotocore client, local against a real subprocess."""

import asyncio
import json
import os
import textwrap

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError

from cloudrift.core.exceptions import (
    FunctionError,
    FunctionInvokeError,
    FunctionNotFoundError,
    FunctionPermissionError,
    FunctionThrottledError,
    FunctionTimeoutError,
)
from cloudrift.functions import get_functions
from cloudrift.functions.aws_lambda import AWSLambdaBackend
from cloudrift.functions.local import LocalFunctionBackend

# ---------------------------------------------------------------------------
# AWS Lambda
# ---------------------------------------------------------------------------


class _Stream:
    def __init__(self, data: bytes) -> None:
        self._data = data

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    async def read(self) -> bytes:
        return self._data


class _FakeLambda:
    def __init__(self, response=None, exc=None, delay=0.0) -> None:
        self.response, self.exc, self.delay = response, exc, delay
        self.calls = []

    async def invoke(self, **kwargs):
        self.calls.append(kwargs)
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.exc:
            raise self.exc
        return self.response


def _lambda(fake: _FakeLambda) -> AWSLambdaBackend:
    backend = AWSLambdaBackend.from_access_key("AKIA", "secret", region="us-east-1")
    backend._client = fake  # skip real client creation
    return backend


def _response(body, *, function_error=None, status=200):
    raw = body if isinstance(body, bytes) else json.dumps(body).encode()
    resp = {"StatusCode": status, "Payload": _Stream(raw)}
    if function_error:
        resp["FunctionError"] = function_error
    return resp


def _client_error(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code}}, "Invoke")


async def test_lambda_success_sends_request_response():
    fake = _FakeLambda(_response({"results": [1]}))
    result = await _lambda(fake).invoke("fn", {"a": 1})
    assert result.payload == {"results": [1]}
    assert result.error is None
    assert result.status_code == 200
    assert fake.calls == [
        {"FunctionName": "fn", "InvocationType": "RequestResponse", "Payload": b'{"a": 1}'}
    ]


async def test_lambda_function_error_header_becomes_error():
    body = {"errorMessage": "boom", "errorType": "ValueError"}
    result = await _lambda(_FakeLambda(_response(body, function_error="Unhandled"))).invoke(
        "fn", {}
    )
    assert result.payload is None
    assert result.error == "boom"


async def test_lambda_function_error_without_json_body():
    resp = _response(b"not json", function_error="Unhandled")
    result = await _lambda(_FakeLambda(resp)).invoke("fn", {})
    assert result.error == "Unhandled"


async def test_lambda_invalid_json_without_function_error_is_error():
    result = await _lambda(_FakeLambda(_response(b"not json"))).invoke("fn", {})
    assert result.payload is None
    assert result.error == "Function returned invalid JSON"


async def test_lambda_non_object_payload_is_error():
    result = await _lambda(_FakeLambda(_response([1, 2]))).invoke("fn", {})
    assert result.payload is None and result.error


async def test_lambda_unserializable_payload_raises_type_error():
    fake = _FakeLambda(_response({}))
    with pytest.raises(TypeError):
        await _lambda(fake).invoke("fn", {"x": object()})
    assert fake.calls == []


@pytest.mark.parametrize(
    "code, expected",
    [
        ("TooManyRequestsException", FunctionThrottledError),
        ("ThrottlingException", FunctionThrottledError),
        ("ResourceNotFoundException", FunctionNotFoundError),
        ("AccessDeniedException", FunctionPermissionError),
        # VPC ENI throttling during setup: caller back-off does not fix it.
        ("EC2ThrottledException", FunctionInvokeError),
        ("ServiceException", FunctionInvokeError),
    ],
)
async def test_lambda_client_error_mapping(code, expected):
    with pytest.raises(expected) as info:
        await _lambda(_FakeLambda(exc=_client_error(code))).invoke("fn", {})
    assert type(info.value) is expected
    assert isinstance(info.value, FunctionError)


async def test_lambda_botocore_error_raises_invoke_error():
    exc = EndpointConnectionError(endpoint_url="https://lambda")
    with pytest.raises(FunctionInvokeError):
        await _lambda(_FakeLambda(exc=exc)).invoke("fn", {})


async def test_lambda_read_timeout_raises_function_timeout():
    exc = ReadTimeoutError(endpoint_url="https://lambda")
    with pytest.raises(FunctionTimeoutError):
        await _lambda(_FakeLambda(exc=exc)).invoke("fn", {})


async def test_lambda_call_timeout_raises_function_timeout():
    fake = _FakeLambda(_response({}), delay=5)
    with pytest.raises(FunctionTimeoutError):
        await _lambda(fake).invoke("fn", {}, timeout=0.05)


async def test_lambda_default_timeout_defers_to_read_timeout():
    # No client-side deadline: a response slower than any small default still arrives.
    fake = _FakeLambda(_response({"ok": True}), delay=0.1)
    result = await _lambda(fake).invoke("fn", {})
    assert result.payload == {"ok": True}


async def test_lambda_close_exits_client_context():
    backend = _lambda(_FakeLambda())

    class _CM:
        exited = False

        async def __aexit__(self, *exc):
            _CM.exited = True

    backend._client_cm = _CM()
    await backend.close()
    assert _CM.exited and backend._client is None


# --- lazy client lifecycle (_ensure) ---------------------------------------


class _ClientCM:
    def __init__(self, client, fail: bool = False) -> None:
        self.client, self.fail = client, fail
        self.exited = False

    async def __aenter__(self):
        await asyncio.sleep(0.01)  # yield, so concurrent callers race on the lock
        if self.fail:
            raise RuntimeError("client setup failed")
        return self.client

    async def __aexit__(self, *exc):
        self.exited = True


def _patch_create_client(monkeypatch, backend, cms):
    calls = []

    def create_client(service, **kwargs):
        calls.append((service, kwargs))
        return cms[len(calls) - 1]

    monkeypatch.setattr(backend._session, "create_client", create_client)
    return calls


async def test_ensure_creates_one_client_for_concurrent_invokes(monkeypatch):
    backend = AWSLambdaBackend.from_iam_role(region="eu-west-1")
    fake = _FakeLambda()
    fake.invoke = lambda **kw: asyncio.sleep(0, _response({"ok": 1}))
    cm = _ClientCM(fake)
    calls = _patch_create_client(monkeypatch, backend, [cm])

    results = await asyncio.gather(*(backend.invoke("fn", {}) for _ in range(5)))

    assert [r.payload for r in results] == [{"ok": 1}] * 5
    assert len(calls) == 1
    service, kwargs = calls[0]
    assert service == "lambda"
    assert kwargs["config"].retries == {"total_max_attempts": 1, "mode": "standard"}
    await backend.close()
    assert cm.exited


async def test_ensure_resets_after_failed_enter_and_retries(monkeypatch):
    backend = AWSLambdaBackend.from_iam_role()
    good = _FakeLambda(_response({"ok": 2}))
    calls = _patch_create_client(
        monkeypatch, backend, [_ClientCM(None, fail=True), _ClientCM(good)]
    )

    with pytest.raises(RuntimeError):
        await backend.invoke("fn", {})
    assert backend._client is None and backend._client_cm is None

    result = await backend.invoke("fn", {})
    assert result.payload == {"ok": 2}
    assert len(calls) == 2


def test_from_iam_role_and_profile_configure_session():
    iam = AWSLambdaBackend.from_iam_role(region="ap-south-1")
    assert iam._session.get_config_variable("region") == "ap-south-1"
    prof = AWSLambdaBackend.from_profile("dev", region="us-west-2", read_timeout=60.0)
    assert prof._session.profile == "dev"
    assert prof._session.get_config_variable("region") == "us-west-2"
    assert prof._config.read_timeout == 60.0


def test_factory_routes_lambda_constructors(monkeypatch):
    seen = []
    for method in ("from_access_key", "from_profile", "from_iam_role"):
        monkeypatch.setattr(
            AWSLambdaBackend, method, classmethod(lambda cls, m=method, **kw: seen.append(m))
        )
    get_functions("aws_lambda", aws_access_key_id="a", aws_secret_access_key="b")
    get_functions("aws_lambda", profile_name="p")
    get_functions("aws_lambda", region="us-east-1")
    assert seen == ["from_access_key", "from_profile", "from_iam_role"]


def test_factory_rejects_unknown_provider():
    with pytest.raises(ValueError):
        get_functions("nope")


# ---------------------------------------------------------------------------
# Local subprocess
# ---------------------------------------------------------------------------

_HANDLERS = textwrap.dedent(
    """
    import asyncio, os, time

    def echo(event):
        print("noise on stdout")
        return {"echo": event}

    async def async_echo(event):
        await asyncio.sleep(0)
        return {"async": event["x"]}

    def fail(event):
        raise ValueError("bad input")

    def not_dict(event):
        return [1]

    def slow(event):
        with open(event["pidfile"], "w") as f:
            f.write(str(os.getpid()))
        time.sleep(30)
        return {}

    def hard_exit(event):
        os._exit(3)
    """
)


@pytest.fixture
def handlers(tmp_path):
    (tmp_path / "fn_handlers.py").write_text(_HANDLERS)
    return tmp_path


def _local(handlers, name: str) -> LocalFunctionBackend:
    return get_functions("local", handler=f"fn_handlers:{name}", cwd=str(handlers))


async def test_local_returns_payload_and_isolates_prints(handlers):
    result = await _local(handlers, "echo").invoke("ignored", {"k": [1, "v"]})
    assert result.payload == {"echo": {"k": [1, "v"]}}
    assert result.error is None and result.status_code == 200


async def test_local_async_handler(handlers):
    result = await _local(handlers, "async_echo").invoke("x", {"x": 7})
    assert result.payload == {"async": 7}


async def test_local_handler_exception_is_error_result(handlers):
    result = await _local(handlers, "fail").invoke("x", {})
    assert result.payload is None
    assert result.error == "ValueError: bad input"


async def test_local_non_dict_return_is_error_result(handlers):
    result = await _local(handlers, "not_dict").invoke("x", {})
    assert result.error and "dict" in result.error


async def test_local_missing_handler_is_error_result(handlers):
    result = await _local(handlers, "absent").invoke("x", {})
    assert result.error and "AttributeError" in result.error


async def test_local_crashed_process_raises(handlers):
    with pytest.raises(FunctionInvokeError):
        await _local(handlers, "hard_exit").invoke("x", {})


async def test_local_timeout_kills_process(handlers, tmp_path):
    # timeout omitted: the backend's default_timeout applies.
    backend = get_functions(
        "local", handler="fn_handlers:slow", cwd=str(handlers), default_timeout=2
    )
    pidfile = tmp_path / "pid"
    with pytest.raises(FunctionTimeoutError):
        await backend.invoke("x", {"pidfile": str(pidfile)})
    pid = int(pidfile.read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


async def test_local_cancellation_kills_process(handlers, tmp_path):
    pidfile = tmp_path / "pid"
    task = asyncio.create_task(
        _local(handlers, "slow").invoke("x", {"pidfile": str(pidfile)}, timeout=30)
    )
    for _ in range(100):  # wait until the child has started the handler
        if pidfile.exists() and pidfile.read_text():
            break
        await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    with pytest.raises(ProcessLookupError):
        os.kill(int(pidfile.read_text()), 0)


async def test_backend_is_an_async_context_manager(handlers):
    async with _local(handlers, "echo") as backend:
        result = await backend.invoke("x", {"k": 1})
    assert result.payload == {"echo": {"k": 1}}


def test_local_rejects_malformed_handler():
    with pytest.raises(ValueError):
        LocalFunctionBackend("no_colon")
