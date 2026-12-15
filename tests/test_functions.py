"""Functions category: Lambda against a mocked aiobotocore client, local against a real subprocess."""

import asyncio
import json
import os
import textwrap

import pytest
from botocore.exceptions import ClientError, ReadTimeoutError

from cloudrift.core.exceptions import FunctionInvokeError, FunctionThrottled, FunctionTimeout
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


async def test_lambda_non_object_payload_is_error():
    result = await _lambda(_FakeLambda(_response([1, 2]))).invoke("fn", {})
    assert result.payload is None and result.error


async def test_lambda_throttle_raises_function_throttled():
    exc = ClientError({"Error": {"Code": "TooManyRequestsException"}}, "Invoke")
    with pytest.raises(FunctionThrottled):
        await _lambda(_FakeLambda(exc=exc)).invoke("fn", {})


async def test_lambda_other_client_error_raises_invoke_error():
    exc = ClientError({"Error": {"Code": "ResourceNotFoundException"}}, "Invoke")
    with pytest.raises(FunctionInvokeError) as info:
        await _lambda(_FakeLambda(exc=exc)).invoke("fn", {})
    assert not isinstance(info.value, (FunctionThrottled, FunctionTimeout))


async def test_lambda_read_timeout_raises_function_timeout():
    exc = ReadTimeoutError(endpoint_url="https://lambda")
    with pytest.raises(FunctionTimeout):
        await _lambda(_FakeLambda(exc=exc)).invoke("fn", {})


async def test_lambda_call_timeout_raises_function_timeout():
    fake = _FakeLambda(_response({}), delay=5)
    with pytest.raises(FunctionTimeout):
        await _lambda(fake).invoke("fn", {}, timeout=0.05)


async def test_lambda_close_exits_client_context():
    backend = _lambda(_FakeLambda())

    class _CM:
        exited = False

        async def __aexit__(self, *exc):
            _CM.exited = True

    backend._client_cm = _CM()
    await backend.close()
    assert _CM.exited and backend._client is None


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
    pidfile = tmp_path / "pid"
    with pytest.raises(FunctionTimeout):
        await _local(handlers, "slow").invoke("x", {"pidfile": str(pidfile)}, timeout=2)
    pid = int(pidfile.read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


def test_local_rejects_malformed_handler():
    with pytest.raises(ValueError):
        LocalFunctionBackend("no_colon")
