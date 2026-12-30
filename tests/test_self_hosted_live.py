"""Self-hosted providers against real servers. Each group skips without its URL.

``examples/self-hosted/docker-compose.yml`` starts everything except Sentinel:

    SELF_HOSTED_PASSWORD=<the password the stack was started with>
    CLOUDRIFT_ELASTICMQ_URL=http://127.0.0.1:9324
    CLOUDRIFT_S3_ENDPOINT=http://127.0.0.1:8333
    CLOUDRIFT_MONGODB_HOST=127.0.0.1:27017
    CLOUDRIFT_REDIS_URL=redis://default:$SELF_HOSTED_PASSWORD@127.0.0.1:6379/0
    CLOUDRIFT_REDIS_SENTINELS=127.0.0.1:26379   (master name: mymaster)
"""

import asyncio
import json
import os
import time
import uuid

import boto3
import httpx
import pytest

from cloudrift.cache import get_cache
from cloudrift.core.exceptions import ObjectNotFoundError, QueueNotFoundError
from cloudrift.document import get_mongodb, get_mongodb_sync
from cloudrift.messaging import OutgoingMessage, get_queue
from cloudrift.storage import get_storage


def _env(name: str) -> str:
    return os.environ.get(name) or pytest.skip(f"{name} is not set")


# --- ElasticMQ ---


@pytest.fixture
async def queues():
    """A queue with a dead-letter queue (two attempts), created for one test."""
    endpoint = _env("CLOUDRIFT_ELASTICMQ_URL")
    sqs = boto3.client(
        "sqs",
        endpoint_url=endpoint,
        region_name="us-east-1",
        aws_access_key_id="x",
        aws_secret_access_key="x",
    )
    name = f"t-{uuid.uuid4().hex[:8]}"
    dlq_url = sqs.create_queue(QueueName=f"{name}-dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])
    redrive = {
        "deadLetterTargetArn": dlq_arn["Attributes"]["QueueArn"],
        "maxReceiveCount": 2,
    }
    url = sqs.create_queue(
        QueueName=name, Attributes={"RedrivePolicy": json.dumps(redrive)}
    )["QueueUrl"]
    fifo_url = sqs.create_queue(QueueName=f"{name}.fifo", Attributes={"FifoQueue": "true"})[
        "QueueUrl"
    ]
    backends = [get_queue("elasticmq", queue_url=u) for u in (url, dlq_url, fifo_url)]
    yield backends
    for backend in backends:
        await backend.close()
    for u in (url, dlq_url, fifo_url):
        sqs.delete_queue(QueueUrl=u)


async def test_queue_send_receive_nack_delete(queues):
    queue, _, _ = queues
    assert await queue.health_check()
    await queue.send({"a": 1}, attributes={"trace": "é"})
    (message,) = await queue.receive(wait_time=2)
    assert (message.data, message.attributes, message.receive_count) == (
        {"a": 1},
        {"trace": "é"},
        1,
    )
    await queue.nack(message.receipt_handle)
    (message,) = await queue.receive(wait_time=2)
    assert message.receive_count == 2
    await queue.delete(message.receipt_handle)
    assert await queue.get_queue_depth() == 0


async def test_queue_dead_letter_and_automatic_redrive(queues):
    queue, dlq, _ = queues
    await queue.send({"n": 1})
    (message,) = await queue.receive(wait_time=2)
    await queue.dead_letter(message.receipt_handle, "bad payload")
    (dead,) = await dlq.receive(wait_time=2)
    assert dead.data == {"n": 1} and dead.attributes["DeadLetterReason"] == "bad payload"
    await dlq.delete(dead.receipt_handle)

    await queue.send({"n": 2})
    for _ in range(2):
        (message,) = await queue.receive(wait_time=2)
        await queue.nack(message.receipt_handle)
    assert await queue.receive() == []
    (dead,) = await dlq.receive(wait_time=2)
    assert dead.data == {"n": 2}


async def test_queue_timing(queues):
    queue, _, _ = queues
    await queue.send({"v": 1})
    assert len(await queue.receive(visibility_timeout=2)) == 1
    assert await queue.receive() == []
    (message,) = await queue.receive(wait_time=6)
    await queue.delete(message.receipt_handle)

    await queue.send({"d": 1}, delay=2)
    assert await queue.receive() == []
    (message,) = await queue.receive(wait_time=6)
    await queue.delete(message.receipt_handle)

    start = time.monotonic()
    received, _ = await asyncio.gather(
        queue.receive(wait_time=10), _later(1, queue.send({"late": 1}))
    )
    assert received[0].data == {"late": 1} and time.monotonic() - start < 6


async def _later(seconds, coro):
    await asyncio.sleep(seconds)
    return await coro


async def test_queue_batch_purge_fifo_and_missing(queues):
    queue, _, fifo = queues
    await queue.send_batch([OutgoingMessage({"i": i}) for i in range(5)])
    assert await queue.get_queue_depth() == 5
    await queue.purge()
    assert await queue.get_queue_depth() == 0

    for i in (1, 2, 2):
        await fifo.send({"i": i}, group_id="g", dedup_id=str(i))
    messages = await fifo.receive(10, wait_time=2)
    assert [m.data["i"] for m in messages] == [1, 2] and messages[0].group_id == "g"

    async with get_queue("elasticmq", queue_url=f"{queue.queue_url}-missing") as missing:
        with pytest.raises(QueueNotFoundError):
            await missing.send({"a": 1})


# --- S3-compatible storage ---


async def test_storage_round_trip():
    endpoint = _env("CLOUDRIFT_S3_ENDPOINT")
    config = {
        "endpoint_url": endpoint,
        "aws_access_key_id": "cloudrift",
        "aws_secret_access_key": "cloudrift-test",
    }
    bucket = f"t-{uuid.uuid4().hex[:8]}"
    s3 = boto3.client("s3", region_name="us-east-1", **config)
    s3.create_bucket(Bucket=bucket)
    # The same server under another host name stands in for a public address.
    public = endpoint.replace("127.0.0.1", "localhost")
    key, data = "dir/a b+ü.txt", bytes(range(256)) * 64
    async with get_storage(
        "s3_compatible", bucket=bucket, public_endpoint_url=public, **config
    ) as storage:
        assert await storage.health_check()
        await storage.upload(key, data, content_type="text/plain")
        assert await storage.download(key) == data
        metadata = await storage.get_metadata(key)
        assert (metadata["size"], metadata["content_type"]) == (len(data), "text/plain")
        await storage.copy(key, "copy")
        assert sorted(await storage.list()) == ["copy", key]

        url = await storage.presigned_url(key)
        assert url.startswith(public)
        async with httpx.AsyncClient() as http:
            response = await http.get(url)
            assert (response.status_code, response.content) == (200, data)
            assert (await http.get(url + "0")).status_code == 403

        for k in (key, "copy"):
            await storage.delete(k)
        assert not await storage.exists(key)
        with pytest.raises(ObjectNotFoundError):
            await storage.download(key)
    s3.delete_bucket(Bucket=bucket)


# --- MongoDB ---


async def test_mongodb_authenticates_with_special_characters():
    config = {
        "host": _env("CLOUDRIFT_MONGODB_HOST"),
        "username": "cloudrift",
        "password": f"{_env('SELF_HOSTED_PASSWORD')} te+st/@",
        "serverSelectionTimeoutMS": 10000,
    }
    name = f"t_{uuid.uuid4().hex[:8]}"
    client = get_mongodb("mongodb", **config)
    sync_client = get_mongodb_sync("mongodb", **config)
    try:
        await client[name]["c"].insert_one({"a": 1})
        assert sync_client[name]["c"].find_one({}, {"_id": 0}) == {"a": 1}
    finally:
        await client.drop_database(name)
        client.close()
        sync_client.close()


# --- Redis ---


@pytest.mark.parametrize("method", ["from_url", "from_sentinel"])
async def test_redis(method):
    if method == "from_url":
        cache = get_cache("redis", method, url=_env("CLOUDRIFT_REDIS_URL"))
    else:
        cache = get_cache(
            "redis",
            method,
            sentinels=_env("CLOUDRIFT_REDIS_SENTINELS"),
            service_name="mymaster",
            password=_env("SELF_HOSTED_PASSWORD"),
        )
    key = f"t:{uuid.uuid4().hex}"
    async with cache:
        await cache.set(key, "v", ttl=30)
        assert await cache.get(key) == b"v"
        await cache.delete(key)
