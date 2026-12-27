# cloudrift

Cloud-agnostic abstraction for **storage**, **messaging**, **document databases**, **cache**, **secrets**, **SQL**, **crypto (KMS)**, **pub/sub**, **email**, **code sandboxes**, and **workload identity** — built for Lyzr microservices.

- **Async-first.** Every public method is `async def`, backed by native-async SDK clients (`aiobotocore`, `azure.*.aio`, `gcloud-aio-storage`, the Google async GAPIC clients, `motor`, `redis.asyncio`, `aiosmtplib`) — no thread-pool wrapping.
- **Drop-in providers.** Same interface across AWS, Azure, GCP, and self-hosted backends. Swap `s3` ↔ `azure_blob` ↔ `gcs` (or `sqs` ↔ `azure_bus` ↔ `gcp_pubsub`, `documentdb` ↔ `cosmos` ↔ `firestore`, `redis` ↔ `elasticache` ↔ `azure_redis` ↔ `memorystore`, `ses` ↔ `azure_acs` ↔ `smtp`) by changing one string.
- **Multiple auth methods per provider.** Static keys, IAM roles, profiles, managed identity, service principals, SAS tokens, mTLS, Workload Identity, ADC, IAM auth — pick what your microservice already has.

| Category | AWS | Azure | GCP | Self-hosted |
|---|---|---|---|---|
| Storage | S3 | Blob Storage | Cloud Storage | Any S3-compatible store (SeaweedFS, Ceph RGW, ...) |
| Messaging | SQS | Service Bus | Pub/Sub | ElasticMQ |
| Document DB | DocumentDB | Cosmos DB (MongoDB API) | Firestore (MongoDB compatibility) | MongoDB |
| Cache | ElastiCache | Azure Cache for Redis | Memorystore | Redis, Redis Sentinel |
| Secrets | Secrets Manager | Key Vault | Secret Manager | env / file / memory |
| SQL | RDS/Aurora IAM, Redshift | Azure SQL (Entra) | Cloud SQL / AlloyDB IAM | Postgres, MySQL, Oracle |
| Crypto (KMS) | KMS | Key Vault keys | Cloud KMS | — |
| Pub/Sub | SNS | Event Grid | Pub/Sub | — |
| Email | SES | Communication Services | — (see note) | SMTP |
| Workload identity | EKS (service account tokens) | Entra (managed identity / workload identity federation) | — (see note) | — |
| Sandbox | Lambda MicroVMs | Container Apps dynamic sessions | — | E2B |

> **GCP email:** Google Cloud has no transactional email service (no SES/ACS
> equivalent — the App Engine Mail API is legacy). On GCP, use the `smtp`
> provider pointed at SendGrid, Mailgun, or Postmark. That is the intended path,
> not a missing feature.

> **Workload identity on GCP:** GKE Workload Identity issues OIDC tokens of the
> same shape as EKS and is not implemented yet. That is a gap, not a design
> limit: add a provider module and a factory branch.

---

## Install

Pick the extras your service needs:

```bash
pip install "cloudrift[aws]"          # S3 + SQS + DocumentDB + SES + Redis client
pip install "cloudrift[azure]"        # Blob + Service Bus + Cosmos + ACS Email + Redis client
pip install "cloudrift[gcp]"          # GCS + Pub/Sub + Firestore + Secret Manager + KMS + Redis client
pip install "cloudrift[self-hosted]"  # ElasticMQ + S3-compatible + MongoDB + Redis + SMTP, no cloud account
pip install "cloudrift[cache]"        # Just Redis (any flavour)
pip install "cloudrift[email]"        # Just raw SMTP (aiosmtplib)
pip install "cloudrift[identity]"     # Workload identity token verification (no cloud SDK)
pip install "cloudrift[sandbox-aws]"    # Lambda MicroVMs sandbox client
pip install "cloudrift[sandbox-azure]"  # Container Apps dynamic sessions sandbox client
pip install "cloudrift[sandbox-e2b]"    # E2B sandbox client
pip install "cloudrift[functions-aws]" # AWS Lambda function invoke client
pip install "cloudrift[all]"          # Everything
```

Python 3.11+.

---

## Quick start

Every backend is constructed via a factory function and held for the lifetime of the service. Reuse one instance per resource — the underlying client is connection-pooled.

```python
from cloudrift.storage import get_storage

# Construct once at startup
storage = get_storage(
    "s3",
    bucket="my-bucket",
    aws_access_key_id="AKIA...",
    aws_secret_access_key="...",
    region="us-east-1",
)

# Use anywhere
await storage.upload("docs/hello.txt", b"hello world", content_type="text/plain")
data = await storage.download("docs/hello.txt")
url = await storage.presigned_url("docs/hello.txt", expires_in=3600)

# Release sockets at shutdown
await storage.close()
```

Or as an async context manager (auto-close):

```python
async with get_storage("s3", bucket="b", region="us-east-1") as storage:
    await storage.upload("k", b"v")
```

---

## Microservice integration

### Configuration via env vars

Pick the provider per environment with a single env var:

```python
import os
from cloudrift.storage import get_storage

storage = get_storage(
    os.environ["STORAGE_PROVIDER"],   # "s3" in prod, "azure_blob" in dev
    **{
        k.lower().removeprefix("storage_"): v
        for k, v in os.environ.items()
        if k.startswith("STORAGE_") and k != "STORAGE_PROVIDER"
    },
)
```

### Azure authentication

Every Azure backend resolves its identity through the same chain, so one code
path works in all three environments a service runs in:

```
Workload Identity  →  Managed Identity  →  Azure CLI
   (AKS)              (App Service /        (local dev,
                       Container Apps /      after `az login`)
                       VM)
```

That means `get_storage("azure_blob", account_url=...)` with no credentials works
unchanged on AKS, on App Service, and on your laptop. Pass `client_id=` to select a
*user-assigned* managed identity; omit it for the system-assigned one.

Developer-machine credential sources are deliberately excluded: ambient
`AZURE_CLIENT_ID` / `AZURE_CLIENT_SECRET` env vars (which would silently shadow the
workload's real identity — the Azure counterpart of SQS's `exclude_env_credentials`),
plus the shared token cache, VS Code, PowerShell, and `azd`.

To override — for example to lock a production service down to managed identity only:

```python
storage = get_storage("azure_blob", account_url="...", container="c",
                      credential_options={"exclude_cli_credential": True})
```

`credential_options` is accepted by every Azure `from_managed_identity` constructor and
is forwarded verbatim to `DefaultAzureCredential`. The chain itself is defined once in
`cloudrift/core/azure_credentials.py`.

> On a developer machine this means code intended to exercise managed identity will
> instead succeed using your `az login` identity rather than failing. Pass
> `credential_options={"exclude_cli_credential": True}` when you need to test the
> production path.

### GCP authentication

Every GCP backend resolves its identity through Application Default Credentials,
so one code path works everywhere a service runs:

```
GOOGLE_APPLICATION_CREDENTIALS  →  gcloud SDK ADC file  →  metadata server
   (explicit key file)             (local dev, after       (GKE Workload Identity,
                                    `gcloud auth            Cloud Run, GCE)
                                    application-default
                                    login`)
```

That means `get_storage("gcs", bucket="b")` with no credentials works unchanged on
GKE, on Cloud Run, and on your laptop. To pin an identity explicitly:

```python
storage = get_storage("gcs", bucket="b", service_account_file="/etc/gcp/sa.json")
storage = get_storage("gcs", bucket="b", service_account_info=json.loads(key_json))
```

`service_account_info` takes already-parsed JSON, for the common case where the key
lives in a secret store and should never touch disk.

Note the ordering: ADC checks `GOOGLE_APPLICATION_CREDENTIALS` **first**, so a stray
key path left in the environment silently shadows the workload's real identity. Pass
`prefer_metadata=True` to skip ADC entirely and read the attached service account
straight from the metadata server — the GCP counterpart of Azure's excluded
`environment` credential and SQS's `exclude_env_credentials`:

```python
secrets = get_secrets("gcp_secret_manager", project="my-project", prefer_metadata=True)
```

The chain is defined once in `cloudrift/core/gcp_credentials.py`.

> `prefer_metadata` is **not** accepted by the GCS factories. Cloud Storage has no
> first-party async client, so cloudrift uses `gcloud-aio-storage`, which resolves ADC
> internally with no injection point. Passing the flag there raises `TypeError` rather
> than being silently ignored; pin a GCS identity with `service_account_file` /
> `service_account_info` instead.

---

## Self-hosted / bare metal

These providers need no cloud account. [`examples/self-hosted`](examples/self-hosted)
is a Docker Compose stack of the servers behind them, and CI tests against it.

| Category | Provider | Server |
|---|---|---|
| Storage | `s3_compatible` | SeaweedFS (tested); Ceph RGW, Garage and others speak the same API |
| Messaging | `elasticmq` | ElasticMQ, which speaks the SQS API |
| Document DB | `mongodb` | MongoDB, standalone or replica set |
| Cache | `redis` | Redis, optionally with Sentinel for failover |
| SQL, email, secrets | `postgres` / `mysql` / ..., `smtp`, `env` / `file` | — |

Pub/sub, crypto (KMS), workload identity and sandboxes have no self-hosted provider yet.

```python
storage = get_storage("s3_compatible", bucket="files",
                      endpoint_url="http://seaweedfs:8333",
                      aws_access_key_id="...", aws_secret_access_key="...",
                      public_endpoint_url="https://files.example.com")
queue = get_queue("elasticmq", queue_url="http://elasticmq:9324/000000000000/jobs")
mongo = get_mongodb("mongodb", host="m1,m2,m3", username="u", password="p",
                    replica_set="rs0", tls_ca_file="/etc/ssl/ca.pem")
cache = get_cache("redis", "from_sentinel", sentinels="s1:26379,s2:26379,s3:26379",
                  service_name="mymaster", password="...")
broker = cache_broker_url("redis", "redis.internal", 6380, password="...", ssl=True)
```

- **Presigned URLs:** set `public_endpoint_url` when browsers cannot reach
  `endpoint_url`. The host is signed, so a URL cannot be rewritten afterwards.
- **ElasticMQ** behaves like SQS (long polling, visibility timeouts, delays, FIFO,
  dead-letter queues), with three differences to plan for: it is a **single server with
  no replication**, it keeps messages **in memory unless `messages-storage` is enabled**,
  and it has **no authentication**, so keep it on a private network.
- **MongoDB** passwords are passed as they are; do not URL-encode them unless you use `uri=`.

---

## Storage

```python
from cloudrift.storage import get_storage

# AWS S3
s3 = get_storage("s3", bucket="b", region="us-east-1")                       # IAM role
s3 = get_storage("s3", bucket="b", aws_access_key_id="...",                  # static keys
                 aws_secret_access_key="...", region="us-east-1")
s3 = get_storage("s3", bucket="b", profile_name="dev")                       # ~/.aws/credentials
s3 = get_storage("s3", bucket="b",                                           # STS AssumeRole
                 role_arn="arn:aws:iam::123456789012:role/cross",
                 external_id="my-external-id", region="us-east-1")

# Azure Blob
blob = get_storage("azure_blob", connection_string="...", container="c")
blob = get_storage("azure_blob", account_url="https://acct.blob.core.windows.net",
                   account_key="...", container="c")
blob = get_storage("azure_blob", account_url="...", sas_token="...", container="c")
blob = get_storage("azure_blob", account_url="...", container="c")           # managed identity
blob = get_storage("azure_blob", account_url="...", container="c",
                   tenant_id="...", client_id="...", client_secret="...")    # service principal

# Google Cloud Storage
gcs = get_storage("gcs", bucket="b")                                         # ADC / Workload Identity
gcs = get_storage("gcs", bucket="b", service_account_file="/etc/gcp/sa.json")
gcs = get_storage("gcs", bucket="b", service_account_info={...})             # key from a secret store
gcs = get_storage("gcs", bucket="b",                                         # sign URLs under
                  signer_service_account_email="svc@p.iam.gserviceaccount.com")  # Workload Identity
```

**Signed URLs on GCS.** V4 signing needs a private key. A service-account key file
has one and signs locally; a Workload Identity or metadata credential does not, and
signs through the IAM `signBlob` API — which must be told *which* service account to
sign as. Pass `signer_service_account_email` and grant the caller
`roles/iam.serviceAccountTokenCreator` on that account. This is the GCS analog of the
Azure Blob backend requiring `account_key`, except GCS can sign with no key at all.

**Operations** — same on every backend:

```python
await storage.upload(key, data, content_type="application/json")
data: bytes = await storage.download(key)
await storage.delete(key)
exists: bool = await storage.exists(key)
keys: list[str] = await storage.list(prefix="logs/")
url: str = await storage.presigned_url(key, expires_in=3600)
await storage.close()
```

---

## Messaging

```python
from cloudrift.messaging import get_queue

# AWS SQS
sqs = get_queue("sqs", queue_url="https://sqs.us-east-1.amazonaws.com/.../q",
                region="us-east-1")

# AWS SQS via STS AssumeRole (cross-account)
sqs = get_queue("sqs", queue_url="https://sqs.../q",
                role_arn="arn:aws:iam::123456789012:role/cross-account",
                external_id="my-external-id", region="us-east-1")

# Azure Service Bus
bus = get_queue("azure_bus", connection_string="...", queue_name="my-queue")
bus = get_queue("azure_bus", fully_qualified_namespace="ns.servicebus.windows.net",
                queue_name="my-queue")  # managed identity

# GCP Pub/Sub — a topic to send, a subscription to receive
ps = get_queue("gcp_pubsub", project="my-project",
               topic="jobs", subscription="jobs-worker")
ps = get_queue("gcp_pubsub", project="my-project", topic="jobs")              # send only
ps = get_queue("gcp_pubsub", project="my-project", subscription="jobs-worker")  # receive only
```

**Pub/Sub differences.** Pub/Sub splits what SQS and Service Bus call a queue into a
topic (publish) and a pull subscription (receive), so pass whichever halves your
service uses — calling the other direction without it raises `MessagingError`. Four
operations do not map cleanly and say so rather than differing silently:

| Operation | On Pub/Sub |
|---|---|
| `get_queue_depth()` | `NotImplementedError` — backlog is the Cloud Monitoring metric `subscription/num_undelivered_messages`, not a data-plane call |
| `dedup_id` | `FeatureNotSupportedError` — enable exactly-once delivery on the subscription instead |
| `delay` | `FeatureNotSupportedError` — use Cloud Tasks for delayed delivery |
| `wait_time` | Becomes the pull RPC timeout; Pub/Sub has no long-poll parameter |

`group_id` maps to Pub/Sub's `ordering_key` (enable message ordering on both the
publish and the subscription). `purge()` seeks the subscription to the current time.
`dead_letter()` is emulated as publish-then-ack, like the SQS backend, and needs
`dead_letter_topic=` at construction — Pub/Sub cannot report its configured
dead-letter topic without the Admin API, so cloudrift does not guess.

**Operations** — pass a **dict**; cloudrift serializes it to JSON. Optionally add a
flat `attributes` map (string → string), which maps to SQS `MessageAttributes`
(String type) / Service Bus `application_properties`:

```python
from cloudrift.messaging import OutgoingMessage

msg_id = await queue.send({"action": "process", "id": 42}, attributes={"v": "1"})
ids = await queue.send_batch([
    OutgoingMessage(body={"n": 1}, attributes={"k": "1"}),
    OutgoingMessage(body={"n": 2}),
])

messages = await queue.receive(max_messages=10, wait_time=20)   # long-poll
for m in messages:
    handle_job(m.data)           # the payload dict; m.body is the raw bytes
    print(m.attributes)          # str -> str map
    await queue.delete(m.receipt_handle)   # ack
    # or: await queue.nack(m.receipt_handle)  # return for immediate redelivery

await queue.purge()
await queue.close()
```

`send()` takes a `dict` and nothing else — passing bytes, a string, or a list raises
`TypeError`. Values `json.dumps` can't encode natively (`datetime`, `Decimal`, `UUID`)
are stringified via the backend's `json_default`, which defaults to `str`.

`Message.body` stays **raw bytes** on the receive path so a malformed or non-UTF-8
payload from a foreign producer is still inspectable for dead-letter triage;
`Message.data` is the decoded dict.

> **Azure Service Bus note:** receipt handles are lock tokens — they are only
> valid on the same backend instance that received the message, and only within
> the message lock duration. SQS receipt handles, by contrast, are plain strings
> usable from any client.

### FIFO queues / ordered delivery

For SQS FIFO queues (URL ending in `.fifo`) and session-enabled Service Bus
queues, pass `group_id` (ordering key) and `dedup_id` (deduplication key):

```python
# SQS FIFO — group_id is required, dedup_id optional if the queue has
# content-based deduplication enabled
fifo = get_queue("sqs", queue_url="https://sqs.../jobs.fifo", region="us-east-1")
await fifo.send({"task": "extract"}, group_id="owner-123", dedup_id="evt-abc")

# Azure Service Bus — queue must be created with sessions enabled;
# pass session_enabled=True so the backend uses session receivers
bus = get_queue("azure_bus", connection_string="...", queue_name="jobs",
                session_enabled=True)
await bus.send({"task": "extract"}, group_id="owner-123", dedup_id="evt-abc")

messages = await fifo.receive(max_messages=10, wait_time=20, visibility_timeout=300)
for m in messages:
    print(m.group_id, m.dedup_id, m.receive_count)
    await fifo.delete(m.receipt_handle)            # ack
# Azure only: receive from a specific session
messages = await bus.receive(group_id="owner-123")
```

Semantic differences to be aware of:

| | SQS FIFO | Azure Service Bus (sessions) |
|---|---|---|
| Ordering | Per `MessageGroupId`, groups interleave on receive | Per session; `receive()` without `group_id` drains one session at a time (`NEXT_AVAILABLE_SESSION`) |
| Deduplication | Fixed 5-minute window by `dedup_id` or content hash | By `message_id`, only if the queue enables duplicate detection (window 20s–7d) |
| Per-message `delay` | Not supported — raises `FeatureNotSupportedError` | Supported (scheduled enqueue) |
| `receive(group_id=...)` | Not supported — raises `FeatureNotSupportedError` | Supported |
| `visibility_timeout` on receive | Supported | Ignored (lock duration is queue-level config) |
| `nack()` | `change_message_visibility(0)` — does not bump receive count until redelivery | `abandon_message` — increments `delivery_count` |

---

## Document Database

`get_mongodb(...)` returns a configured [Motor](https://motor.readthedocs.io/)
`AsyncIOMotorClient`. All three providers speak the MongoDB wire protocol — AWS
DocumentDB natively, Azure Cosmos via its MongoDB-API endpoint, and Firestore via
MongoDB compatibility mode — so the caller uses Motor's API directly:

```python
from cloudrift.document import get_mongodb

# AWS DocumentDB (MongoDB-compatible)
client = get_mongodb(
    "documentdb",
    uri="mongodb://user:pass@cluster.docdb.amazonaws.com:27017/?tls=true",
    tls_ca_file="/etc/ssl/rds-ca-bundle.pem",
    max_pool_size=200,
)

# AWS DocumentDB via IAM auth (MONGODB-AWS) — credentials from the AWS chain
# (env vars, ECS task role, EC2 instance profile); requires cloudrift[aws].
client = get_mongodb(
    "documentdb",
    auth="iam",
    host="cluster.docdb.amazonaws.com",
    port=27017,
    tls_ca_file="/etc/ssl/rds-ca-bundle.pem",
)

# Azure Cosmos DB (MongoDB API)
client = get_mongodb("cosmos", connection_string="mongodb://...")
client = get_mongodb("cosmos", account="myacct", account_key="...")

# Firestore with MongoDB compatibility
client = get_mongodb("firestore", uid="f116f93a-519c-...", location="nam5",
                     database="mydb")                      # Google Cloud OIDC — no secret
client = get_mongodb("firestore", uid="...", location="nam5", database="mydb",
                     username="u", password="p")           # SCRAM-SHA-256
client = get_mongodb("firestore", uid="...", location="nam5", database="mydb",
                     access_token="ya29....")              # short-lived OAuth token
client = get_mongodb("firestore",                           # gcloud firestore databases
                     connection_string="mongodb://...firestore.goog:443/...")  # connection-string
```

**Firestore notes.** This is a database created in **MongoDB compatibility mode**, not
classic Firestore — that mode is the only Firestore flavor speaking the Mongo wire
protocol, and therefore the only one that fits this category's contract.

- `uid` is the system-generated UUID in the endpoint hostname, **not** the database ID.
- Three connection options are mandatory and applied for you on every auth path:
  `loadBalanced=true`, `tls=true`, `retryWrites=false` (Firestore has no retryable
  writes). Omitting any one surfaces as an opaque server-selection timeout, so
  cloudrift fills them in — including on a connection string you supply.
- OIDC auth requires `pymongo>=4.7`, which is why the `gcp` extra pins that floor. The
  SCRAM and connection-string paths work on the base `4.6.3`.
- Grant the caller `roles/datastore.user`.

`get_mongodb_sync("firestore", ...)` mirrors all of the above and returns a blocking
`pymongo.MongoClient`.

**Operations** — full Motor / pymongo surface, no wrappers:

```python
db = client["lyzr"]
users = db["users"]

result = await users.insert_one({"name": "Alice", "age": 30})
doc_id = result.inserted_id

doc = await users.find_one({"name": "Alice"})
async for u in users.find({"age": {"$gte": 18}}).skip(0).limit(100):
    ...

await users.update_one({"_id": doc_id}, {"$set": {"age": 31}})
await db["events"].delete_many({"v": 1})
total = await users.count_documents({"age": {"$gte": 18}})

# bulk writes, aggregations, change streams, transactions, GridFS — all
# of Motor is available; nothing is hidden behind a wrapper.

client.close()
```

> **Cosmos auth note.** Cosmos for MongoDB (RU) is keys-only at the wire
> protocol layer — Azure AD tokens are not accepted. Use the connection
> string from the portal or the account name + account key. Earlier
> versions of cloudrift exposed managed-identity / service-principal
> factories for Cosmos that called the SQL API; those have been removed
> in favour of a single Motor-based path.

### Optional sync client

For services that don't run an event loop, `get_mongodb_sync(...)` returns a
blocking [PyMongo](https://pymongo.readthedocs.io/) `MongoClient` — the sync
driver Motor wraps — with identical provider and auth routing:

```python
from cloudrift.document import get_mongodb_sync

client = get_mongodb_sync("documentdb", uri="mongodb://...")
client = get_mongodb_sync("cosmos", account="myacct", account_key="...")
client = get_mongodb_sync(
    "documentdb", auth="iam",
    host="cluster.docdb.amazonaws.com", tls_ca_file="/etc/ssl/rds-ca-bundle.pem")

users = client["lyzr"]["users"]
users.insert_one({"name": "Alice"})
doc = users.find_one({"name": "Alice"})

client.close()
```

---

## Cache

```python
from cloudrift.cache import get_cache

# Self-hosted Redis
cache = get_cache("redis", "from_url", url="redis://localhost:6379/0")
cache = get_cache("redis", "from_credentials",
                  host="redis.internal", port=6379, password="...", db=0)

# AWS ElastiCache
cache = get_cache("elasticache", "from_auth_token",
                  host="my-cluster.cache.amazonaws.com", auth_token="...")
cache = get_cache("elasticache", "from_iam_auth",
                  host="my-cluster.cache.amazonaws.com",
                  username="lyzr-app", region="us-east-1")  # SigV4 + auto-refresh

# Azure Cache for Redis
cache = get_cache("azure_redis", "from_access_key",
                  host="my-cache.redis.cache.windows.net", access_key="...")
cache = get_cache("azure_redis", "from_managed_identity",
                  host="my-cache.redis.cache.windows.net", username="lyzr-app")

# GCP Memorystore (Redis / Valkey)
cache = get_cache("memorystore", "from_auth_string",
                  host="10.0.0.3", auth_string="...")
cache = get_cache("memorystore", "from_server_ca_cert",         # in-transit encryption
                  host="10.0.0.3", ssl_ca_certs="/etc/ssl/memorystore-ca.pem")
cache = get_cache("memorystore", "from_iam_auth", host="10.0.0.3")  # OAuth token + auto-refresh
```

> Memorystore leaves **both** AUTH and in-transit encryption off by default, unlike
> ElastiCache and Azure Cache for Redis — so `from_auth_string` defaults to `ssl=False`
> to match the product. Its server certificate is signed by a per-instance CA that is
> not in the system trust store, which is why `from_server_ca_cert` *requires*
> `ssl_ca_certs` rather than treating it as optional. `from_iam_auth` needs
> `roles/redis.dbConnectionUser`.

**Operations** — KV, hash, list, counters:

```python
await cache.set("session:abc", b"data", ttl=3600)
value: bytes | None = await cache.get("session:abc")
await cache.delete("session:abc")

await cache.hset("user:1", "name", "Alice")
fields = await cache.hgetall("user:1")

await cache.lpush("jobs", "job-1", "job-2")
batch = await cache.lrange("jobs", 0, 99)

count = await cache.incr("hits:home")
ok = await cache.ping()
await cache.close()
```

---

## Email

```python
from cloudrift.email import get_email

# AWS SES (SESv2)
ses = get_email("ses", region="us-east-1", default_from="noreply@example.com")     # IAM / env
ses = get_email("ses", aws_access_key_id="AKIA...",
                aws_secret_access_key="...", region="us-east-1",
                default_from="noreply@example.com")                                 # static keys
ses = get_email("ses", profile_name="dev", region="us-east-1",
                default_from="noreply@example.com")                                 # ~/.aws profile

# Azure Communication Services
acs = get_email("azure_acs",
                connection_string="endpoint=https://...;accesskey=...",
                default_from="DoNotReply@example.com")                              # connection string
acs = get_email("azure_acs", endpoint="https://x.communication.azure.com",
                default_from="DoNotReply@example.com")                              # managed identity
acs = get_email("azure_acs", endpoint="https://x.communication.azure.com",
                tenant_id="...", client_id="...", client_secret="...",
                default_from="DoNotReply@example.com")                              # service principal

# Raw SMTP (SendGrid, Mailgun, Postmark, Office365, MailHog, ...)
smtp = get_email("smtp", host="smtp.sendgrid.net",
                 username="apikey", password="...",
                 default_from="noreply@example.com")                                # STARTTLS, port 587 (default)
smtp = get_email("smtp", mode="tls", host="smtp.example.com", port=465,
                 username="user", password="pw",
                 default_from="noreply@example.com")                                # implicit TLS
smtp = get_email("smtp", mode="plaintext", host="localhost", port=1025,
                 default_from="noreply@example.test")                               # MailHog / Mailpit (dev)
```

**Operations** — same on every backend:

```python
from cloudrift.email import Attachment, EmailMessage

# Single send (text, HTML, or multipart/alternative)
msg_id: str = await email.send(
    "alice@example.com",
    "Welcome",
    body_text="Plain text body",
    body_html="<p>HTML body</p>",
    cc=["bob@example.com"], bcc=["audit@example.com"],
    reply_to=["support@example.com"],
    attachments=[Attachment(filename="welcome.pdf",
                            content=pdf_bytes,
                            content_type="application/pdf")],
    headers={"X-Campaign": "welcome-v2"},
)

# Batch send (loops `send()` by default; subclasses override when the
# provider exposes a true bulk API)
ids: list[str] = await email.send_batch([
    EmailMessage(to=["alice@example.com"], subject="hi",  body_text="hi"),
    EmailMessage(to=["bob@example.com"],   subject="hi2", body_html="<b>hi2</b>"),
])

ok: bool = await email.health_check()
await email.close()
```

> **Default sender.** Each backend accepts a `default_from` at construction time; calls that omit `from_` fall back to it. SES requires the sender (address or domain) to be verified; ACS requires the sending domain to be linked to the resource.

---

## Secrets, crypto, pub/sub & SQL

```python
from cloudrift.secrets import get_secrets
from cloudrift.crypto import get_crypto
from cloudrift.pubsub import get_pubsub
from cloudrift.sql import get_sql

# Secrets
sec = get_secrets("aws_secrets_manager", region="us-east-1")
sec = get_secrets("azure_keyvault", vault_url="https://myvault.vault.azure.net")
sec = get_secrets("gcp_secret_manager", project="my-project")
sec = get_secrets("env", prefix="SECRET_")                    # non-cloud: env / file / memory

# Crypto (KMS) — encrypt/decrypt small payloads against a managed key
kms = get_crypto("aws_kms", key_id="alias/my-key", region="us-east-1")
kms = get_crypto("azure_keyvault", key_id="https://myvault.vault.azure.net/keys/k")
kms = get_crypto("gcp_kms", key_id="projects/p/locations/us/keyRings/r/cryptoKeys/k")

# Pub/Sub (topic fan-out)
ps = get_pubsub("sns", region="us-east-1")
ps = get_pubsub("azure_eventgrid", endpoint="https://...", access_key="...")
ps = get_pubsub("gcp_pubsub", project="my-project")

# SQL — cloudrift authenticates and hands back a native driver connection
db = get_sql("postgres", "from_credentials", host="db", port=5432,
             user="u", password="p", database="app")
db = get_sql("postgres", "from_iam_auth", host="rds...", port=5432,          # AWS RDS IAM
             user="u", database="app", region="us-east-1")
db = get_sql("postgres", "from_gcp_iam_auth", host="10.20.0.5",              # Cloud SQL / AlloyDB
             user="sa@project.iam", database="app")
db = get_sql("mysql", "from_gcp_iam_auth", host="10.20.0.5",
             user="sa-name", database="app")
conn = await db.connect(timeout=10)
```

**GCP secret semantics.** Secret Manager versions are immutable, so `set_secret()` adds
a new version rather than overwriting (the old one stays readable by version number)
and creates the secret first if it does not exist. Reads resolve the `latest` alias, or
pass `version=` to `get_secret()`. `list_secrets(prefix=...)` filters client-side
because Secret Manager's server-side filter is a substring match, which would also
return secrets that merely *contain* the prefix.

**Cloud KMS notes.** Symmetric keys accept up to **64 KiB** of plaintext — considerably
more headroom than AWS KMS's 4 KB or a Key Vault RSA key's ~190–446 bytes. Unlike AWS,
Cloud KMS needs the key name on **decrypt** as well as encrypt.
`additional_authenticated_data=` is the analog of an AWS KMS encryption context and
must match on both sides.

**Cloud SQL IAM auth.** The credential is built once and cached; its short-lived OAuth
token is used in place of a password and refreshed automatically only once it actually
expires — never rebuilt or re-refreshed on every `connect()` — so no database password
is stored. The database username
differs per engine: PostgreSQL uses the service-account email with the
`.gserviceaccount.com` suffix removed (`sa@project.iam`), MySQL uses only the local
part (`sa-name`, because MySQL caps usernames at 32 characters). cloudrift passes `user`
through untouched — use exactly what the instance's user list shows. Requires
`roles/cloudsql.instanceUser`.

---

## Sandbox

`get_sandbox(provider, **kwargs)` returns a `SandboxBackend`: a session-scoped
shell (arbitrary bash as root, `pip install`, package-manager installs, `git
clone`) with a filesystem that survives across calls.

```python
from cloudrift.sandbox import get_sandbox

# AWS Lambda MicroVMs
backend = get_sandbox(
    "lambda_microvm",
    image_identifier="arn:aws:lambda:us-east-1:123456789012:microvm-image:lyzr-sandbox",
    image_version="1.0",
    region="us-east-1",
)

# Azure Container Apps Sandboxes (pre-provisioned sandbox group, managed identity)
backend = get_sandbox(
    "aca_sandbox",
    subscription_id="...",
    resource_group="...",
    sandbox_group="...",
    region="eastus2",
)

# E2B
backend = get_sandbox("e2b", api_key="e2b_...")
```

Capability surface, identical across all three providers:

- `open_session(key)` / `session_alive(session_id)` / `resume_session(session_id)` /
  `close_session(session_id)`. `session_alive` never wakes a session;
  `resume_session` wakes the same session (never a replacement) and returns
  `False` only when it is authoritatively gone.
- Standby: sessions suspend after 5 idle minutes and resume with their
  filesystem. AWS MicroVMs are bounded by an 8-hour absolute lifetime; Azure
  sandboxes are auto-deleted 30 days after stopping; paused E2B sandboxes
  persist until closed (use `list_sessions()` for scoped cleanup).
- `exec(session_id, command, timeout_seconds=60)` — runs `command` and
  normalizes exit-code semantics. Commands at or under 120 seconds run
  synchronously in the foreground; longer commands (package installs, large
  clones) are automatically launched detached and polled, because a single
  request cannot be trusted to survive a multi-minute HTTP proxy through to
  the guest.
- Filesystem: `make_dir`, `list_dir`, `rename`, `remove`, `exists`, `is_dir`,
  `size`, `read_text` / `write_text`, `read_bytes` / `write_bytes`.

### Sandbox image

cloudrift ships **no container images and no cloud provisioning**. The
`lambda_microvm` backend talks over HTTP to
`cloudrift_sandbox_server`, a stdlib-only module that ships inside this wheel
(`pip install lyzr-cloudrift` installs it as a top-level module — it is not
under the `cloudrift` package, so it needs no extras). You run it inside your
own guest image; building and deploying that image is the responsibility of
the service that deploys the sandbox, not of this library. The E2B and
`aca_sandbox` backends need none of this — they use provider-managed images
and the provider SDK's exec API.

The wire contract `cloudrift_sandbox_server` implements:

- `GET /health` → `200` once the server is ready to accept exec calls.
- `POST /exec` `{"command": str, "timeout_seconds": int}` →
  `{"stdout": str, "stderr": str, "exit_code": int}`.
- Application port: `8080`. Working directory: `/workspace`.
- Exit code `124` on timeout. Captured `stdout`/`stderr` each tail-truncated
  to 1 MiB.
- AWS Lambda MicroVM lifecycle hooks on port `9000`
  under `/aws/lambda-microvms/runtime/v1/{ready,validate,run,resume,suspend,terminate}`.

Run it as `python3 -m cloudrift_sandbox_server`. Reference Dockerfile (the
image build itself belongs to the deploying service, not to this library):

```dockerfile
# AWS Lambda MicroVMs
FROM public.ecr.aws/lambda/microvms:al2023-minimal
RUN dnf install -y python3 python3-pip git tar gzip unzip procps-ng findutils which gcc make \
    && dnf clean all
RUN pip3 install --no-deps --no-cache-dir lyzr-cloudrift==0.5.1
WORKDIR /workspace
EXPOSE 8080 9000
CMD ["python3", "-u", "-m", "cloudrift_sandbox_server"]
```

## Functions

`get_functions(provider, **kwargs)` returns a `FunctionBackend` that invokes a
serverless function synchronously and waits for its JSON response.

```python
from cloudrift.functions import get_functions

# AWS Lambda (Invoke, RequestResponse) — IAM role, access key, or profile_name
backend = get_functions("aws_lambda", region="us-east-1")

# Local: a `module:callable` run in a fresh subprocess per call (no extra needed)
backend = get_functions("local", handler="mypkg.handler:handle")

result = await backend.invoke("my-function", {"key": "value"}, timeout=30)  # None: backend default
result.payload      # dict response, or None when the function raised
result.error        # the function's error message, or None
result.status_code  # provider status code (200 for a completed invoke)
result.duration_ms
await backend.close()
```

A function that raises returns an `InvokeResult` with `error` set. Invocation
failures raise instead, all subclasses of `FunctionError`:
`FunctionThrottledError` (Lambda `TooManyRequestsException`),
`FunctionNotFoundError`, `FunctionPermissionError`, `FunctionTimeoutError`
(no response within `timeout`; the local backend kills the subprocess), and
`FunctionInvokeError` (everything else). A non-JSON-serializable payload raises
`TypeError`.

The Lambda client disables retries by default (`max_attempts=1`), because a
retried invoke runs the function twice. For the same reason, note that a
client-side `timeout` only stops waiting: the Lambda keeps running server-side,
so retrying on `FunctionTimeoutError` may execute it twice. `timeout=None` waits
up to the client's `read_timeout` (900s by default); the local backend uses its
`default_timeout` (30s).

The local handler receives the event dict on stdin and returns a dict (sync or
`async`); anything it prints goes to stderr. It is process isolation only, not
a sandbox — the child runs with the caller's privileges and, unless `env=` is
given, its environment.

## Connection pooling & lifecycle

Every backend holds **one long-lived async client** that is reused across all operations. This is the single biggest perf knob:

- **Don't** call `get_storage(...)` inside a request handler.
- **Do** construct it once at app startup and share it (e.g. `app.state.storage`, FastAPI dependency, or module-level singleton).

Pool sizes are configurable per backend:

```python
get_storage("s3", bucket="b", region="us-east-1",
            max_pool_connections=100, connect_timeout=5.0, read_timeout=30.0)

get_mongodb("documentdb", uri="...",
            max_pool_size=200, min_pool_size=10)
```

Always release sockets on shutdown with `await backend.close()` — or wrap the whole lifetime in `async with`.

---

## Errors

All backends raise from a single hierarchy under `cloudrift.core.exceptions`:

```python
from cloudrift.core.exceptions import (
    ObjectNotFoundError, StoragePermissionError, StorageError,
    QueueNotFoundError, MessageSendError, MessagingError, FeatureNotSupportedError,
    DocumentConnectionError,
    CacheKeyNotFoundError, CacheConnectionError, CacheError,
    EmailError, EmailSendError,
    RecipientRejectedError, SenderUnverifiedError, EmailThrottledError,
    FunctionError, FunctionInvokeError, FunctionNotFoundError,
    FunctionPermissionError, FunctionThrottledError, FunctionTimeoutError,
)

try:
    await storage.download("missing.txt")
except ObjectNotFoundError:
    ...
```

Provider-specific exceptions (e.g. `botocore.ClientError`, `azure.core.exceptions.HttpResponseError`, `google.api_core.exceptions.*`, `aiohttp.ClientResponseError` from GCS) are translated to the cloudrift hierarchy at the boundary. The document layer is the exception: `get_mongodb(...)` returns a Motor client and any operation errors propagate as native pymongo exceptions (e.g. `pymongo.errors.OperationFailure`, `DuplicateKeyError`). Connect-time failures still surface as `DocumentConnectionError`.

---

## Testing

The dev extra ships moto and fakeredis so unit tests don't need real cloud credentials:

```bash
pip install "cloudrift[dev]"
pytest
```

For local integration testing of the AWS backends, the suite uses `ThreadedMotoServer` (LocalStack-style in-process mock) — see `tests/test_storage.py` for the pattern. Azure backends are tested against Azurite / Service Bus emulators (configure endpoint via the relevant `*_url` kwarg). For DocumentDB and Cosmos (MongoDB API), `tests/test_document.py` covers connection construction; for live integration smoke tests, see `scripts/test_cosmos_*.py`.

GCP has no in-process equivalent of moto, so those backends are tested against mocked
SDK clients (`tests/test_storage_gcs.py`, `tests/test_messaging_gcp.py`, …) — the same
approach as `tests/test_messaging_azure.py`. Two exceptions get stronger coverage:
Memorystore runs against `fakeredis` like the other Redis backends, and every Firestore
URI is parsed with pymongo's own `uri_parser`, so a malformed URI fails in tests rather
than at connect time. Real GCP emulators exist (`fake-gcs-server` honors
`STORAGE_EMULATOR_HOST`, and the Pub/Sub emulator honors `PUBSUB_EMULATOR_HOST`) but
need Docker or a JVM; the GCS factories accept `api_root=` to point at one.

### Live self-hosted suite

`tests/test_self_hosted_live.py` runs the self-hosted providers against real servers and
skips whatever is not configured. The Sentinel test needs a group of your own.

```bash
export SELF_HOSTED_PASSWORD="$(openssl rand -hex 16)"
./examples/self-hosted/wait.sh
CLOUDRIFT_ELASTICMQ_URL=http://127.0.0.1:9324 \
CLOUDRIFT_S3_ENDPOINT=http://127.0.0.1:8333 \
CLOUDRIFT_MONGODB_HOST=127.0.0.1:27017 \
CLOUDRIFT_REDIS_URL=redis://default:$SELF_HOSTED_PASSWORD@127.0.0.1:6379/0 \
  uv run pytest tests/test_self_hosted_live.py
```

### Live GCP integration suite

`tests/integration/` runs against a **real** GCP project, covering what mocks
structurally cannot: that the credential chain authenticates, that a signed URL is
genuinely fetchable (it is HTTP-GET and byte-compared), that error translation fires on
real API responses, and that Firestore's mandatory URI options are accepted by a live
endpoint. CI excludes it (`--ignore=tests/integration`), and every test **skips** when
its environment variable is unset, so it is a no-op unless deliberately configured.

```bash
./scripts/gcp_integration_setup.sh YOUR_PROJECT_ID us-central1   # provision + print exports
gcloud auth application-default login                            # interactive, one-time
uv run pytest tests/integration -v
./scripts/gcp_integration_teardown.sh YOUR_PROJECT_ID us-central1
```

Storage, secrets, KMS, Pub/Sub (both categories), and Firestore all run from a laptop
for cents. Two do not, and skip by default:

- **Memorystore** has only a private VPC IP, so it is unreachable from outside the VPC —
  it needs a GCE VM, GKE pod, or bastion tunnel, and a minimum instance runs ~$35–50/mo.
- **Cloud SQL IAM** needs an instance plus either authorized networks or the Auth Proxy,
  and the drivers live in the `sql-*` extras rather than `dev`.

> **Cloud KMS is permanent.** Key rings and keys can never be deleted on GCP — only key
> *versions* can be destroyed. The teardown script destroys the versions (stopping the
> ~$0.06/version/month charge) but the ring and key remain in the project forever. This
> is the only resource here that outlives teardown.

---

## Workload identity

Verifies that a caller is a particular **cloud-managed workload identity**, so
one service can authenticate another with no shared secret. The workload asks
its own cloud platform for a token at runtime; this checks the token and
reports the principal behind it in one shape, whatever the provider or token
version.

Unlike the other categories this holds no cloud SDK client — it is an OIDC JWT
verifier plus a JWKS cache — and it deliberately stops at *who is calling*.
Mapping that principal to a tenant, authorizing it, or issuing your own
credential is application logic and stays in the application.

```python
from cloudrift.identity import get_workload_verifier

# Construct once at startup — the signing-key cache lives on the instance.
verifier = get_workload_verifier("entra")

# 1. Is the token genuine? Signature, expiry, issuer, provider rules.
decoded = await verifier.decode(bearer_token)
decoded.principal_id   # the managed identity's object id (oid)
decoded.tenant_id      # the Entra tenant the token was issued by
decoded.client_id      # appid (v1.0) / azp (v2.0); None if absent
decoded.version        # "1.0" or "2.0"
decoded.audiences      # aud, as a set
decoded.roles          # roles, as a set

# 2. Was it issued for *this* service? Both arguments are required.
principal = decoded.validate(
    audiences=["api://my-service", "<my app's client id>"],
    required_roles=["Agents.Invoke"],
)
```

`decode` alone **authorizes nothing**: a token the workload holds for another
API (Graph, Key Vault, ...) decodes just as well. Only `validate` returns a
`WorkloadPrincipal`, so code that acts on a caller should require that type.
That is a convention rather than enforcement — the dataclass can be constructed
directly, as tests do — so never build one from untrusted input. Its `claims`
are for logging and take no part in equality or hashing.
`validate` refuses to run with no audiences or no roles
(`IdentityNotConfiguredError`), so neither check can be left out by accident.
The one exception is a provider whose tokens carry no roles at all (EKS,
below), where there is no role check to leave out.

The verifier is **not pinned to a tenant**. A token's tenant is its own signed
`tid` claim, and its issuer must be that same tenant's issuer, so the tenant
reported is the one that issued the token. But anyone can create a tenant and
obtain genuinely signed tokens for it, so **deciding which tenants and
principals to trust is yours**: match `(tenant_id, principal_id)` against your
own registrations, and reject anything unregistered. One verifier then serves
every tenant you have registered.

Entra issues **v1.0 and v2.0** tokens; which one a workload gets is set by the
resource app registration (`requestedAccessTokenVersion`), not the workload.
Both decode. `ver` selects the issuer (`sts.windows.net/<tid>/` for 1.0,
`login.microsoftonline.com/<tid>/v2.0` for 2.0), the two are never mixed, and
an unknown `ver` is refused. A v1.0 `aud` is whatever the caller requested
(the Application ID URI or the client id); a v2.0 `aud` is always the client
id — so accept both.

Not supported yet: Entra apps with **custom signing keys** (for example via a
claims-mapping policy). Entra publishes those only at
`.../discovery/v2.0/keys?appid=<client id>`, not in the `common` key set, so
such tokens are rejected as signed by an unknown key.

**Amazon EKS.** A pod proves itself with a Kubernetes service account token,
the OIDC JWT that IAM roles for service accounts (IRSA) is built on. Each
cluster is its own issuer with its own signing keys, so a verifier is **pinned
to one cluster**:

```python
# aws eks describe-cluster --name my-cluster --query cluster.identity.oidc.issuer
verifier = get_workload_verifier(
    "eks", issuer="https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE"
)

decoded = await verifier.decode(bearer_token)
decoded.principal_id   # "system:serviceaccount:<namespace>:<name>"
decoded.issuer         # the cluster
decoded.roles          # always empty: these tokens carry no roles

# No roles exist to require, so the list is passed empty. It is still required.
principal = decoded.validate(audiences=["https://agents.example.com"], required_roles=[])
```

The workload mounts a token minted for your audience and sends that:

```yaml
volumes:
  - name: agents-token
    projected:
      sources:
        - serviceAccountToken:
            audience: https://agents.example.com
            expirationSeconds: 600
            path: token
```

Three things differ from Entra:

- **The issuer is the trust decision.** Anyone can create a cluster and mint
  signed tokens for it, and every cluster has a
  `system:serviceaccount:default:default`. Register `(issuer, principal_id)`
  and hold one verifier per registered issuer. The issuer must be EKS-hosted
  (`https://oidc.eks.<region>.amazonaws.com/id/<id>`), which also keeps a
  customer-supplied issuer from becoming an arbitrary URL your service fetches.
- **There is nothing like a role.** Whoever can create a pod in the cluster can
  mint a token for any audience, so nothing in the token says the workload was
  granted access to you. Authorization is entirely your registration match.
  `validate` takes `required_roles=[]` here and refuses a non-empty list.
- **The pod's AWS credential is refused.** A token with the audience
  `sts.amazonaws.com` (IRSA) or `pods.eks.amazonaws.com` (EKS Pod Identity) is
  what the pod exchanges for its IAM role, so it must never be sent to another
  service. `decode` rejects it whatever audiences you accept.

Not checked, because it cannot be done offline: whether the pod a token is
bound to still exists, so keep `expirationSeconds` short. Not supported:
clusters that are not EKS-hosted (EKS Anywhere, self-managed IRSA). If the
issuer host does not resolve from your VPC (an EKS API interface endpoint with
private DNS hides it until an `oidc-eks` endpoint is added), `decode` raises
`IdentityProviderUnavailableError`.

The errors are kept distinct so a service can answer correctly:

| Exception | Meaning | Typical HTTP |
|---|---|---|
| `TokenVerificationError` | bad, expired, or non-conforming token, or another audience | 401 |
| `MissingRoleError` (a `TokenVerificationError`) | a genuine token for this audience without a required role | 403 |
| `IdentityNotConfiguredError` | `validate` was called with no audiences or no roles, or with roles for a provider that has none | 503 |
| `IdentityProviderUnavailableError` | the IdP's signing keys are unreachable | 503 |

The last two are separate from the first on purpose: a forged token and an IdP
outage are not the same event and must not be reported as the same error.
