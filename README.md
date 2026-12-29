# File Service

Granthan's File Service — upload, secure storage (MinIO), metadata (PostgreSQL), permissions, and lifecycle management for user-uploaded files, with asynchronous handoff to Retrieval Service via Kafka.

See [`docs/HLD.md`](./docs/HLD.md) for the high-level design, [`docs/LLD.md`](./docs/LLD.md) for the low-level design, and [`docs/IMPLEMENTATION_PLAN.md`](./docs/IMPLEMENTATION_PLAN.md) for the phased build plan this codebase follows.

## Stack

FastAPI · SQLAlchemy (async) + PostgreSQL · MinIO · aiokafka · Alembic · `uv`

## Local development

Shared infrastructure (Postgres, Kafka — reused from other services — and this service's own dedicated MinIO instance) lives in the **root** [`../docker-compose.yml`](../docker-compose.yml), alongside the rest of GraphGPT's shared containers.

```bash
# 1. One-time / whenever infra is down: start shared containers
make infra

# 2. One-time: create the file_service_db database
#    (only needed if the shared postgres_data volume already existed before
#    this service was added — otherwise it's created automatically)
make db-create

# 3. One-time: create the graphgpt-files / graphgpt-files-quarantine buckets
make minio-init

# 4. Install dependencies
make sync
cp .env.example .env

# 5. Apply database migrations
make db-migrate

# 6. Run the app locally (dev, auto-reload) — matches every other GraphGPT
#    service in this repo: the app runs via `uv run uvicorn`, not
#    containerized, for fast reload
make run
# -> http://127.0.0.1:8006/health/live
```

The `Dockerfile` is still built and used for actual deployment (see `docs/IMPLEMENTATION_PLAN.md` Phase 13) — it's just not part of the everyday local dev loop.

### Troubleshooting: `make db-migrate` says the database doesn't exist

If `make db-create` succeeds but `make db-migrate` (or anything else run via `uv run` that talks to Postgres) fails with `database "file_service_db" does not exist`, something *other than* the `graphgpt-postgres` container is answering on `localhost:5432` — most commonly a native/locally-installed PostgreSQL service on the host, which can silently win over Docker's port forward for the same port. Check with:

```bash
# Windows
tasklist | findstr postgres
# macOS/Linux
lsof -i :5432
```

If a non-Docker `postgres` process shows up, that's the cause. Fix it by stopping that service (or reconfiguring it to a different port) — don't work around it by containerizing file-service's own tooling; that's a separate, real Postgres instance, not something to route file-service through Docker to avoid.

### Ports (local dev)

| Service | Port(s) |
|---|---|
| file-service API | `8006` |
| PostgreSQL (shared) | `5432` |
| Kafka (shared) | `9092` |
| file-service MinIO API | `9010` |
| file-service MinIO Console | `9011` |

Note: the root compose also runs a separate MinIO instance (`milvus-minio`, ports `9000`/`9001`) dedicated to Milvus — that one is unrelated to file-service.

## First-time setup in a container

Needed once on a new server, with PostgreSQL and MinIO running and the database in `DATABASE_URL` already created. Put the
service's settings in `file-service.env` (`KEY=value` lines; docker keeps quotes and inline comments as part of the value) and
add `--network <name>` if the servers are only reachable on a Docker network.

```bash
# database tables
docker run --rm --env-file file-service.env file-service alembic upgrade head
# the two buckets (files + quarantine) with versioning, encryption and the quarantine expiry rule
docker run --rm --env-file file-service.env file-service python -c "from app.storage.bucket_bootstrap import bootstrap_buckets; from app.storage.minio_client import get_minio_client; bootstrap_buckets(get_minio_client())"
```

The app also runs the bucket step on every start, so `docker/minio/init-buckets.sh` and the Makefile are not needed on a
server. It enables SSE-S3 encryption, which MinIO refuses without a KMS: give the MinIO server a `MINIO_KMS_SECRET_KEY`
(`<key-name>:<base64 of 32 random bytes>`), and keep that key backed up, or the stored files cannot be read.

Browsers upload to and download from MinIO directly. Set `MINIO_PUBLIC_ENDPOINT` (for example `files.example.com`) and
`MINIO_PUBLIC_USE_TLS=true` to the address they can reach; a reverse proxy there must pass the `Host` header through unchanged,
because the URL signature covers it.

## Tests

```bash
make test
```

## Billing integration (plan limits, YouTube reserve, user deletion)

Everything is **off by default**: with `BILLING_ENFORCEMENT=off` and `BILLING_LIMITS_ENABLED=false` the service behaves as before.

| Variable | Default | Meaning |
| --- | --- | --- |
| `BILLING_GRPC_TARGET` | `127.0.0.1:50061` | billing `BillingInternal` gRPC (use `127.0.0.1`, not `localhost`, on Windows) |
| `BILLING_SERVICE_TOKEN` | empty | this service's token, from billing's `dev_up.sh` (value only) |
| `BILLING_ENFORCEMENT` | `off` | YouTube reserve: `off` / `shadow` / `enforce` (rollout order off -> shadow -> enforce) |
| `BILLING_LIMITS_ENABLED` | `false` | plan size and storage limits, and the Pay-as-you-go upload block |
| `ENTITLEMENTS_CACHE_SECONDS` | `60` | per-user entitlements cache (in-process; last value kept 1 h if billing is down, then Free limits) |
| `KAFKA_BROKERS` | `localhost:9092` | **on Windows set `127.0.0.1:9092`** |
| `USER_FILE_RETENTION_DAYS` | `30` | after `user.deleted`, files are blocked at once and deleted after this many days |
| `INTERNAL_SERVICE_TOKENS` | empty | include billing's token for `GET /internal/storage/usage?user_id=` |

**Limits (`BILLING_LIMITS_ENABLED=true`).** At `/files/upload/initiate` and new-version initiate: the declared size must be
<= `file_size_mb` (1 MB = 1,048,576 bytes) and stored bytes + in-progress uploads + the new size <= `storage_mb`; otherwise
`403 {"detail": {"code": "billing_denied", "reason": "plan_limit", "limit": "file_size_mb" | "storage_mb", "message_key":
"limit.<name>", ...}}`. `-1` is unlimited and `MAX_UPLOAD_SIZE_BYTES` stays the hard ceiling. Clients can lie about the size,
so `/complete` checks the object's real size: if it is bigger than declared, or now breaks a limit, the object is deleted and
the same 403 is returned. Stored bytes = every stored version of every file not DELETED (`user_storage`, updated in the same
transaction as each change); a `.zip` counts as the archive only (it is never extracted here). After migrating, run
`.venv\Scripts\python scripts\reconcile_storage.py` once (and any time you suspect drift). Pay-as-you-go users whose storage is
unpaid (`storage.payment_required`) get `402 credits.empty` at initiate until the next `entitlements.changed`.
Nothing is ever deleted or hidden when a limit shrinks: only new uploads are refused.

**YouTube attempts.** `attempt` is 1 for a new source and +1 for every user-initiated retry (`POST /files/youtube/{id}/retry`, or
re-submitting a failed source). Order: URL validation, the hourly anti-abuse quota, then `CheckAndReserve` (key
`{document_id}:{attempt}`); a deny returns the plan 4.6 error (429 `limit.monthly`, ...) and creates nothing; billing
unreachable in `enforce` is `503 billing_unavailable`. Worker retries and lease takeovers reuse the attempt's hold. Each
attempt's final state writes exactly one `file.youtube.ingested` event (same transaction as the status).

**Stubs.** The billing proto is vendored in `proto/billing/`; regenerate with `make proto` or
`.venv\Scripts\python scripts\gen_billing_proto.py`. Apply the schema with `make db-migrate`.
