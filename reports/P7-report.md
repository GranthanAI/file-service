# P7: file-service, report

- **Commits:** `5b1dd49` P7a · `34a8f7b` P7b · `a8df1cf` P7c · `509fcc9` P7d · P7e (user deletion, docs and this report; hash in `git log`). Range: `4aa4a21..HEAD`. **Pushed:** no.
- **Contracts touched:** plan 4.1 (service token, x-correlation-id), 4.2 (key `{document_id}:{attempt}`), 4.4.4 (`file.youtube.ingested`), 4.4.6 (`user.deleted`), 4.4.7 (`entitlements.changed`), 4.5, 4.6, 4.7, 4.8. Deviations: below.
- **Tests:** unit and focused integration only, one file at a time (counts below). Throwaway database (`p7_test_*`) and bucket (`p7-test-*`) in the shared Postgres / file-minio; none remain. Simulation scenarios: the exit check below.
- **Exit check:** **DONE** (all three parts, shown below).
- **Decisions needed:** below.
- **Not done:** the existing Testcontainers integration tests were not run or adapted (forbidden by your rules); no per-version delete exists in this service, so none was added.

## Tests run (`.venv\Scripts\python -m pytest tests/unit/<file>.py -q`)

| File | Result | Stage |
| --- | --- | --- |
| test_billing_client.py (new) | 10 passed | P7a: deadlines 150/300 ms, metadata, breaker closed/open/half-open, release x3, YouTube kind (2) |
| test_entitlements.py (new) | 14 passed | P7a: cache hit/miss/expiry/stale/Free fallback, invalidation, -1, bundled Free = plans.yaml, codec startup check, consumers deduped (real DB) |
| test_storage_limits.py (new) | 14 passed | P7b: both limits at/over the boundary, -1, off, parallel initiates, expired reservation, lying client, plan shrank, delete frees space, versions count, reconciliation |
| test_youtube_billing.py (new) | 19 passed | P7c: deny creates nothing, 503 only in enforce, shadow never blocks, off = no call/event, quota before reserve, retry = attempt 2 + new key, exactly one event per attempt across worker restarts, release on failure |
| test_storage_usage_endpoint.py (new) | 4 passed | P7d: token required, bytes, block and unblock |
| test_user_deletion.py (new) | 7 passed | P7e: 404 for the owner, invisible to grantees/retrieval, retention, purge through the delete path, replay, unfinished files |
| test_permission_service.py, test_quarantine_service.py (touched) | 7, 6 passed | mocks adjusted for the new deleted-owner and counter calls |
| test_delete_service.py, test_outbox_publisher.py, test_app_bootstrap.py, test_youtube_transcript.py, test_youtube_urls.py, test_object_verifier.py | 4, 3, 1, 34, 48, 10 passed | not edited; run because they exercise changed code |

**Not run:** `tests/integration/*` (Testcontainers), the full suite. User routes now query `user_deletions` (the table exists after the migration), and `/complete` is unchanged while `BILLING_LIMITS_ENABLED=false`.

## Entry points that start a YouTube transcript fetch

1. `POST /files/youtube`: a new source is attempt 1 (reserve); re-submitting a failed source whose retry is due is attempt + 1 (reserve); a permanently failed source whose cooldown passed becomes a new document, attempt 1.
2. `POST /files/youtube/{document_id}/retry`: attempt + 1 (reserve).
3. `GET /files/youtube/{document_id}` revives a source whose worker lease expired (a crashed worker): **same attempt, no reserve**.
4. Inside `run_extraction`: the in-process fetch retries (`YOUTUBE_FETCH_ATTEMPTS`): same attempt, no reserve. Nothing re-queues failed sources in the background.
5. The generic `POST /files/{document_id}/retry` does **not** apply: it only re-signals indexing (`file.processing_retry`) and never fetches a transcript (a test asserts this).

## Decisions and deviations

- **.zip storage:** this service stores the archive exactly as uploaded and never extracts it (retrieval-service reads it), so a .zip counts as its own size only.
- **Pending reservations:** the PENDING, unexpired `upload_jobs` rows are the reservations (no new table); they stop counting on complete, failure or expiry. A per-user advisory lock held until commit makes the check and the job insert atomic, so parallel initiates cannot overshoot.
- **Counters are maintained even when `BILLING_LIMITS_ENABLED=false`** (cheap; enabling later needs no backfill); only enforcement is gated. Run `scripts/reconcile_storage.py` once after migrating. I ran it on the shared dev database (44 of 59 users corrected from 0).
- **Where objects disappear:** delete (all versions), infected-object removal in quarantine, and the new oversize rejection at `/complete`; all three adjust the counter in the same transaction. The reconciliation worker only fails abandoned uploads (no object), and there is no separate version-delete.
- **Lying client:** the presigned POST already carries a content-length-range of the declared size, so storage refuses an oversized body normally. For a client that bypasses it (or a PUT policy), `/complete` compares the real size (HEAD): bigger than declared, or over a limit now, deletes every version of the object, marks the file FAILED (`PLAN_LIMIT`), releases the reservation and returns 403 `limit.file_size_mb` (also when the over-declared size is inside the plan: the same 403, as asked). With limits off the old 422 is unchanged.
- **Entitlements cache is in-process** (this service has no Redis): fresh 60 s, stale 1 h, then Free. Each replica drops its own copy through a per-process consumer group; the DB effects (user.deleted, upload block) use one shared consumer deduped through `processed_event_ids`. The cache consumer is therefore **not** deduped (invalidation is idempotent, and a shared dedupe row would hide the event from other replicas): a deviation from "deduped through processed_event".
- **file.youtube.ingested:** written only when billing is not `off`; `aggregate_id` is the user id (partition key per plan 4.3); `proxy_bytes` is omitted (youtube-transcript-api does not report bytes). A source removed, or its owner purged, mid-attempt writes an `error` event so billing releases the hold.
- **Billing unreachable in enforce:** 503 `billing_unavailable` for YouTube (no degraded mode); deny bodies 429/403/402 as plan 4.6.
- **user.deleted:** the dependency every user route uses returns 404 for that account; grantees and retrieval's permission check no longer see the files; `purge_after` = deletion + `USER_FILE_RETENTION_DAYS` (30); the purge worker uses `delete_service.delete_file` (counters, `file.deleted` events); files still UPLOADED/PROCESSING are retried each sweep. A replay keeps the first deletion time.
- **One Alembic migration** (`b8d4f2a61c35`) holds every new table and column (user_storage, user_upload_blocks, user_deletions, three youtube_sources columns); it is committed with P7a.
- **Decisions for you:** (1) over-declared uploads that are still inside the plan are refused (per your text): keep? (2) a user with files stuck mid-indexing is not marked purged until they finish: acceptable? (3) the shared dev gateway needs `BILLING_SERVICE_URL`, `BILLING_GATEWAY_SECRET` and `BILLING_SIM_ROUTES` in its own environment for billing routes (unrelated to file-service).

## Exit check (14 Nov 2026, shared stack)

```
check_service_tokens.py (billing, read-only):  conversation OK, file OK, llm OK, memory OK
billing REST 8090 200; gRPC 50061; gateway 8080 up; auth via the gateway; Kafka 127.0.0.1:9092
file-service: nothing was running on 8006 (no process to stop). I applied the additive Alembic migration
  a7c3e1d94b20 -> b8d4f2a61c35 to the shared file_service_db, ran scripts/reconcile_storage.py once, and started the new code on 8006
  with BILLING_ENFORCEMENT=enforce BILLING_LIMITS_ENABLED=true KAFKA_BROKERS=127.0.0.1:9092 (token: the file value only).
```

A throwaway Free user was registered and logged in through the gateway.

**(1) YouTube, 4th source in the IST month** (through `/api/v1/files/youtube`): sources 1-3 returned 202; the 4th:

```
HTTP 429 {"detail":{"code":"billing_denied","reason":"monthly_limit","message_key":"limit.monthly",
  "message":"You've used this month's allowance. It resets on the 1st, or upgrade.","upgrade_to":"pro","resets_at":"2026-12-01T00:00:00+05:30"}}
all three transcripts fetched: FETCHED
billing.usage_events for this user:
 youtube_video | 01a1db14-7c6a-7b84-b7ba-f076ed14695c:1 | billable_units 1 | cost_micro_inr 300000 | hold yes
 youtube_video | 01a1db14-7ddb-7e53-a23d-2ac90a2c663d:1 | billable_units 1 | cost_micro_inr 300000 | hold yes
 youtube_video | 01a1db14-7ee7-7370-822b-333f7454955c:1 | billable_units 1 | cost_micro_inr 300000 | hold yes
file-service outbox: 3 x file.youtube.ingested (attempt 1, status success), all published
```

The transcript fetches succeeded, so the error-status path did not occur here; it is covered by tests.

**(2) 11 MB upload:** `POST /files/upload/initiate` with 11,534,336 bytes returned `403 {"detail":{"code":"billing_denied","reason":"plan_limit","limit":"file_size_mb","message_key":"limit.file_size_mb","message":"File size limit for your plan reached. Upgrade to add more.","upgrade_to":"pro"}}`; exactly 10 MB (10,485,760) returned 201.

**(3) Declare 5 MB, upload 12 MB:** the presigned POST policy would have refused the 12 MiB body, so I wrote the 12 MiB object straight into the bucket with the admin credentials (in memory, no file on disk) to play a client that bypasses the policy. `POST /files/{id}/complete` returned the same 403 `limit.file_size_mb`. Afterwards the bucket holds no object or version under that key, the file is `FAILED / PLAN_LIMIT`, and the user's `bytes_used` is 12,804 (only the three transcripts).

**Deletion:** `DELETE /api/v1/auth/me` returned 204. Within seconds every route answered 404 for the old token (200 before):

```
GET /files/{id} -> 404 {"detail":"Not found"}      GET /files -> 404      GET /files/youtube/{id} -> 404
user_deletions: deleted_at 2026-11-14 17:23:29+00, purge_after 2026-12-14 17:23:29+00, purged_at null
```

## Process state

Started by me and **left running (shared dev stack): file-service on 8006**, PID 27680 (start script `%TEMP%\filedev\start.sh`). A restart needs `BILLING_SERVICE_TOKEN` (the file value only), `BILLING_ENFORCEMENT`, `BILLING_LIMITS_ENABLED` and `KAFKA_BROKERS=127.0.0.1:9092` in the environment or `.env`. Nothing else was started by this session; the temporary JWT and email files I wrote were deleted.

## `docker system df`

```
TYPE            TOTAL     ACTIVE    SIZE      RECLAIMABLE
Images          28        13        17.8GB    8.734GB (49%)
Containers      16        11        303.3MB   7.709MB (2%)
Local Volumes   29        19        12.22GB   3.98GB (32%)
Build Cache     110       0         178.5MB   178.5MB
```

The image count rose from 20 to 28 since my earlier reports; I built and pulled nothing (other projects on this Docker did).
