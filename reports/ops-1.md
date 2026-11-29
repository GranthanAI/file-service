# ops-1 report: file-service

| Part | Status |
| --- | --- |
| O1 CI (`.github/workflows/ci.yml`) | red locally |
| O2 Dockerfile / .dockerignore | built OK, 613MB |
| O3 metrics | n/a |
| O4 Sentry | done, tested with a fake event |

## O1 CI
`uv sync`, lint, `pytest tests/unit`, `docker build`. Lint: the repo has no linter, so `uvx ruff check --select E9,F63,F7,F82 app tests` (passes); `make lint` added. tests/integration (Docker-hosted Postgres, Kafka, MinIO) is not run.

Unit tests: 325 passed, 1 failed: `test_entitlements.py::test_bundled_free_limits_match_plans_yaml` (the bundled Free limits contain `think_longer_per_day`, plans.yaml does not; pre-existing drift, same as memory-service). **CI is red because of it.**

## O2 Docker
Existing Dockerfile unchanged; `docker build` passes (613MB). Added .dockerignore.

## O3 Metrics
Not in scope.

## O4 Sentry
`app/core/sentry.py` + `app/core/redaction.py`; initialised in `create_app()` (the API and the outbox, quarantine, processing-status, billing-events, reconciliation and purge workers share the process). The three consumer loops capture once per (topic, partition, offset). Test: `tests/unit/test_sentry.py`.

Redaction (`app/core/redaction.py`): drops request bodies, cookies and `request.env`, query strings, local variables and user data except the id; blanks any key named like key, token, secret, password, credential, authorization, cookie, jwt, bearer, email, invite, share, signature, razorpay (substring) or otp, code, pin, phone, session, content, body, document, prompt, message, text, snippet, summary, fact, title, filename, payload (whole word); masks JWTs, Bearer tokens, e-mail addresses, Razorpay ids, API keys and URL secrets inside strings. `traces_sample_rate` 0.05, `send_default_pii=False`, no local variables. Without a DSN nothing starts.

## Environment variables the owner must set
`SENTRY_DSN` (empty = Sentry off), `SENTRY_ENVIRONMENT` (defaults to `APP_ENV`), `SENTRY_RELEASE` (the git sha, set by the deploy)


## Still red / not done
One unit test (plans.yaml drift) is red.
