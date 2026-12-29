# Deploy-1: file-service

## Changes
- **Public upload/download links:** `MINIO_PUBLIC_ENDPOINT`, `MINIO_PUBLIC_USE_TLS` (empty = `MINIO_USE_TLS`) and `MINIO_REGION`
  (default `us-east-1`). A second client signs presigned PUT, POST and GET URLs only; all other calls keep `MINIO_ENDPOINT`.
  With the public endpoint empty, behaviour is unchanged.
- **First-time setup:** no code change was needed. The image already holds the Alembic files and the app's own bucket
  bootstrap (also run on every start). README gives the commands.
- **CI:** runs the built image (uvicorn launcher, `import app.main`). The existing workflow was not valid YAML (unquoted `: `
  in the lint step name), so GitHub could not have run any of it; fixed.

## Checks
- `file-service:deploy1`: 613MB, runs as `appuser`; launcher check and import check pass.
- Temporary MinIO (KMS set, no published ports): bucket bootstrap twice; presigned PUT, GET and POST against a second address.
- Unit tests: 331 passed, 1 failed (before the change: 325 passed, 1 failed). One earlier run of the changed code also
  reported 1 error that did not recur on the next run; its test name was not captured.

## Open
- `test_bundled_free_limits_match_plans_yaml` fails before and after: billing's `plans.yaml` has `connectors` and
  `connector_writes_per_day`, and file-service's bundled Free limits do not.
- A new MinIO server needs `MINIO_KMS_SECRET_KEY`, because the bootstrap turns on SSE-S3.
- CORS for browser uploads and the public proxy in front of MinIO are server setup, not covered here.
