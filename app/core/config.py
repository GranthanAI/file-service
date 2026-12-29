from functools import lru_cache
from typing import Literal

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


DEFAULT_ALLOWED_MIME_TYPES = (
    "application/pdf,text/plain,text/markdown,text/csv,text/html,"
    "application/msword,application/vnd.openxmlformats-officedocument.wordprocessingml.document,"
    "application/vnd.openxmlformats-officedocument.presentationml.presentation,"
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet,application/vnd.ms-excel,"
    "application/zip,application/x-zip-compressed,application/x-zip,"
    "application/json,application/xml,application/x-yaml,application/yaml,application/javascript,application/x-sh,"
    "application/sql,application/x-ipynb+json"
)


class Settings(BaseSettings):
    """Application configuration, loaded from environment variables / .env.

    Field names mirror the configuration table in docs/LLD.md §7.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # App
    APP_NAME: str = "file-service"
    APP_ENV: str = "development"
    # Error reporting: nothing is sent without a DSN. SENTRY_ENVIRONMENT defaults to APP_ENV; SENTRY_RELEASE is the git sha.
    SENTRY_DSN: str = ""
    SENTRY_ENVIRONMENT: str = ""
    SENTRY_RELEASE: str = ""
    DEBUG: bool = False
    HOST: str = "0.0.0.0"
    PORT: int = 8000
    LOG_LEVEL: str = "INFO"

    # Database
    DATABASE_URL: str
    DB_ECHO: bool = False
    DB_POOL_SIZE: int = 20
    DB_MAX_OVERFLOW: int = 10

    # MinIO
    MINIO_ENDPOINT: str
    MINIO_ACCESS_KEY: str
    MINIO_SECRET_KEY: str
    MINIO_USE_TLS: bool = False
    # The address BROWSERS reach the object store at ("host[:port]", no scheme, no path). Used only to sign upload/download
    # URLs; everything else keeps MINIO_ENDPOINT. Empty = URLs are signed for MINIO_ENDPOINT.
    MINIO_PUBLIC_ENDPOINT: str = ""
    MINIO_PUBLIC_USE_TLS: bool | None = None  # empty = MINIO_USE_TLS
    MINIO_REGION: str = "us-east-1"  # region the public URLs are signed for; it is set so signing makes no network call
    BUCKET_FILES: str = "graphgpt-files"
    BUCKET_QUARANTINE: str = "graphgpt-files-quarantine"
    MINIO_KAFKA_NOTIFICATION_ARN: str = "arn:minio:sqs::file-events:kafka"
    # Whether to wire the bucket -> Kafka notification during bootstrap (docs/LLD.md §3.2,
    # docs/HLD.md §12). Requires the `notify_kafka:file-events` target to already be
    # registered server-side (`mc admin config set ...`) — separate infra setup this app
    # cannot perform itself, so this defaults off until that's provisioned.
    MINIO_NOTIFICATIONS_ENABLED: bool = False
    # docs/HLD.md §12 example topic name — must match whatever the MinIO
    # server-side `notify_kafka:file-events` target was actually provisioned
    # with (see docker/minio/init-buckets.sh), since that's server-side
    # config this app doesn't control.
    MINIO_OBJECT_EVENTS_TOPIC: str = "minio.object.events"
    # docs/HLD.md §6.3 lifecycle rule — how long an object may sit in
    # BUCKET_QUARANTINE unpromoted before MinIO's own lifecycle rule expires
    # it (bucket_bootstrap.py), preventing orphaned quarantined files from
    # accumulating.
    QUARANTINE_OBJECT_EXPIRY_DAYS: int = 1

    # Kafka
    KAFKA_BROKERS: str = "localhost:9092"
    KAFKA_CONSUMER_GROUP_ID: str = "file-service-consumers"
    # Shared by processing_status_consumer.py and quarantine_service.py's
    # consumer loops — how long each getmany() poll waits and how many
    # records it pulls per poll.
    KAFKA_CONSUMER_POLL_TIMEOUT_MS: int = 1000
    KAFKA_CONSUMER_MAX_RECORDS: int = 50

    # Upload / presign policy
    UPLOAD_PRESIGN_TTL_SECONDS: int = 900
    DOWNLOAD_PRESIGN_TTL_SECONDS: int = 300
    MAX_UPLOAD_SIZE_BYTES: int = 104_857_600
    # What may be uploaded. A file needs an allowed EXTENSION (the extension decides how retrieval-service reads it) and a declared
    # type that is in ALLOWED_MIME_TYPES, any text/*, or application/octet-stream. Keep ALLOWED_EXTENSIONS in step with
    # retrieval-service's app/ingestion/formats.py (what it can parse) and the frontend's FILE_POLICY.
    # ALLOWED_MIME_TYPES ADDS to the built-in list (DEFAULT_ALLOWED_MIME_TYPES): an older .env that still pins the previous,
    # narrower value must not silently block the newer file types.
    ALLOWED_MIME_TYPES: str = DEFAULT_ALLOWED_MIME_TYPES
    ALLOWED_EXTENSIONS: str = (
        "pdf,docx,pptx,xlsx,html,htm,doc,md,markdown,mdx,csv,tsv,zip,"
        "txt,text,log,rst,adoc,asciidoc,tex,org,srt,vtt,json,jsonl,ndjson,yaml,yml,toml,ini,cfg,conf,properties,xml,ipynb,gql,graphql,proto,"
        "sql,py,pyi,js,jsx,mjs,cjs,ts,tsx,java,kt,kts,scala,groovy,gradle,c,h,cc,cpp,cxx,hpp,hh,cs,go,rs,rb,php,swift,m,mm,dart,lua,r,jl,pl,pm,"
        "sh,bash,zsh,fish,ps1,bat,cmd,vue,svelte,css,scss,sass,less,tf,tfvars,hcl,ex,exs,erl,hs,clj,cljs,fs,ml,nim,zig,v,sol,asm,s,cmake,mk,makefile"
    )
    ALLOWED_FILENAMES: str = (
        "dockerfile,makefile,readme,license,licence,changelog,authors,contributing,notice,procfile,gemfile,rakefile,jenkinsfile,vagrantfile,codeowners"
    )
    UPLOAD_STRICT_POLICY: bool = True

    # docs/LLD.md §5.4 GET /files pagination — the client-facing default/max
    # page size.
    FILE_LIST_DEFAULT_PAGE_SIZE: int = 20
    FILE_LIST_MAX_PAGE_SIZE: int = 100

    # Feature flags
    AV_SCAN_ENABLED: bool = False
    # docs/LLD.md Phase 6 task 4: a pluggable scanner interface — CLAMAV_ENABLED=false
    # (the default, for environments without ClamAV) uses av_scanner.NoOpScanner,
    # which always reports clean; true uses av_scanner.ClamdScanner against a
    # real clamd daemon at CLAMAV_HOST:CLAMAV_PORT.
    CLAMAV_ENABLED: bool = False
    CLAMAV_HOST: str = "localhost"
    CLAMAV_PORT: int = 3310
    CLAMAV_TIMEOUT_SECONDS: float = 30.0

    # Background workers
    OUTBOX_POLL_INTERVAL_MS: int = 500
    # docs/LLD.md §4.7 — how many outbox_events rows one poll-and-publish
    # cycle fetches/publishes at most (the `LIMIT` in the SKIP LOCKED query).
    OUTBOX_BATCH_SIZE: int = 100
    RECONCILIATION_INTERVAL_SECONDS: int = 300
    # docs/LLD.md §4.6 step 3: how long an ObjectCreated event is left
    # unevaluated before being cross-checked against `files` — avoids
    # flagging a MinIO event as orphaned while the client still has a fair,
    # normal-timing chance to call /complete.
    RECONCILIATION_ORPHAN_GRACE_SECONDS: int = 600
    # Reconciliation's own MinIO-notification poll — kept separate from
    # KAFKA_CONSUMER_POLL_TIMEOUT_MS/MAX_RECORDS above since its batch size
    # (200) is deliberately larger than the live consumers' (50): it only
    # runs once per RECONCILIATION_INTERVAL_SECONDS, not continuously, so a
    # bigger per-sweep batch drains the backlog faster without adding
    # continuous load.
    RECONCILIATION_POLL_TIMEOUT_MS: int = 1000
    RECONCILIATION_MAX_RECORDS: int = 200
    # A distinct consumer group from KAFKA_CONSUMER_GROUP_ID so the
    # reconciliation worker's offsets never interfere with quarantine_service's
    # own consumption of the same settings.MINIO_OBJECT_EVENTS_TOPIC.
    RECONCILIATION_CONSUMER_GROUP_ID: str = "file-service-consumers-reconciliation"

    # docs/LLD.md §4.8 — how long GET /health/ready waits on each dependency
    # check before treating it as failed; a hung DB/MinIO must not hang the
    # readiness probe itself.
    HEALTH_CHECK_TIMEOUT_SECONDS: float = 3.0

    # Auth — verifies JWTs issued by auth-service locally (no network call,
    # no DB dependency), matching auth-service's OWN actual implementation
    # (app/security/jwt_manager.py: HS256 with a shared JWT_SECRET_KEY) —
    # NOT the RS256/public-key design its docs describe but its code doesn't
    # implement. Must be the same secret/algorithm auth-service signs with.
    JWT_SECRET_KEY: str
    JWT_ALGORITHM: str = "HS256"

    # Service-to-service credentials accepted on /internal/** (comma-separated
    # so a token can be rotated without downtime). Empty = every internal call
    # is rejected (fail closed).
    INTERNAL_SERVICE_TOKENS: str = ""

    # YouTube transcript sources (see docs/YOUTUBE_TRANSCRIPT_CONTEXT_ADR.md). The provider is an UNOFFICIAL client of
    # YouTube's web endpoints: confirm terms of use and egress (proxy) before enabling it in production.
    YOUTUBE_ENABLED: bool = False                       # switched off for now
    YOUTUBE_ALLOW_SHORTS: bool = True
    YOUTUBE_LANGUAGE_PREFERENCE: str = "en"             # comma-separated, most preferred first
    YOUTUBE_FALLBACK_ANY_LANGUAGE: bool = True          # False: no track in a preferred language = NO_SUPPORTED_LANGUAGE
    YOUTUBE_REQUEST_TIMEOUT_SECONDS: float = 10.0
    YOUTUBE_FETCH_ATTEMPTS: int = 3                     # in-process attempts for retryable failures
    YOUTUBE_BACKOFF_BASE_SECONDS: float = 1.0
    YOUTUBE_MAX_CONCURRENT_FETCHES: int = 4
    YOUTUBE_USER_HOURLY_QUOTA: int = 20                 # new video sources per user per hour
    YOUTUBE_MAX_SEGMENTS: int = 30_000
    YOUTUBE_MAX_TRANSCRIPT_CHARS: int = 600_000
    YOUTUBE_MAX_DURATION_SECONDS: int = 12 * 3600
    YOUTUBE_LEASE_SECONDS: int = 180                    # a FETCHING claim older than this may be taken over
    YOUTUBE_RETRY_COOLDOWN_SECONDS: int = 60
    YOUTUBE_PERMANENT_RETRY_COOLDOWN_SECONDS: int = 3600
    YOUTUBE_PROXY_URL: str = ""                         # optional egress proxy for blocked datacentre IPs

    # Billing integration (integration plan P7). Use 127.0.0.1, not localhost, on Windows (localhost resolves to IPv6 first).
    # BILLING_ENFORCEMENT (YouTube reserve): off = no call, no events (today's behaviour); shadow = call + log, always proceed;
    # enforce = billing's decision is binding. BILLING_LIMITS_ENABLED gates the plan size / storage limits (and the
    # Pay-as-you-go upload block); default false so the code can be deployed before the limits are switched on.
    BILLING_GRPC_TARGET: str = "127.0.0.1:50061"
    BILLING_SERVICE_TOKEN: str = ""
    BILLING_ENFORCEMENT: Literal["off", "shadow", "enforce"] = "off"
    BILLING_LIMITS_ENABLED: bool = False
    BILLING_RESERVE_DEADLINE_SECONDS: float = 0.150
    BILLING_RELEASE_DEADLINE_SECONDS: float = 0.500
    BILLING_RELEASE_ATTEMPTS: int = 3
    BILLING_ENTITLEMENTS_DEADLINE_SECONDS: float = 0.300
    BILLING_BREAKER_FAILURES: int = 5
    BILLING_BREAKER_RESET_SECONDS: float = 30.0
    ENTITLEMENTS_CACHE_SECONDS: int = 60
    ENTITLEMENTS_STALE_SECONDS: int = 3600            # last known value is used this long when billing is down
    # Topics consumed from other services (names fixed by the integration plan 4.3).
    ENTITLEMENTS_CHANGED_TOPIC: str = "entitlements.changed"
    USER_DELETED_TOPIC: str = "user.deleted"
    STORAGE_PAYMENT_REQUIRED_TOPIC: str = "storage.payment_required"
    # A deleted user's files are blocked at once and their data removed after this many days.
    USER_FILE_RETENTION_DAYS: int = 30
    USER_PURGE_INTERVAL_SECONDS: int = 3600
    # Files of a deleted user that are still UPLOADED / SCANNING / PROCESSING (cannot be deleted normally) are aborted and
    # deleted anyway this many days after purge_after, so one stuck file cannot block the purge forever.
    USER_PURGE_STUCK_GRACE_DAYS: int = 7

    @field_validator("MINIO_PUBLIC_USE_TLS", mode="before")
    @classmethod
    def _empty_public_tls_is_unset(cls, value: object) -> object:
        return None if value == "" else value

    @property
    def youtube_languages(self) -> list[str]:
        return [x.strip().lower() for x in self.YOUTUBE_LANGUAGE_PREFERENCE.split(",") if x.strip()]

    @property
    def internal_service_tokens(self) -> list[str]:
        return [t.strip() for t in self.INTERNAL_SERVICE_TOKENS.split(",") if t.strip()]

    @property
    def allowed_mime_types(self) -> set[str]:
        configured = {ct.strip().lower() for ct in self.ALLOWED_MIME_TYPES.split(",") if ct.strip()}
        return configured | {ct.strip().lower() for ct in DEFAULT_ALLOWED_MIME_TYPES.split(",")}

    @property
    def allowed_extensions(self) -> set[str]:
        return {e.strip().lower().lstrip(".") for e in self.ALLOWED_EXTENSIONS.split(",") if e.strip()}

    @property
    def allowed_filenames(self) -> set[str]:
        return {n.strip().lower() for n in self.ALLOWED_FILENAMES.split(",") if n.strip()}


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
