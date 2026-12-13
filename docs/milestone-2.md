# Milestone 2: One Complete Lifecycle (Archive, Restore, and Controlled Recovery)

## Scope

Feature branch: `feature/m2-phase-5`, building upon Milestone 1 verified catalog ingestion. This document records local verification and failure-injection evidence against isolated PostgreSQL, Redis, and MinIO services. This is not a production readiness claim, cloud deployment, or terabyte-scale performance benchmark.

Implemented and verified:
- **Durable Lifecycle Intent**: Single-transaction atomic commit of object state (`ARCHIVE_REQUESTED` / `RESTORE_REQUESTED`), job specification, policy evaluation audit event, and transactional outbox event under a dedicated per-object PostgreSQL advisory lock.
- **Explainable Policy Evaluation**: Seeded versioned policy (`archive-completed-cold-datasets` v1) with deterministic eligibility, immutable policy identity, and reason codes for both eligible and ineligible objects.
- **Worker Execution & Streaming Verification**: Single-executor worker polling PostgreSQL in indexed batches; streaming size and SHA-256 byte verification of source and destination before any destructive step.
- **Reliability Invariants**:
  - *Archive*: Verified-before-delete; active copy deleted only after destination is byte-verified; failure returns object to active serving placement.
  - *Restore*: Retained archive replica; archive copy is never deleted during restore; restore completes to `ACTIVE` with `archive_copy_retained=true`.
  - *Never delete last verified copy*: No tested execution or failure recovery path deletes the remaining verified copy.
- **Latency Wake-ups & Relay**: Best-effort Redis Pub/Sub hints (`lifecycle:jobs:v1`) shorten job pickup; worker outbox relay retries unpublished notifications with capped exponential backoff; PostgreSQL polling alone guarantees correctness and completion even when Redis is stopped.
- **Controlled Recovery**: Worker interruption leaves jobs quarantined to `RECOVERY_REQUIRED`; operator recovery requires explicit attestations (`--attest-worker-stopped`, `--attest-requests-settled`) and safely finishes the same operation from real storage bytes without duplicate copies or deletions.

## Reproduce

Use Linux or WSL with Docker Compose, Python 3.12, and uv. Ports and project name isolate services from existing development containers.

```bash
export COMPOSE_PROJECT_NAME=lifecycle-m2-evidence
export POSTGRES_PORT=55432 REDIS_PORT=56379
export MINIO_PORT=59000 MINIO_CONSOLE_PORT=59001 API_PORT=58000
export DATABASE_URL=postgresql+psycopg://lifecycle:lifecycle@localhost:55432/lifecycle
export REDIS_URL=redis://localhost:56379/0
export S3_ENDPOINT_URL=http://localhost:59000 S3_PUBLIC_ENDPOINT_URL=http://localhost:59000
export AWS_ACCESS_KEY_ID=lifecycle-app AWS_SECRET_ACCESS_KEY=local-app-password
export WORKER_AWS_ACCESS_KEY_ID=lifecycle-worker WORKER_AWS_SECRET_ACCESS_KEY=local-worker-password
export RUN_INTEGRATION=1 API_BASE_URL=http://localhost:58000

uv sync --frozen --extra dev
uv run --frozen ruff check . && uv run --frozen ruff format --check .
uv run --frozen pytest -m 'not integration'

# Isolated stack setup
docker compose up -d --build --wait postgres redis minio
docker compose build minio-init
docker compose run --rm --no-deps minio-init

# Destructive schema tests on isolated database
uv run --frozen alembic upgrade head
uv run --frozen alembic downgrade base
uv run --frozen alembic upgrade head
uv run --frozen alembic check

# Full integration suite and vulnerability audits
RUN_INTEGRATION=1 uv run --frozen pytest --cov=app --cov-report=term-missing --cov-fail-under=75
uv pip compile pyproject.toml 2>/dev/null | uv run --frozen pip-audit -r /dev/stdin

# End-to-end service scenarios
docker compose up -d --build --wait api lifecycle-worker
uv run --frozen python scripts/verify_lifecycle.py --scenario all
```

## Local Evidence

Executed on Manjaro Linux x86_64 with Python 3.12.13, uv 0.12.3, Docker Compose 5.7.1, PostgreSQL 16, Redis 7, and MinIO.

| Gate | Observed Result |
|---|---|
| Ruff lint & formatting | 52 files formatted, 0 lint errors |
| Unit test suite | 77 passed |
| Schema migrations | Upgrade -> downgrade to base -> upgrade passed; Alembic drift check reported 0 new operations |
| Complete test suite | 149 passed with `RUN_INTEGRATION=1`; 91.84% total application coverage (75% gate passed) |
| Redis-stopped correctness | 45 Phase 3 and admission tests passed with Redis stopped |
| Runtime dependency audit | `pip-audit` reported 0 known vulnerabilities in production dependencies |
| All lifecycle scenarios | 7 of 7 scenarios passed via `scripts/verify_lifecycle.py --scenario all` |

### Failure and Lifecycle Scenario Matrix

All scenarios run against the containerized stack using 1 MiB synthetic artifacts. Digests, durations, and states are recorded directly from service execution:

| Scenario | Injected Condition | Observed Outcome | Storage Invariant | Duration | Manual Action |
|---|---|---|---|---|---|
| `happy` | Normal lifecycle flow | Ineligible rejected (409); archive `SUCCEEDED` (0.53s, state `ARCHIVED`); restore `SUCCEEDED` (0.52s, state `ACTIVE`) | Archive copy retained after restore; SHA-256 matched at each boundary | 1.05s | None |
| `polling-only` | Redis stopped (`docker compose stop redis`) | Archive `SUCCEEDED` (0.53s); restore `SUCCEEDED` (1.54s) | Completes by DB polling alone; matching checksum | 2.07s | None |
| `redis-restart` | Redis stopped while jobs queued, then restarted | Both jobs completed as `SUCCEEDED`; outbox published | No stranded work; state transitions committed | 2.15s | None |
| `duplicate` | Identical idempotency key replay, competing key, duplicate hints | Replay returned HTTP 202 with same job ID; competitor rejected with HTTP 409; job completed with attempt count = 1 | Exactly one execution effect; no duplicate storage operations | 0.01s | None |
| `kill-after-copy` | Failpoint paused after `DESTINATION_VERIFIED`, then worker killed via SIGKILL | Startup quarantined job to `RECOVERY_REQUIRED`; operator recovery reused verified destination and completed archive | Last verified copy never deleted; active deleted only after destination verified; final state `ARCHIVED` | 7.12s | Controlled operator recovery with worker-stopped and requests-settled attestations |
| `kill-after-delete` | Failpoint paused after `SOURCE_DELETED`, then worker killed via SIGKILL | Startup quarantined job to `RECOVERY_REQUIRED`; recovery verified destination, found delete intent, completed archive | Surviving archive copy preserved; missing source accepted due to authorized delete intent; final state `ARCHIVED` | 6.85s | Controlled operator recovery verifying surviving archive copy |
| `corrupt-destination` | Mismatched bytes planted at archive key before execution | Worker detected checksum mismatch during destination inspection; job settled as `FAILED` (`DESTINATION_CONFLICT`) | Source untouched; object returned to `ACTIVE`; active download still returns valid bytes | 0.53s | None |

### Pickup Latency and Database Load (Phase 4 Evidence)

Sequential 1 MiB archive jobs evaluated across two polling intervals, comparing Pub/Sub hints against polling only:

| Setting | Pickup p50 | Pickup p95 | Max Pickup | Idle DB Transactions/min |
|---|---|---|---|---|
| Hints + polling, 2 s poll interval | 0.032 s | 0.057 s | 0.106 s | 228 |
| Polling only (Redis stopped), 2 s poll interval | 1.456 s | 1.741 s | 1.787 s | 229 |
| Hints + polling, 15 s poll interval | 0.028 s | 0.047 s | 0.066 s | 171 |
| Polling only (Redis stopped), 15 s poll interval | 14.444 s | 14.516 s | 14.524 s | 77 |

*Observations*: Pub/Sub wake-ups reduce p50 pickup latency from ~1.5 s (at 2 s poll) or ~14.4 s (at 15 s poll) down to ~30 ms, regardless of the polling interval. Polling alone provides bounded pickup latency capped by the poll interval during broker unavailability.

## Defects Found and Resolved

1. **MinIO Drive Space Threshold**: MinIO refused uploads with HTTP 507 Insufficient Storage when the root filesystem had < 5% available space (~3.1 GB). Pruned stale docker build cache and old Phase 1 volumes to restore healthy disk margins (> 13 GB).
2. **Container Output Parsing in Verification Scripts**: `docker compose run` output included container entrypoint diagnostic messages (`Waiting for dependencies... \n database ready`) preceding JSON output. Added JSON delimiter parsing (`extract_json`) in `scripts/verify_lifecycle.py`.
3. **Failpoint Bypass During Recovery**: Failpoint pauses needed an explicit `not self.recovery` check so that operator-attested recovery resumes to completion without re-triggering the test pause.
4. **Anonymous Storage Verification**: Confirmed that direct HTTP GET requests to MinIO object paths without AWS signature headers are rejected with 403 Forbidden.
5. **Pre-issued Download URL Stale State**: Demonstrated that pre-issued presigned download URLs return 404 once the worker deletes the active copy upon archival, confirming the documented design boundary.

## Remaining Limits

- **Local MinIO Deployment**: Evaluated against local S3-compatible MinIO, not Amazon S3 with multi-region replication or Glacier retrieval classes.
- **Single-Executor Model**: Designed for concurrency 1 with PostgreSQL session advisory locks. Distributed fencing and split-brain recovery across multiple competing workers are deferred.
- **Reconciliation and Staging Cleanup**: Periodic orphan reconciliation, drift detection for out-of-band bucket mutations, and expired staging cleanup belong to Milestone 3.
- **Download URL Expiration**: A presigned download URL issued while active becomes unusable once archival completes and deletes the active object. Applications must request a fresh download URL or check lifecycle status.
- **Admissions and Identity**: The API operates in an isolated network without tenant authentication or IAM RBAC.
