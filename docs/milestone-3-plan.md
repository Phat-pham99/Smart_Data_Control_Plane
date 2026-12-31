# Milestone 3: Reconciliation, Safe Recovery, Metrics, and Failure-Matrix Plan

## Goal

Close the loop between catalog intent, asynchronous execution state, and actual S3-compatible object bytes:

```text
catalog + job state <--bounded passes--> staging / active / archive storage
        |
        +--> persisted findings (open -> repaired / resolved, history retained)
        +--> safe evidence-backed repairs & bounded staging maintenance
        +--> JSON operational metrics (/metrics) & reproducible failure-matrix demo
```

**The control plane decides. Object storage executes. The reconciler verifies.**

This milestone does not claim distributed multi-worker fencing, production Amazon S3 readiness, automatic destructive repair of ambiguous bytes, or performance benchmarking (Milestone 4).

## Decisions

Confirmed before implementation:

| Topic | Decision |
|---|---|
| Delivery cadence | Phased branches modeled on Milestone 2: Phase 1 (schema, read-only reconciler passes, CLI, read-only Findings API, dedicated reconciler MinIO identity), Phase 2 (evidence-backed repairs, bounded staging cleanup, JSON `/metrics`), and Phase 3 (scripted failure-matrix demonstration and `docs/milestone-3.md`). |
| Interfaces | Read-only HTTP inspection (`GET /v1/findings` with cursor pagination/filters and `GET /v1/findings/{finding_id}`) plus `GET /metrics`; reconciliation execution, repairs, and staging cleanup remain bounded CLI commands (`python -m app.reconcile ...`). |
| Storage permissions & staging cleanup | Dedicated `lifecycle-reconciler` MinIO identity/policy (`docker/minio-reconciler-policy.json`): `ListBucket` and `GetObject` across staging/active/archive, `PutObject` on active/archive for authorized verified repairs, and `DeleteObject` on `lifecycle-staging/uploads/*` only. Neither the API, worker, nor reconciler can delete from `lifecycle-archive`, and the reconciler cannot delete from `lifecycle-dev`. |
| Metrics (`GET /metrics`) | Structured JSON summary derived from authoritative PostgreSQL state/aggregates and bounded in-process counters/timings, without object-ID cardinality labels or external metrics infrastructure. |

## Phase 1: Schema, Bounded Reconciler Passes, and Read-Only Findings API (`feature/m3-p1-reconciler`)

### 1a. Lifecycle states, finding taxonomy, and migration

Extend `LifecycleState` in `app/enums.py` with `MISSING` and `DRIFTED`:

- `MISSING`: expected serving copy is absent in storage (`observed_storage_class = "UNKNOWN"`).
- `DRIFTED`: expected serving copy is present in storage but fails size or streamed SHA-256 verification (`observed_storage_class = "UNKNOWN"`).
- Transitions to `MISSING` or `DRIFTED` immediately block presigned download issuance (`GET /v1/objects/{id}/download` requires `ACTIVE` + `observed_storage_class == "ACTIVE"`) and prevent unsafe archive/restore admission. Returning to `ACTIVE` or `ARCHIVED` requires streamed byte verification and an audit record.
- Objects with an in-flight `RECOVERY_REQUIRED` job keep their queued/moving lifecycle state (`ARCHIVE_REQUESTED`, `ARCHIVING`, `RESTORE_REQUESTED`, `RESTORING`) so operator-attested controlled recovery (`app.tasks.lifecycle recover`) can resume the bound job without state-mismatch rejection.

Add `FindingType`, `FindingSeverity`, and `FindingStatus` enums:

| `FindingType` | Condition | Default Severity |
|---|---|---|
| `MISSING_ACTIVE_COPY` | Expected active serving copy is absent | `HIGH` if verified archive alternative exists, else `CRITICAL` |
| `MISSING_ARCHIVE_COPY` | Expected archive serving copy or retained archive replica is absent | `CRITICAL` if serving archive is absent without verified active alternative, else `HIGH` |
| `CORRUPT_ACTIVE_COPY` | Active copy fails size or streamed SHA-256 verification | `HIGH` if verified archive alternative exists, else `CRITICAL` |
| `CORRUPT_ARCHIVE_COPY` | Archive copy (serving, retained, or failed-job destination) fails verification | `CRITICAL` if serving archive has no verified active alternative, else `HIGH` |
| `UNEXPECTED_REPLICA` | Extra copy exists when not authorized by `archive_copy_retained=true` or an active job | `WARNING` |
| `UNFINALIZED_UPLOAD` | `INGESTING` (or pre-verification `FAILED`) object older than upload grace period | `WARNING` |
| `STALE_STAGING_UPLOAD` | Staging object remains after verified ingestion + grace window | `INFO` |
| `STUCK_OPERATION` | Unowned `RUNNING` job (quarantined to `RECOVERY_REQUIRED`), `RECOVERY_REQUIRED` job, or overdue `PENDING`/`RETRY_SCHEDULED` job | `HIGH` (`UNCERTAIN_OWNERSHIP`) or `WARNING` (`PENDING_DELIVERY`) |
| `ORPHAN_STORAGE_OBJECT` | Storage key in staging/active/archive older than grace period with no catalog or job binding | `WARNING` |

Add migration `alembic/versions/0004_reconciliation_findings.py` creating `reconciliation_findings`:

- `id` (UUID PK), `dedupe_key` (SHA-256 of canonical finding identity), `finding_type`, `severity`, `status` (`OPEN` / `RESOLVED`).
- Nullable `object_id` (`objects.id` `ON DELETE SET NULL`), `job_id` (`jobs.id` `ON DELETE SET NULL`), `bucket`, `storage_key`.
- `evidence` (JSONB), `first_seen_at`, `last_seen_at`, `seen_count` (`>= 1`).
- `resolved_at`, `resolution`, `repair_action`, `repair_job_id` (`jobs.id` `ON DELETE SET NULL`), `details` (JSONB).
- Partial unique index `ux_findings_open_dedupe` on `(dedupe_key) WHERE status = 'OPEN'` so repeated passes update `last_seen_at` and `seen_count` idempotently while resolved/repaired findings remain permanently inspectable in history.
- Deterministic cursor and filter indexes (`ix_findings_cursor`, `ix_findings_lookup`, `ix_findings_object_id`).
- Safe downgrade preflight refusing destructive rollback if rows use `MISSING` or `DRIFTED`.

### 1b. Scoped reconciler storage credentials

Add `docker/minio-reconciler-policy.json`, initialize `MINIO_RECONCILER_USER` in `docker/minio-init.sh`, and add an opt-in `reconciler` service (`profiles: ["ops"]`) in `docker-compose.yml`. `get_reconciler_storage()` fails closed if credentials are missing or shared with `lifecycle-app` or `lifecycle-worker`.

### 1c. Bounded, resumable reconciliation passes (`app/reconcile.py`)

Reconcile catalog rows, nonterminal operations, and bucket listings in separate bounded passes with closed database transactions during storage I/O:

1. **Catalog pass (`reconcile_catalog_batch`)**:
   - Keyset scan over `StorageObject` ordered by `(created_at, id)` with `limit` and optional cursor.
   - Acquires per-object `object_lock(..., wait_seconds=0)`; skips `ObjectBusy` objects so active worker transfers and upload finalizations never race inspection.
   - Stream-verifies expected copies (or HEAD-inspects when `--metadata-only` is explicitly requested), distinguishes valid `archive_copy_retained=true` replicas from `UNEXPECTED_REPLICA`, inspects failed-job destination bindings for `CORRUPT_ARCHIVE_COPY` (`DESTINATION_CONFLICT`), flags `UNFINALIZED_UPLOAD` and `STALE_STAGING_UPLOAD` past `reconcile_grace_seconds`, updates `MISSING`/`DRIFTED` observed state with `AuditEvent` records, and auto-resolves (`OBSERVED_CLEAR`) open object findings that are now verified clean.
2. **Operations pass (`reconcile_jobs_batch`)**:
   - Scans nonterminal jobs in bounded order `(created_at, id)`.
   - Unowned `RUNNING` jobs (whose object advisory lock is free) are quarantined to `RECOVERY_REQUIRED` (`WORKER_INTERRUPTED`) and recorded as `STUCK_OPERATION` with `classification="UNCERTAIN_OWNERSHIP"`.
   - Existing `RECOVERY_REQUIRED` jobs record/update `STUCK_OPERATION` (`UNCERTAIN_OWNERSHIP`); overdue `PENDING`/`RETRY_SCHEDULED` jobs past `reconcile_stuck_seconds` record `STUCK_OPERATION` (`PENDING_DELIVERY`).
   - Resolves open `STUCK_OPERATION` findings once their jobs settle or resume cleanly.
3. **Storage listing pass (`reconcile_storage_batch`)**:
   - Bounded `list_objects_v2` pass (`MaxKeys`, `ContinuationToken`) per bucket (`staging`, `active`, `archive`).
   - Batches catalog and job locator lookups; never parses UUIDs from object keys to guess ownership.
   - Keys older than `reconcile_grace_seconds` with no catalog or job binding produce `ORPHAN_STORAGE_OBJECT` findings; previously open orphan findings whose keys were removed or registered are marked `RESOLVED`.

### 1d. CLI and Read-Only Findings API

- CLI:
  - `python -m app.reconcile run [--pass {all,catalog,jobs,storage}] [--bucket {staging,active,archive}] [--batch-size N] [--max-batches N] [--catalog-cursor C] [--storage-token T] [--grace-seconds S] [--stuck-seconds S] [--at ISO] [--metadata-only] [--dry-run]`
  - `python -m app.reconcile findings [--status OPEN|RESOLVED] [--type TYPE] [--severity SEV] [--object-id UUID] [--limit N]`
- HTTP:
  - `GET /v1/findings` (filters: `status`, `finding_type`, `severity`, `object_id`, `job_id`, `bucket`; cursor pagination ordered by `(first_seen_at, id)`)
  - `GET /v1/findings/{finding_id}`

### Phase 1 Exit Gate

- Migration upgrade, downgrade to base, re-upgrade, offline `--sql`, and `alembic check` pass with zero drift.
- Unit tests cover enum transitions, dedupe/resolution semantics, grace-period handling, retained-copy vs unexpected-replica classification, stuck-operation classification, API pagination/filtering, and CLI output.
- Real PostgreSQL + MinIO integration tests verify least-privilege `lifecycle-reconciler` permissions (including denied active/archive deletion and staging writes) and exercise missing/corrupt active & archive copies, retained archive copy non-drift, unexpected replicas, destination-conflict residue, unfinalized uploads, stale staging uploads, orphan storage objects, and stuck operations.

## Phase 2: Evidence-Backed Repairs, Staging Cleanup, and Operational Metrics (`feature/m3-p2-repairs-metrics`)

### 2a. Safe bounded repairs (`python -m app.reconcile repair`)

Repair only unambiguous, catalog-authorized cases under `object_lock`:

- **Outbox republication**: re-queue/publish unpublished `OutboxEvent` rows whose job is still `PENDING`.
- **Unfinalized upload completion**: for `UNFINALIZED_UPLOAD` where `StorageObject` binds exact `(size_bytes, checksum_sha256)`:
  - if active bytes already stream-verify, complete catalog state (`ACTIVE`, `observed_storage_class="ACTIVE"`, `ingestion_verified_at`) and resolve finding (`REPAIRED_FINALIZE`);
  - else if staging bytes stream-verify, promote staging -> active, stream-verify active, complete catalog state, and resolve finding (`REPAIRED_PROMOTE`).
- **Authorized missing-copy restoration**:
  - if `MISSING_ACTIVE_COPY` has `desired_storage_class == "ACTIVE"` and a stream-verified archive copy bound to `(archive_bucket, archive_key)` with matching immutable `size_bytes` and `checksum_sha256`, conditionally copy archive -> active, stream-verify active, restore `ACTIVE` + `observed_storage_class="ACTIVE"` + `archive_copy_retained=true`, write audit evidence, and resolve finding (`REPAIRED_FROM_ARCHIVE`);
  - if `MISSING_ARCHIVE_COPY` on a retained replica (`ACTIVE`, `archive_copy_retained=true`) or `ARCHIVED` object has a stream-verified active copy matching immutable `size_bytes` and `checksum_sha256` and catalog intent authorizes archive presence, copy active -> archive, stream-verify archive, update catalog state, write audit evidence, and resolve finding (`REPAIRED_FROM_ACTIVE`).
- **Refused / manual-only cases**: corrupt bytes (`CORRUPT_ACTIVE_COPY`, `CORRUPT_ARCHIVE_COPY`), `ORPHAN_STORAGE_OBJECT`, missing copies with no verified alternative, and `RECOVERY_REQUIRED` jobs (which still require `app.tasks.lifecycle recover` with operator attestations) are never destructively repaired or auto-deleted. Resolved findings remain visible with `repair_action` and `resolved_at`.

### 2b. Bounded staging maintenance (`python -m app.reconcile clean-staging`)

- Delete staging objects (`lifecycle-staging/uploads/*`) only when:
  1. Linked `StorageObject` has `ingestion_verified_at <= now - grace_seconds` and active/archive serving bytes exist (`STALE_STAGING_UPLOAD`), or
  2. Unfinalized/orphan staging upload is older than explicit `--abandoned-after-seconds` retention (default e.g. 86400s = 24h) and has no verified staging match awaiting promotion.
- Record audit/finding resolution (`STAGING_CLEANED`) and byte/object counts. Never touch `lifecycle-dev` or `lifecycle-archive`.

### 2c. Operational JSON metrics (`GET /metrics`)

Expose a low-cardinality JSON summary combining live PostgreSQL aggregates and in-process request/execution counters:

- `ingestion`: initiated, verified, failed counts and total verified bytes.
- `jobs`: counts by `(job_type, status)`, retry-scheduled/attempt totals, `RECOVERY_REQUIRED` count, and job duration summary (`p50_seconds`, `p95_seconds`, `max_seconds` over completed jobs).
- `verification`: integrity failure counts by class (`CHECKSUM_MISMATCH`, `SIZE_MISMATCH`, `SOURCE_INTEGRITY`, `DESTINATION_CONFLICT`).
- `outbox`: pending count, exhausted count (`publish_attempts >= max`), and `oldest_pending_age_seconds` lag.
- `reconciliation`: open and resolved finding counts by `(finding_type, severity)` and repaired/cleaned totals by `resolution`.
- `http`: in-process request counts by route template and status class (no raw UUID path labels).

## Phase 3: Full Failure-Matrix Demonstration and Evidence (`feature/m3-p3-evidence`)

- Add `scripts/verify_reconciliation.py` exercising the complete Milestone 3 failure matrix end-to-end against the isolated Compose stack, cleaning up only synthetic run-prefixed resources.
- Run all local gates (Ruff, unit suite, destructive migration cycle + `alembic check`, full integration suite >= 75% coverage, `pip-audit`, containerized `verify_lifecycle.py` + `verify_reconciliation.py`).
- Record environment, commands, timings, invariants, outcomes, manual recovery steps, and remaining limits in `docs/milestone-3.md`, and update `README.md` and `PLAN.md` status tables.
