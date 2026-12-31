from __future__ import annotations

import argparse
import base64
import hashlib
import json
import logging
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select, tuple_
from sqlalchemy.exc import IntegrityError as DatabaseConflict
from sqlalchemy.orm import Session

from app.config import get_settings
from app.db.session import SessionLocal, get_db
from app.enums import (
    NONTERMINAL_JOB_STATUSES,
    FindingSeverity,
    FindingStatus,
    FindingType,
    JobStatus,
    JobType,
    LifecycleState,
    can_transition,
)
from app.models import AuditEvent, Job, JobAttempt, ReconciliationFinding, StorageObject
from app.ownership import ObjectBusy, OwnershipLost, object_lock
from app.schemas import FindingPage, FindingView
from app.storage import IntegrityError, get_reconciler_storage

router = APIRouter(prefix="/v1", tags=["reconciliation"])
logger = logging.getLogger(__name__)
Database = Annotated[Session, Depends(get_db)]
Clock = Callable[[], datetime]
BucketRole = Literal["staging", "active", "archive"]
BUCKET_ROLES: tuple[BucketRole, ...] = ("staging", "active", "archive")


def utcnow() -> datetime:
    return datetime.now(UTC)


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware")
    return value.astimezone(UTC)


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _log(event: str, level: int = logging.INFO, **fields: Any) -> None:
    logger.log(
        level,
        json.dumps(
            {"timestamp": utcnow().isoformat(), "service": "reconciler", "event": event, **fields},
            default=str,
        ),
    )


def encode_cursor(timestamp: datetime, item_id: uuid.UUID) -> str:
    payload = [_as_utc(timestamp).isoformat(), str(item_id)]
    return base64.urlsafe_b64encode(json.dumps(payload).encode()).decode()


def decode_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    try:
        raw_ts, raw_id = json.loads(base64.b64decode(cursor, altchars=b"-_", validate=True))
        parsed_ts = datetime.fromisoformat(raw_ts)
        if parsed_ts.tzinfo is None or parsed_ts.utcoffset() is None:
            raise ValueError("Timezone required")
        return parsed_ts, uuid.UUID(raw_id)
    except (ValueError, TypeError, UnicodeDecodeError) as error:
        raise ValueError("Invalid cursor") from error


def finding_dedupe_key(
    finding_type: FindingType,
    *,
    object_id: uuid.UUID | None = None,
    job_id: uuid.UUID | None = None,
    bucket: str | None = None,
    storage_key: str | None = None,
) -> str:
    bound_job = str(job_id) if finding_type == FindingType.STUCK_OPERATION and job_id else ""
    parts = [
        finding_type.value,
        str(object_id) if object_id else "",
        bound_job,
        bucket or "",
        storage_key or "",
    ]
    return hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class FindingSpec:
    finding_type: FindingType
    severity: FindingSeverity
    evidence: dict[str, Any]
    object_id: uuid.UUID | None = None
    job_id: uuid.UUID | None = None
    bucket: str | None = None
    storage_key: str | None = None

    @property
    def dedupe_key(self) -> str:
        return finding_dedupe_key(
            self.finding_type,
            object_id=self.object_id,
            job_id=self.job_id,
            bucket=self.bucket,
            storage_key=self.storage_key,
        )


@dataclass(frozen=True)
class CopyCheck:
    present: bool
    verified: bool
    observed_size: int | None = None
    etag: str | None = None
    integrity_error: str | None = None


def _inspect_copy(
    storage: Any,
    bucket: str | None,
    key: str | None,
    expected_size: int | None,
    expected_sha256: str | None,
    verify_bytes: bool,
) -> CopyCheck:
    if not bucket or not key:
        return CopyCheck(present=False, verified=False)
    meta = storage.inspect(bucket, key)
    if meta is None:
        return CopyCheck(present=False, verified=False)
    observed_size = meta["size"]
    etag = meta["etag"]
    if expected_size is not None and observed_size != expected_size:
        return CopyCheck(
            present=True,
            verified=False,
            observed_size=observed_size,
            etag=etag,
            integrity_error="SIZE_MISMATCH",
        )
    if not verify_bytes or expected_size is None or expected_sha256 is None:
        return CopyCheck(present=True, verified=True, observed_size=observed_size, etag=etag)
    try:
        verified_etag = storage.verify(bucket, key, expected_size, expected_sha256)
    except IntegrityError as error:
        return CopyCheck(
            present=True,
            verified=False,
            observed_size=observed_size,
            etag=etag,
            integrity_error=str(error),
        )
    return CopyCheck(present=True, verified=True, observed_size=observed_size, etag=verified_etag)


def _upsert_finding(
    db: Session,
    spec: FindingSpec,
    now: datetime,
    dry_run: bool,
) -> Literal["opened", "updated"]:
    dedupe = spec.dedupe_key
    existing = db.scalar(
        select(ReconciliationFinding).where(
            ReconciliationFinding.dedupe_key == dedupe,
            ReconciliationFinding.status == FindingStatus.OPEN,
        )
    )
    if existing is not None:
        if not dry_run:
            existing.severity = spec.severity
            existing.evidence = spec.evidence
            existing.job_id = spec.job_id
            existing.bucket = spec.bucket
            existing.storage_key = spec.storage_key
            existing.last_seen_at = now
            existing.seen_count += 1
        return "updated"
    if dry_run:
        return "opened"
    finding = ReconciliationFinding(
        id=uuid.uuid4(),
        dedupe_key=dedupe,
        finding_type=spec.finding_type,
        severity=spec.severity,
        status=FindingStatus.OPEN,
        object_id=spec.object_id,
        job_id=spec.job_id,
        bucket=spec.bucket,
        storage_key=spec.storage_key,
        evidence=spec.evidence,
        first_seen_at=now,
        last_seen_at=now,
        seen_count=1,
    )
    try:
        with db.begin_nested():
            db.add(finding)
            db.flush()
    except DatabaseConflict:
        existing = db.scalar(
            select(ReconciliationFinding).where(
                ReconciliationFinding.dedupe_key == dedupe,
                ReconciliationFinding.status == FindingStatus.OPEN,
            )
        )
        if existing is None:  # pragma: no cover - defensive race fallback
            raise
        existing.severity = spec.severity
        existing.evidence = spec.evidence
        existing.job_id = spec.job_id
        existing.last_seen_at = now
        existing.seen_count += 1
        return "updated"
    _log(
        "finding_opened",
        finding_id=finding.id,
        finding_type=spec.finding_type.value,
        severity=spec.severity.value,
        object_id=spec.object_id,
        job_id=spec.job_id,
    )
    return "opened"


def _resolve_finding(
    finding: ReconciliationFinding,
    now: datetime,
    resolution: str,
    dry_run: bool,
    details: dict[str, Any] | None = None,
) -> None:
    if dry_run:
        return
    finding.status = FindingStatus.RESOLVED
    finding.resolved_at = now
    finding.resolution = resolution
    if details is not None:
        finding.details = details
    _log(
        "finding_resolved",
        finding_id=finding.id,
        finding_type=finding.finding_type.value,
        object_id=finding.object_id,
        resolution=resolution,
    )


def _transition_object(
    db: Session,
    obj: StorageObject,
    target_state: LifecycleState,
    observed_class: str,
    event_type: str,
    details: dict[str, Any],
) -> bool:
    previous = obj.lifecycle_state
    state_changed = previous != target_state and can_transition(previous, target_state)
    observed_changed = obj.observed_storage_class != observed_class
    if not state_changed and not observed_changed:
        return False
    if state_changed:
        obj.lifecycle_state = target_state
    obj.observed_storage_class = observed_class
    db.add(
        AuditEvent(
            object_id=obj.id,
            previous_state=previous,
            new_state=obj.lifecycle_state,
            reason=event_type,
            event_type=event_type,
            actor_kind="RECONCILER",
            details=details,
        )
    )
    return True


def _quarantine_unowned_running_job(
    db: Session, job: Job, obj: StorageObject, now: datetime
) -> None:
    job.status = JobStatus.RECOVERY_REQUIRED
    job.error_class = "WORKER_INTERRUPTED"
    job.error_message = "Reconciler quarantined RUNNING job with no active advisory lock"
    for attempt in db.scalars(
        select(JobAttempt).where(JobAttempt.job_id == job.id, JobAttempt.finished_at.is_(None))
    ):
        attempt.finished_at = now
        attempt.error_class = attempt.error_class or "WORKER_INTERRUPTED"
    db.add(
        AuditEvent(
            object_id=obj.id,
            job_id=job.id,
            previous_state=obj.lifecycle_state,
            new_state=obj.lifecycle_state,
            reason="JOB_RECOVERY_REQUIRED",
            event_type="JOB_RECOVERY_REQUIRED",
            actor_kind="RECONCILER",
            details={"error": "WORKER_INTERRUPTED"},
        )
    )
    _log("job_quarantined", job_id=job.id, object_id=obj.id)


def _evaluate_steady_object(
    obj_data: dict[str, Any],
    active_check: CopyCheck,
    archive_check: CopyCheck,
    archive_locator: tuple[str | None, str | None],
    archive_job_id: uuid.UUID | None,
) -> tuple[list[FindingSpec], tuple[LifecycleState, str, str, dict[str, Any]] | None]:
    """Classify steady/exceptional verified objects without touching storage."""

    specs: list[FindingSpec] = []
    transition: tuple[LifecycleState, str, str, dict[str, Any]] | None = None
    object_id: uuid.UUID = obj_data["id"]
    state: LifecycleState = obj_data["lifecycle_state"]
    desired: str = obj_data["desired_storage_class"]
    retained: bool = obj_data["archive_copy_retained"]
    archive_bucket, archive_key = archive_locator

    expect_archive_serving = state == LifecycleState.ARCHIVED or (
        state in (LifecycleState.MISSING, LifecycleState.DRIFTED) and desired == "ARCHIVE"
    )

    if expect_archive_serving:
        if not archive_check.present:
            severity = FindingSeverity.HIGH if active_check.verified else FindingSeverity.CRITICAL
            specs.append(
                FindingSpec(
                    finding_type=FindingType.MISSING_ARCHIVE_COPY,
                    severity=severity,
                    object_id=object_id,
                    bucket=archive_bucket,
                    storage_key=archive_key,
                    evidence={
                        "expected_placement": "ARCHIVE",
                        "verified_alternative": active_check.verified,
                        "active_present": active_check.present,
                        "expected_size": obj_data["size_bytes"],
                        "expected_sha256": obj_data["checksum_sha256"],
                    },
                )
            )
            transition = (
                LifecycleState.MISSING,
                "UNKNOWN",
                "RECONCILIATION_MISSING",
                {"missing_location": "ARCHIVE", "verified_alternative": active_check.verified},
            )
        elif not archive_check.verified:
            severity = FindingSeverity.HIGH if active_check.verified else FindingSeverity.CRITICAL
            specs.append(
                FindingSpec(
                    finding_type=FindingType.CORRUPT_ARCHIVE_COPY,
                    severity=severity,
                    object_id=object_id,
                    bucket=archive_bucket,
                    storage_key=archive_key,
                    evidence={
                        "expected_placement": "ARCHIVE",
                        "integrity_error": archive_check.integrity_error,
                        "observed_size": archive_check.observed_size,
                        "verified_alternative": active_check.verified,
                        "expected_size": obj_data["size_bytes"],
                        "expected_sha256": obj_data["checksum_sha256"],
                    },
                )
            )
            transition = (
                LifecycleState.DRIFTED,
                "UNKNOWN",
                "RECONCILIATION_DRIFTED",
                {
                    "corrupt_location": "ARCHIVE",
                    "integrity_error": archive_check.integrity_error,
                },
            )
        else:
            if state in (LifecycleState.MISSING, LifecycleState.DRIFTED) or (
                obj_data["observed_storage_class"] != "ARCHIVE"
            ):
                transition = (
                    LifecycleState.ARCHIVED,
                    "ARCHIVE",
                    "RECONCILIATION_VERIFIED",
                    {"verified_location": "ARCHIVE"},
                )
            if active_check.present:
                specs.append(
                    FindingSpec(
                        finding_type=FindingType.UNEXPECTED_REPLICA,
                        severity=FindingSeverity.WARNING,
                        object_id=object_id,
                        bucket=obj_data["bucket"],
                        storage_key=obj_data["key"],
                        evidence={
                            "expected_placement": "ARCHIVE",
                            "extra_location": "ACTIVE",
                            "matches_expected_sha256": active_check.verified,
                            "integrity_error": active_check.integrity_error,
                        },
                    )
                )
        return specs, transition

    # Expected serving placement is ACTIVE.
    if not active_check.present:
        severity = FindingSeverity.HIGH if archive_check.verified else FindingSeverity.CRITICAL
        specs.append(
            FindingSpec(
                finding_type=FindingType.MISSING_ACTIVE_COPY,
                severity=severity,
                object_id=object_id,
                bucket=obj_data["bucket"],
                storage_key=obj_data["key"],
                evidence={
                    "expected_placement": "ACTIVE",
                    "verified_alternative": archive_check.verified,
                    "archive_copy_retained": retained,
                    "expected_size": obj_data["size_bytes"],
                    "expected_sha256": obj_data["checksum_sha256"],
                },
            )
        )
        transition = (
            LifecycleState.MISSING,
            "UNKNOWN",
            "RECONCILIATION_MISSING",
            {"missing_location": "ACTIVE", "verified_alternative": archive_check.verified},
        )
    elif not active_check.verified:
        severity = FindingSeverity.HIGH if archive_check.verified else FindingSeverity.CRITICAL
        specs.append(
            FindingSpec(
                finding_type=FindingType.CORRUPT_ACTIVE_COPY,
                severity=severity,
                object_id=object_id,
                bucket=obj_data["bucket"],
                storage_key=obj_data["key"],
                evidence={
                    "expected_placement": "ACTIVE",
                    "integrity_error": active_check.integrity_error,
                    "observed_size": active_check.observed_size,
                    "verified_alternative": archive_check.verified,
                    "expected_size": obj_data["size_bytes"],
                    "expected_sha256": obj_data["checksum_sha256"],
                },
            )
        )
        transition = (
            LifecycleState.DRIFTED,
            "UNKNOWN",
            "RECONCILIATION_DRIFTED",
            {"corrupt_location": "ACTIVE", "integrity_error": active_check.integrity_error},
        )
    else:
        if state in (LifecycleState.MISSING, LifecycleState.DRIFTED) or (
            state == LifecycleState.ACTIVE and obj_data["observed_storage_class"] != "ACTIVE"
        ):
            transition = (
                LifecycleState.ACTIVE,
                "ACTIVE",
                "RECONCILIATION_VERIFIED",
                {"verified_location": "ACTIVE"},
            )
        if retained:
            if not archive_check.present:
                specs.append(
                    FindingSpec(
                        finding_type=FindingType.MISSING_ARCHIVE_COPY,
                        severity=FindingSeverity.HIGH,
                        object_id=object_id,
                        bucket=archive_bucket,
                        storage_key=archive_key,
                        evidence={
                            "role": "RETAINED_REPLICA",
                            "serving_active_verified": True,
                            "expected_size": obj_data["size_bytes"],
                            "expected_sha256": obj_data["checksum_sha256"],
                        },
                    )
                )
            elif not archive_check.verified:
                specs.append(
                    FindingSpec(
                        finding_type=FindingType.CORRUPT_ARCHIVE_COPY,
                        severity=FindingSeverity.HIGH,
                        object_id=object_id,
                        bucket=archive_bucket,
                        storage_key=archive_key,
                        evidence={
                            "role": "RETAINED_REPLICA",
                            "serving_active_verified": True,
                            "integrity_error": archive_check.integrity_error,
                            "observed_size": archive_check.observed_size,
                        },
                    )
                )
        elif archive_check.present:
            if archive_check.verified:
                specs.append(
                    FindingSpec(
                        finding_type=FindingType.UNEXPECTED_REPLICA,
                        severity=FindingSeverity.WARNING,
                        object_id=object_id,
                        job_id=archive_job_id,
                        bucket=archive_bucket,
                        storage_key=archive_key,
                        evidence={
                            "expected_placement": "ACTIVE",
                            "extra_location": "ARCHIVE",
                            "matches_expected_sha256": True,
                        },
                    )
                )
            else:
                specs.append(
                    FindingSpec(
                        finding_type=FindingType.CORRUPT_ARCHIVE_COPY,
                        severity=FindingSeverity.HIGH,
                        object_id=object_id,
                        job_id=archive_job_id,
                        bucket=archive_bucket,
                        storage_key=archive_key,
                        evidence={
                            "expected_placement": "ACTIVE",
                            "reason": "CONFLICTING_DESTINATION",
                            "integrity_error": archive_check.integrity_error,
                            "observed_size": archive_check.observed_size,
                        },
                    )
                )

    return specs, transition


def _reconcile_one_object(
    db: Session,
    storage: Any,
    object_id: uuid.UUID,
    now: datetime,
    grace_seconds: int,
    verify_bytes: bool,
    dry_run: bool,
) -> dict[str, int]:
    counts = {
        "checked": 0,
        "opened": 0,
        "updated": 0,
        "resolved": 0,
        "quarantined": 0,
        "skipped_busy": 0,
    }
    try:
        with object_lock(db.get_bind(), object_id, wait_seconds=0) as lock:
            obj = db.get(StorageObject, object_id, populate_existing=True)
            if obj is None:
                db.commit()
                return counts
            active_job = db.scalar(
                select(Job).where(
                    Job.object_id == object_id, Job.status.in_(NONTERMINAL_JOB_STATUSES)
                )
            )
            latest_archive_job = db.scalar(
                select(Job)
                .where(
                    Job.object_id == object_id,
                    Job.job_type == JobType.ARCHIVE,
                    Job.destination_key.is_not(None),
                )
                .order_by(Job.created_at.desc(), Job.id.desc())
                .limit(1)
            )
            last_stage = None
            if active_job is not None:
                last_stage = db.scalar(
                    select(JobAttempt.stage)
                    .where(JobAttempt.job_id == active_job.id)
                    .order_by(JobAttempt.attempt_number.desc())
                    .limit(1)
                )
            snapshot = {
                "id": obj.id,
                "bucket": obj.bucket,
                "key": obj.key,
                "staging_bucket": obj.staging_bucket,
                "staging_key": obj.staging_key,
                "archive_bucket": obj.archive_bucket
                or (latest_archive_job.destination_bucket if latest_archive_job else None),
                "archive_key": obj.archive_key
                or (latest_archive_job.destination_key if latest_archive_job else None),
                "archive_copy_retained": obj.archive_copy_retained,
                "lifecycle_state": obj.lifecycle_state,
                "desired_storage_class": obj.desired_storage_class,
                "observed_storage_class": obj.observed_storage_class,
                "ingestion_verified_at": obj.ingestion_verified_at,
                "created_at": obj.created_at,
                "size_bytes": obj.size_bytes,
                "checksum_sha256": obj.checksum_sha256,
                "version": obj.version,
            }
            job_snapshot = (
                {
                    "id": active_job.id,
                    "job_type": active_job.job_type,
                    "status": active_job.status,
                    "source_bucket": active_job.source_bucket,
                    "source_key": active_job.source_key,
                    "destination_bucket": active_job.destination_bucket,
                    "destination_key": active_job.destination_key,
                    "expected_size": active_job.expected_size,
                    "expected_sha256": active_job.expected_sha256,
                    "error_class": active_job.error_class,
                    "last_stage": last_stage,
                }
                if active_job is not None
                else None
            )
            archive_job_id = latest_archive_job.id if latest_archive_job is not None else None
            db.commit()

            specs: list[FindingSpec] = []
            transition: tuple[LifecycleState, str, str, dict[str, Any]] | None = None
            quarantine_job_id: uuid.UUID | None = None
            within_upload_grace = False

            if job_snapshot is not None:
                if job_snapshot["status"] in (JobStatus.RUNNING, JobStatus.RECOVERY_REQUIRED):
                    src_present = (
                        storage.inspect(job_snapshot["source_bucket"], job_snapshot["source_key"])
                        is not None
                        if job_snapshot["source_bucket"] and job_snapshot["source_key"]
                        else False
                    )
                    dst_present = (
                        storage.inspect(
                            job_snapshot["destination_bucket"], job_snapshot["destination_key"]
                        )
                        is not None
                        if job_snapshot["destination_bucket"] and job_snapshot["destination_key"]
                        else False
                    )
                    if job_snapshot["status"] == JobStatus.RUNNING:
                        quarantine_job_id = job_snapshot["id"]
                    specs.append(
                        FindingSpec(
                            finding_type=FindingType.STUCK_OPERATION,
                            severity=FindingSeverity.HIGH,
                            object_id=object_id,
                            job_id=job_snapshot["id"],
                            evidence={
                                "classification": "UNCERTAIN_OWNERSHIP",
                                "job_type": job_snapshot["job_type"].value,
                                "status": JobStatus.RECOVERY_REQUIRED.value
                                if quarantine_job_id
                                else job_snapshot["status"].value,
                                "error_class": "WORKER_INTERRUPTED"
                                if quarantine_job_id
                                else job_snapshot["error_class"],
                                "last_stage": job_snapshot["last_stage"],
                                "source_present": src_present,
                                "destination_present": dst_present,
                            },
                        )
                    )
                else:
                    src_check = _inspect_copy(
                        storage,
                        job_snapshot["source_bucket"],
                        job_snapshot["source_key"],
                        job_snapshot["expected_size"],
                        job_snapshot["expected_sha256"],
                        verify_bytes,
                    )
                    is_archive = job_snapshot["job_type"] == JobType.ARCHIVE
                    if not src_check.present:
                        specs.append(
                            FindingSpec(
                                finding_type=(
                                    FindingType.MISSING_ACTIVE_COPY
                                    if is_archive
                                    else FindingType.MISSING_ARCHIVE_COPY
                                ),
                                severity=FindingSeverity.CRITICAL,
                                object_id=object_id,
                                job_id=job_snapshot["id"],
                                bucket=job_snapshot["source_bucket"],
                                storage_key=job_snapshot["source_key"],
                                evidence={
                                    "queued_job_type": job_snapshot["job_type"].value,
                                    "expected_size": job_snapshot["expected_size"],
                                    "expected_sha256": job_snapshot["expected_sha256"],
                                },
                            )
                        )
                    elif not src_check.verified:
                        specs.append(
                            FindingSpec(
                                finding_type=(
                                    FindingType.CORRUPT_ACTIVE_COPY
                                    if is_archive
                                    else FindingType.CORRUPT_ARCHIVE_COPY
                                ),
                                severity=FindingSeverity.CRITICAL,
                                object_id=object_id,
                                job_id=job_snapshot["id"],
                                bucket=job_snapshot["source_bucket"],
                                storage_key=job_snapshot["source_key"],
                                evidence={
                                    "queued_job_type": job_snapshot["job_type"].value,
                                    "integrity_error": src_check.integrity_error,
                                    "observed_size": src_check.observed_size,
                                },
                            )
                        )
            elif snapshot["ingestion_verified_at"] is None:
                age = (now - _as_utc(snapshot["created_at"])).total_seconds()
                if age < grace_seconds:
                    within_upload_grace = True
                else:
                    active_check = _inspect_copy(
                        storage,
                        snapshot["bucket"],
                        snapshot["key"],
                        snapshot["size_bytes"],
                        snapshot["checksum_sha256"],
                        verify_bytes,
                    )
                    staging_check = _inspect_copy(
                        storage,
                        snapshot["staging_bucket"],
                        snapshot["staging_key"],
                        snapshot["size_bytes"],
                        snapshot["checksum_sha256"],
                        verify_bytes,
                    )
                    specs.append(
                        FindingSpec(
                            finding_type=FindingType.UNFINALIZED_UPLOAD,
                            severity=FindingSeverity.WARNING,
                            object_id=object_id,
                            bucket=snapshot["staging_bucket"] or snapshot["bucket"],
                            storage_key=snapshot["staging_key"] or snapshot["key"],
                            evidence={
                                "lifecycle_state": snapshot["lifecycle_state"].value,
                                "age_seconds": round(age, 2),
                                "active_present": active_check.present,
                                "active_verified": active_check.verified,
                                "staging_present": staging_check.present,
                                "staging_verified": staging_check.verified,
                                "staging_integrity_error": staging_check.integrity_error,
                                "repairable": bool(active_check.verified or staging_check.verified),
                            },
                        )
                    )
            else:
                active_check = _inspect_copy(
                    storage,
                    snapshot["bucket"],
                    snapshot["key"],
                    snapshot["size_bytes"],
                    snapshot["checksum_sha256"],
                    verify_bytes,
                )
                archive_locator = (snapshot["archive_bucket"], snapshot["archive_key"])
                archive_check = _inspect_copy(
                    storage,
                    archive_locator[0],
                    archive_locator[1],
                    snapshot["size_bytes"],
                    snapshot["checksum_sha256"],
                    verify_bytes,
                )
                specs, transition = _evaluate_steady_object(
                    snapshot,
                    active_check,
                    archive_check,
                    archive_locator,
                    archive_job_id,
                )
                verified_age = (now - _as_utc(snapshot["ingestion_verified_at"])).total_seconds()
                if (
                    verified_age >= grace_seconds
                    and snapshot["staging_bucket"]
                    and snapshot["staging_key"]
                    and storage.inspect(snapshot["staging_bucket"], snapshot["staging_key"])
                    is not None
                ):
                    specs.append(
                        FindingSpec(
                            finding_type=FindingType.STALE_STAGING_UPLOAD,
                            severity=FindingSeverity.INFO,
                            object_id=object_id,
                            bucket=snapshot["staging_bucket"],
                            storage_key=snapshot["staging_key"],
                            evidence={
                                "reason": "INGESTION_ALREADY_VERIFIED",
                                "verified_age_seconds": round(verified_age, 2),
                                "safe_to_delete": bool(
                                    active_check.verified or archive_check.verified
                                ),
                            },
                        )
                    )

            counts["checked"] = 1
            if within_upload_grace:
                return counts

            lock.verify()
            obj = db.get(StorageObject, object_id, populate_existing=True)
            if obj is None or obj.version != snapshot["version"]:
                db.rollback()
                counts["skipped_busy"] = 1
                counts["checked"] = 0
                return counts

            if quarantine_job_id is not None:
                running_job = db.get(Job, quarantine_job_id, populate_existing=True)
                if running_job is not None and running_job.status == JobStatus.RUNNING:
                    counts["quarantined"] += 1
                    if not dry_run:
                        _quarantine_unowned_running_job(db, running_job, obj, now)

            if transition is not None and not dry_run:
                _transition_object(db, obj, *transition)

            emitted_keys = {spec.dedupe_key for spec in specs}
            for spec in specs:
                outcome = _upsert_finding(db, spec, now, dry_run)
                counts[outcome] += 1

            open_findings = list(
                db.scalars(
                    select(ReconciliationFinding).where(
                        ReconciliationFinding.object_id == object_id,
                        ReconciliationFinding.status == FindingStatus.OPEN,
                        ReconciliationFinding.finding_type != FindingType.ORPHAN_STORAGE_OBJECT,
                    )
                )
            )
            for open_finding in open_findings:
                if (
                    open_finding.finding_type == FindingType.STUCK_OPERATION
                    and job_snapshot is not None
                    and job_snapshot["status"] in (JobStatus.PENDING, JobStatus.RETRY_SCHEDULED)
                ):
                    continue
                if open_finding.dedupe_key not in emitted_keys:
                    _resolve_finding(open_finding, now, "OBSERVED_CLEAR", dry_run)
                    counts["resolved"] += 1

            if not dry_run:
                db.commit()
            else:
                db.rollback()
    except ObjectBusy:
        db.rollback()
        counts["skipped_busy"] = 1
    except OwnershipLost:
        db.rollback()
        counts["skipped_busy"] = 1
    return counts


def reconcile_catalog_batch(
    storage: Any,
    limit: int | None = None,
    cursor: str | None = None,
    clock: Clock = utcnow,
    grace_seconds: int | None = None,
    verify_bytes: bool = True,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Run one bounded keyset pass over catalog rows and compare with storage."""

    settings = get_settings()
    now = _ensure_utc(clock())
    batch_size = limit or settings.reconcile_batch_size
    grace = settings.reconcile_grace_seconds if grace_seconds is None else grace_seconds

    with SessionLocal() as db:
        statement = select(StorageObject.created_at, StorageObject.id)
        if cursor:
            cursor_ts, cursor_id = decode_cursor(cursor)
            statement = statement.where(
                tuple_(StorageObject.created_at, StorageObject.id) > tuple_(cursor_ts, cursor_id)
            )
        rows = list(
            db.execute(
                statement.order_by(StorageObject.created_at, StorageObject.id).limit(batch_size + 1)
            ).all()
        )
        db.commit()

    has_more = len(rows) > batch_size
    page = rows[:batch_size]
    next_cursor = encode_cursor(page[-1][0], page[-1][1]) if has_more and page else None

    totals = {
        "checked": 0,
        "opened": 0,
        "updated": 0,
        "resolved": 0,
        "quarantined": 0,
        "skipped_busy": 0,
    }
    with SessionLocal() as db:
        for _, object_id in page:
            delta = _reconcile_one_object(db, storage, object_id, now, grace, verify_bytes, dry_run)
            for key, value in delta.items():
                totals[key] += value
    return {**totals, "next_cursor": next_cursor}


def reconcile_jobs_batch(
    limit: int | None = None,
    cursor: str | None = None,
    clock: Clock = utcnow,
    stuck_seconds: int | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Scan nonterminal jobs for unowned RUNNING, RECOVERY_REQUIRED, or overdue work."""

    settings = get_settings()
    now = _ensure_utc(clock())
    batch_size = limit or settings.reconcile_batch_size
    threshold = settings.reconcile_stuck_seconds if stuck_seconds is None else stuck_seconds

    with SessionLocal() as db:
        statement = select(Job.created_at, Job.id).where(Job.status.in_(NONTERMINAL_JOB_STATUSES))
        if cursor:
            cursor_ts, cursor_id = decode_cursor(cursor)
            statement = statement.where(
                tuple_(Job.created_at, Job.id) > tuple_(cursor_ts, cursor_id)
            )
        rows = list(
            db.execute(statement.order_by(Job.created_at, Job.id).limit(batch_size + 1)).all()
        )
        db.commit()

    has_more = len(rows) > batch_size
    page = rows[:batch_size]
    next_cursor = encode_cursor(page[-1][0], page[-1][1]) if has_more and page else None

    totals = {
        "checked": 0,
        "opened": 0,
        "updated": 0,
        "resolved": 0,
        "quarantined": 0,
        "skipped_busy": 0,
    }
    with SessionLocal() as db:
        for _, job_id in page:
            job = db.get(Job, job_id, populate_existing=True)
            if job is None or job.object_id is None:
                db.commit()
                continue
            object_id = job.object_id
            db.commit()

            try:
                with object_lock(db.get_bind(), object_id, wait_seconds=0) as lock:
                    job = db.get(Job, job_id, populate_existing=True)
                    if job is None or job.object_id is None:
                        db.commit()
                        continue
                    obj = db.get(StorageObject, job.object_id, populate_existing=True)
                    last_stage = db.scalar(
                        select(JobAttempt.stage)
                        .where(JobAttempt.job_id == job.id)
                        .order_by(JobAttempt.attempt_number.desc())
                        .limit(1)
                    )
                    counts_checked = True
                    spec: FindingSpec | None = None

                    if job.status == JobStatus.RUNNING and obj is not None:
                        lock.verify()
                        totals["quarantined"] += 1
                        if not dry_run:
                            _quarantine_unowned_running_job(db, job, obj, now)
                        spec = FindingSpec(
                            finding_type=FindingType.STUCK_OPERATION,
                            severity=FindingSeverity.HIGH,
                            object_id=job.object_id,
                            job_id=job.id,
                            evidence={
                                "classification": "UNCERTAIN_OWNERSHIP",
                                "job_type": job.job_type.value,
                                "status": JobStatus.RECOVERY_REQUIRED.value,
                                "error_class": "WORKER_INTERRUPTED",
                                "last_stage": last_stage,
                            },
                        )
                    elif job.status == JobStatus.RECOVERY_REQUIRED:
                        spec = FindingSpec(
                            finding_type=FindingType.STUCK_OPERATION,
                            severity=FindingSeverity.HIGH,
                            object_id=job.object_id,
                            job_id=job.id,
                            evidence={
                                "classification": "UNCERTAIN_OWNERSHIP",
                                "job_type": job.job_type.value,
                                "status": job.status.value,
                                "error_class": job.error_class,
                                "last_stage": last_stage,
                            },
                        )
                    elif job.status in (JobStatus.PENDING, JobStatus.RETRY_SCHEDULED):
                        due_at = _as_utc(job.next_attempt_at or job.created_at)
                        overdue = (now - due_at).total_seconds()
                        if overdue >= threshold:
                            spec = FindingSpec(
                                finding_type=FindingType.STUCK_OPERATION,
                                severity=FindingSeverity.WARNING,
                                object_id=job.object_id,
                                job_id=job.id,
                                evidence={
                                    "classification": "PENDING_DELIVERY",
                                    "job_type": job.job_type.value,
                                    "status": job.status.value,
                                    "overdue_seconds": round(overdue, 2),
                                    "attempt_count": job.attempt_count,
                                },
                            )

                    if counts_checked:
                        totals["checked"] += 1
                    if spec is not None:
                        outcome = _upsert_finding(db, spec, now, dry_run)
                        totals[outcome] += 1
                    else:
                        existing = db.scalar(
                            select(ReconciliationFinding).where(
                                ReconciliationFinding.job_id == job.id,
                                ReconciliationFinding.finding_type == FindingType.STUCK_OPERATION,
                                ReconciliationFinding.status == FindingStatus.OPEN,
                            )
                        )
                        if existing is not None:
                            _resolve_finding(existing, now, "OBSERVED_CLEAR", dry_run)
                            totals["resolved"] += 1

                    if not dry_run:
                        db.commit()
                    else:
                        db.rollback()
            except (ObjectBusy, OwnershipLost):
                db.rollback()
                totals["skipped_busy"] += 1

        if next_cursor is None:
            open_stuck = list(
                db.scalars(
                    select(ReconciliationFinding)
                    .where(
                        ReconciliationFinding.finding_type == FindingType.STUCK_OPERATION,
                        ReconciliationFinding.status == FindingStatus.OPEN,
                    )
                    .order_by(ReconciliationFinding.last_seen_at.asc())
                    .limit(max(batch_size, 200))
                )
            )
            for finding in open_stuck:
                linked = db.get(Job, finding.job_id) if finding.job_id else None
                if linked is None or linked.status not in NONTERMINAL_JOB_STATUSES:
                    _resolve_finding(finding, now, "OBSERVED_CLEAR", dry_run)
                    totals["resolved"] += 1
            if not dry_run:
                db.commit()
            else:
                db.rollback()

    return {**totals, "next_cursor": next_cursor}


def _bucket_for_role(role: BucketRole) -> str:
    settings = get_settings()
    if role == "staging":
        return settings.s3_staging_bucket
    if role == "active":
        return settings.s3_bucket
    if role == "archive":
        return settings.s3_archive_bucket
    raise ValueError(f"Unsupported bucket role: {role}")


def _known_keys_in_bucket(db: Session, role: BucketRole, bucket: str, keys: list[str]) -> set[str]:
    if not keys:
        return set()
    known: set[str] = set()
    if role == "staging":
        known.update(
            db.scalars(
                select(StorageObject.staging_key).where(
                    StorageObject.staging_bucket == bucket,
                    StorageObject.staging_key.in_(keys),
                )
            )
        )
    elif role == "active":
        known.update(
            db.scalars(
                select(StorageObject.key).where(
                    StorageObject.bucket == bucket,
                    StorageObject.key.in_(keys),
                )
            )
        )
    else:
        known.update(
            db.scalars(
                select(StorageObject.archive_key).where(
                    StorageObject.archive_bucket == bucket,
                    StorageObject.archive_key.in_(keys),
                )
            )
        )
    known.update(
        row
        for row in db.scalars(
            select(Job.source_key).where(Job.source_bucket == bucket, Job.source_key.in_(keys))
        )
        if row is not None
    )
    known.update(
        row
        for row in db.scalars(
            select(Job.destination_key).where(
                Job.destination_bucket == bucket, Job.destination_key.in_(keys)
            )
        )
        if row is not None
    )
    db.commit()
    return known


def reconcile_storage_batch(
    storage: Any,
    bucket_role: BucketRole,
    limit: int | None = None,
    continuation_token: str | None = None,
    clock: Clock = utcnow,
    grace_seconds: int | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """List one bounded S3 bucket page and record unregistered orphan objects."""

    settings = get_settings()
    now = _ensure_utc(clock())
    batch_size = limit or settings.reconcile_batch_size
    grace = settings.reconcile_grace_seconds if grace_seconds is None else grace_seconds
    bucket = _bucket_for_role(bucket_role)

    page = storage.list_page(bucket, limit=batch_size, continuation_token=continuation_token)
    items: list[dict[str, Any]] = page["items"]
    next_token: str | None = page["next_token"]
    keys = [item["key"] for item in items]

    totals = {"keys_scanned": len(items), "opened": 0, "updated": 0, "resolved": 0}
    with SessionLocal() as db:
        known = _known_keys_in_bucket(db, bucket_role, bucket, keys)
        for item in items:
            key = item["key"]
            if key in known:
                continue
            last_modified = _as_utc(item["last_modified"])
            age = (now - last_modified).total_seconds()
            if age < grace:
                continue
            spec = FindingSpec(
                finding_type=FindingType.ORPHAN_STORAGE_OBJECT,
                severity=FindingSeverity.WARNING,
                bucket=bucket,
                storage_key=key,
                evidence={
                    "bucket_role": bucket_role,
                    "size_bytes": item["size"],
                    "etag": item["etag"],
                    "last_modified": last_modified.isoformat(),
                    "age_seconds": round(age, 2),
                },
            )
            outcome = _upsert_finding(db, spec, now, dry_run)
            totals[outcome] += 1
        if not dry_run:
            db.commit()
        else:
            db.rollback()

        if next_token is None:
            open_orphans = list(
                db.scalars(
                    select(ReconciliationFinding)
                    .where(
                        ReconciliationFinding.finding_type == FindingType.ORPHAN_STORAGE_OBJECT,
                        ReconciliationFinding.bucket == bucket,
                        ReconciliationFinding.status == FindingStatus.OPEN,
                    )
                    .order_by(ReconciliationFinding.last_seen_at.asc())
                    .limit(max(batch_size, 200))
                )
            )
            orphan_keys = [row.storage_key for row in open_orphans if row.storage_key]
            now_known = _known_keys_in_bucket(db, bucket_role, bucket, orphan_keys)
            for finding in open_orphans:
                if not finding.storage_key:
                    continue
                still_orphan = finding.storage_key not in now_known and (
                    storage.inspect(bucket, finding.storage_key) is not None
                )
                if not still_orphan:
                    _resolve_finding(finding, now, "OBSERVED_CLEAR", dry_run)
                    totals["resolved"] += 1
            if not dry_run:
                db.commit()
            else:
                db.rollback()

    return {"bucket": bucket, "bucket_role": bucket_role, **totals, "next_token": next_token}


def run_reconciliation(
    storage: Any,
    *,
    mode: Literal["all", "catalog", "jobs", "storage"] = "all",
    bucket_role: BucketRole | None = None,
    batch_size: int | None = None,
    max_batches: int = 100,
    catalog_cursor: str | None = None,
    jobs_cursor: str | None = None,
    storage_token: str | None = None,
    clock: Clock = utcnow,
    grace_seconds: int | None = None,
    stuck_seconds: int | None = None,
    verify_bytes: bool = True,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Execute bounded reconciliation passes across catalog, jobs, and storage."""

    if max_batches < 1 or max_batches > 10000:
        raise ValueError("max_batches must be between 1 and 10000")
    started = time.monotonic()
    summary: dict[str, Any] = {"mode": mode, "dry_run": dry_run}

    if mode in ("all", "catalog"):
        cat_totals = {
            "batches": 0,
            "checked": 0,
            "opened": 0,
            "updated": 0,
            "resolved": 0,
            "quarantined": 0,
            "skipped_busy": 0,
            "next_cursor": catalog_cursor,
        }
        cur = catalog_cursor
        for _ in range(max_batches):
            res = reconcile_catalog_batch(
                storage,
                limit=batch_size,
                cursor=cur,
                clock=clock,
                grace_seconds=grace_seconds,
                verify_bytes=verify_bytes,
                dry_run=dry_run,
            )
            cat_totals["batches"] += 1
            for field in (
                "checked",
                "opened",
                "updated",
                "resolved",
                "quarantined",
                "skipped_busy",
            ):
                cat_totals[field] += res[field]
            cur = res["next_cursor"]
            cat_totals["next_cursor"] = cur
            if cur is None:
                break
        summary["catalog"] = cat_totals

    if mode in ("all", "jobs"):
        job_totals = {
            "batches": 0,
            "checked": 0,
            "opened": 0,
            "updated": 0,
            "resolved": 0,
            "quarantined": 0,
            "skipped_busy": 0,
            "next_cursor": jobs_cursor,
        }
        cur = jobs_cursor
        for _ in range(max_batches):
            res = reconcile_jobs_batch(
                limit=batch_size,
                cursor=cur,
                clock=clock,
                stuck_seconds=stuck_seconds,
                dry_run=dry_run,
            )
            job_totals["batches"] += 1
            for field in (
                "checked",
                "opened",
                "updated",
                "resolved",
                "quarantined",
                "skipped_busy",
            ):
                job_totals[field] += res[field]
            cur = res["next_cursor"]
            job_totals["next_cursor"] = cur
            if cur is None:
                break
        summary["jobs"] = job_totals

    if mode in ("all", "storage"):
        roles: tuple[BucketRole, ...] = (bucket_role,) if bucket_role else BUCKET_ROLES
        storage_summary: dict[str, Any] = {}
        for role in roles:
            tok = storage_token if bucket_role else None
            role_totals = {
                "bucket": _bucket_for_role(role),
                "batches": 0,
                "keys_scanned": 0,
                "opened": 0,
                "updated": 0,
                "resolved": 0,
                "next_token": tok,
            }
            for _ in range(max_batches):
                res = reconcile_storage_batch(
                    storage,
                    role,
                    limit=batch_size,
                    continuation_token=tok,
                    clock=clock,
                    grace_seconds=grace_seconds,
                    dry_run=dry_run,
                )
                role_totals["batches"] += 1
                for field in ("keys_scanned", "opened", "updated", "resolved"):
                    role_totals[field] += res[field]
                tok = res["next_token"]
                role_totals["next_token"] = tok
                if tok is None:
                    break
            storage_summary[role] = role_totals
        summary["storage"] = storage_summary

    summary["duration_seconds"] = round(time.monotonic() - started, 3)
    return summary


@router.get("/findings", response_model=FindingPage)
def list_findings(
    db: Database,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    cursor: Annotated[str | None, Query(max_length=1024)] = None,
    status: FindingStatus | None = None,
    finding_type: FindingType | None = None,
    severity: FindingSeverity | None = None,
    object_id: uuid.UUID | None = None,
    job_id: uuid.UUID | None = None,
    bucket: str | None = None,
) -> FindingPage:
    statement = select(ReconciliationFinding)
    for field, value in (
        ("status", status),
        ("finding_type", finding_type),
        ("severity", severity),
        ("object_id", object_id),
        ("job_id", job_id),
        ("bucket", bucket),
    ):
        if value is not None:
            statement = statement.where(getattr(ReconciliationFinding, field) == value)
    if cursor:
        try:
            first_seen, finding_id = decode_cursor(cursor)
        except ValueError as error:
            raise HTTPException(422, "Invalid cursor") from error
        statement = statement.where(
            tuple_(ReconciliationFinding.first_seen_at, ReconciliationFinding.id)
            > tuple_(first_seen, finding_id)
        )
    rows = list(
        db.scalars(
            statement.order_by(ReconciliationFinding.first_seen_at, ReconciliationFinding.id).limit(
                limit + 1
            )
        )
    )
    has_more = len(rows) > limit
    rows = rows[:limit]
    next_cursor = encode_cursor(rows[-1].first_seen_at, rows[-1].id) if has_more and rows else None
    return FindingPage(
        items=[FindingView.model_validate(row) for row in rows],
        next_cursor=next_cursor,
    )


@router.get("/findings/{finding_id}", response_model=FindingView)
def get_finding(finding_id: uuid.UUID, db: Database) -> FindingView:
    finding = db.get(ReconciliationFinding, finding_id)
    if finding is None:
        raise HTTPException(404, "Finding not found")
    return FindingView.model_validate(finding)


def _parse_at(raw: str | None) -> Clock:
    if raw is None:
        return utcnow
    parsed = _ensure_utc(datetime.fromisoformat(raw))
    return lambda: parsed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Bounded catalog and storage reconciliation and finding inspection"
    )
    commands = parser.add_subparsers(dest="command", required=True)

    run_cmd = commands.add_parser("run", help="Run bounded reconciliation passes")
    run_cmd.add_argument(
        "--pass",
        dest="mode",
        choices=("all", "catalog", "jobs", "storage"),
        default="all",
    )
    run_cmd.add_argument("--bucket", choices=BUCKET_ROLES, default=None)
    run_cmd.add_argument("--batch-size", type=int, default=None)
    run_cmd.add_argument("--max-batches", type=int, default=100)
    run_cmd.add_argument("--catalog-cursor", default=None)
    run_cmd.add_argument("--jobs-cursor", default=None)
    run_cmd.add_argument("--storage-token", default=None)
    run_cmd.add_argument("--grace-seconds", type=int, default=None)
    run_cmd.add_argument("--stuck-seconds", type=int, default=None)
    run_cmd.add_argument("--at", default=None, help="Explicit timezone-aware ISO evaluation time")
    run_cmd.add_argument("--metadata-only", action="store_true")
    run_cmd.add_argument("--dry-run", action="store_true")

    list_cmd = commands.add_parser("findings", help="Inspect persisted reconciliation findings")
    list_cmd.add_argument("--status", choices=[s.value for s in FindingStatus], default=None)
    list_cmd.add_argument("--type", dest="finding_type", choices=[t.value for t in FindingType])
    list_cmd.add_argument("--severity", choices=[s.value for s in FindingSeverity], default=None)
    list_cmd.add_argument("--object-id", type=uuid.UUID, default=None)
    list_cmd.add_argument("--limit", type=int, default=50)

    args = parser.parse_args(argv)
    if args.command == "findings":
        if not 1 <= args.limit <= 200:
            parser.error("--limit must be between 1 and 200")
        with SessionLocal() as db:
            page = list_findings(
                db=db,
                limit=min(args.limit, 100),
                cursor=None,
                status=FindingStatus(args.status) if args.status else None,
                finding_type=FindingType(args.finding_type) if args.finding_type else None,
                severity=FindingSeverity(args.severity) if args.severity else None,
                object_id=args.object_id,
                job_id=None,
                bucket=None,
            )
            items = list(page.items)
            if args.limit > 100 and page.next_cursor:
                second = list_findings(
                    db=db,
                    limit=args.limit - 100,
                    cursor=page.next_cursor,
                    status=FindingStatus(args.status) if args.status else None,
                    finding_type=FindingType(args.finding_type) if args.finding_type else None,
                    severity=FindingSeverity(args.severity) if args.severity else None,
                    object_id=args.object_id,
                    job_id=None,
                    bucket=None,
                )
                items.extend(second.items)
        print(
            json.dumps(
                {
                    "count": len(items),
                    "items": [item.model_dump(mode="json") for item in items],
                },
                indent=2,
            )
        )
        return 0

    if args.batch_size is not None and not 1 <= args.batch_size <= 500:
        parser.error("--batch-size must be between 1 and 500")
    if args.bucket is not None and args.mode != "storage":
        parser.error("--bucket requires --pass storage")
    if args.storage_token is not None and args.bucket is None:
        parser.error("--storage-token requires --bucket")

    try:
        clock = _parse_at(args.at)
        storage = None if args.mode == "jobs" else get_reconciler_storage()
        result = run_reconciliation(
            storage,
            mode=args.mode,
            bucket_role=args.bucket,
            batch_size=args.batch_size,
            max_batches=args.max_batches,
            catalog_cursor=args.catalog_cursor,
            jobs_cursor=args.jobs_cursor,
            storage_token=args.storage_token,
            clock=clock,
            grace_seconds=args.grace_seconds,
            stuck_seconds=args.stuck_seconds,
            verify_bytes=not args.metadata_only,
            dry_run=args.dry_run,
        )
    except (ValueError, RuntimeError, BotoCoreError, ClientError) as error:
        print(json.dumps({"error": str(error)}))
        return 2
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
