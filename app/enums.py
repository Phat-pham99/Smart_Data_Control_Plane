from __future__ import annotations

from enum import StrEnum


class StorageClass(StrEnum):
    """S3 storage tiers managed by the control plane."""

    STANDARD = "STANDARD"
    STANDARD_IA = "STANDARD_IA"
    GLACIER_IR = "GLACIER_IR"
    GLACIER = "GLACIER"
    DEEP_ARCHIVE = "DEEP_ARCHIVE"


class LifecycleState(StrEnum):
    """States of an object within the lifecycle state machine."""

    INGESTING = "INGESTING"
    CREATED = "CREATED"
    ACTIVE = "ACTIVE"
    ARCHIVE_REQUESTED = "ARCHIVE_REQUESTED"
    ARCHIVING = "ARCHIVING"
    ARCHIVED = "ARCHIVED"
    RESTORE_REQUESTED = "RESTORE_REQUESTED"
    RESTORING = "RESTORING"
    RESTORED = "RESTORED"
    FAILED = "FAILED"
    MISSING = "MISSING"
    DRIFTED = "DRIFTED"


class FindingType(StrEnum):
    """Discrepancy categories persisted by catalog and storage reconciliation."""

    MISSING_ACTIVE_COPY = "MISSING_ACTIVE_COPY"
    MISSING_ARCHIVE_COPY = "MISSING_ARCHIVE_COPY"
    CORRUPT_ACTIVE_COPY = "CORRUPT_ACTIVE_COPY"
    CORRUPT_ARCHIVE_COPY = "CORRUPT_ARCHIVE_COPY"
    UNEXPECTED_REPLICA = "UNEXPECTED_REPLICA"
    UNFINALIZED_UPLOAD = "UNFINALIZED_UPLOAD"
    STALE_STAGING_UPLOAD = "STALE_STAGING_UPLOAD"
    STUCK_OPERATION = "STUCK_OPERATION"
    ORPHAN_STORAGE_OBJECT = "ORPHAN_STORAGE_OBJECT"


class FindingSeverity(StrEnum):
    CRITICAL = "CRITICAL"
    HIGH = "HIGH"
    WARNING = "WARNING"
    INFO = "INFO"


class FindingStatus(StrEnum):
    OPEN = "OPEN"
    RESOLVED = "RESOLVED"


class JobType(StrEnum):
    ARCHIVE = "ARCHIVE"
    RESTORE = "RESTORE"


class JobStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    RETRY_SCHEDULED = "RETRY_SCHEDULED"
    RECOVERY_REQUIRED = "RECOVERY_REQUIRED"


# RECOVERY_REQUIRED blocks new work but is never picked up by the normal poller.
NONTERMINAL_JOB_STATUSES: frozenset[JobStatus] = frozenset(
    {
        JobStatus.PENDING,
        JobStatus.RUNNING,
        JobStatus.RETRY_SCHEDULED,
        JobStatus.RECOVERY_REQUIRED,
    }
)


# States from which a restore is required to regain access. GLACIER_IR is
# instantly retrievable, so it never enters the RESTORE_* states.
RESTORE_REQUIRED_STATES: frozenset[LifecycleState] = frozenset({LifecycleState.ARCHIVED})

ALLOWED_TRANSITIONS: dict[LifecycleState, frozenset[LifecycleState]] = {
    LifecycleState.INGESTING: frozenset({LifecycleState.ACTIVE, LifecycleState.FAILED}),
    LifecycleState.CREATED: frozenset({LifecycleState.ACTIVE, LifecycleState.FAILED}),
    LifecycleState.ACTIVE: frozenset(
        {
            LifecycleState.ARCHIVE_REQUESTED,
            LifecycleState.FAILED,
            LifecycleState.MISSING,
            LifecycleState.DRIFTED,
        }
    ),
    LifecycleState.ARCHIVE_REQUESTED: frozenset(
        {LifecycleState.ARCHIVING, LifecycleState.ACTIVE, LifecycleState.FAILED}
    ),
    LifecycleState.ARCHIVING: frozenset(
        {LifecycleState.ARCHIVED, LifecycleState.ACTIVE, LifecycleState.FAILED}
    ),
    LifecycleState.ARCHIVED: frozenset(
        {
            LifecycleState.RESTORE_REQUESTED,
            LifecycleState.FAILED,
            LifecycleState.MISSING,
            LifecycleState.DRIFTED,
        }
    ),
    LifecycleState.RESTORE_REQUESTED: frozenset(
        {LifecycleState.RESTORING, LifecycleState.ARCHIVED, LifecycleState.FAILED}
    ),
    LifecycleState.RESTORING: frozenset(
        {LifecycleState.ACTIVE, LifecycleState.ARCHIVED, LifecycleState.FAILED}
    ),
    LifecycleState.RESTORED: frozenset(
        {
            LifecycleState.ACTIVE,
            LifecycleState.FAILED,
            LifecycleState.MISSING,
            LifecycleState.DRIFTED,
        }
    ),
    LifecycleState.FAILED: frozenset(
        {
            LifecycleState.ARCHIVE_REQUESTED,
            LifecycleState.RESTORE_REQUESTED,
            LifecycleState.MISSING,
            LifecycleState.DRIFTED,
        }
    ),
    LifecycleState.MISSING: frozenset(
        {
            LifecycleState.ACTIVE,
            LifecycleState.ARCHIVED,
            LifecycleState.DRIFTED,
            LifecycleState.FAILED,
        }
    ),
    LifecycleState.DRIFTED: frozenset(
        {
            LifecycleState.ACTIVE,
            LifecycleState.ARCHIVED,
            LifecycleState.MISSING,
            LifecycleState.FAILED,
        }
    ),
}


def can_transition(current: LifecycleState, target: LifecycleState) -> bool:
    """Return True if ``current`` may legally transition to ``target``."""

    return target in ALLOWED_TRANSITIONS.get(current, frozenset())
