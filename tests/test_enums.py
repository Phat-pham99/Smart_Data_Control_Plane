from app.enums import (
    FindingSeverity,
    FindingStatus,
    FindingType,
    LifecycleState,
    can_transition,
)


def test_valid_transitions_are_allowed() -> None:
    assert can_transition(LifecycleState.CREATED, LifecycleState.ACTIVE)
    assert can_transition(LifecycleState.ACTIVE, LifecycleState.ARCHIVE_REQUESTED)
    assert can_transition(LifecycleState.ARCHIVING, LifecycleState.ARCHIVED)
    assert can_transition(LifecycleState.ARCHIVED, LifecycleState.RESTORE_REQUESTED)
    assert can_transition(LifecycleState.RESTORING, LifecycleState.ACTIVE)
    assert can_transition(LifecycleState.RESTORED, LifecycleState.ACTIVE)


def test_reconciliation_exceptional_transitions() -> None:
    assert can_transition(LifecycleState.ACTIVE, LifecycleState.MISSING)
    assert can_transition(LifecycleState.ACTIVE, LifecycleState.DRIFTED)
    assert can_transition(LifecycleState.ARCHIVED, LifecycleState.MISSING)
    assert can_transition(LifecycleState.ARCHIVED, LifecycleState.DRIFTED)
    assert can_transition(LifecycleState.MISSING, LifecycleState.ACTIVE)
    assert can_transition(LifecycleState.MISSING, LifecycleState.ARCHIVED)
    assert can_transition(LifecycleState.DRIFTED, LifecycleState.ACTIVE)
    assert can_transition(LifecycleState.DRIFTED, LifecycleState.ARCHIVED)
    assert not can_transition(LifecycleState.MISSING, LifecycleState.ARCHIVE_REQUESTED)
    assert not can_transition(LifecycleState.DRIFTED, LifecycleState.RESTORE_REQUESTED)


def test_finding_enums_expose_expected_values() -> None:
    assert FindingStatus.OPEN.value == "OPEN"
    assert FindingStatus.RESOLVED.value == "RESOLVED"
    assert FindingSeverity.CRITICAL.value == "CRITICAL"
    assert FindingType.ORPHAN_STORAGE_OBJECT.value == "ORPHAN_STORAGE_OBJECT"


def test_restore_completes_directly_to_active() -> None:
    assert not can_transition(LifecycleState.RESTORING, LifecycleState.RESTORED)


def test_invalid_transitions_are_rejected() -> None:
    assert not can_transition(LifecycleState.ACTIVE, LifecycleState.ARCHIVED)
    assert not can_transition(LifecycleState.ARCHIVED, LifecycleState.ACTIVE)
    assert not can_transition(LifecycleState.CREATED, LifecycleState.ARCHIVING)


def test_failed_objects_can_be_retried() -> None:
    assert can_transition(LifecycleState.FAILED, LifecycleState.ARCHIVE_REQUESTED)
    assert can_transition(LifecycleState.FAILED, LifecycleState.RESTORE_REQUESTED)
