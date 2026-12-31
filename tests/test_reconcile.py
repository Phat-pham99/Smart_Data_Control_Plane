from __future__ import annotations

import hashlib
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from app.config import Settings
from app.enums import FindingSeverity, FindingType, LifecycleState
from app.reconcile import (
    CopyCheck,
    _evaluate_steady_object,
    _inspect_copy,
    decode_cursor,
    encode_cursor,
    finding_dedupe_key,
    main,
)
from app.storage import IntegrityError, ObjectStorage, get_reconciler_storage


def _obj_snapshot(**overrides):
    object_id = overrides.pop("id", uuid.uuid4())
    base = {
        "id": object_id,
        "bucket": "lifecycle-dev",
        "key": f"objects/{object_id}/v1",
        "archive_bucket": "lifecycle-archive",
        "archive_key": f"objects/{object_id}/v1",
        "archive_copy_retained": False,
        "lifecycle_state": LifecycleState.ACTIVE,
        "desired_storage_class": "ACTIVE",
        "observed_storage_class": "ACTIVE",
        "size_bytes": 128,
        "checksum_sha256": "a" * 64,
    }
    base.update(overrides)
    return base


def test_cursor_round_trip_and_validation() -> None:
    now = datetime(2026, 12, 31, 12, 0, tzinfo=UTC)
    item_id = uuid.uuid4()
    encoded = encode_cursor(now, item_id)
    assert decode_cursor(encoded) == (now, item_id)

    for bad in ("not-base64!", "e30=", "WyIyMDI2LTEyLTMxVDEyOjAwOjAwIiwgIm5vdC11dWlkIl0="):
        with pytest.raises(ValueError, match="Invalid cursor"):
            decode_cursor(bad)


def test_dedupe_key_scoping_rules() -> None:
    object_id = uuid.uuid4()
    job_a = uuid.uuid4()
    job_b = uuid.uuid4()

    # Object-level findings deduplicate across retried jobs on the same object/location.
    key_a = finding_dedupe_key(
        FindingType.CORRUPT_ARCHIVE_COPY,
        object_id=object_id,
        job_id=job_a,
        bucket="lifecycle-archive",
        storage_key="objects/1/v1",
    )
    key_b = finding_dedupe_key(
        FindingType.CORRUPT_ARCHIVE_COPY,
        object_id=object_id,
        job_id=job_b,
        bucket="lifecycle-archive",
        storage_key="objects/1/v1",
    )
    assert key_a == key_b

    # STUCK_OPERATION keys on job_id so distinct replacement jobs have distinct findings.
    stuck_a = finding_dedupe_key(FindingType.STUCK_OPERATION, object_id=object_id, job_id=job_a)
    stuck_b = finding_dedupe_key(FindingType.STUCK_OPERATION, object_id=object_id, job_id=job_b)
    assert stuck_a != stuck_b


def test_inspect_copy_short_circuits_missing_and_size_mismatch() -> None:
    payload = b"verified-bytes"
    digest = hashlib.sha256(payload).hexdigest()
    verify_calls = 0

    def verify(bucket, key, size, sha256):
        nonlocal verify_calls
        verify_calls += 1
        if sha256 != digest:
            raise IntegrityError("CHECKSUM_MISMATCH")
        return '"etag"'

    storage = SimpleNamespace(
        inspect=lambda bucket, key: (
            None if key == "missing" else {"size": len(payload), "etag": '"etag"'}
        ),
        verify=verify,
    )

    assert _inspect_copy(storage, None, None, 10, digest, True) == CopyCheck(False, False)
    assert _inspect_copy(storage, "b", "missing", 10, digest, True) == CopyCheck(False, False)

    mismatch = _inspect_copy(storage, "b", "present", 999, digest, True)
    assert mismatch.present and not mismatch.verified
    assert mismatch.integrity_error == "SIZE_MISMATCH"
    assert verify_calls == 0

    meta_only = _inspect_copy(storage, "b", "present", len(payload), "b" * 64, False)
    assert meta_only.present and meta_only.verified
    assert verify_calls == 0

    corrupt = _inspect_copy(storage, "b", "present", len(payload), "b" * 64, True)
    assert corrupt.present and not corrupt.verified
    assert corrupt.integrity_error == "CHECKSUM_MISMATCH"
    assert verify_calls == 1

    valid = _inspect_copy(storage, "b", "present", len(payload), digest, True)
    assert valid.present and valid.verified


def test_retained_archive_copy_is_accepted_while_unretained_is_flagged() -> None:
    valid = CopyCheck(present=True, verified=True, observed_size=128, etag='"ok"')
    absent = CopyCheck(present=False, verified=False)
    corrupt = CopyCheck(
        present=True,
        verified=False,
        observed_size=128,
        etag='"bad"',
        integrity_error="CHECKSUM_MISMATCH",
    )

    retained_obj = _obj_snapshot(archive_copy_retained=True)
    specs, transition = _evaluate_steady_object(
        retained_obj, valid, valid, ("lifecycle-archive", retained_obj["archive_key"]), None
    )
    assert specs == []
    assert transition is None

    # Retained replica missing keeps serving state ACTIVE while opening HIGH finding.
    specs, transition = _evaluate_steady_object(
        retained_obj, valid, absent, ("lifecycle-archive", retained_obj["archive_key"]), None
    )
    assert [s.finding_type for s in specs] == [FindingType.MISSING_ARCHIVE_COPY]
    assert specs[0].severity == FindingSeverity.HIGH
    assert transition is None

    # Unretained extra valid archive copy is flagged as UNEXPECTED_REPLICA.
    unretained_obj = _obj_snapshot(archive_copy_retained=False)
    specs, transition = _evaluate_steady_object(
        unretained_obj, valid, valid, ("lifecycle-archive", unretained_obj["archive_key"]), None
    )
    assert [s.finding_type for s in specs] == [FindingType.UNEXPECTED_REPLICA]
    assert transition is None

    # Unretained corrupt archive copy (e.g. DESTINATION_CONFLICT residue) is CORRUPT_ARCHIVE_COPY.
    job_id = uuid.uuid4()
    specs, transition = _evaluate_steady_object(
        unretained_obj,
        valid,
        corrupt,
        ("lifecycle-archive", unretained_obj["archive_key"]),
        job_id,
    )
    assert [s.finding_type for s in specs] == [FindingType.CORRUPT_ARCHIVE_COPY]
    assert specs[0].job_id == job_id
    assert specs[0].evidence["reason"] == "CONFLICTING_DESTINATION"


def test_missing_and_corrupt_serving_copies_transition_and_recover() -> None:
    valid = CopyCheck(present=True, verified=True, observed_size=128, etag='"ok"')
    absent = CopyCheck(present=False, verified=False)
    corrupt = CopyCheck(
        present=True,
        verified=False,
        observed_size=128,
        etag='"bad"',
        integrity_error="CHECKSUM_MISMATCH",
    )

    active_obj = _obj_snapshot()
    specs, transition = _evaluate_steady_object(
        active_obj, absent, absent, ("lifecycle-archive", active_obj["archive_key"]), None
    )
    assert [s.finding_type for s in specs] == [FindingType.MISSING_ACTIVE_COPY]
    assert specs[0].severity == FindingSeverity.CRITICAL
    assert transition[:3] == (LifecycleState.MISSING, "UNKNOWN", "RECONCILIATION_MISSING")

    # With a verified archive alternative, severity lowers from CRITICAL to HIGH.
    specs, _ = _evaluate_steady_object(
        active_obj, absent, valid, ("lifecycle-archive", active_obj["archive_key"]), None
    )
    assert specs[0].severity == FindingSeverity.HIGH
    assert specs[0].evidence["verified_alternative"] is True

    # Corrupt active bytes transition to DRIFTED.
    specs, transition = _evaluate_steady_object(
        active_obj, corrupt, absent, ("lifecycle-archive", active_obj["archive_key"]), None
    )
    assert [s.finding_type for s in specs] == [FindingType.CORRUPT_ACTIVE_COPY]
    assert transition[:3] == (LifecycleState.DRIFTED, "UNKNOWN", "RECONCILIATION_DRIFTED")

    # Once bytes verify again on a MISSING object, it recovers to ACTIVE.
    missing_obj = _obj_snapshot(
        lifecycle_state=LifecycleState.MISSING, observed_storage_class="UNKNOWN"
    )
    specs, transition = _evaluate_steady_object(
        missing_obj, valid, absent, ("lifecycle-archive", missing_obj["archive_key"]), None
    )
    assert specs == []
    assert transition[:3] == (LifecycleState.ACTIVE, "ACTIVE", "RECONCILIATION_VERIFIED")

    # Archived object missing its archive copy transitions to MISSING; extra active is flagged.
    archived_obj = _obj_snapshot(
        lifecycle_state=LifecycleState.ARCHIVED,
        desired_storage_class="ARCHIVE",
        observed_storage_class="ARCHIVE",
    )
    specs, transition = _evaluate_steady_object(
        archived_obj, absent, absent, ("lifecycle-archive", archived_obj["archive_key"]), None
    )
    assert [s.finding_type for s in specs] == [FindingType.MISSING_ARCHIVE_COPY]
    assert transition[:3] == (LifecycleState.MISSING, "UNKNOWN", "RECONCILIATION_MISSING")

    specs, transition = _evaluate_steady_object(
        archived_obj, valid, valid, ("lifecycle-archive", archived_obj["archive_key"]), None
    )
    assert [s.finding_type for s in specs] == [FindingType.UNEXPECTED_REPLICA]
    assert transition is None


def test_reconciler_storage_credentials_fail_closed(monkeypatch) -> None:
    get_reconciler_storage.cache_clear()
    monkeypatch.setattr(
        "app.storage.get_settings",
        lambda: Settings(
            _env_file=None,
            aws_access_key_id="lifecycle-app",
            worker_aws_access_key_id="lifecycle-worker",
            reconciler_aws_access_key_id=None,
            reconciler_aws_secret_access_key=None,
        ),
    )
    with pytest.raises(RuntimeError, match="not configured"):
        get_reconciler_storage()

    for reused in ("lifecycle-app", "lifecycle-worker"):
        get_reconciler_storage.cache_clear()
        monkeypatch.setattr(
            "app.storage.get_settings",
            lambda key=reused: Settings(
                _env_file=None,
                aws_access_key_id="lifecycle-app",
                worker_aws_access_key_id="lifecycle-worker",
                reconciler_aws_access_key_id=key,
                reconciler_aws_secret_access_key="secret",
            ),
        )
        with pytest.raises(RuntimeError, match="must not reuse"):
            get_reconciler_storage()
    get_reconciler_storage.cache_clear()


def test_storage_list_page_bounds_and_continuation() -> None:
    now = datetime.now(UTC)
    calls = []

    def list_objects_v2(**kwargs):
        calls.append(kwargs)
        return {
            "Contents": [{"Key": "objects/a", "Size": 5, "ETag": '"1"', "LastModified": now}],
            "IsTruncated": True,
            "NextContinuationToken": "tok-2",
        }

    storage = ObjectStorage.__new__(ObjectStorage)
    storage.client = SimpleNamespace(list_objects_v2=list_objects_v2)
    page = storage.list_page(
        "lifecycle-dev", limit=10, continuation_token="tok-1", prefix="objects/"
    )
    assert page["next_token"] == "tok-2"
    assert page["items"][0]["key"] == "objects/a"
    assert calls == [
        {
            "Bucket": "lifecycle-dev",
            "MaxKeys": 10,
            "Prefix": "objects/",
            "ContinuationToken": "tok-1",
        }
    ]


def test_cli_rejects_invalid_arguments(capsys) -> None:
    with pytest.raises(SystemExit):
        main(["run", "--bucket", "active"])
    with pytest.raises(SystemExit):
        main(["run", "--pass", "storage", "--storage-token", "tok"])
    with pytest.raises(SystemExit):
        main(["run", "--batch-size", "0"])
    with pytest.raises(SystemExit):
        main(["findings", "--limit", "500"])

    # Naive --at timestamp returns non-zero JSON error cleanly.
    code = main(["run", "--pass", "jobs", "--at", "2026-12-31T00:00:00"])
    assert code == 2
    assert "timezone-aware" in capsys.readouterr().out
