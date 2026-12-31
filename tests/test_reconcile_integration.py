from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from app.config import get_settings
from app.db.session import SessionLocal, engine
from app.enums import (
    FindingSeverity,
    FindingStatus,
    FindingType,
    JobStatus,
    LifecycleState,
)
from app.execution import Attestation, execute_job
from app.models import AuditEvent, Job, JobAttempt, StorageObject
from app.ownership import object_lock
from app.reconcile import main as reconcile_cli
from app.reconcile import run_reconciliation
from app.storage import get_reconciler_storage, get_storage, get_worker_storage
from botocore.exceptions import ClientError
from sqlalchemy import select

from tests.test_ingestion_integration import client, initiate, pytestmark, upload  # noqa: F401
from tests.test_lifecycle_integration import archive, eligible_object


def _future_clock(seconds: float):
    target = datetime.now(UTC) + timedelta(seconds=seconds)
    return lambda: target


def _all_findings(**params: str) -> list[dict]:
    items: list[dict] = []
    cursor: str | None = None
    while True:
        query = {**params, "limit": "100"}
        if cursor:
            query["cursor"] = cursor
        response = client.get("/v1/findings", params=query)
        assert response.status_code == 200, response.text
        body = response.json()
        items.extend(body["items"])
        cursor = body["next_cursor"]
        if not cursor:
            return items


def _findings_for_object(object_id: uuid.UUID, status: str | None = None) -> list[dict]:
    params: dict[str, str] = {"object_id": str(object_id)}
    if status is not None:
        params["status"] = status
    return _all_findings(**params)


def test_reconciler_minio_permissions_are_least_privilege() -> None:
    settings = get_settings()
    reconciler = get_reconciler_storage()
    api_storage = get_storage()

    # Reconciler can list all three buckets.
    for bucket in (
        settings.s3_staging_bucket,
        settings.s3_bucket,
        settings.s3_archive_bucket,
    ):
        page = reconciler.list_page(bucket, limit=5)
        assert "items" in page

    # Seed a staging upload via the API presigned form, then verify reconciler can read & delete it.
    _, _, session = initiate(b"staging-perm-check")
    assert upload(session, b"staging-perm-check").status_code == 204
    staging_key = f"uploads/{session['object']['id']}"
    assert reconciler.inspect(settings.s3_staging_bucket, staging_key) is not None
    reconciler.delete(settings.s3_staging_bucket, staging_key)
    assert reconciler.inspect(settings.s3_staging_bucket, staging_key) is None

    # Reconciler CANNOT write to staging.
    with pytest.raises(ClientError) as staging_put:
        reconciler.client.put_object(
            Bucket=settings.s3_staging_bucket,
            Key=f"uploads/{uuid.uuid4()}",
            Body=b"denied",
        )
    assert staging_put.value.response["Error"]["Code"] in ("AccessDenied", "403")

    # Reconciler CAN write to active and archive object prefixes, but CANNOT delete from either!
    probe_key = f"objects/{uuid.uuid4()}/v1"
    reconciler.client.put_object(Bucket=settings.s3_bucket, Key=probe_key, Body=b"probe")
    reconciler.client.put_object(Bucket=settings.s3_archive_bucket, Key=probe_key, Body=b"probe")

    for protected_bucket in (settings.s3_bucket, settings.s3_archive_bucket):
        with pytest.raises(ClientError) as delete_err:
            reconciler.delete(protected_bucket, probe_key)
        assert delete_err.value.response["Error"]["Code"] in ("AccessDenied", "403")

    # Clean up active probe with worker; API is also denied delete.
    with pytest.raises(ClientError):
        api_storage.delete(settings.s3_bucket, probe_key)
    get_worker_storage().delete(settings.s3_bucket, probe_key)


def test_retained_archive_replica_is_not_drift_and_stale_staging_is_detected() -> None:
    reconciler = get_reconciler_storage()
    worker = get_worker_storage()
    _, _, _, object_id = eligible_object()

    archive_job = archive(object_id).json()["id"]
    assert execute_job(uuid.UUID(archive_job), worker) == "SUCCEEDED"

    restore_resp = client.post(
        f"/v1/objects/{object_id}/restore", headers={"Idempotency-Key": uuid.uuid4().hex}
    )
    assert restore_resp.status_code == 202
    assert execute_job(uuid.UUID(restore_resp.json()["id"]), worker) == "SUCCEEDED"

    # Within grace window: retained archive replica + leftover staging produce zero findings.
    run_reconciliation(reconciler, mode="catalog", grace_seconds=3600)
    assert _findings_for_object(object_id) == []

    # Past grace window: retained archive copy is still accepted, while leftover staging is INFO.
    run_reconciliation(reconciler, mode="catalog", clock=_future_clock(1200), grace_seconds=900)
    findings = _findings_for_object(object_id, status="OPEN")
    assert [f["finding_type"] for f in findings] == [FindingType.STALE_STAGING_UPLOAD.value]
    assert findings[0]["severity"] == FindingSeverity.INFO.value
    assert findings[0]["evidence"]["safe_to_delete"] is True


def test_missing_and_corrupt_copies_block_download_deduplicate_and_resolve() -> None:
    settings = get_settings()
    reconciler = get_reconciler_storage()
    worker = get_worker_storage()
    metadata, _, _, object_id = eligible_object()
    key = f"objects/{object_id}/v1"

    # Read original bytes before injecting out-of-band active loss.
    original = reconciler.client.get_object(Bucket=settings.s3_bucket, Key=key)["Body"].read()
    worker.delete(settings.s3_bucket, key)

    # Dry-run reports the discrepancy without mutating object state or persisting findings.
    preview = run_reconciliation(
        reconciler, mode="catalog", batch_size=25, grace_seconds=3600, dry_run=True
    )
    assert preview["catalog"]["batches"] >= 1
    assert preview["catalog"]["opened"] >= 1
    assert _findings_for_object(object_id) == []
    assert client.get(f"/v1/objects/{object_id}").json()["lifecycle_state"] == "ACTIVE"

    # Real pass transitions object to MISSING, blocks download/archive, and opens CRITICAL finding.
    run_reconciliation(reconciler, mode="catalog", batch_size=25, grace_seconds=3600)
    obj_view = client.get(f"/v1/objects/{object_id}").json()
    assert obj_view["lifecycle_state"] == LifecycleState.MISSING.value
    assert obj_view["observed_storage_class"] == "UNKNOWN"
    assert client.get(f"/v1/objects/{object_id}/download").status_code == 409
    assert archive(object_id).status_code == 409

    open_findings = _findings_for_object(object_id, status="OPEN")
    assert len(open_findings) == 1
    finding_id = open_findings[0]["id"]
    assert open_findings[0]["finding_type"] == FindingType.MISSING_ACTIVE_COPY.value
    assert open_findings[0]["severity"] == FindingSeverity.CRITICAL.value
    assert open_findings[0]["seen_count"] == 1

    # Second pass updates seen_count on the same finding without duplicate rows or extra audits.
    run_reconciliation(reconciler, mode="catalog", batch_size=25, grace_seconds=3600)
    repeated = client.get(f"/v1/findings/{finding_id}").json()
    assert repeated["seen_count"] == 2
    assert len(_findings_for_object(object_id, status="OPEN")) == 1
    with SessionLocal() as db:
        missing_audits = list(
            db.scalars(
                select(AuditEvent).where(
                    AuditEvent.object_id == object_id,
                    AuditEvent.event_type == "RECONCILIATION_MISSING",
                )
            )
        )
        assert len(missing_audits) == 1

    # Plant corrupt bytes of matching size -> transitions MISSING -> DRIFTED,
    # resolves MISSING_ACTIVE_COPY, and opens CORRUPT_ACTIVE_COPY.
    corrupt_bytes = b"X" * len(original)
    reconciler.client.put_object(Bucket=settings.s3_bucket, Key=key, Body=corrupt_bytes)
    run_reconciliation(reconciler, mode="catalog", batch_size=25, grace_seconds=3600)
    drifted_view = client.get(f"/v1/objects/{object_id}").json()
    assert drifted_view["lifecycle_state"] == LifecycleState.DRIFTED.value
    assert client.get(f"/v1/objects/{object_id}/download").status_code == 409
    assert client.get(f"/v1/findings/{finding_id}").json()["status"] == FindingStatus.RESOLVED.value
    corrupt_findings = _findings_for_object(object_id, status="OPEN")
    assert [f["finding_type"] for f in corrupt_findings] == [FindingType.CORRUPT_ACTIVE_COPY.value]
    assert corrupt_findings[0]["evidence"]["integrity_error"] == "CHECKSUM_MISMATCH"

    # Restore exact verified bytes -> reconciler verifies SHA-256 and restores ACTIVE.
    reconciler.client.put_object(Bucket=settings.s3_bucket, Key=key, Body=original)
    run_reconciliation(reconciler, mode="catalog", batch_size=25, grace_seconds=3600)
    recovered_view = client.get(f"/v1/objects/{object_id}").json()
    assert recovered_view["lifecycle_state"] == LifecycleState.ACTIVE.value
    assert recovered_view["observed_storage_class"] == "ACTIVE"
    assert client.get(f"/v1/objects/{object_id}/download").status_code == 200
    assert _findings_for_object(object_id, status="OPEN") == []
    resolved = _findings_for_object(object_id, status="RESOLVED")
    assert len(resolved) == 2
    assert all(item["resolution"] == "OBSERVED_CLEAR" for item in resolved)
    assert metadata["sha256"] == recovered_view["checksum_sha256"]


def test_destination_conflict_unfinalized_upload_stuck_job_and_orphan_detection(capsys) -> None:
    settings = get_settings()
    reconciler = get_reconciler_storage()
    worker = get_worker_storage()

    # 1. Corrupt archive destination fails archive job and generates CORRUPT_ARCHIVE_COPY finding.
    _, _, _, conflict_obj = eligible_object()
    archive_key = f"objects/{conflict_obj}/v1"
    reconciler.client.put_object(
        Bucket=settings.s3_archive_bucket, Key=archive_key, Body=b"corrupt-destination"
    )
    conflict_job_id = uuid.UUID(archive(conflict_obj).json()["id"])
    assert execute_job(conflict_job_id, worker) == "FAILED"
    run_reconciliation(reconciler, mode="catalog", batch_size=25, grace_seconds=3600)
    conflict_findings = _findings_for_object(conflict_obj, status="OPEN")
    assert [f["finding_type"] for f in conflict_findings] == [
        FindingType.CORRUPT_ARCHIVE_COPY.value
    ]
    assert conflict_findings[0]["job_id"] == str(conflict_job_id)
    assert conflict_findings[0]["evidence"]["reason"] == "CONFLICTING_DESTINATION"

    # 2. Unfinalized upload past grace window is flagged with staging verification facts.
    payload = b"unfinalized-staged-bytes"
    _, _, session = initiate(payload)
    unfinalized_id = uuid.UUID(session["object"]["id"])
    assert upload(session, payload).status_code == 204
    run_reconciliation(reconciler, mode="catalog", batch_size=25, grace_seconds=3600)
    assert _findings_for_object(unfinalized_id) == []
    run_reconciliation(
        reconciler, mode="catalog", batch_size=25, clock=_future_clock(1200), grace_seconds=900
    )
    unfinalized_findings = _findings_for_object(unfinalized_id, status="OPEN")
    assert [f["finding_type"] for f in unfinalized_findings] == [
        FindingType.UNFINALIZED_UPLOAD.value
    ]
    assert unfinalized_findings[0]["evidence"]["staging_verified"] is True
    assert unfinalized_findings[0]["evidence"]["repairable"] is True

    # 3. Interrupted RUNNING job with free lock is quarantined, keeps ARCHIVING state, and recovers.
    _, _, _, stuck_obj = eligible_object()
    stuck_job_id = uuid.UUID(archive(stuck_obj).json()["id"])
    with SessionLocal() as db:
        job = db.get(Job, stuck_job_id)
        obj = db.get(StorageObject, stuck_obj)
        job.status = JobStatus.RUNNING
        job.attempt_count = 1
        job.started_at = datetime.now(UTC)
        obj.lifecycle_state = LifecycleState.ARCHIVING
        db.add(JobAttempt(job_id=stuck_job_id, attempt_number=1, stage="CLAIMED"))
        db.commit()

    # While lock is held by an active session, reconciler skips the busy object cleanly.
    with object_lock(engine, stuck_obj):
        busy_res = run_reconciliation(None, mode="jobs", batch_size=25)
        assert busy_res["jobs"]["skipped_busy"] >= 1

    # Once lock is free, reconciler quarantines RUNNING -> RECOVERY_REQUIRED and records finding.
    quarantine_res = run_reconciliation(None, mode="jobs", batch_size=25)
    assert quarantine_res["jobs"]["quarantined"] >= 1
    assert client.get(f"/v1/jobs/{stuck_job_id}").json()["status"] == "RECOVERY_REQUIRED"
    assert client.get(f"/v1/objects/{stuck_obj}").json()["lifecycle_state"] == "ARCHIVING"
    stuck_findings = _findings_for_object(stuck_obj, status="OPEN")
    assert [f["finding_type"] for f in stuck_findings] == [FindingType.STUCK_OPERATION.value]
    assert stuck_findings[0]["evidence"]["classification"] == "UNCERTAIN_OWNERSHIP"

    # Controlled recovery succeeds because reconciler preserved ARCHIVING state.
    assert (
        execute_job(
            stuck_job_id,
            worker,
            attestation=Attestation("test-operator", True, True),
        )
        == "SUCCEEDED"
    )
    run_reconciliation(None, mode="jobs", batch_size=25)
    assert _findings_for_object(stuck_obj, status="OPEN") == []
    assert _findings_for_object(stuck_obj, status="RESOLVED")[0]["resolution"] == "OBSERVED_CLEAR"

    # 4. Overdue PENDING job is classified as PENDING_DELIVERY.
    _, _, _, overdue_obj = eligible_object()
    overdue_job_id = uuid.UUID(archive(overdue_obj).json()["id"])
    run_reconciliation(
        None, mode="jobs", batch_size=25, clock=_future_clock(600), stuck_seconds=300
    )
    overdue_findings = _findings_for_object(overdue_obj, status="OPEN")
    assert overdue_findings[0]["evidence"]["classification"] == "PENDING_DELIVERY"
    assert execute_job(overdue_job_id, worker) == "SUCCEEDED"
    run_reconciliation(None, mode="jobs", batch_size=25)
    assert _findings_for_object(overdue_obj, status="OPEN") == []

    # 5. Unregistered storage key with UUID-like path is flagged as ORPHAN without guessing owner.
    orphan_key = f"objects/{uuid.uuid4()}/v1"
    reconciler.client.put_object(
        Bucket=settings.s3_bucket, Key=orphan_key, Body=b"unregistered-orphan"
    )
    run_reconciliation(
        reconciler, mode="storage", bucket_role="active", batch_size=25, grace_seconds=3600
    )
    orphan_resp = _all_findings(
        finding_type="ORPHAN_STORAGE_OBJECT", bucket=settings.s3_bucket, status="OPEN"
    )
    assert orphan_key not in {item["storage_key"] for item in orphan_resp}

    run_reconciliation(
        reconciler,
        mode="storage",
        bucket_role="active",
        batch_size=25,
        clock=_future_clock(1200),
        grace_seconds=900,
    )
    orphan_open = [
        item
        for item in _all_findings(
            finding_type="ORPHAN_STORAGE_OBJECT",
            bucket=settings.s3_bucket,
            status="OPEN",
        )
        if item["storage_key"] == orphan_key
    ]
    assert len(orphan_open) == 1
    assert orphan_open[0]["object_id"] is None

    # Removing the orphan and re-scanning resolves the finding.
    worker.delete(settings.s3_bucket, orphan_key)
    run_reconciliation(
        reconciler, mode="storage", bucket_role="active", batch_size=25, grace_seconds=900
    )
    resolved_orphan = client.get(f"/v1/findings/{orphan_open[0]['id']}").json()
    assert resolved_orphan["status"] == "RESOLVED"

    # 6. Verify pagination, 404/422 error handling, and CLI JSON output.
    page1 = client.get("/v1/findings", params={"limit": 2})
    assert page1.status_code == 200
    if page1.json()["next_cursor"]:
        page2 = client.get(
            "/v1/findings", params={"limit": 2, "cursor": page1.json()["next_cursor"]}
        )
        assert page2.status_code == 200
        ids_1 = {row["id"] for row in page1.json()["items"]}
        ids_2 = {row["id"] for row in page2.json()["items"]}
        assert ids_1.isdisjoint(ids_2)

    assert client.get(f"/v1/findings/{uuid.uuid4()}").status_code == 404
    assert client.get("/v1/findings", params={"cursor": "bad-cursor"}).status_code == 422

    assert reconcile_cli(["findings", "--limit", "5"]) == 0
    cli_findings = json.loads(capsys.readouterr().out)
    assert cli_findings["count"] >= 1

    assert reconcile_cli(["run", "--pass", "jobs", "--dry-run"]) == 0
    cli_run = json.loads(capsys.readouterr().out)
    assert cli_run["dry_run"] is True
