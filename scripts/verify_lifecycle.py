"""Run synthetic lifecycle and failure scenarios against a running API and lifecycle worker."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

MIB = 1024 * 1024
SETTLED = {"SUCCEEDED", "FAILED", "RECOVERY_REQUIRED"}


def days(offset: int) -> str:
    return (datetime.now(UTC) + timedelta(days=offset)).isoformat()


def docker_compose(
    args: list[str], project: str | None = None, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose"]
    if project:
        cmd.extend(["-p", project])
    cmd.extend(args)
    environ = dict(os.environ)
    if env:
        environ.update(env)
    return subprocess.run(cmd, capture_output=True, text=True, check=True, env=environ)


def ingest(client: httpx.Client, owner: str, name: str, payload: bytes, **metadata) -> str:
    response = client.post(
        "/v1/uploads/initiate",
        headers={"Idempotency-Key": uuid.uuid4().hex},
        json={
            "logical_key": f"synthetic/{name}.bin",
            "owner_id": owner,
            "dataset_id": "synthetic-lifecycle",
            "size_bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
            "workflow_state": "COMPLETE",
            "retention_until": days(400),
            "last_application_access_at": days(-200),
            **metadata,
        },
    )
    response.raise_for_status()
    session = response.json()
    form = session["upload"]
    httpx.post(
        form["url"], data=form["fields"], files={"file": (f"{name}.bin", payload)}, timeout=30
    ).raise_for_status()
    object_id = session["object"]["id"]
    client.post(f"/v1/uploads/{object_id}/complete").raise_for_status()
    return object_id


def request(
    client: httpx.Client, object_id: str, operation: str, key: str | None = None
) -> httpx.Response:
    return client.post(
        f"/v1/objects/{object_id}/{operation}",
        headers={"Idempotency-Key": key or uuid.uuid4().hex},
    )


def wait_job(
    client: httpx.Client, job_id: str, timeout: float = 60.0
) -> tuple[dict[str, Any], float]:
    started = time.monotonic()
    while True:
        job = client.get(f"/v1/jobs/{job_id}").raise_for_status().json()
        elapsed = time.monotonic() - started
        if job["status"] in SETTLED:
            return job, round(elapsed, 2)
        if elapsed > timeout:
            raise TimeoutError(f"Job {job_id} is still {job['status']} after {timeout}s")
        time.sleep(0.5)


def wait_stage(
    client: httpx.Client, job_id: str, target_stage: str, timeout: float = 60.0
) -> tuple[dict[str, Any], float]:
    started = time.monotonic()
    while True:
        resp = client.get(f"/v1/jobs/{job_id}/attempts").raise_for_status().json()
        elapsed = time.monotonic() - started
        for attempt in resp:
            if attempt.get("stage") == target_stage:
                return attempt, round(elapsed, 2)
        if elapsed > timeout:
            raise TimeoutError(f"Job {job_id} never reached stage {target_stage} within {timeout}s")
        time.sleep(0.2)


def wait_status(
    client: httpx.Client, job_id: str, target_status: str, timeout: float = 60.0
) -> tuple[dict[str, Any], float]:
    started = time.monotonic()
    while True:
        job = client.get(f"/v1/jobs/{job_id}").raise_for_status().json()
        elapsed = time.monotonic() - started
        if job["status"] == target_status:
            return job, round(elapsed, 2)
        if elapsed > timeout:
            raise TimeoutError(
                f"Job {job_id} never reached status {target_status} "
                f"within {timeout}s (is {job['status']})"
            )
        time.sleep(0.5)


def download_digest(client: httpx.Client, object_id: str) -> str:
    link = client.get(f"/v1/objects/{object_id}/download").raise_for_status().json()
    return hashlib.sha256(httpx.get(link["url"], timeout=30).raise_for_status().content).hexdigest()


def plant_corrupt_archive_destination(project: str | None, object_id: str) -> None:
    code = (
        "from app.storage import get_worker_storage;"
        "from app.config import get_settings;"
        "s = get_worker_storage();"
        f"s.client.put_object("
        f"Bucket=get_settings().s3_archive_bucket, "
        f"Key='objects/{object_id}/v1', Body=b'CORRUPTED_BYTES');"
    )
    docker_compose(
        ["run", "--rm", "--no-deps", "lifecycle-worker", "python", "-c", code], project=project
    )


def extract_json(output: str) -> dict[str, Any]:
    start = output.find("{")
    end = output.rfind("}")
    if start != -1 and end != -1:
        return json.loads(output[start : end + 1])
    raise ValueError(f"No JSON found in output:\n{output}")


def run_controlled_recovery(
    project: str | None, job_id: str, operator: str = "synthetic-operator"
) -> dict[str, Any]:
    args = [
        "run",
        "--rm",
        "--no-deps",
        "lifecycle-worker",
        "python",
        "-m",
        "app.tasks.lifecycle",
        "recover",
        "--job-id",
        job_id,
        "--operator",
        operator,
        "--attest-worker-stopped",
        "--attest-requests-settled",
    ]
    proc = docker_compose(args, project=project)
    return extract_json(proc.stdout)


def make_payload() -> tuple[bytes, str]:
    line = b"Synthetic cold engineering artifact. No private data.\n"
    payload = (line * (MIB // len(line) + 1))[:MIB]
    return payload, hashlib.sha256(payload).hexdigest()


def run_happy(client: httpx.Client, run_id: str, timeout: float) -> dict[str, Any]:
    payload, digest = make_payload()
    owner = f"verify-{run_id}-happy"
    rejected_id = ingest(
        client, owner, "recent", b"small recent artifact", last_application_access_at=days(-5)
    )
    rejection = request(client, rejected_id, "archive")
    if rejection.status_code != 409:
        raise RuntimeError(f"Ineligible object was not rejected: {rejection.status_code}")

    object_id = ingest(client, owner, "cold", payload)
    admitted = request(client, object_id, "archive").raise_for_status().json()
    archived, archive_seconds = wait_job(client, admitted["id"], timeout)
    state = client.get(f"/v1/objects/{object_id}").json()
    if archived["status"] != "SUCCEEDED" or state["lifecycle_state"] != "ARCHIVED":
        raise RuntimeError(f"Archive did not succeed: {archived}")

    admitted_restore = request(client, object_id, "restore").raise_for_status().json()
    restored, restore_seconds = wait_job(client, admitted_restore["id"], timeout)
    restored_state = client.get(f"/v1/objects/{object_id}").json()
    matches = download_digest(client, object_id) == digest

    return {
        "scenario": "happy",
        "object_id": object_id,
        "archive_job_id": admitted["id"],
        "restore_job_id": admitted_restore["id"],
        "size_bytes": len(payload),
        "sha256": digest,
        "archive_status": archived["status"],
        "archive_seconds": archive_seconds,
        "restore_status": restored["status"],
        "restore_seconds": restore_seconds,
        "lifecycle_state": restored_state["lifecycle_state"],
        "archive_copy_retained": restored_state["archive_copy_retained"],
        "download_sha256_matches": matches,
        "manual_steps": "None",
    }


def run_polling_only(
    client: httpx.Client, run_id: str, project: str | None, timeout: float
) -> dict[str, Any]:
    docker_compose(["stop", "redis"], project=project)
    try:
        summary = run_happy(client, f"{run_id}-poll", timeout)
        summary["scenario"] = "polling-only"
        summary["redis_stopped"] = True
        return summary
    finally:
        docker_compose(["start", "redis"], project=project)


def run_redis_restart(
    client: httpx.Client, run_id: str, project: str | None, timeout: float
) -> dict[str, Any]:
    payload, _ = make_payload()
    owner = f"verify-{run_id}-redis-restart"
    obj1 = ingest(client, owner, "queued1", payload)
    obj2 = ingest(client, owner, "queued2", payload)

    docker_compose(["stop", "redis"], project=project)
    job1_id = request(client, obj1, "archive").raise_for_status().json()["id"]
    job2_id = request(client, obj2, "archive").raise_for_status().json()["id"]

    docker_compose(["start", "redis"], project=project)
    j1, _ = wait_job(client, job1_id, timeout)
    j2, _ = wait_job(client, job2_id, timeout)

    return {
        "scenario": "redis-restart",
        "jobs": [
            {"job_id": job1_id, "status": j1["status"]},
            {"job_id": job2_id, "status": j2["status"]},
        ],
        "all_succeeded": j1["status"] == "SUCCEEDED" and j2["status"] == "SUCCEEDED",
        "manual_steps": "None",
    }


def run_duplicate(
    client: httpx.Client, run_id: str, project: str | None, timeout: float
) -> dict[str, Any]:
    payload, _ = make_payload()
    owner = f"verify-{run_id}-duplicate"
    object_id = ingest(client, owner, "dup", payload)
    key = f"key-{run_id}"

    resp1 = request(client, object_id, "archive", key=key)
    job_id = resp1.json()["id"]
    resp2 = request(client, object_id, "archive", key=key)
    competitor = request(client, object_id, "archive", key=f"competing-{run_id}")

    docker_compose(
        [
            "exec",
            "-T",
            "lifecycle-worker",
            "python",
            "-m",
            "app.tasks.lifecycle",
            "hint",
            "--job-id",
            job_id,
        ],
        project=project,
    )

    job, duration = wait_job(client, job_id, timeout)
    attempts = client.get(f"/v1/jobs/{job_id}/attempts").json()

    return {
        "scenario": "duplicate",
        "object_id": object_id,
        "job_id": job_id,
        "replay_status_code": resp2.status_code,
        "replay_same_job_id": resp2.json()["id"] == job_id,
        "competitor_status_code": competitor.status_code,
        "final_status": job["status"],
        "attempt_count": len(attempts),
        "duration_seconds": duration,
        "manual_steps": "None",
    }


def run_kill_after_copy(
    client: httpx.Client, run_id: str, project: str | None, timeout: float
) -> dict[str, Any]:
    payload, digest = make_payload()
    owner = f"verify-{run_id}-kill-copy"

    env = {"ENVIRONMENT": "test", "LIFECYCLE_FAILPOINT": "DESTINATION_VERIFIED:pause"}
    docker_compose(
        ["up", "-d", "--force-recreate", "--no-deps", "lifecycle-worker"], project=project, env=env
    )
    time.sleep(2)

    try:
        object_id = ingest(client, owner, "kill-copy", payload)
        admitted = request(client, object_id, "archive").raise_for_status().json()
        job_id = admitted["id"]

        wait_stage(client, job_id, "DESTINATION_VERIFIED", timeout)
        docker_compose(["kill", "lifecycle-worker"], project=project)

        docker_compose(
            ["up", "-d", "--force-recreate", "--no-deps", "lifecycle-worker"], project=project
        )
        wait_status(client, job_id, "RECOVERY_REQUIRED", timeout)

        docker_compose(["stop", "lifecycle-worker"], project=project)
        rec_result = run_controlled_recovery(project, job_id)
        if rec_result.get("outcome") != "SUCCEEDED":
            raise RuntimeError(f"Recovery failed: {rec_result}")

        docker_compose(["up", "-d", "--no-deps", "lifecycle-worker"], project=project)
        state = client.get(f"/v1/objects/{object_id}").json()

        return {
            "scenario": "kill-after-copy",
            "object_id": object_id,
            "job_id": job_id,
            "size_bytes": len(payload),
            "sha256": digest,
            "failpoint": "DESTINATION_VERIFIED:pause",
            "killed_at_stage": "DESTINATION_VERIFIED",
            "quarantined_status": "RECOVERY_REQUIRED",
            "recovery_outcome": rec_result["outcome"],
            "final_lifecycle_state": state["lifecycle_state"],
            "observed_storage_class": state["observed_storage_class"],
            "manual_steps": (
                "Controlled operator recovery with worker-stopped and requests-settled attestations"
            ),
        }
    finally:
        docker_compose(
            ["up", "-d", "--force-recreate", "--no-deps", "lifecycle-worker"], project=project
        )


def run_kill_after_delete(
    client: httpx.Client, run_id: str, project: str | None, timeout: float
) -> dict[str, Any]:
    payload, digest = make_payload()
    owner = f"verify-{run_id}-kill-delete"

    env = {"ENVIRONMENT": "test", "LIFECYCLE_FAILPOINT": "SOURCE_DELETED:pause"}
    docker_compose(
        ["up", "-d", "--force-recreate", "--no-deps", "lifecycle-worker"], project=project, env=env
    )
    time.sleep(2)

    try:
        object_id = ingest(client, owner, "kill-delete", payload)
        admitted = request(client, object_id, "archive").raise_for_status().json()
        job_id = admitted["id"]

        wait_stage(client, job_id, "SOURCE_DELETED", timeout)
        docker_compose(["kill", "lifecycle-worker"], project=project)

        docker_compose(
            ["up", "-d", "--force-recreate", "--no-deps", "lifecycle-worker"], project=project
        )
        wait_status(client, job_id, "RECOVERY_REQUIRED", timeout)

        docker_compose(["stop", "lifecycle-worker"], project=project)
        rec_result = run_controlled_recovery(project, job_id)
        if rec_result.get("outcome") != "SUCCEEDED":
            raise RuntimeError(f"Recovery failed: {rec_result}")

        docker_compose(["up", "-d", "--no-deps", "lifecycle-worker"], project=project)
        state = client.get(f"/v1/objects/{object_id}").json()

        return {
            "scenario": "kill-after-delete",
            "object_id": object_id,
            "job_id": job_id,
            "size_bytes": len(payload),
            "sha256": digest,
            "failpoint": "SOURCE_DELETED:pause",
            "killed_at_stage": "SOURCE_DELETED",
            "quarantined_status": "RECOVERY_REQUIRED",
            "recovery_outcome": rec_result["outcome"],
            "final_lifecycle_state": state["lifecycle_state"],
            "observed_storage_class": state["observed_storage_class"],
            "manual_steps": (
                "Controlled operator recovery verifying surviving archive copy and delete intent"
            ),
        }
    finally:
        docker_compose(
            ["up", "-d", "--force-recreate", "--no-deps", "lifecycle-worker"], project=project
        )


def run_corrupt_destination(
    client: httpx.Client, run_id: str, project: str | None, timeout: float
) -> dict[str, Any]:
    payload, digest = make_payload()
    owner = f"verify-{run_id}-corrupt"
    object_id = ingest(client, owner, "corrupt", payload)

    plant_corrupt_archive_destination(project, object_id)
    admitted = request(client, object_id, "archive").raise_for_status().json()
    job_id = admitted["id"]

    job, duration = wait_job(client, job_id, timeout)
    state = client.get(f"/v1/objects/{object_id}").json()
    active_intact = download_digest(client, object_id) == digest

    return {
        "scenario": "corrupt-destination",
        "object_id": object_id,
        "job_id": job_id,
        "size_bytes": len(payload),
        "sha256": digest,
        "final_status": job["status"],
        "error_class": job.get("error_class"),
        "source_intact": active_intact,
        "final_lifecycle_state": state["lifecycle_state"],
        "duration_seconds": duration,
        "manual_steps": "None",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default=os.getenv("API_BASE_URL", "http://localhost:8000"))
    parser.add_argument(
        "--scenario",
        choices=(
            "happy",
            "polling-only",
            "redis-restart",
            "duplicate",
            "kill-after-copy",
            "kill-after-delete",
            "corrupt-destination",
            "all",
        ),
        default="happy",
    )
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--project", default=os.getenv("COMPOSE_PROJECT_NAME"))
    args = parser.parse_args()
    run_id = uuid.uuid4().hex[:8]

    with httpx.Client(base_url=args.api, timeout=30) as client:
        if args.scenario == "happy":
            result = run_happy(client, run_id, args.timeout)
            print(json.dumps(result, indent=2))
        elif args.scenario == "polling-only":
            result = run_polling_only(client, run_id, args.project, args.timeout)
            print(json.dumps(result, indent=2))
        elif args.scenario == "redis-restart":
            result = run_redis_restart(client, run_id, args.project, args.timeout)
            print(json.dumps(result, indent=2))
        elif args.scenario == "duplicate":
            result = run_duplicate(client, run_id, args.project, args.timeout)
            print(json.dumps(result, indent=2))
        elif args.scenario == "kill-after-copy":
            result = run_kill_after_copy(client, run_id, args.project, args.timeout)
            print(json.dumps(result, indent=2))
        elif args.scenario == "kill-after-delete":
            result = run_kill_after_delete(client, run_id, args.project, args.timeout)
            print(json.dumps(result, indent=2))
        elif args.scenario == "corrupt-destination":
            result = run_corrupt_destination(client, run_id, args.project, args.timeout)
            print(json.dumps(result, indent=2))
        elif args.scenario == "all":
            results = [
                run_happy(client, run_id, args.timeout),
                run_polling_only(client, run_id, args.project, args.timeout),
                run_redis_restart(client, run_id, args.project, args.timeout),
                run_duplicate(client, run_id, args.project, args.timeout),
                run_kill_after_copy(client, run_id, args.project, args.timeout),
                run_kill_after_delete(client, run_id, args.project, args.timeout),
                run_corrupt_destination(client, run_id, args.project, args.timeout),
            ]
            print(json.dumps({"run_id": run_id, "scenarios": results}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
