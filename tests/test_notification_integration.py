from __future__ import annotations

import json
import socket
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import redis
from app.config import get_settings
from app.db.session import SessionLocal
from app.enums import JobStatus
from app.execution import execute_job, utcnow
from app.models import OutboxEvent
from app.notifications import JobReady, claim_due, decode, publish, publish_once, redis_client
from app.storage import get_worker_storage
from app.tasks import lifecycle as worker_cli
from app.tasks.lifecycle import Worker, execute_hint
from botocore.exceptions import EndpointConnectionError, ReadTimeoutError
from sqlalchemy import select, update

from tests.test_execution import FakeStorage, request, seed, state
from tests.test_ingestion_integration import client, pytestmark  # noqa: F401
from tests.test_lifecycle_integration import archive, eligible_object
from tests.test_notifications import FakeRedis, wait_for

ANCIENT = datetime(2000, 1, 1, tzinfo=UTC)
REFUSED_URL = "redis://127.0.0.1:1/0"


def outbox(job_id) -> OutboxEvent:
    with SessionLocal() as db:
        return db.scalar(select(OutboxEvent).where(OutboxEvent.job_id == job_id))


def first_in_line(job_id, **values) -> None:
    """Order this row ahead of unrelated rows left by other tests."""

    with SessionLocal() as db:
        db.execute(
            update(OutboxEvent)
            .where(OutboxEvent.job_id == job_id)
            .values(next_publish_at=ANCIENT, **values)
        )
        db.commit()


def drain(client, clock=utcnow) -> None:
    for _ in range(100):
        with SessionLocal() as db:
            if publish_once(db, client, clock, limit=500)["claimed"] == 0:
                return
    raise AssertionError("relay did not drain")


def job_status(job_id) -> str:
    return client.get(f"/v1/jobs/{job_id}").json()["status"]


def next_message(pubsub, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        message = pubsub.get_message(timeout=0.5)
        if message is not None and message["type"] == "message":
            return message
    return None


def subscribed_listener():
    listener = redis_client(5).pubsub()
    listener.subscribe(get_settings().notification_channel)
    assert listener.get_message(timeout=5)["type"] == "subscribe"
    return listener


def test_api_publishes_after_commit_and_replay_does_not_publish_again():
    _, _, _, object_id = eligible_object()
    listener = subscribed_listener()
    try:
        key = uuid.uuid4().hex
        job_id = archive(object_id, key).json()["id"]
        received = next_message(listener)
        assert received is not None
        assert decode(received["data"]) == JobReady(job_id=job_id)
        assert archive(object_id, key).json()["id"] == job_id
        assert next_message(listener, timeout=1) is None
    finally:
        listener.close()
    row = outbox(job_id)
    assert row.published_at is not None
    assert (row.publish_attempts, row.last_error) == (1, None)


def test_redis_outage_during_admission_keeps_202_within_timeout_budget(monkeypatch):
    settings = get_settings()
    _, _, _, object_id = eligible_object()
    # Accepts TCP connections but never answers, so only the client timeout ends the wait.
    silent = socket.create_server(("127.0.0.1", 0))
    try:
        with monkeypatch.context() as patch:
            patch.setattr(settings, "redis_url", f"redis://127.0.0.1:{silent.getsockname()[1]}/0")
            started = time.monotonic()
            response = archive(object_id)
            elapsed = time.monotonic() - started
    finally:
        silent.close()
    assert response.status_code == 202, response.text
    assert elapsed < settings.api_publish_timeout_ms / 1000 * 2 + 1
    job_id = uuid.UUID(response.json()["id"])
    row = outbox(job_id)
    assert (row.published_at, row.publish_attempts, row.last_error) == (None, 1, "TimeoutError")

    # Polling alone completes the job while the notification is still unpublished.
    assert execute_job(job_id, get_worker_storage()) == "SUCCEEDED"
    first_in_line(job_id)
    with SessionLocal() as db, redis_client(2) as real:
        counts = publish_once(db, real, limit=1)
    assert (counts["claimed"], counts["published"]) == (1, 1)
    row = outbox(job_id)
    assert row.published_at is not None and row.publish_attempts == 2


def test_publish_without_receivers_is_recorded_and_polling_completes_the_job():
    storage = FakeStorage()
    job_id = request(seed(storage))
    assert outbox(job_id).publish_attempts == 0
    first_in_line(job_id)
    with SessionLocal() as db:
        counts = publish_once(db, FakeRedis(receivers=0), limit=1)
    assert counts == {"claimed": 1, "published": 1, "failed": 0, "receivers": 0}
    assert outbox(job_id).published_at is not None
    assert execute_job(job_id, storage) == "SUCCEEDED"


def test_duplicate_hints_cause_one_claim_one_attempt_and_no_extra_storage_calls():
    storage = FakeStorage()
    job_id = request(seed(storage))
    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(lambda _: execute_hint(job_id, storage), range(2)))
    assert outcomes.count("SUCCEEDED") == 1
    assert set(outcomes) <= {"SUCCEEDED", "BUSY", "NOT_DUE", "SKIPPED"}
    calls = len(storage.calls)
    assert execute_hint(job_id, storage) == "NOT_DUE"
    assert len(storage.calls) == calls
    job, _, attempts = state(job_id)
    assert (job.attempt_count, len(attempts)) == (1, 1)


def test_hint_cannot_run_a_retry_before_it_is_due():
    storage = FakeStorage()
    job_id = request(seed(storage))
    storage.fail("inspect", EndpointConnectionError(endpoint_url="http://storage"))
    assert execute_job(job_id, storage) == "RETRY_SCHEDULED"
    scheduled, _, _ = state(job_id)
    calls = len(storage.calls)
    assert execute_hint(job_id, storage) == "NOT_DUE"
    assert len(storage.calls) == calls
    job, _, _ = state(job_id)
    assert (job.status, job.attempt_count) == (JobStatus.RETRY_SCHEDULED, 1)
    assert job.next_attempt_at == scheduled.next_attempt_at
    due = scheduled.next_attempt_at + timedelta(seconds=1)
    assert execute_hint(job_id, storage, clock=lambda: due) == "SUCCEEDED"


def test_hints_for_unknown_terminal_or_blocked_jobs_have_no_effect():
    storage = FakeStorage()
    assert execute_hint(uuid.uuid4(), storage) == "NOT_DUE"
    done = request(seed(storage))
    assert execute_job(done, storage) == "SUCCEEDED"
    blocked = request(seed(storage))
    storage.fail("copy", ReadTimeoutError(endpoint_url="http://storage"))
    assert execute_job(blocked, storage) == "RECOVERY_REQUIRED"
    calls = len(storage.calls)
    assert execute_hint(done, storage) == execute_hint(blocked, storage) == "NOT_DUE"
    assert len(storage.calls) == calls
    assert state(blocked)[0].status == JobStatus.RECOVERY_REQUIRED
    assert state(done)[0].attempt_count == 1


def test_crash_between_publish_and_record_republishes_after_the_lease():
    storage = FakeStorage()
    job_id = request(seed(storage))
    first_in_line(job_id)
    receiver = FakeRedis(receivers=1)
    with SessionLocal() as db:
        claimed = claim_due(db, utcnow(), 1)
    assert [item.event.job_id for item in claimed] == [job_id]
    publish(receiver, claimed[0].event)
    row = outbox(job_id)
    assert (row.published_at, row.publish_attempts) == (None, 0)
    assert row.next_publish_at > utcnow()

    lease = get_settings().outbox_lease_seconds
    drain(receiver, lambda: utcnow() + timedelta(seconds=lease + 1))
    row = outbox(job_id)
    assert row.published_at is not None and row.publish_attempts == 1
    hint = JobReady(job_id=job_id).encode()
    assert [data for _, data in receiver.published].count(hint) == 2
    assert execute_hint(job_id, storage) == "SUCCEEDED"
    assert execute_hint(job_id, storage) == "NOT_DUE"
    assert state(job_id)[0].attempt_count == 1


def test_exhausted_outbox_budget_leaves_error_and_never_touches_the_job():
    settings = get_settings()
    storage = FakeStorage()
    job_id = request(seed(storage))
    before, _, _ = state(job_id)
    first_in_line(job_id, publish_attempts=settings.outbox_max_attempts - 1)
    failing = FakeRedis(error=redis.ConnectionError("redis://user:secret@cache:6379"))
    with SessionLocal() as db:
        counts = publish_once(db, failing, limit=1)
    assert counts == {"claimed": 1, "published": 0, "failed": 1, "receivers": 0}
    row = outbox(job_id)
    assert (row.published_at, row.publish_attempts, row.last_error) == (
        None,
        settings.outbox_max_attempts,
        "ConnectionError",
    )

    first_in_line(job_id)
    drain(FakeRedis(), lambda: utcnow() + timedelta(days=1))
    assert outbox(job_id).published_at is None
    job, _, _ = state(job_id)
    assert (job.status, job.attempt_count, job.max_attempts, job.next_attempt_at) == (
        JobStatus.PENDING,
        0,
        before.max_attempts,
        before.next_attempt_at,
    )
    assert execute_job(job_id, storage) == "SUCCEEDED"


def run_worker(monkeypatch, interval: float) -> tuple[Worker, threading.Event, threading.Thread]:
    monkeypatch.setattr(get_settings(), "poll_interval_seconds", interval)
    stop = threading.Event()
    loop = Worker(get_worker_storage(), stop)
    thread = threading.Thread(target=loop.run, daemon=True)
    thread.start()
    return loop, stop, thread


def test_hint_wakes_the_worker_without_waiting_for_the_poll(monkeypatch):
    _, _, _, object_id = eligible_object()
    loop, stop, thread = run_worker(monkeypatch, 300)
    try:
        assert wait_for(loop.subscriber.subscribed.is_set, 10)
        assert wait_for(loop.polled.is_set, 120)
        started = time.monotonic()
        job_id = archive(object_id).json()["id"]
        assert wait_for(lambda: job_status(job_id) == "SUCCEEDED", 30)
        assert time.monotonic() - started < 30
    finally:
        stop.set()
        thread.join(10)
    assert not thread.is_alive()


def test_worker_keeps_completing_jobs_by_polling_while_redis_is_down(monkeypatch):
    monkeypatch.setattr(get_settings(), "redis_url", REFUSED_URL)
    _, _, _, object_id = eligible_object()
    job_id = archive(object_id).json()["id"]
    assert outbox(job_id).last_error == "ConnectionError"
    loop, stop, thread = run_worker(monkeypatch, 0.2)
    try:
        assert wait_for(lambda: job_status(job_id) == "SUCCEEDED", 120)
        assert wait_for(lambda: loop.subscriber.reconnects >= 2, 10)
        assert thread.is_alive() and loop.subscriber.is_alive()
    finally:
        stop.set()
        thread.join(10)
    assert not thread.is_alive()


def test_publish_once_and_hint_commands(capsys):
    assert worker_cli.main(["publish-once", "--limit", "1"]) == 0
    assert set(json.loads(capsys.readouterr().out)) == {
        "claimed",
        "published",
        "failed",
        "receivers",
    }
    unknown = str(uuid.uuid4())
    assert worker_cli.main(["hint", "--job-id", unknown]) == 0
    assert json.loads(capsys.readouterr().out) == {"job_id": unknown, "outcome": "NOT_DUE"}
