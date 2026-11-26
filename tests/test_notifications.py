from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from app.config import Settings
from app.notifications import (
    MAX_EVENT_BYTES,
    InvalidJobReady,
    JobReady,
    decode_job_ready,
    publish_once,
)
from app.tasks import lifecycle as worker


def test_job_ready_event_encodes_compact_json_and_round_trips():
    event = JobReady(job_id=uuid.uuid4())
    encoded = event.encode()

    assert len(encoded.encode("utf-8")) <= MAX_EVENT_BYTES
    assert " " not in encoded
    assert decode_job_ready(encoded) == event


@pytest.mark.parametrize(
    "raw,reason",
    [
        ("x" * (MAX_EVENT_BYTES + 1), "OVERSIZED"),
        ("{", "INVALID_JSON"),
        (
            '{"schema_version":2,"event_type":"job_ready","job_id":"00000000-0000-0000-0000-000000000001"}',
            "UNKNOWN_SCHEMA",
        ),
        (
            '{"schema_version":1,"event_type":"other","job_id":"00000000-0000-0000-0000-000000000001"}',
            "UNKNOWN_EVENT",
        ),
        (
            '{"schema_version":1,"event_type":"job_ready","job_id":"not-a-uuid"}',
            "INVALID_JOB_ID",
        ),
        (
            '{"schema_version":1,"event_type":"job_ready","job_id":"00000000-0000-0000-0000-000000000001","extra":true}',
            "INVALID_JSON",
        ),
    ],
)
def test_decode_rejects_malformed_or_unsupported_events(raw, reason):
    with pytest.raises(InvalidJobReady) as error:
        decode_job_ready(raw)

    assert error.value.reason == reason


@pytest.mark.parametrize(
    "setting,value",
    [
        ("notification_channel", ""),
        ("api_publish_timeout_ms", 0),
        ("worker_redis_timeout_seconds", 0),
        ("outbox_max_attempts", 0),
        ("outbox_lease_seconds", 0),
        ("hint_queue_size", 0),
    ],
)
def test_notification_settings_reject_invalid_bounds(setting, value):
    with pytest.raises(ValueError):
        Settings(_env_file=None, **{setting: value})


class FakeOutboxSession:
    def __init__(self, row):
        self.row = row
        self.commits = 0

    def scalars(self, statement):
        return iter((self.row,))

    def scalar(self, statement):
        return self.row

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass


def make_outbox_row(now):
    job_id = uuid.uuid4()
    return SimpleNamespace(
        id=uuid.uuid4(),
        job_id=job_id,
        event_type="job_ready",
        schema_version=1,
        payload={"job_id": str(job_id)},
        publish_attempts=0,
        next_publish_at=now,
        published_at=None,
        last_error=None,
    )


def test_outbox_commits_lease_before_publish_and_records_success(monkeypatch):
    from app import notifications

    now = datetime.now(UTC)
    settings = Settings(_env_file=None, outbox_lease_seconds=45)
    row = make_outbox_row(now)
    db = FakeOutboxSession(row)
    monkeypatch.setattr(notifications, "get_settings", lambda: settings)

    def publish(client, event):
        assert db.commits == 1
        assert row.next_publish_at == now + timedelta(seconds=45)
        assert event.job_id == row.job_id
        return 0

    monkeypatch.setattr(notifications, "publish", publish)

    assert publish_once(db, object(), now=now, limit=1) == 1
    assert db.commits == 2
    assert row.publish_attempts == 1
    assert row.published_at == now
    assert row.last_error is None


def test_outbox_failure_schedules_only_notification_retry(monkeypatch):
    from app import notifications

    now = datetime.now(UTC)
    settings = Settings(_env_file=None, retry_base_seconds=3, outbox_max_attempts=3)
    row = make_outbox_row(now)
    db = FakeOutboxSession(row)
    monkeypatch.setattr(notifications, "get_settings", lambda: settings)
    monkeypatch.setattr(notifications, "publish", lambda *_: (_ for _ in ()).throw(TimeoutError()))

    assert publish_once(db, object(), now=now, limit=1) == 0
    assert db.commits == 2
    assert row.publish_attempts == 1
    assert row.next_publish_at == now + timedelta(seconds=3)
    assert row.last_error == "TimeoutError"


def test_hint_queue_deduplicates_and_drops_when_full(monkeypatch):
    hints = worker.HintQueue(1)
    first, second = uuid.uuid4(), uuid.uuid4()

    assert hints.put(first)
    assert not hints.put(first)
    assert not hints.put(second)
    assert hints.get_nowait() == first
    assert hints.put(second)

    calls = []
    monkeypatch.setattr(worker, "execute_job", lambda job_id, storage: calls.append(job_id) or "OK")
    assert worker.process_hints(object(), hints) == [{"job_id": str(second), "outcome": "OK"}]
    assert calls == [second]


def test_malformed_hint_never_enters_worker_queue(monkeypatch):
    settings = Settings(_env_file=None, worker_redis_timeout_seconds=0.1)
    stop = worker.threading.Event()
    hints = worker.HintQueue(2)

    class FakePubSub:
        def __init__(self):
            self.messages = 0

        def subscribe(self, channel):
            assert channel == settings.notification_channel

        def get_message(self, **kwargs):
            self.messages += 1
            if self.messages == 1:
                return {"type": "message", "data": b"{"}
            stop.set()
            return None

        def close(self):
            pass

    class FakeClient:
        def __init__(self):
            self.subscription = FakePubSub()

        def pubsub(self):
            return self.subscription

        def close(self):
            pass

    monkeypatch.setattr(worker, "get_settings", lambda: settings)
    monkeypatch.setattr(worker, "redis_client", lambda timeout: FakeClient())
    worker.listen_for_hints(stop, hints)

    with pytest.raises(worker.queue.Empty):
        hints.get_nowait()