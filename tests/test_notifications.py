from __future__ import annotations

import json
import threading
import time
import uuid

import pytest
import redis
from app import notifications
from app.config import get_settings
from app.notifications import (
    MAX_MESSAGE_BYTES,
    InvalidMessage,
    JobReady,
    decode,
    publish,
    publish_backoff,
)
from app.tasks import lifecycle as worker
from app.tasks.lifecycle import HintQueue, Subscriber, Worker

JOB = uuid.uuid4()


def message(**changes) -> bytes:
    payload = {"schema_version": 1, "event_type": "job_ready", "job_id": str(JOB), **changes}
    return json.dumps(payload).encode()


def wait_for(condition, timeout=5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.01)
    return condition()


class FakeRedis:
    def __init__(self, receivers=0, error=None):
        self.receivers = receivers
        self.error = error
        self.published: list[tuple[str, bytes]] = []

    def publish(self, channel, data):
        if self.error is not None:
            raise self.error
        self.published.append((channel, data))
        return self.receivers

    def close(self):
        pass


class FakePubSub:
    def __init__(self, items):
        self.items = list(items)

    def subscribe(self, channel):
        self.items.insert(0, {"type": "subscribe", "channel": channel, "data": 1})

    def get_message(self, timeout):
        if not self.items:
            time.sleep(0.01)
            return None
        item = self.items.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    def close(self):
        pass


class FakeClient:
    def __init__(self, *items):
        self._pubsub = FakePubSub(items)

    def pubsub(self):
        return self._pubsub

    def close(self):
        pass


class RecordingStop(threading.Event):
    def __init__(self):
        super().__init__()
        self.waits: list[float] = []

    def wait(self, timeout=None):
        self.waits.append(timeout)
        return super().wait(0)


def test_job_ready_encodes_compactly_and_round_trips():
    raw = JobReady(job_id=JOB).encode()
    assert raw == f'{{"schema_version":1,"event_type":"job_ready","job_id":"{JOB}"}}'.encode()
    assert len(raw) <= MAX_MESSAGE_BYTES
    assert decode(raw) == decode(raw.decode()) == JobReady(job_id=JOB)


@pytest.mark.parametrize(
    "raw,reason",
    [
        (b"x" * (MAX_MESSAGE_BYTES + 1), "OVERSIZED"),
        (b"{not json", "INVALID_JSON"),
        (b"\xff\xfe\xfa", "INVALID_JSON"),
        (b"[1, 2]", "INVALID_JSON"),
        (message(schema_version=2), "UNKNOWN_SCHEMA"),
        (message(schema_version=True), "UNKNOWN_SCHEMA"),
        (message(schema_version="1"), "UNKNOWN_SCHEMA"),
        (message(bucket="lifecycle-archive"), "UNKNOWN_SCHEMA"),
        (b'{"schema_version":1,"event_type":"job_ready"}', "UNKNOWN_SCHEMA"),
        (message(event_type="job_done"), "UNKNOWN_EVENT"),
        (message(job_id="not-a-uuid"), "INVALID_JOB_ID"),
        (message(job_id=7), "INVALID_JOB_ID"),
    ],
)
def test_decode_rejects_each_invalid_class(raw, reason):
    with pytest.raises(InvalidMessage) as error:
        decode(raw)
    assert error.value.reason == reason


def test_publish_targets_the_configured_channel_and_returns_receivers():
    client = FakeRedis(receivers=0)
    assert publish(client, JobReady(job_id=JOB)) == 0
    assert client.published == [
        (get_settings().notification_channel, JobReady(job_id=JOB).encode())
    ]


def test_publish_backoff_is_exponential_and_capped():
    assert [publish_backoff(n).total_seconds() for n in (1, 2, 3, 5, 6, 20)] == [
        2,
        4,
        8,
        32,
        60,
        60,
    ]


def test_hint_queue_deduplicates_and_drops_when_full():
    queue = HintQueue(2)
    first, second, third = (uuid.uuid4() for _ in range(3))
    assert queue.put(first) and not queue.put(first)
    assert queue.put(second) and not queue.put(third)
    assert (queue.duplicates, queue.dropped, len(queue)) == (1, 1, 2)
    assert [queue.get(0), queue.get(0), queue.get(0)] == [first, second, None]
    assert queue.put(first)


def test_hint_queue_wait_is_bounded_and_honours_stop():
    queue, stop = HintQueue(1), threading.Event()
    started = time.monotonic()
    assert queue.get(0.05) is None
    stop.set()
    assert queue.get(30, stop) is None
    assert time.monotonic() - started < 1


def test_subscriber_rejects_poison_without_database_or_queue(monkeypatch):
    def forbidden(*_, **__):
        raise AssertionError("hint validation must not touch the database")

    monkeypatch.setattr(worker, "SessionLocal", forbidden)
    monkeypatch.setattr(notifications, "SessionLocal", forbidden)
    queue = HintQueue(10)
    subscriber = Subscriber(queue, threading.Event(), client_factory=forbidden)
    for raw in (
        b"x" * 300,
        b"{",
        message(schema_version=2),
        message(event_type="job_done"),
        message(job_id="../../etc/passwd"),
    ):
        subscriber.handle(raw)
    assert dict(subscriber.invalid) == {
        "OVERSIZED": 1,
        "INVALID_JSON": 1,
        "UNKNOWN_SCHEMA": 1,
        "UNKNOWN_EVENT": 1,
        "INVALID_JOB_ID": 1,
    }
    assert (len(queue), subscriber.received) == (0, 0)
    subscriber.handle(message())
    subscriber.handle(message())
    assert (len(queue), queue.duplicates, subscriber.received) == (1, 1, 2)


def test_subscriber_reconnects_with_bounded_backoff(monkeypatch):
    monkeypatch.setattr(worker, "RECONNECT_INITIAL_SECONDS", 0.01)
    monkeypatch.setattr(worker, "RECONNECT_CAP_SECONDS", 0.03)
    stop, queue, calls = RecordingStop(), HintQueue(10), []

    def factory():
        calls.append(1)
        if len(calls) <= 3:
            raise redis.ConnectionError("redis://user:secret@unreachable")
        if len(calls) == 4:
            return FakeClient(redis.ConnectionError("dropped"))
        return FakeClient({"type": "message", "data": message()})

    subscriber = Subscriber(queue, stop, factory)
    subscriber.start()
    assert wait_for(lambda: len(queue) == 1)
    assert subscriber.subscribed.is_set()
    stop.set()
    subscriber.join(5)
    assert not subscriber.is_alive()
    assert subscriber.reconnects == 4
    # Capped growth during the outage, then reset after a confirmed subscription.
    assert stop.waits[:4] == [0.01, 0.02, 0.03, 0.01]
    assert queue.get(0) == JOB


def test_hints_preempt_the_poll_wait_but_never_starve_polling(monkeypatch):
    monkeypatch.setattr(get_settings(), "poll_interval_seconds", 0.3)
    monkeypatch.setattr(worker, "quarantine_interrupted", lambda: [])
    polls, hinted = [], []
    monkeypatch.setattr(worker, "run_once", lambda *_, **__: polls.append(time.monotonic()) or [])
    monkeypatch.setattr(
        worker,
        "execute_hint",
        lambda job_id, *_: hinted.append((time.monotonic(), job_id)) or "SUCCEEDED",
    )
    stop = threading.Event()
    loop = Worker(object(), stop, subscribe=False)
    monkeypatch.setattr(loop, "relay", lambda: None)
    thread = threading.Thread(target=loop.run)
    thread.start()
    try:
        assert wait_for(lambda: polls)
        job_id = uuid.uuid4()
        loop.hints.put(job_id)
        assert wait_for(lambda: hinted)
        assert hinted[0][1] == job_id
        assert hinted[0][0] < polls[0] + 0.3
        assert len(polls) == 1

        flood_until = time.monotonic() + 1.0
        while time.monotonic() < flood_until:
            loop.hints.put(uuid.uuid4())
            time.sleep(0.005)
        assert len(polls) >= 3
    finally:
        stop.set()
        thread.join(5)
    assert not thread.is_alive()
