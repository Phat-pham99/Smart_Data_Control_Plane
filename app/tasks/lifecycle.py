from __future__ import annotations

import argparse
import json
import logging
import random
import signal
import threading
import time
import uuid
from collections import Counter
from collections.abc import Callable

import redis

from app.config import get_settings
from app.db.session import SessionLocal
from app.execution import (
    Attestation,
    Clock,
    Jitter,
    RecoveryRefused,
    due_job_ids,
    execute_job,
    is_due,
    quarantine_interrupted,
    utcnow,
)
from app.notifications import InvalidMessage, decode, publish_once, redis_client
from app.storage import get_worker_storage

logger = logging.getLogger(__name__)
RedisFactory = Callable[[], redis.Redis]
RECONNECT_INITIAL_SECONDS = 0.5
RECONNECT_CAP_SECONDS = 30
STOP_CHECK_SECONDS = 0.5
SUBSCRIBER_HEALTH_CHECK_SECONDS = 15


def _log(event: str, level: int = logging.INFO, **fields) -> None:
    logger.log(level, json.dumps({"service": "worker", "event": event, **fields}, default=str))


def run_once(
    storage,
    clock: Clock = utcnow,
    jitter: Jitter = random.random,
    limit: int | None = None,
    stop: threading.Event | None = None,
) -> list[dict]:
    """Poll one bounded batch of due jobs and execute them one at a time."""

    with SessionLocal() as db:
        job_ids = due_job_ids(db, clock(), limit or get_settings().poll_batch_size)
    results = []
    for job_id in job_ids:
        if stop is not None and stop.is_set():
            break
        results.append(
            {"job_id": str(job_id), "outcome": execute_job(job_id, storage, clock, jitter)}
        )
    return results


def execute_hint(
    job_id: uuid.UUID, storage, clock: Clock = utcnow, jitter: Jitter = random.random
) -> str:
    """A hint only nominates a job for the normal claim; it cannot run work early or twice."""

    with SessionLocal() as db:
        if not is_due(db, job_id, clock()):
            return "NOT_DUE"
    return execute_job(job_id, storage, clock, jitter)


class HintQueue:
    """Bounded, de-duplicating job-ID hints; dropping one is safe because polling remains."""

    def __init__(self, size: int):
        self.size = size
        self.dropped = 0
        self.duplicates = 0
        self._items: dict[uuid.UUID, None] = {}
        self._ready = threading.Condition()

    def __len__(self) -> int:
        with self._ready:
            return len(self._items)

    def put(self, job_id: uuid.UUID) -> bool:
        with self._ready:
            if job_id in self._items:
                self.duplicates += 1
                return False
            if len(self._items) >= self.size:
                self.dropped += 1
                return False
            self._items[job_id] = None
            self._ready.notify()
            return True

    def get(self, timeout: float, stop: threading.Event | None = None) -> uuid.UUID | None:
        deadline = time.monotonic() + max(0.0, timeout)
        with self._ready:
            while not self._items:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or (stop is not None and stop.is_set()):
                    return None
                self._ready.wait(min(remaining, STOP_CHECK_SECONDS))
            job_id = next(iter(self._items))
            del self._items[job_id]
            return job_id


def worker_redis() -> redis.Redis:
    return redis_client(
        get_settings().worker_redis_timeout_seconds,
        health_check_interval=SUBSCRIBER_HEALTH_CHECK_SECONDS,
    )


class Subscriber(threading.Thread):
    """Feeds validated job IDs into the hint queue; never touches the database or storage."""

    def __init__(
        self, hints: HintQueue, stop: threading.Event, client_factory: RedisFactory = worker_redis
    ):
        super().__init__(name="lifecycle-subscriber", daemon=True)
        self.hints = hints
        self.stop = stop
        self.client_factory = client_factory
        self.subscribed = threading.Event()
        self.invalid: Counter[str] = Counter()
        self.received = 0
        self.reconnects = 0

    def handle(self, data: bytes | str) -> None:
        try:
            event = decode(data)
        except InvalidMessage as error:
            self.invalid[error.reason] += 1
            _log(
                "hint_rejected",
                logging.WARNING,
                reason=error.reason,
                count=self.invalid[error.reason],
            )
            return
        self.received += 1
        dropped = self.hints.dropped
        if not self.hints.put(event.job_id) and self.hints.dropped > dropped:
            _log("hint_dropped", logging.WARNING, job_id=event.job_id, dropped=self.hints.dropped)

    def run(self) -> None:
        delay = RECONNECT_INITIAL_SECONDS
        channel = get_settings().notification_channel
        while not self.stop.is_set():
            client = pubsub = None
            try:
                client = self.client_factory()
                pubsub = client.pubsub()
                pubsub.subscribe(channel)
                while not self.stop.is_set():
                    message = pubsub.get_message(timeout=STOP_CHECK_SECONDS * 2)
                    if message is None:
                        continue
                    if message["type"] == "subscribe":
                        delay = RECONNECT_INITIAL_SECONDS
                        self.subscribed.set()
                        _log("subscribed", channel=channel)
                    elif message["type"] == "message":
                        self.handle(message["data"])
            except Exception as error:  # noqa: BLE001
                self.subscribed.clear()
                self.reconnects += 1
                _log(
                    "subscriber_disconnected",
                    logging.WARNING,
                    error=type(error).__name__,
                    retry_in=delay,
                )
                self.stop.wait(delay)
                delay = min(RECONNECT_CAP_SECONDS, delay * 2)
            finally:
                for resource in (pubsub, client):
                    try:
                        if resource is not None:
                            resource.close()
                    except Exception:  # noqa: BLE001
                        pass
        self.subscribed.clear()


class Worker:
    """One executor: scheduled polling plus best-effort hints between polls."""

    def __init__(
        self,
        storage,
        stop: threading.Event,
        clock: Clock = utcnow,
        jitter: Jitter = random.random,
        client_factory: RedisFactory = worker_redis,
        subscribe: bool = True,
    ):
        settings = get_settings()
        self.storage = storage
        self.stop = stop
        self.clock = clock
        self.jitter = jitter
        self.client_factory = client_factory
        self.interval = settings.poll_interval_seconds
        self.hints = HintQueue(settings.hint_queue_size)
        self.subscriber = Subscriber(self.hints, stop, client_factory) if subscribe else None
        self.polled = threading.Event()
        self._relay_client: redis.Redis | None = None

    def relay(self) -> None:
        if self._relay_client is None:
            self._relay_client = self.client_factory()
        with SessionLocal() as db:
            counts = publish_once(db, self._relay_client, self.clock)
        if counts["failed"]:
            self._close_relay()

    def _close_relay(self) -> None:
        client, self._relay_client = self._relay_client, None
        try:
            if client is not None:
                client.close()
        except Exception:  # noqa: BLE001
            pass

    def poll(self) -> None:
        try:
            run_once(self.storage, self.clock, self.jitter, stop=self.stop)
        except Exception as error:  # noqa: BLE001
            _log("poll_failed", logging.ERROR, error=type(error).__name__)
        try:
            self.relay()
        except Exception as error:  # noqa: BLE001
            self._close_relay()
            _log("relay_failed", logging.WARNING, error=type(error).__name__)
        self.polled.set()

    def hint(self, job_id: uuid.UUID) -> None:
        try:
            outcome = execute_hint(job_id, self.storage, self.clock, self.jitter)
        except Exception as error:  # noqa: BLE001
            _log("hint_failed", logging.ERROR, job_id=job_id, error=type(error).__name__)
            return
        if outcome != "NOT_DUE":
            _log("hint_executed", job_id=job_id, outcome=outcome)

    def run(self) -> None:
        quarantined = quarantine_interrupted()
        _log("started", quarantined=quarantined, subscribe=self.subscriber is not None)
        if self.subscriber is not None:
            self.subscriber.start()
        next_poll = time.monotonic()
        try:
            while not self.stop.is_set():
                if time.monotonic() >= next_poll:
                    next_poll = time.monotonic() + self.interval
                    self.poll()
                    continue
                job_id = self.hints.get(next_poll - time.monotonic(), self.stop)
                if job_id is not None and not self.stop.is_set():
                    self.hint(job_id)
        finally:
            if self.subscriber is not None:
                self.subscriber.join(timeout=5)
            self._close_relay()
            _log(
                "stopped",
                hints_dropped=self.hints.dropped,
                hints_duplicated=self.hints.duplicates,
                hints_invalid=dict(self.subscriber.invalid) if self.subscriber else {},
            )


def run(storage, stop: threading.Event) -> None:
    """Hints shorten pickup; PostgreSQL polling alone remains sufficient for correctness."""

    Worker(storage, stop).run()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Lifecycle worker (PostgreSQL polling + hints)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("run", help="Poll and execute until SIGTERM")
    once = commands.add_parser("run-once", help="Execute one bounded batch of due jobs")
    once.add_argument("--limit", type=int, default=None)
    relay = commands.add_parser("publish-once", help="Publish one bounded batch of outbox rows")
    relay.add_argument("--limit", type=int, default=None)
    hint = commands.add_parser("hint", help="Test only: handle one local hint for a job")
    hint.add_argument("--job-id", type=uuid.UUID, required=True)
    recover = commands.add_parser("recover", help="Controlled recovery of one blocked job")
    recover.add_argument("--job-id", type=uuid.UUID, required=True)
    recover.add_argument("--operator", required=True)
    recover.add_argument("--attest-worker-stopped", action="store_true")
    recover.add_argument("--attest-requests-settled", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    if args.command == "publish-once":
        with SessionLocal() as db, worker_redis() as client:
            print(json.dumps(publish_once(db, client, limit=args.limit)))
        return 0
    storage = get_worker_storage()
    if args.command == "run":
        stop = threading.Event()
        for signum in (signal.SIGTERM, signal.SIGINT):
            signal.signal(signum, lambda *_: stop.set())
        run(storage, stop)
        return 0
    if args.command == "run-once":
        print(json.dumps(run_once(storage, limit=args.limit), indent=2))
        return 0
    if args.command == "hint":
        print(
            json.dumps({"job_id": str(args.job_id), "outcome": execute_hint(args.job_id, storage)})
        )
        return 0
    attestation = Attestation(
        args.operator, args.attest_worker_stopped, args.attest_requests_settled
    )
    try:
        outcome = execute_job(args.job_id, storage, attestation=attestation)
    except RecoveryRefused as error:
        print(json.dumps({"job_id": str(args.job_id), "refused": str(error)}))
        return 2
    print(json.dumps({"job_id": str(args.job_id), "outcome": outcome}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
