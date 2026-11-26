from __future__ import annotations

import argparse
import json
import logging
import queue
import random
import signal
import threading
import time
import uuid

from app.config import get_settings
from app.db.session import SessionLocal
from app.execution import (
    Attestation,
    Clock,
    Jitter,
    RecoveryRefused,
    due_job_ids,
    execute_job,
    quarantine_interrupted,
    utcnow,
)
from app.notifications import InvalidJobReady, decode_job_ready, publish_once, redis_client
from app.storage import get_worker_storage

logger = logging.getLogger(__name__)


class HintQueue:
    """Bounded in-memory deduplication for best-effort Redis hints."""

    def __init__(self, maxsize: int):
        self._queue: queue.Queue[uuid.UUID] = queue.Queue(maxsize=maxsize)
        self._ids: set[uuid.UUID] = set()
        self._lock = threading.Lock()

    def put(self, job_id: uuid.UUID) -> bool:
        with self._lock:
            if job_id in self._ids or self._queue.full():
                return False
            self._ids.add(job_id)
            self._queue.put_nowait(job_id)
            return True

    def get_nowait(self) -> uuid.UUID:
        with self._lock:
            job_id = self._queue.get_nowait()
            self._ids.remove(job_id)
            return job_id


def listen_for_hints(stop: threading.Event, hints: HintQueue) -> None:
    """Maintain a Redis subscription; malformed hints never reach the database path."""

    settings = get_settings()
    while not stop.is_set():
        client = None
        pubsub = None
        try:
            client = redis_client(settings.worker_redis_timeout_seconds)
            pubsub = client.pubsub()
            pubsub.subscribe(settings.notification_channel)
            logger.info(json.dumps({"service": "worker", "event": "subscribed"}))
            while not stop.is_set():
                message = pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=settings.worker_redis_timeout_seconds,
                )
                if message is None or message.get("type") != "message":
                    continue
                try:
                    event = decode_job_ready(message["data"])
                except InvalidJobReady as error:
                    logger.warning(
                        json.dumps(
                            {
                                "service": "worker",
                                "event": "invalid_hint",
                                "reason": error.reason,
                            }
                        )
                    )
                    continue
                if not hints.put(event.job_id):
                    logger.info(json.dumps({"service": "worker", "event": "hint_dropped"}))
        except Exception as error:
            if not stop.is_set():
                logger.warning(
                    json.dumps(
                        {
                            "service": "worker",
                            "event": "subscription_unavailable",
                            "error": type(error).__name__,
                        }
                    )
                )
                stop.wait(min(settings.poll_interval_seconds, 1))
        finally:
            for resource in (pubsub, client):
                if resource is not None:
                    try:
                        resource.close()
                    except Exception as error:
                        logger.warning(
                            json.dumps(
                                {
                                    "service": "worker",
                                    "event": "redis_close_failed",
                                    "error": type(error).__name__,
                                }
                            )
                        )


def process_hints(storage, hints: HintQueue) -> list[dict]:
    results = []
    for _ in range(get_settings().hint_queue_size):
        try:
            job_id = hints.get_nowait()
        except queue.Empty:
            break
        results.append(
            {"job_id": str(job_id), "outcome": execute_job(job_id, storage)}
        )
    return results


def relay_outbox_once() -> int:
    client = None
    try:
        settings = get_settings()
        client = redis_client(settings.worker_redis_timeout_seconds)
        with SessionLocal() as db:
            return publish_once(db, client)
    except Exception as error:
        logger.warning(
            json.dumps(
                {
                    "service": "worker",
                    "event": "outbox_relay_unavailable",
                    "error": type(error).__name__,
                }
            )
        )
        return 0
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                logger.warning(
                    json.dumps(
                        {"service": "worker", "event": "redis_close_failed"}
                    )
                )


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


def run(storage, stop: threading.Event) -> None:
    """Poll PostgreSQL until stopped; correctness never depends on Redis."""

    quarantined = quarantine_interrupted()
    logger.info(json.dumps({"service": "worker", "event": "started", "quarantined": quarantined}))
    settings = get_settings()
    hints = HintQueue(settings.hint_queue_size)
    listener = threading.Thread(
        target=listen_for_hints,
        args=(stop, hints),
        name="redis-job-hints",
        daemon=True,
    )
    listener.start()
    try:
        while not stop.is_set():
            started = time.monotonic()
            relay_outbox_once()
            try:
                process_hints(storage, hints)
                run_once(storage, stop=stop)
            except Exception as error:
                logger.error(
                    json.dumps(
                        {"service": "worker", "event": "poll_failed", "error": type(error).__name__}
                    )
                )
            stop.wait(max(0.0, settings.poll_interval_seconds - (time.monotonic() - started)))
    finally:
        listener.join(timeout=settings.worker_redis_timeout_seconds + 1)
    logger.info(json.dumps({"service": "worker", "event": "stopped"}))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Lifecycle worker (PostgreSQL polling)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("run", help="Poll and execute until SIGTERM")
    once = commands.add_parser("run-once", help="Execute one bounded batch of due jobs")
    once.add_argument("--limit", type=int, default=None)
    hint = commands.add_parser("hint", help="Execute one validated job hint")
    hint.add_argument("--job-id", type=uuid.UUID, required=True)
    recover = commands.add_parser("recover", help="Controlled recovery of one blocked job")
    recover.add_argument("--job-id", type=uuid.UUID, required=True)
    recover.add_argument("--operator", required=True)
    recover.add_argument("--attest-worker-stopped", action="store_true")
    recover.add_argument("--attest-requests-settled", action="store_true")
    commands.add_parser("publish-once", help="Publish one due outbox batch to Redis")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    if args.command == "publish-once":
        print(json.dumps({"published": relay_outbox_once()}))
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
        hints = HintQueue(1)
        hints.put(args.job_id)
        print(json.dumps(process_hints(storage, hints), indent=2))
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
