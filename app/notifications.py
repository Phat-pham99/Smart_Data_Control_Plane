"""Best-effort job wake-ups over Redis Pub/Sub; PostgreSQL polling stays authoritative."""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

import redis
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select, update
from sqlalchemy.orm import Session

from app.config import get_settings
from app.db.session import SessionLocal
from app.models import OutboxEvent

logger = logging.getLogger(__name__)
Clock = Callable[[], datetime]
MAX_MESSAGE_BYTES = 256
SCHEMA_VERSION = 1
EVENT_TYPE = "job_ready"
FIELDS = {"schema_version", "event_type", "job_id"}
OUTBOX_RETRY_BASE_SECONDS = 2
OUTBOX_RETRY_CAP_SECONDS = 60
PUBLISH_ERRORS = (redis.RedisError, OSError)


def utcnow() -> datetime:
    return datetime.now(UTC)


class JobReady(BaseModel):
    """A wake-up hint naming a job; never a source of state or storage locations."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal[1] = SCHEMA_VERSION
    event_type: Literal["job_ready"] = EVENT_TYPE
    job_id: uuid.UUID

    def encode(self) -> bytes:
        return json.dumps(
            {
                "schema_version": self.schema_version,
                "event_type": self.event_type,
                "job_id": str(self.job_id),
            },
            separators=(",", ":"),
        ).encode()


class InvalidMessage(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def decode(raw: bytes | str) -> JobReady:
    data = raw.encode() if isinstance(raw, str) else raw
    if len(data) > MAX_MESSAGE_BYTES:
        raise InvalidMessage("OVERSIZED")
    try:
        payload = json.loads(data)
    except (ValueError, UnicodeDecodeError):
        raise InvalidMessage("INVALID_JSON") from None
    if not isinstance(payload, dict):
        raise InvalidMessage("INVALID_JSON")
    version = payload.get("schema_version")
    # bool is an int subclass, so `True == 1` must not pass as version 1.
    if type(version) is not int or version != SCHEMA_VERSION or set(payload) != FIELDS:
        raise InvalidMessage("UNKNOWN_SCHEMA")
    if payload["event_type"] != EVENT_TYPE:
        raise InvalidMessage("UNKNOWN_EVENT")
    job_id = payload["job_id"]
    try:
        if not isinstance(job_id, str):
            raise ValueError
        return JobReady(job_id=uuid.UUID(job_id))
    except ValueError:
        raise InvalidMessage("INVALID_JOB_ID") from None


def redis_client(timeout_seconds: float, health_check_interval: int = 0) -> redis.Redis:
    return redis.Redis.from_url(
        get_settings().redis_url,
        socket_connect_timeout=timeout_seconds,
        socket_timeout=timeout_seconds,
        health_check_interval=health_check_interval,
    )


def publish(client: redis.Redis, event: JobReady) -> int:
    """Return the receiver count: zero is not a failure, and a count is not delivery."""

    return int(client.publish(get_settings().notification_channel, event.encode()))


@dataclass(frozen=True)
class Claimed:
    id: uuid.UUID
    event: JobReady


def publish_backoff(attempts: int) -> timedelta:
    return timedelta(
        seconds=min(OUTBOX_RETRY_CAP_SECONDS, OUTBOX_RETRY_BASE_SECONDS * 2 ** (attempts - 1))
    )


def _lease(db: Session, rows: list[OutboxEvent], now: datetime) -> list[Claimed]:
    lease_until = now + timedelta(seconds=get_settings().outbox_lease_seconds)
    claimed = []
    for row in rows:
        row.next_publish_at = lease_until
        claimed.append(Claimed(row.id, JobReady(job_id=row.job_id)))
    db.commit()
    return claimed


def _pending():
    return select(OutboxEvent).where(
        OutboxEvent.published_at.is_(None),
        OutboxEvent.event_type == EVENT_TYPE,
        OutboxEvent.schema_version == SCHEMA_VERSION,
    )


def claim_due(db: Session, now: datetime, limit: int) -> list[Claimed]:
    """Lease due rows and commit before any Redis call, so a crash only delays a retry."""

    rows = db.scalars(
        _pending()
        .where(
            OutboxEvent.next_publish_at <= now,
            OutboxEvent.publish_attempts < get_settings().outbox_max_attempts,
        )
        .order_by(OutboxEvent.next_publish_at, OutboxEvent.created_at)
        .limit(limit)
        .with_for_update(skip_locked=True)
    ).all()
    return _lease(db, list(rows), now)


def claim_first_publication(db: Session, job_id: uuid.UUID, now: datetime) -> list[Claimed]:
    """The admitting process owns only the first attempt; the relay owns the rest."""

    rows = db.scalars(
        _pending()
        .where(OutboxEvent.job_id == job_id, OutboxEvent.publish_attempts == 0)
        .with_for_update(skip_locked=True)
    ).all()
    return _lease(db, list(rows), now)


def record(db: Session, event_id: uuid.UUID, now: datetime, error: BaseException | None) -> None:
    if error is None:
        db.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id == event_id, OutboxEvent.published_at.is_(None))
            .values(published_at=now, publish_attempts=OutboxEvent.publish_attempts + 1)
        )
        db.commit()
        return
    row = db.get(OutboxEvent, event_id, with_for_update=True, populate_existing=True)
    if row is not None and row.published_at is None:
        row.publish_attempts += 1
        row.next_publish_at = now + publish_backoff(row.publish_attempts)
        # Exception class only: messages can contain connection strings.
        row.last_error = type(error).__name__[:64]
    db.commit()


def _log(service: str, event: str, **fields) -> None:
    logger.warning(json.dumps({"service": service, "event": event, **fields}, default=str))


def publish_claimed(
    db: Session, client: redis.Redis, claimed: list[Claimed], clock: Clock, service: str
) -> dict[str, int]:
    """Publish outside any transaction; after one failure, leave the rest leased for later."""

    counts = {"claimed": len(claimed), "published": 0, "failed": 0, "receivers": 0}
    for item in claimed:
        try:
            receivers = publish(client, item.event)
        except PUBLISH_ERRORS as error:
            record(db, item.id, clock(), error)
            counts["failed"] += 1
            _log(service, "publish_failed", job_id=item.event.job_id, error=type(error).__name__)
            break
        record(db, item.id, clock(), None)
        counts["published"] += 1
        counts["receivers"] += receivers
    return counts


def publish_once(
    db: Session, client: redis.Redis, clock: Clock = utcnow, limit: int | None = None
) -> dict[str, int]:
    """Worker relay: publish rows the admitting process did not or could not publish."""

    claimed = claim_due(db, clock(), limit or get_settings().outbox_batch_size)
    if not claimed:
        return {"claimed": 0, "published": 0, "failed": 0, "receivers": 0}
    return publish_claimed(db, client, claimed, clock, "worker")


def publish_after_admission(job_id: uuid.UUID, clock: Clock = utcnow) -> None:
    """Best effort after the admission commit; never changes the admission result."""

    settings = get_settings()
    try:
        with SessionLocal() as db:
            claimed = claim_first_publication(db, job_id, clock())
            if not claimed:
                return
            with redis_client(settings.api_publish_timeout_ms / 1000) as client:
                publish_claimed(db, client, claimed, clock, "api")
    except Exception as error:  # noqa: BLE001
        _log("api", "publish_skipped", job_id=job_id, error=type(error).__name__)
