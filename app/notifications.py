from __future__ import annotations

import json
import logging
import uuid
from datetime import UTC, datetime, timedelta
from typing import Literal

from pydantic import BaseModel, ConfigDict, ValidationError
from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.models import OutboxEvent

MAX_EVENT_BYTES = 256
logger = logging.getLogger(__name__)


class JobReady(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    event_type: Literal["job_ready"] = "job_ready"
    job_id: uuid.UUID

    def encode(self) -> str:
        return self.model_dump_json()


class InvalidJobReady(ValueError):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def decode_job_ready(raw: bytes | str) -> JobReady:
    try:
        encoded = raw.encode("utf-8") if isinstance(raw, str) else raw
    except UnicodeEncodeError:
        raise InvalidJobReady("INVALID_JSON") from None
    if not isinstance(encoded, bytes):
        raise InvalidJobReady("INVALID_JSON")
    if len(encoded) > MAX_EVENT_BYTES:
        raise InvalidJobReady("OVERSIZED")
    try:
        payload = json.loads(encoded)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise InvalidJobReady("INVALID_JSON") from None
    if not isinstance(payload, dict):
        raise InvalidJobReady("INVALID_JSON")
    if type(payload.get("schema_version")) is not int or payload["schema_version"] != 1:
        raise InvalidJobReady("UNKNOWN_SCHEMA")
    if payload.get("event_type") != "job_ready":
        raise InvalidJobReady("UNKNOWN_EVENT")
    if not isinstance(payload.get("job_id"), str):
        raise InvalidJobReady("INVALID_JOB_ID")
    try:
        uuid.UUID(payload["job_id"])
    except ValueError:
        raise InvalidJobReady("INVALID_JOB_ID") from None
    try:
        return JobReady.model_validate(payload)
    except ValidationError:
        raise InvalidJobReady("INVALID_JSON") from None


def redis_client(timeout_seconds: float | None = None) -> Redis:
    settings = get_settings()
    timeout = timeout_seconds or settings.api_publish_timeout_ms / 1000
    return Redis.from_url(
        settings.redis_url,
        socket_connect_timeout=timeout,
        socket_timeout=timeout,
        retry=Retry(NoBackoff(), retries=0),
    )


def publish(client: Redis, event: JobReady) -> int:
    return client.publish(get_settings().notification_channel, event.encode())


def publish_once(
    db: Session,
    client: Redis,
    now: datetime | None = None,
    limit: int | None = None,
    job_id: uuid.UUID | None = None,
) -> int:
    """Publish due outbox hints, committing each claim before contacting Redis."""

    settings = get_settings()
    now = now or datetime.now(UTC)
    limit = settings.poll_batch_size if limit is None else limit
    if limit < 1:
        raise ValueError("limit must be positive")

    query = (
        select(OutboxEvent)
        .where(
            OutboxEvent.published_at.is_(None),
            OutboxEvent.next_publish_at <= now,
            OutboxEvent.publish_attempts < settings.outbox_max_attempts,
        )
        .order_by(OutboxEvent.next_publish_at, OutboxEvent.created_at, OutboxEvent.id)
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    if job_id is not None:
        query = query.where(OutboxEvent.job_id == job_id)

    rows = list(db.scalars(query))
    claimed = [(row.id, row.event_type, row.schema_version, row.payload) for row in rows]
    for row in rows:
        row.next_publish_at = now + timedelta(seconds=settings.outbox_lease_seconds)
    db.commit()

    published = 0
    for event_id, event_type, schema_version, payload in claimed:
        failure: str | None = None
        try:
            event = JobReady.model_validate(
                {**payload, "schema_version": schema_version, "event_type": event_type}
            )
            publish(client, event)
        except Exception as error:
            failure = type(error).__name__

        row = db.scalar(select(OutboxEvent).where(OutboxEvent.id == event_id).with_for_update())
        if row is None:
            db.rollback()
            continue

        row.publish_attempts += 1
        if failure is None:
            row.published_at = now
            row.last_error = None
            published += 1
        else:
            row.last_error = failure
            if row.publish_attempts < settings.outbox_max_attempts:
                delay = min(
                    settings.retry_base_seconds * (2 ** (row.publish_attempts - 1)),
                    settings.retry_cap_seconds,
                )
                row.next_publish_at = now + timedelta(seconds=delay)
            logger.warning(
                json.dumps(
                    {
                        "service": "outbox",
                        "event": "publish_failed",
                        "job_id": str(row.job_id),
                        "error": failure,
                    }
                )
            )
        db.commit()
    return published


def publish_outbox_for_job(job_id: uuid.UUID) -> int:
    """Best-effort API fast path; PostgreSQL polling remains the delivery fallback."""

    from app.db.session import SessionLocal

    client = None
    try:
        client = redis_client()
        with SessionLocal() as db:
            return publish_once(db, client, limit=1, job_id=job_id)
    except Exception as error:
        logger.warning(
            json.dumps(
                {
                    "service": "api",
                    "event": "outbox_publish_deferred",
                    "job_id": str(job_id),
                    "error": type(error).__name__,
                }
            )
        )
        return 0
    finally:
        if client is not None:
            try:
                client.close()
            except Exception as error:
                logger.warning(
                    json.dumps(
                        {
                            "service": "api",
                            "event": "redis_close_failed",
                            "job_id": str(job_id),
                            "error": type(error).__name__,
                        }
                    )
                )