from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base
from app.enums import FindingSeverity, FindingStatus, FindingType
from app.models.mixins import UUIDPrimaryKeyMixin, enum_column


class ReconciliationFinding(UUIDPrimaryKeyMixin, Base):
    """Persisted discrepancy between catalog intent, operation state, and storage bytes."""

    __tablename__ = "reconciliation_findings"
    __table_args__ = (
        CheckConstraint("seen_count >= 1", name="ck_findings_seen_count"),
        Index(
            "ux_findings_open_dedupe",
            "dedupe_key",
            unique=True,
            postgresql_where=text("status = 'OPEN'"),
        ),
        Index("ix_findings_cursor", "first_seen_at", "id"),
        Index(
            "ix_findings_lookup",
            "status",
            "finding_type",
            "severity",
            "first_seen_at",
            "id",
        ),
        Index("ix_findings_object_id", "object_id"),
    )

    dedupe_key: Mapped[str] = mapped_column(String(64), nullable=False)
    finding_type: Mapped[FindingType] = mapped_column(
        enum_column(FindingType, "finding_type"), nullable=False
    )
    severity: Mapped[FindingSeverity] = mapped_column(
        enum_column(FindingSeverity, "finding_severity"), nullable=False
    )
    status: Mapped[FindingStatus] = mapped_column(
        enum_column(FindingStatus, "finding_status"),
        nullable=False,
        default=FindingStatus.OPEN,
    )
    object_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("objects.id", ondelete="SET NULL", name="fk_findings_object_id_objects"),
        nullable=True,
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("jobs.id", ondelete="SET NULL", name="fk_findings_job_id_jobs"),
        nullable=True,
    )
    bucket: Mapped[str | None] = mapped_column(String(255), nullable=True)
    storage_key: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    evidence: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    seen_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resolution: Mapped[str | None] = mapped_column(String(64), nullable=True)
    repair_action: Mapped[str | None] = mapped_column(String(64), nullable=True)
    repair_job_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("jobs.id", ondelete="SET NULL", name="fk_findings_repair_job_id_jobs"),
        nullable=True,
    )
    details: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)

    def __repr__(self) -> str:  # pragma: no cover - debug helper
        return (
            f"ReconciliationFinding(id={self.id!r}, type={self.finding_type!r}, "
            f"status={self.status!r})"
        )
