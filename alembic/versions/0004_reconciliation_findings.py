"""Add MISSING/DRIFTED lifecycle states and persisted reconciliation findings."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0004_reconciliation_findings"
down_revision = "0003_lifecycle_operations"
branch_labels = None
depends_on = None

ENUM_DEFINITIONS: dict[str, tuple[str, ...]] = {
    "finding_type": (
        "MISSING_ACTIVE_COPY",
        "MISSING_ARCHIVE_COPY",
        "CORRUPT_ACTIVE_COPY",
        "CORRUPT_ARCHIVE_COPY",
        "UNEXPECTED_REPLICA",
        "UNFINALIZED_UPLOAD",
        "STALE_STAGING_UPLOAD",
        "STUCK_OPERATION",
        "ORPHAN_STORAGE_OBJECT",
    ),
    "finding_severity": ("CRITICAL", "HIGH", "WARNING", "INFO"),
    "finding_status": ("OPEN", "RESOLVED"),
}


def _column_enum(name: str) -> postgresql.ENUM:
    return postgresql.ENUM(*ENUM_DEFINITIONS[name], name=name, create_type=False)


def _rows(sql: str) -> list:
    if op.get_context().as_sql:
        return []
    return list(op.get_bind().execute(sa.text(sql)).scalars())


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("ALTER TYPE lifecycle_state ADD VALUE IF NOT EXISTS 'MISSING'")
        op.execute("ALTER TYPE lifecycle_state ADD VALUE IF NOT EXISTS 'DRIFTED'")

    bind = op.get_bind()
    for name, values in ENUM_DEFINITIONS.items():
        postgresql.ENUM(*values, name=name).create(bind, checkfirst=True)

    op.create_table(
        "reconciliation_findings",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("dedupe_key", sa.String(length=64), nullable=False),
        sa.Column("finding_type", _column_enum("finding_type"), nullable=False),
        sa.Column("severity", _column_enum("finding_severity"), nullable=False),
        sa.Column("status", _column_enum("finding_status"), nullable=False),
        sa.Column("object_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("bucket", sa.String(length=255), nullable=True),
        sa.Column("storage_key", sa.String(length=1024), nullable=True),
        sa.Column("evidence", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "first_seen_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "last_seen_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("seen_count", sa.Integer(), nullable=False),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("resolution", sa.String(length=64), nullable=True),
        sa.Column("repair_action", sa.String(length=64), nullable=True),
        sa.Column("repair_job_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("details", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint("seen_count >= 1", name="ck_findings_seen_count"),
        sa.ForeignKeyConstraint(
            ["object_id"],
            ["objects.id"],
            name="fk_findings_object_id_objects",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["job_id"],
            ["jobs.id"],
            name="fk_findings_job_id_jobs",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["repair_job_id"],
            ["jobs.id"],
            name="fk_findings_repair_job_id_jobs",
            ondelete="SET NULL",
        ),
    )
    op.create_index(
        "ux_findings_open_dedupe",
        "reconciliation_findings",
        ["dedupe_key"],
        unique=True,
        postgresql_where=sa.text("status = 'OPEN'"),
    )
    op.create_index(
        "ix_findings_cursor",
        "reconciliation_findings",
        ["first_seen_at", "id"],
    )
    op.create_index(
        "ix_findings_lookup",
        "reconciliation_findings",
        ["status", "finding_type", "severity", "first_seen_at", "id"],
    )
    op.create_index(
        "ix_findings_object_id",
        "reconciliation_findings",
        ["object_id"],
    )


def downgrade() -> None:
    drifted = _rows("SELECT count(*) FROM objects WHERE lifecycle_state IN ('MISSING', 'DRIFTED')")
    if drifted and drifted[0]:
        raise RuntimeError(
            f"{drifted[0]} objects are in MISSING or DRIFTED states that the previous schema "
            "cannot represent; refusing a destructive downgrade"
        )
    audit_drifted = _rows(
        "SELECT count(*) FROM audit_events "
        "WHERE previous_state IN ('MISSING', 'DRIFTED') OR new_state IN ('MISSING', 'DRIFTED')"
    )
    if audit_drifted and audit_drifted[0]:
        raise RuntimeError(
            f"{audit_drifted[0]} audit events reference MISSING or DRIFTED states; refusing "
            "a destructive downgrade"
        )

    op.drop_index("ix_findings_object_id", table_name="reconciliation_findings")
    op.drop_index("ix_findings_lookup", table_name="reconciliation_findings")
    op.drop_index("ix_findings_cursor", table_name="reconciliation_findings")
    op.drop_index("ux_findings_open_dedupe", table_name="reconciliation_findings")
    op.drop_table("reconciliation_findings")
    for name in ENUM_DEFINITIONS:
        postgresql.ENUM(name=name).drop(op.get_bind(), checkfirst=True)
