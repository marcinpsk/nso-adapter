# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Add the link fences, the device control link sequence and the link claim purpose.

The fences only advance and are never deleted. Index the refresh pointer attempt, which
every deleted refresh outcome checks, so a device with a long history can be retired.

Revision ID: a7c3e9d1f5b4
Revises: e4b7c2a9d136
Create Date: 2026-12-22
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "a7c3e9d1f5b4"
down_revision: str | None = "e4b7c2a9d136"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_FENCE_FUNCTION = """CREATE OR REPLACE FUNCTION link_fence_reject_regression() RETURNS trigger AS $$
BEGIN
    IF NEW.link_seq <= OLD.link_seq THEN
        RAISE EXCEPTION USING
            ERRCODE = 'integrity_constraint_violation',
            MESSAGE = TG_TABLE_NAME || ': the link sequence may only increase';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;"""
_FENCE_DELETE_FUNCTION = """CREATE OR REPLACE FUNCTION link_fence_reject_delete() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION USING
        ERRCODE = 'integrity_constraint_violation',
        MESSAGE = TG_TABLE_NAME || ': link fences are never deleted';
END;
$$ LANGUAGE plpgsql;"""
_FENCE_TABLES = ("link_head", "netbox_link")
_OLD_PURPOSES = "purpose IN ('job', 'intent_put', 'teardown', 'sweep', 'failover')"
_NEW_PURPOSES = "purpose IN ('job', 'intent_put', 'teardown', 'sweep', 'failover', 'link')"


def _fence_columns() -> list[sa.Column]:
    return [
        sa.Column("link_seq", sa.BigInteger(), nullable=False),
        sa.Column("last_op_kind", sa.String(length=16), nullable=True),
        sa.Column("last_op_id", sa.String(length=64), nullable=True),
        sa.Column("last_result", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("admitted_at", sa.DateTime(timezone=True), nullable=True),
    ]


def _fence_checks(table: str) -> list[sa.CheckConstraint]:
    return [
        sa.CheckConstraint("link_seq >= 0", name=f"ck_{table}_seq"),
        sa.CheckConstraint(
            "last_op_kind IS NULL OR last_op_kind IN ('bind', 'retire', 'provision')", name=f"ck_{table}_op_kind"
        ),
        sa.CheckConstraint(
            "(link_seq = 0) = (last_op_kind IS NULL) AND (last_op_kind IS NULL) = (last_op_id IS NULL) "
            "AND (last_op_kind IS NULL) = (last_result IS NULL) AND (last_op_kind IS NULL) = (admitted_at IS NULL)",
            name=f"ck_{table}_admission",
        ),
    ]


def upgrade() -> None:
    op.create_table(
        "link_head",
        sa.Column("management_key", sa.BigInteger(), autoincrement=False, nullable=False),
        *_fence_columns(),
        *_fence_checks("link_head"),
        sa.PrimaryKeyConstraint("management_key"),
    )
    op.create_table(
        "netbox_link",
        sa.Column("netbox_device_id", sa.Integer(), autoincrement=False, nullable=False),
        *_fence_columns(),
        sa.Column("key_management", sa.BigInteger(), nullable=True),
        sa.Column("key_provision_attempt", postgresql.UUID(as_uuid=True), nullable=True),
        *_fence_checks("netbox_link"),
        sa.CheckConstraint("key_management IS NULL OR key_provision_attempt IS NULL", name="ck_netbox_link_single_key"),
        sa.PrimaryKeyConstraint("netbox_device_id"),
    )
    for table in _FENCE_TABLES:
        op.execute(_FENCE_FUNCTION)
        op.execute(_FENCE_DELETE_FUNCTION)
        op.execute(f"DROP TRIGGER IF EXISTS {table}_seq_monotonic ON {table}")
        op.execute(
            f"CREATE TRIGGER {table}_seq_monotonic BEFORE UPDATE ON {table} "
            "FOR EACH ROW EXECUTE FUNCTION link_fence_reject_regression()"
        )
        op.execute(f"DROP TRIGGER IF EXISTS {table}_never_deleted ON {table}")
        op.execute(
            f"CREATE TRIGGER {table}_never_deleted BEFORE DELETE ON {table} "
            "FOR EACH ROW EXECUTE FUNCTION link_fence_reject_delete()"
        )
        op.execute(f"DROP TRIGGER IF EXISTS {table}_never_truncated ON {table}")
        op.execute(
            f"CREATE TRIGGER {table}_never_truncated BEFORE TRUNCATE ON {table} "
            "FOR EACH STATEMENT EXECUTE FUNCTION link_fence_reject_delete()"
        )
    op.add_column("devices", sa.Column("control_link_seq", sa.BigInteger(), server_default="0", nullable=False))
    op.drop_constraint("ck_device_claim_purpose", "device_claim", type_="check")
    op.create_check_constraint("ck_device_claim_purpose", "device_claim", _NEW_PURPOSES)
    # Offboard deletes a device's whole refresh history; each row checks this foreign key.
    op.create_index("ix_refresh_outcome_pointer_attempt_id", "refresh_outcome_pointer", ["attempt_id"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_refresh_outcome_pointer_attempt_id", table_name="refresh_outcome_pointer")
    op.execute("DELETE FROM device_claim WHERE purpose = 'link'")
    op.drop_constraint("ck_device_claim_purpose", "device_claim", type_="check")
    op.create_check_constraint("ck_device_claim_purpose", "device_claim", _OLD_PURPOSES)
    op.drop_column("devices", "control_link_seq")
    op.drop_table("netbox_link")
    op.drop_table("link_head")
    op.execute("DROP FUNCTION IF EXISTS link_fence_reject_regression()")
    op.execute("DROP FUNCTION IF EXISTS link_fence_reject_delete()")
