# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Refuse a response classification that is not a JSON object.

Every reader, and the trigger that keeps recorded checkpoints, needs an object.

Revision ID: b8d4f0a2e6c5
Revises: a7c3e9d1f5b4
Create Date: 2026-12-26
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "b8d4f0a2e6c5"
down_revision: str | None = "a7c3e9d1f5b4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "apply_execution_attempt"
_CONSTRAINT = "ck_execution_attempt_response_classification"


def upgrade() -> None:
    op.create_check_constraint(_CONSTRAINT, _TABLE, "jsonb_typeof(response_classification) = 'object'")


def downgrade() -> None:
    op.drop_constraint(_CONSTRAINT, _TABLE, type_="check")
