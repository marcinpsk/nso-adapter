# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Migration guards for the object rule of a stored response classification."""

from __future__ import annotations

import sqlalchemy as sa

from tests.store.migration_harness import (
    alembic,
    assert_single_head_containing,
    engine_on,
    load_migration,
    private_database,
)

_MIGRATION = "b8d4f0a2e6c5_response_classification_object.py"
_CONSTRAINT = "ck_execution_attempt_response_classification"


def _checks(sync_url: str) -> dict[str, str]:
    with engine_on(sync_url) as engine:
        checks = sa.inspect(engine).get_check_constraints("apply_execution_attempt")
        return {check["name"]: check["sqltext"] for check in checks}


def test_the_classification_migration_chains_off_the_previous_head():
    module = load_migration(_MIGRATION)
    assert module.down_revision == "a7c3e9d1f5b4"
    assert_single_head_containing(module.revision)


def test_the_classification_migration_is_reversible(pg_provisioner):
    module = load_migration(_MIGRATION)
    with private_database(pg_provisioner, "classobject") as sync_url:
        alembic(sync_url, "upgrade", module.revision)
        assert "jsonb_typeof(response_classification) = 'object'" in _checks(sync_url)[_CONSTRAINT]
        alembic(sync_url, "downgrade", module.down_revision)
        assert _CONSTRAINT not in _checks(sync_url)
        alembic(sync_url, "upgrade", module.revision)
        assert _CONSTRAINT in _checks(sync_url)
