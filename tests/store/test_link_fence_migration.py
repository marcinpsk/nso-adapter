# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""The link fences (#1930): two ordering rows whose sequence only increases."""

from __future__ import annotations

import pytest
import sqlalchemy as sa

from tests.store.migration_harness import (
    alembic,
    assert_single_head_containing,
    engine_on,
    load_migration,
    private_database,
)

_MIGRATION = "a7c3e9d1f5b4_link_fences.py"
_REVISION = "a7c3e9d1f5b4"
_PREVIOUS = "e4b7c2a9d136"

_HEAD_INSERT = sa.text(
    "INSERT INTO link_head (management_key, link_seq, last_op_kind, last_op_id, last_result, admitted_at) "
    "VALUES (:key, :seq, 'bind', '7', CAST('{\"status_code\": 200, \"body\": {}}' AS jsonb), now())"
)
_LINK_INSERT = sa.text(
    "INSERT INTO netbox_link (netbox_device_id, link_seq, last_op_kind, last_op_id, last_result, admitted_at) "
    "VALUES (:key, :seq, 'bind', '7', CAST('{\"status_code\": 200, \"body\": {}}' AS jsonb), now())"
)


def test_the_migration_chains_off_the_previous_head():
    module = load_migration(_MIGRATION)
    assert module.revision == _REVISION
    assert module.down_revision == _PREVIOUS
    assert_single_head_containing(_REVISION)


@pytest.mark.parametrize(
    ("insert", "table", "key_column"),
    [(_HEAD_INSERT, "link_head", "management_key"), (_LINK_INSERT, "netbox_link", "netbox_device_id")],
)
@pytest.mark.parametrize("new_seq", [9, 10], ids=["lower", "equal"])
def test_a_fence_sequence_never_moves_back_or_stays(pg_sync_session, insert, table, key_column, new_seq):
    pg_sync_session.execute(insert, {"key": 5, "seq": 10})
    pg_sync_session.commit()

    with pytest.raises(sa.exc.IntegrityError) as excinfo:
        pg_sync_session.execute(
            sa.text(f"UPDATE {table} SET link_seq = :seq WHERE {key_column} = 5"),
            {"seq": new_seq},
        )
    assert excinfo.value.orig.pgcode == "23000"
    assert "link sequence may only increase" in str(excinfo.value)
    pg_sync_session.rollback()

    stored = pg_sync_session.scalar(sa.text(f"SELECT link_seq FROM {table} WHERE {key_column} = 5"))
    assert stored == 10


@pytest.mark.parametrize(
    ("insert", "table", "key_column"),
    [(_HEAD_INSERT, "link_head", "management_key"), (_LINK_INSERT, "netbox_link", "netbox_device_id")],
)
def test_a_fence_sequence_advances(pg_sync_session, insert, table, key_column):
    pg_sync_session.execute(insert, {"key": 5, "seq": 10})
    pg_sync_session.execute(sa.text(f"UPDATE {table} SET link_seq = 11 WHERE {key_column} = 5"))
    pg_sync_session.commit()
    assert pg_sync_session.scalar(sa.text(f"SELECT link_seq FROM {table} WHERE {key_column} = 5")) == 11


def test_a_netbox_link_holds_at_most_one_key(pg_sync_session):
    with pytest.raises(sa.exc.IntegrityError) as excinfo:
        pg_sync_session.execute(
            sa.text(
                "INSERT INTO netbox_link (netbox_device_id, link_seq, last_op_kind, last_op_id, last_result, "
                "admitted_at, key_management, key_provision_attempt) VALUES (5, 1, 'bind', '7', CAST('{}' AS jsonb), "
                "now(), 7, '8f1d0d9e-7a51-4d3a-9b8e-111111111111')"
            )
        )
    assert "ck_netbox_link_single_key" in str(excinfo.value)


def test_an_unadmitted_fence_carries_no_operation(pg_sync_session):
    pg_sync_session.execute(sa.text("INSERT INTO link_head (management_key, link_seq) VALUES (3, 0)"))
    pg_sync_session.commit()
    with pytest.raises(sa.exc.IntegrityError) as excinfo:
        pg_sync_session.execute(sa.text("INSERT INTO link_head (management_key, link_seq) VALUES (4, 1)"))
    assert "ck_link_head_admission" in str(excinfo.value)


def test_devices_carry_a_control_link_sequence_and_the_link_claim_purpose(pg_sync_session):
    from nso_adapter.store.models import Device, DeviceClaim

    device = Device(nso_instance="nso-dev", nso_device_name="fence-device", netbox_device_id=None)
    pg_sync_session.add(device)
    pg_sync_session.flush()
    pg_sync_session.add(DeviceClaim(device_id=device.id, claim_token="link-token", purpose="link"))
    pg_sync_session.commit()
    pg_sync_session.refresh(device)
    assert device.control_link_seq == 0


def test_the_migration_downgrades_and_upgrades(pg_provisioner):
    with private_database(pg_provisioner, "linkfence") as url:
        alembic(url, "upgrade", _REVISION)
        with engine_on(url) as engine:
            tables = set(sa.inspect(engine).get_table_names())
            assert {"link_head", "netbox_link"} <= tables
        alembic(url, "downgrade", _PREVIOUS)
        with engine_on(url) as engine:
            insp = sa.inspect(engine)
            assert not {"link_head", "netbox_link"} & set(insp.get_table_names())
            assert "control_link_seq" not in {column["name"] for column in insp.get_columns("devices")}
            assert "ix_refresh_outcome_pointer_attempt_id" not in {
                index["name"] for index in insp.get_indexes("refresh_outcome_pointer")
            }
        alembic(url, "upgrade", _REVISION)


@pytest.mark.parametrize(
    ("insert", "table", "key_column"),
    [(_HEAD_INSERT, "link_head", "management_key"), (_LINK_INSERT, "netbox_link", "netbox_device_id")],
)
def test_a_fence_row_is_never_deleted(pg_sync_session, insert, table, key_column):
    """A fence outlives its device, so a create that never arrived is refused later."""
    pg_sync_session.execute(insert, {"key": 5, "seq": 10})
    pg_sync_session.commit()

    with pytest.raises(sa.exc.IntegrityError) as excinfo:
        pg_sync_session.execute(sa.text(f"DELETE FROM {table} WHERE {key_column} = 5"))
    assert "link fences are never deleted" in str(excinfo.value)
    pg_sync_session.rollback()
    assert pg_sync_session.scalar(sa.text(f"SELECT link_seq FROM {table} WHERE {key_column} = 5")) == 10


@pytest.mark.parametrize("table", ["link_head", "netbox_link"])
def test_a_fence_table_is_never_truncated(pg_sync_session, table):
    with pytest.raises(sa.exc.IntegrityError) as excinfo:
        pg_sync_session.execute(sa.text(f"TRUNCATE {table}"))
    assert "link fences are never deleted" in str(excinfo.value)
    pg_sync_session.rollback()


def test_the_refresh_pointer_attempt_is_indexed(pg_sync_session):
    """Each deleted refresh outcome checks the pointer table by attempt_id; a scan per row stalls offboard."""
    from tests.store.migration_harness import index_predicates

    indexes = index_predicates(pg_sync_session.get_bind(), "refresh_outcome_pointer")
    assert indexes.get("ix_refresh_outcome_pointer_attempt_id") == (("attempt_id",), False, None)
