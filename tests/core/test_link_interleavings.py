# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Regression interleavings of the adapter link (#1930, design section 7.9).

Each case forces its ordering: delayed requests are sent late on purpose, and concurrent
writers hold real transactions on separate connections until the other side is observed
waiting. The numbers match the design's regression list.
"""

from __future__ import annotations

import asyncio
import time
import uuid

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import async_sessionmaker

from nso_adapter.store.models import Device, LinkHead, NetboxLink
from tests.api.test_netbox_links import (
    delete_link,
    device_row,
    fences,
    link_body,
    link_key,
    mkey,
    owner_of,
    pkey,
    put_link,
    retire_body,
    scope_of,
)
from tests.conftest import VALID_TOKEN, seed_device, session

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}


async def _wait_for_lock_wait(engine, timeout: float = 30.0, count: int = 1) -> None:
    """Return once *count* backends of this database wait on a lock: the interleave is proven."""
    deadline = time.monotonic() + timeout
    async with engine.connect() as probe:
        while time.monotonic() < deadline:
            await probe.rollback()  # pg_stat_activity is a snapshot per transaction
            waiting = await probe.scalar(
                sa.text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() AND wait_event_type = 'Lock'"
                )
            )
            if waiting >= count:
                return
            await asyncio.sleep(0.05)
    raise AssertionError("no backend reached the expected lock wait")


def _claim_contention(monkeypatch) -> asyncio.Event:
    """Return an event that is set once a link claim attempt finds the device claimed."""
    import nso_adapter.core.link as link

    real_acquire = link.acquire_claim_resolving
    contended = asyncio.Event()

    async def observed(*args, **kwargs):
        reg = await real_acquire(*args, **kwargs)
        if reg is None:
            contended.set()
        return reg

    monkeypatch.setattr(link, "acquire_claim_resolving", observed)
    return contended


async def _provision_map(netbox_device_id: int, name: str, link_seq: int, attempt: uuid.UUID):
    """Run the provision mapping step; return the claimed registration (or the refusal)."""
    from nso_adapter.core.claim import ClaimRegistration
    from nso_adapter.core.onboarding import ProvisionFence, onboard_device

    reg = ClaimRegistration()
    async with session() as db:
        device = await onboard_device(
            db, "nso-dev", name, netbox_device_id, fence=ProvisionFence(link_seq, attempt), reg=reg
        )
        return device.id, reg


# ── 1 ─────────────────────────────────────────────────────────────────────────


async def test_1_a_delayed_create_across_a_row_move_then_reuse_of_the_old_netbox_device(adapter_client_with_nso):
    client = adapter_client_with_nso
    delayed_create = link_body(1, "moved-row-old")  # S=5 for N=10, sent last

    moved_away = await delete_link(client, 10, 6, retire_body(31, 1, mkey(1)))
    assert moved_away.json()["outcome"] == "superseded"
    moved_to = await put_link(client, 20, 7, link_body(1, "moved-row-new"))
    assert moved_to.status_code == 200

    late = await put_link(client, 10, 5, delayed_create)
    assert late.status_code == 409
    assert late.json()["error"]["detail"] == {"reason": "link_stale", "admitted_link_seq": 7}
    assert await owner_of(10) is None

    reused = await put_link(client, 10, 8, link_body(2, "reuse-old-netbox-device"))
    assert reused.status_code == 200, reused.text
    assert (await owner_of(10)).nso_device_name == "reuse-old-netbox-device"
    assert (await owner_of(20)).nso_device_name == "moved-row-new"
    assert await link_key(10) == (2, None)
    assert await link_key(20) == (1, None)


# ── 2 ─────────────────────────────────────────────────────────────────────────


async def test_2_a_delayed_delete_after_the_successor_onboards_is_refused(adapter_client_with_nso):
    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "successor"))).json()["device_id"]
    delayed_delete = retire_body(31, 1, mkey(1))  # written at S=6 when row 1 was deleted

    successor = await put_link(client, 10, 7, link_body(2, "successor", expected=device_id))
    assert successor.json()["device_id"] == device_id

    late = await delete_link(client, 10, 6, delayed_delete)
    assert late.status_code == 409
    assert late.json()["error"]["detail"]["reason"] == "link_stale"
    assert (await device_row(device_id)).netbox_device_id == 10
    assert await link_key(10) == (2, None)


async def test_2_a_retirement_that_misses_the_key_is_superseded_and_deletes_nothing(adapter_client_with_nso):
    """A pre-v2 device of N reports no key; the row's retirement misses and the orphan pass owns it."""
    client = adapter_client_with_nso
    device_id = await seed_device(nso_device_name="pre-v2", netbox_device_id=10)
    resp = await delete_link(client, 10, 6, retire_body(31, 1, mkey(1)))
    assert resp.json() == {"outcome": "superseded", "device_id": None, "link_seq": 6}
    assert await device_row(device_id) is not None
    orphan = await delete_link(client, 10, 7, retire_body(32, None, None))
    assert orphan.json() == {"outcome": "retired", "device_id": device_id, "link_seq": 7}


# ── 3 ─────────────────────────────────────────────────────────────────────────


async def test_3_a_delayed_bind_of_a_deleted_row_across_provisioning(adapter_client_with_nso):
    from nso_adapter.core.claim import release_claim

    client = adapter_client_with_nso
    delayed_bind = link_body(1, "deleted-row")  # S=5, sent last
    retired = await delete_link(client, 10, 6, retire_body(31, 1, mkey(1)))
    assert retired.json()["outcome"] == "superseded"

    attempt = uuid.uuid4()
    device_id, reg = await _provision_map(10, "provisioned", 7, attempt)
    await release_claim(reg)

    late = await put_link(client, 10, 5, delayed_bind)
    assert late.status_code == 409
    assert late.json()["error"]["detail"]["reason"] == "link_stale"
    assert (await device_row(device_id)).nso_device_name == "provisioned"
    assert await link_key(10) == (None, attempt)


# ── 4 ─────────────────────────────────────────────────────────────────────────


async def test_4_a_provision_requeued_after_its_mapping_committed_replays(adapter_client_with_nso):
    from nso_adapter.core.claim import release_claim
    from nso_adapter.core.onboarding import ProvisionLinkStale

    attempt = uuid.uuid4()
    device_id, reg = await _provision_map(10, "requeued", 7, attempt)
    await release_claim(reg)

    replayed_id, reg = await _provision_map(10, "requeued", 7, attempt)
    await release_claim(reg)
    assert replayed_id == device_id
    assert await fences(None, 10) == (None, 7)
    assert await link_key(10) == (None, attempt)

    first_bind = await put_link(adapter_client_with_nso, 10, 8, link_body(1, "requeued", expected=device_id))
    assert first_bind.json()["device_id"] == device_id
    assert await link_key(10) == (1, None)

    with pytest.raises(ProvisionLinkStale):
        await _provision_map(10, "requeued", 7, attempt)
    assert (await device_row(device_id)).netbox_device_id == 10


async def test_4_a_requeued_provision_never_recreates_a_device_deleted_after_its_mapping(adapter_client_with_nso):
    from nso_adapter.core.claim import release_claim
    from nso_adapter.core.onboarding import ProvisionLinkStale

    attempt = uuid.uuid4()
    device_id, reg = await _provision_map(10, "cleaned-up", 7, attempt)
    await release_claim(reg)
    cleanup = await adapter_client_with_nso.delete(f"/api/v1/devices/{device_id}", headers=AUTH)
    assert cleanup.status_code == 204

    with pytest.raises(ProvisionLinkStale):
        await _provision_map(10, "cleaned-up", 7, attempt)
    assert await owner_of(10) is None


# ── 5 ─────────────────────────────────────────────────────────────────────────


async def test_5_a_provision_mapping_waits_for_an_inflight_fenced_operation(adapter_client_with_nso, rival_engine):
    """A retirement in flight holds N's fence; the mapping waits and then meets its sequence."""
    from nso_adapter.core.onboarding import ProvisionLinkStale

    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as retirement:
        await retirement.execute(sa.text("INSERT INTO netbox_link (netbox_device_id, link_seq) VALUES (10, 0)"))
        await retirement.commit()
        await retirement.execute(sa.text("SELECT 1 FROM netbox_link WHERE netbox_device_id = 10 FOR UPDATE"))

        mapping = asyncio.create_task(_provision_map(10, "waits", 7, uuid.uuid4()))
        await _wait_for_lock_wait(rival_engine)
        assert not mapping.done()
        await retirement.execute(
            sa.text(
                "UPDATE netbox_link SET link_seq = 8, last_op_kind = 'retire', last_op_id = '31', "
                'last_result = CAST(\'{"outcome": "retired"}\' AS jsonb), admitted_at = now() '
                "WHERE netbox_device_id = 10"
            )
        )
        await retirement.commit()

    with pytest.raises(ProvisionLinkStale):
        await asyncio.wait_for(mapping, timeout=30)
    assert await owner_of(10) is None
    async with session() as db:
        assert await db.scalar(sa.select(Device.id).where(Device.nso_device_name == "waits")) is None


# ── 9 ─────────────────────────────────────────────────────────────────────────


async def test_9_a_rekey_link_waits_for_a_running_sync_then_rekeys(adapter_client_with_nso, monkeypatch):
    from nso_adapter.config import get_config
    from nso_adapter.core.claim import acquire_claim, release_claim

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "sync-paused"))).json()["device_id"]
    get_config().intent_claim_wait_seconds = 10.0
    contended = _claim_contention(monkeypatch)
    sync = await acquire_claim(device_id, "job")
    rekey = asyncio.create_task(put_link(client, 10, 6, link_body(1, "sync-paused-rekeyed", expected=device_id)))
    await asyncio.wait_for(contended.wait(), timeout=30)
    assert not rekey.done()
    assert (await device_row(device_id)).nso_device_name == "sync-paused"
    await release_claim(sync)

    resp = await asyncio.wait_for(rekey, timeout=30)
    assert resp.status_code == 200, resp.text
    assert (resp.json()["identity_changed"], resp.json()["source_epoch"]) == (True, 2)


async def test_9_a_failover_tick_and_a_link_exclude_each_other(adapter_client_with_nso, rival_engine):
    from nso_adapter.config import get_config
    from nso_adapter.core.claim import acquire_claim, release_claim

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "failover-race"))).json()["device_id"]

    get_config().intent_claim_wait_seconds = 0.3
    tick = await acquire_claim(device_id, "failover")
    busy = await put_link(client, 10, 6, link_body(1, "failover-race", expected=device_id, attributes=("mtu",)))
    await release_claim(tick)
    assert busy.json()["error"]["detail"] == {"reason": "device_busy"}
    assert await scope_of(device_id) == ["description"]

    # The link holds the claim while it waits on its row-1 fence; a tick then finds the device claimed.
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as holder:
        await holder.execute(sa.text("SELECT 1 FROM link_head WHERE management_key = 1 FOR UPDATE"))
        link = asyncio.create_task(
            put_link(client, 10, 7, link_body(1, "failover-race", expected=device_id, attributes=("mtu",)))
        )
        await _wait_for_lock_wait(rival_engine)
        assert await acquire_claim(device_id, "failover") is None
        await holder.rollback()
    resp = await asyncio.wait_for(link, timeout=30)
    assert resp.status_code == 200, resp.text
    assert await scope_of(device_id) == ["mtu"]


# ── 11 ────────────────────────────────────────────────────────────────────────


async def test_11_intent_against_control_only_and_no_op_links(adapter_client_with_nso):
    client = adapter_client_with_nso
    linked = (await put_link(client, 10, 5, link_body(1, "intent-control"))).json()
    device_id, control = linked["device_id"], linked["control_link_seq"]
    url = f"/api/v1/devices/{device_id}/vlan-intent"
    body = {"vlans": [{"vlan_id": 10, "name": "ten"}]}

    def headers(push: int, control_seq: int) -> dict:
        return {**AUTH, "X-Push-Seq": str(push), "X-Link-Control-Seq": str(control_seq)}

    first = await client.put(url, json=body, headers=headers(7, control))
    assert first.status_code == 200, first.text

    control_only = await put_link(client, 10, 6, link_body(1, "intent-control", expected=device_id, attributes=()))
    new_control = control_only.json()["control_link_seq"]
    assert new_control == 6

    takeover = await client.put(url, json=body, headers=headers(7, control))
    assert (takeover.status_code, takeover.json()) == (200, first.json())
    reformed_late = await client.put(url, json=body, headers=headers(8, control))
    assert reformed_late.status_code == 409
    assert reformed_late.json()["error"]["code"] == "link_not_ready"
    assert (await client.put(url, json=body, headers=headers(8, new_control))).status_code == 200

    no_op = await put_link(client, 10, 7, link_body(1, "intent-control", expected=device_id, attributes=()))
    assert no_op.json()["control_link_seq"] == new_control
    assert (await client.put(url, json=body, headers=headers(9, new_control))).status_code == 200


# ── 20 ────────────────────────────────────────────────────────────────────────


async def test_20_a_delete_during_provisioning_before_the_mapping(adapter_client_with_nso):
    """The retirement misses (no key yet); the mapping still lands and the tombstone sweep owns it."""
    from nso_adapter.core.claim import release_claim

    attempt = uuid.uuid4()
    retired = await delete_link(adapter_client_with_nso, 10, 8, retire_body(31, 1, mkey(1), pkey(attempt)))
    assert retired.json()["outcome"] == "superseded"
    assert await fences(1, 10) == (8, 0)

    device_id, reg = await _provision_map(10, "deleted-before-map", 7, attempt)
    await release_claim(reg)
    assert await link_key(10) == (None, attempt)
    assert (await device_row(device_id)).netbox_device_id == 10


async def test_20_a_delete_during_provisioning_after_the_mapping(adapter_client_with_nso):
    from nso_adapter.core.claim import release_claim

    attempt = uuid.uuid4()
    device_id, reg = await _provision_map(10, "deleted-after-map", 7, attempt)
    retirement = retire_body(31, 1, mkey(1), pkey(attempt))

    # The provision still holds the device for its mirror refresh: the retirement backs off.
    busy = await delete_link(adapter_client_with_nso, 10, 8, retirement)
    assert busy.json()["error"]["detail"] == {"reason": "device_busy"}
    assert await device_row(device_id) is not None
    await release_claim(reg)

    retired = await delete_link(adapter_client_with_nso, 10, 8, retirement)
    assert retired.json() == {"outcome": "retired", "device_id": device_id, "link_seq": 8}
    assert await device_row(device_id) is None
    assert await link_key(10) == (None, None)


# ── restarts ─────────────────────────────────────────────────────────────────


async def test_a_leftover_that_appears_after_discovery_restarts_the_pass_and_is_adopted(
    adapter_client_with_nso, monkeypatch
):
    import nso_adapter.core.link as link

    real_targets = link._targets
    leftover: list[int] = []

    async def discovery_then_leftover(db, *args):
        found = await real_targets(db, *args)
        if not leftover:
            leftover.append(await seed_device(nso_device_name="late-leftover", netbox_device_id=None, attributes=[]))
        return found

    monkeypatch.setattr(link, "_targets", discovery_then_leftover)
    resp = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "late-leftover"))
    assert resp.status_code == 200, resp.text
    assert (resp.json()["device_id"], resp.json()["created"]) == (leftover[0], False)
    assert (await device_row(leftover[0])).netbox_device_id == 10


async def test_an_identity_inserted_concurrently_restarts_the_pass_and_is_refused(
    adapter_client_with_nso, rival_engine
):
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as rival:
        await rival.execute(
            sa.text(
                "INSERT INTO devices (nso_instance, nso_device_name, netbox_device_id, source_epoch, "
                "mapping_status, control_link_seq, created_at, updated_at) "
                "VALUES ('nso-dev', 'raced', 99, 1, 'mapped', 0, now(), now())"
            )
        )
        link = asyncio.create_task(put_link(adapter_client_with_nso, 10, 5, link_body(1, "raced")))
        await _wait_for_lock_wait(rival_engine)
        await rival.commit()

    resp = await asyncio.wait_for(link, timeout=30)
    assert resp.status_code == 409, resp.text
    assert resp.json()["error"]["detail"] == {"reason": "identity_claimed"}
    assert await owner_of(10) is None
    assert await fences(1, 10) == (5, 5)


async def test_targets_that_keep_moving_answer_retry_with_no_effect(adapter_client_with_nso, monkeypatch):
    import nso_adapter.core.link as link

    leftover = await seed_device(nso_device_name="moving", netbox_device_id=None, attributes=[])
    real_targets = link._targets
    calls = 0

    async def stale_discovery(db, *args):
        nonlocal calls
        calls += 1
        found = await real_targets(db, *args)
        # Every discovery misses the leftover the effect then finds: the world moved each time.
        return link._Targets(None, None, None) if calls % 2 else found

    monkeypatch.setattr(link, "_targets", stale_discovery)
    resp = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "moving"))
    assert resp.status_code == 409
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert calls == 6
    assert (await device_row(leftover)).netbox_device_id is None
    assert await fences(1, 10) == (None, None)


async def test_a_lock_wait_past_the_bound_answers_retry(adapter_client_with_nso, rival_engine, monkeypatch):
    import nso_adapter.core.link as link

    monkeypatch.setattr(link, "_LINK_LOCK_TIMEOUT_MS", 200)
    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "lock-bound"))).json()["device_id"]
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as holder:
        await holder.execute(sa.select(NetboxLink).where(NetboxLink.netbox_device_id == 10).with_for_update())
        resp = await put_link(adapter_client_with_nso, 10, 6, link_body(1, "lock-bound", attributes=("mtu",)))
        await holder.rollback()
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert await scope_of(device_id) == ["description"]
    async with session() as db:
        assert (await db.get(LinkHead, 1)).link_seq == 5


async def test_a_revoked_claim_restarts_the_pass(adapter_client_with_nso, monkeypatch):
    import nso_adapter.core.link as link
    from nso_adapter.store.models import DeviceClaim

    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "revoked"))).json()["device_id"]
    real_acquire = link._acquire_claims
    revoked: list[str] = []

    async def acquire_then_revoke(*args):
        held = await real_acquire(*args)
        if not revoked:
            revoked.append(held[0].token)
            async with session() as db:
                await db.execute(sa.delete(DeviceClaim).where(DeviceClaim.claim_token == held[0].token))
                await db.commit()
        return held

    monkeypatch.setattr(link, "_acquire_claims", acquire_then_revoke)
    resp = await put_link(adapter_client_with_nso, 10, 6, link_body(1, "revoked", attributes=("mtu",)))
    assert resp.status_code == 200, resp.text
    assert revoked
    assert await scope_of(device_id) == ["mtu"]


async def test_a_retirement_whose_owner_appears_after_discovery_restarts(adapter_client_with_nso, monkeypatch):
    import nso_adapter.core.link as link

    real_owner_targets = link._owner_targets
    appeared: list[int] = []

    async def discovery_then_owner(db, netbox_device_id):
        found = await real_owner_targets(db, netbox_device_id)
        if not appeared:
            appeared.append(await seed_device(nso_device_name="appeared", netbox_device_id=netbox_device_id))
        return found

    monkeypatch.setattr(link, "_owner_targets", discovery_then_owner)
    resp = await delete_link(adapter_client_with_nso, 10, 6, retire_body(32, None, None))
    assert resp.json() == {"outcome": "retired", "device_id": appeared[0], "link_seq": 6}
    assert await device_row(appeared[0]) is None


async def test_a_retirement_with_no_device_still_advances_the_fences(adapter_client_with_nso):
    resp = await delete_link(adapter_client_with_nso, 10, 6, retire_body(32, 3, None))
    assert resp.json() == {"outcome": "retired", "device_id": None, "link_seq": 6}
    assert await fences(3, 10) == (6, 6)


async def test_a_retirement_whose_owner_keeps_moving_answers_retry(adapter_client_with_nso, monkeypatch):
    import nso_adapter.core.link as link

    device_id = await seed_device(nso_device_name="moving-owner", netbox_device_id=10)

    real_owner_targets = link._owner_targets
    calls = 0

    async def alternating(db, netbox_device_id):
        nonlocal calls
        calls += 1
        return link._Targets(None, None, None) if calls % 2 else await real_owner_targets(db, netbox_device_id)

    monkeypatch.setattr(link, "_owner_targets", alternating)
    resp = await delete_link(adapter_client_with_nso, 10, 6, retire_body(32, None, None))
    assert resp.status_code == 409
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert await device_row(device_id) is not None


# ── harness ───────────────────────────────────────────────────────────────────


async def test_the_lock_wait_probe_sees_a_wait_that_starts_after_its_first_poll(rival_engine):
    polled = asyncio.Event()

    def observe_poll(_conn, _cursor, statement, *_args):
        if "pg_stat_activity" in statement:
            polled.set()

    sa.event.listen(rival_engine.sync_engine, "after_cursor_execute", observe_poll)
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as holder, maker() as waiter:
        await holder.execute(sa.text("SELECT pg_advisory_xact_lock(1930)"))
        probe = asyncio.create_task(_wait_for_lock_wait(rival_engine, timeout=5.0))
        await asyncio.wait_for(polled.wait(), timeout=5)
        blocked = asyncio.create_task(waiter.execute(sa.text("SELECT pg_advisory_xact_lock(1930)")))
        try:
            await asyncio.wait_for(probe, timeout=10)
        finally:
            await holder.rollback()
            await blocked
            await waiter.rollback()
