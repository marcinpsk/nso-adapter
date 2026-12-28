# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""The link under real contention (#1930): transient database refusals, the request budget, and races.

Every case holds real transactions on separate connections and proves the interleave by an
observed lock wait before it releases the other side.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
import uuid

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import async_sessionmaker

from nso_adapter.store.models import Device, DeviceClaim, ManagedScope
from tests.api.test_netbox_links import (
    delete_link,
    device_row,
    fences,
    link_body,
    link_key,
    mkey,
    owner_of,
    put_link,
    retire_body,
    scope_of,
)
from tests.conftest import VALID_TOKEN, seed_device, session
from tests.core.test_link_interleavings import _claim_contention, _provision_map, _wait_for_lock_wait

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}


def _intent_headers(push_seq: int, control_seq: int) -> dict[str, str]:
    return {**AUTH, "X-Push-Seq": str(push_seq), "X-Link-Control-Seq": str(control_seq)}


async def _claim_rows() -> list[int]:
    async with session() as db:
        return list((await db.scalars(sa.select(DeviceClaim.device_id))).all())


def _effect_budget(monkeypatch, budget_s: float, before=None) -> list[float]:
    """End the budget *budget_s* after the effect starts; the steps before it keep the full budget.

    A slow runner then cannot spend the budget before the effect. The list gets the effect start time.
    *before* runs after the claims and before the budget: a test takes its locks there. Do not poll for a
    lock wait of the effect: the budget can end the wait before a slow poll sees it.
    """
    import nso_adapter.core.link as link

    real = link._effect_within
    started: list[float] = []

    async def effect_within(db, effect, claims, _deadline):
        if not started:
            if before is not None:
                await before()
            started.append(time.monotonic())
        return await real(db, effect, claims, started[0] + budget_s)

    monkeypatch.setattr(link, "_effect_within", effect_within)
    return started


# ── item 1: deadlock and statement timeout restart the pass ─────────────────


async def test_a_deadlock_against_a_claimless_refresh_restarts_the_bind(
    adapter_client_with_nso, rival_engine, store_engine, monkeypatch
):
    """A refresh holds KEY SHARE on the device and asks for a family fence the bind holds."""
    from sqlalchemy import event
    from structlog.testing import capture_logs

    import nso_adapter.core.link as link
    import nso_adapter.store.db as store_db
    from nso_adapter.store.outcome_store import _FAMILY_ORDINAL

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "deadlock"))).json()["device_id"]
    ordinal = next(iter(_FAMILY_ORDINAL.values()))

    def late_deadlock_check(dbapi_connection, _record):
        cursor = dbapi_connection.cursor()
        cursor.execute("SET deadlock_timeout = '3s'")
        cursor.close()
        dbapi_connection.commit()  # the pool's rollback would undo the setting

    # Each wait is checked once: the rival must wait before the check of the bind, which its lock timeouts outlast.
    monkeypatch.setattr(link, "_LINK_LOCK_TIMEOUT_MS", 10_000)
    monkeypatch.setattr(store_db, "ABSORBED_SPAN_LOCK_TIMEOUT_MS", 10_000)
    monkeypatch.setattr(store_db, "ABSORBED_SPAN_STATEMENT_TIMEOUT_MS", 10_000)
    event.listen(store_engine.sync_engine, "connect", late_deadlock_check)
    await store_engine.dispose()
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    try:
        with capture_logs() as logs:
            async with maker() as refresh:
                await refresh.execute(sa.text("SET deadlock_timeout = '30s'"))
                await refresh.execute(sa.text("SELECT id FROM devices WHERE id = :id FOR KEY SHARE"), {"id": device_id})
                bind = asyncio.create_task(put_link(client, 10, 6, link_body(1, "deadlock", attributes=("mtu",))))
                await _wait_for_lock_wait(rival_engine)
                await refresh.execute(
                    sa.text("SELECT pg_advisory_xact_lock(:device_id, :ordinal)"),
                    {"device_id": device_id, "ordinal": ordinal},
                )
                await refresh.commit()
            resp = await asyncio.wait_for(bind, timeout=30)
    finally:
        event.remove(store_engine.sync_engine, "connect", late_deadlock_check)

    restarts = [record for record in logs if record["event"] == "link.pass_restarted"]
    assert [record.get("sqlstate") for record in restarts] == ["40P01"]
    assert resp.status_code == 200, resp.text
    assert await scope_of(device_id) == ["mtu"]
    assert await _claim_rows() == []


async def test_a_statement_timeout_answers_retry(adapter_client_with_nso, rival_engine, monkeypatch):
    import nso_adapter.core.link as link
    import nso_adapter.store.db as store_db

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "statement-timeout"))).json()["device_id"]
    monkeypatch.setattr(link, "_LINK_LOCK_TIMEOUT_MS", 10_000)
    monkeypatch.setattr(store_db, "ABSORBED_SPAN_LOCK_TIMEOUT_MS", 10_000)
    monkeypatch.setattr(store_db, "ABSORBED_SPAN_STATEMENT_TIMEOUT_MS", 300)
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as holder:
        # NO KEY UPDATE leaves the claim insert's key-share check free and stalls only the bind's row lock.
        await holder.execute(sa.text("SELECT id FROM devices WHERE id = :id FOR NO KEY UPDATE"), {"id": device_id})
        resp = await put_link(client, 10, 6, link_body(1, "statement-timeout", attributes=("mtu",)))
        await holder.rollback()
    assert resp.status_code == 409, resp.text
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert await scope_of(device_id) == ["description"]
    assert await fences(1, 10) == (5, 5)


# ── item 2: a replay or a stale request needs no claim ──────────────────────


async def test_a_replay_and_a_stale_bind_answer_at_once_while_the_device_is_claimed(
    adapter_client_with_nso, monkeypatch
):
    import nso_adapter.core.link as link
    from nso_adapter.config import get_config
    from nso_adapter.core.claim import acquire_claim, release_claim

    client = adapter_client_with_nso
    first = await put_link(client, 10, 5, link_body(1, "claimed-replay"))
    device_id = first.json()["device_id"]
    claim_attempts = 0
    real_acquire = link._acquire_claims

    async def counted(*args):
        nonlocal claim_attempts
        claim_attempts += 1
        return await real_acquire(*args)

    monkeypatch.setattr(link, "_acquire_claims", counted)
    get_config().intent_claim_wait_seconds = 10.0
    sync = await acquire_claim(device_id, "job")
    try:
        started = time.monotonic()
        replay = await put_link(client, 10, 5, link_body(1, "claimed-replay"))
        stale = await put_link(client, 10, 4, link_body(1, "claimed-replay"))
        elapsed = time.monotonic() - started
    finally:
        await release_claim(sync)
    assert (replay.status_code, replay.json()) == (200, first.json())
    assert stale.json()["error"]["detail"] == {"reason": "link_stale", "admitted_link_seq": 5}
    assert elapsed < 5.0
    assert claim_attempts == 0


async def test_a_retirement_replay_answers_at_once_while_the_device_is_claimed(adapter_client_with_nso, monkeypatch):
    import nso_adapter.core.link as link
    from nso_adapter.core.claim import acquire_claim, release_claim

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(2, "claimed-retire"))).json()["device_id"]
    superseded = await delete_link(client, 10, 6, retire_body(31, 1, mkey(1)))
    assert superseded.json()["outcome"] == "superseded"
    monkeypatch.setattr(link, "RETIREMENT_CLAIM_WAIT_S", 10.0)
    sync = await acquire_claim(device_id, "job")
    try:
        started = time.monotonic()
        replay = await delete_link(client, 10, 6, retire_body(31, 1, mkey(1)))
        elapsed = time.monotonic() - started
    finally:
        await release_claim(sync)
    assert (replay.status_code, replay.json()) == (200, superseded.json())
    assert elapsed < 5.0


# ── item 3: a vanished device restarts discovery ────────────────────────────


async def test_a_device_offboarded_after_discovery_restarts_the_bind(adapter_client_with_nso, monkeypatch):
    import nso_adapter.core.link as link
    from nso_adapter.config import get_config

    device_id = await seed_device(nso_device_name="vanishing", netbox_device_id=10)
    real_targets = link._targets
    retired: list[dict] = []

    async def discovery_then_retirement(db, *args):
        found = await real_targets(db, *args)
        if not retired:
            request = link.RetireRequest(10, 6, 31, None, frozenset({None}))
            retired.append(await link.retire(request))
        return found

    monkeypatch.setattr(link, "_targets", discovery_then_retirement)
    # A gone device restarts at once; waiting out this whole claim budget was the bug.
    get_config().intent_claim_wait_seconds = 10.0
    started = time.monotonic()
    resp = await put_link(adapter_client_with_nso, 10, 7, link_body(1, "vanishing"))
    elapsed = time.monotonic() - started

    assert retired[0]["outcome"] == "retired"
    assert resp.status_code == 200, resp.text
    assert resp.json()["created"] is True
    assert resp.json()["device_id"] != device_id
    assert elapsed < 5.0


# ── item 4: a provision replay maps only a device already linked to N ───────


async def test_a_provision_replay_never_adopts_an_unlinked_leftover(adapter_client_with_nso):
    from nso_adapter.core.claim import release_claim
    from nso_adapter.core.onboarding import ProvisionLinkStale

    attempt = uuid.uuid4()
    device_id, reg = await _provision_map(10, "replay-leftover", 7, attempt)
    await release_claim(reg)
    cleanup = await adapter_client_with_nso.delete(f"/api/v1/devices/{device_id}", headers=AUTH)
    assert cleanup.status_code == 204
    leftover = await seed_device(nso_device_name="replay-leftover", netbox_device_id=None, attributes=[])

    with pytest.raises(ProvisionLinkStale):
        await _provision_map(10, "replay-leftover", 7, attempt)
    assert (await device_row(leftover)).netbox_device_id is None
    assert await _claim_rows() == []


# ── item 8: races on one NetBox device ──────────────────────────────────────


async def _first_then_second(rival_engine, monkeypatch, netbox_device_id: int, first, second):
    """Run *first* until it waits on N's fence, start *second* behind its claim, then let both finish."""
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as holder:
        await holder.execute(
            sa.text("SELECT 1 FROM netbox_link WHERE netbox_device_id = :n FOR UPDATE"), {"n": netbox_device_id}
        )
        first_task = asyncio.create_task(first)
        await _wait_for_lock_wait(rival_engine)
        contended = _claim_contention(monkeypatch)
        second_task = asyncio.create_task(second)
        await asyncio.wait_for(contended.wait(), timeout=30)
        assert not first_task.done() and not second_task.done()
        await holder.rollback()
    return await asyncio.wait_for(first_task, timeout=30), await asyncio.wait_for(second_task, timeout=30)


async def test_a_bind_then_a_retirement_of_one_netbox_device(adapter_client_with_nso, rival_engine, monkeypatch):
    import nso_adapter.core.link as link

    monkeypatch.setattr(link, "RETIREMENT_CLAIM_WAIT_S", 10.0)
    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "bind-retire"))).json()["device_id"]
    bound, retired = await _first_then_second(
        rival_engine,
        monkeypatch,
        10,
        put_link(client, 10, 6, link_body(1, "bind-retire", attributes=("mtu",))),
        delete_link(client, 10, 7, retire_body(31, 1, mkey(1))),
    )
    assert bound.status_code == 200, bound.text
    assert retired.json() == {"outcome": "retired", "device_id": device_id, "link_seq": 7}
    assert await device_row(device_id) is None
    assert await fences(1, 10) == (7, 7)


async def test_a_retirement_then_a_delayed_bind_of_one_netbox_device(
    adapter_client_with_nso, rival_engine, monkeypatch
):
    import nso_adapter.core.link as link

    monkeypatch.setattr(link, "RETIREMENT_CLAIM_WAIT_S", 10.0)
    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "retire-bind"))).json()["device_id"]
    retired, bound = await _first_then_second(
        rival_engine,
        monkeypatch,
        10,
        delete_link(client, 10, 7, retire_body(31, 1, mkey(1))),
        put_link(client, 10, 6, link_body(1, "retire-bind", attributes=("mtu",))),
    )
    assert retired.json()["outcome"] == "retired"
    assert bound.json()["error"]["detail"] == {"reason": "link_stale", "admitted_link_seq": 7}
    assert await device_row(device_id) is None
    assert await owner_of(10) is None


@pytest.mark.parametrize("older_first", [True, False], ids=["older-first", "newer-first"])
async def test_two_binds_of_one_netbox_device_from_two_rows(
    adapter_client_with_nso, rival_engine, monkeypatch, older_first
):
    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "two-rows"))).json()["device_id"]
    older = put_link(client, 10, 6, link_body(1, "two-rows", attributes=("mtu",)))
    newer = put_link(client, 10, 7, link_body(2, "two-rows", attributes=("description", "enabled")))
    if older_first:
        older_resp, newer_resp = await _first_then_second(rival_engine, monkeypatch, 10, older, newer)
        assert older_resp.status_code == 200, older_resp.text
    else:
        newer_resp, older_resp = await _first_then_second(rival_engine, monkeypatch, 10, newer, older)
        assert older_resp.json()["error"]["detail"] == {"reason": "link_stale", "admitted_link_seq": 7}
    assert newer_resp.json()["device_id"] == device_id
    assert await scope_of(device_id) == ["description", "enabled"]
    assert await link_key(10) == (2, None)
    assert await fences(2, 10) == (7, 7)


async def test_an_intent_admitted_before_a_bind_commits_is_accepted(adapter_client_with_nso, rival_engine):
    """A key-share holder stalls the bind at the device row; the intent takes its document lock first."""
    client = adapter_client_with_nso
    linked = (await put_link(client, 10, 5, link_body(1, "intent-first"))).json()
    device_id, control = linked["device_id"], linked["control_link_seq"]
    url = f"/api/v1/devices/{device_id}/vlan-intent"
    body = {"vlans": [{"vlan_id": 10, "name": "ten"}]}
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as holder:
        await holder.execute(sa.text("SELECT id FROM devices WHERE id = :id FOR KEY SHARE"), {"id": device_id})
        bind = asyncio.create_task(put_link(client, 10, 6, link_body(1, "intent-first", attributes=("mtu",))))
        await _wait_for_lock_wait(rival_engine)
        intent = await client.put(url, json=body, headers=_intent_headers(7, control))
        assert intent.status_code == 200, intent.text
        await holder.rollback()
    new_control = (await asyncio.wait_for(bind, timeout=30)).json()["control_link_seq"]
    assert new_control == 6
    late = await client.put(url, json=body, headers=_intent_headers(8, control))
    assert late.json()["error"]["code"] == "link_not_ready"


async def test_an_intent_behind_a_bind_that_changes_control_is_refused(adapter_client_with_nso, rival_engine):
    """The bind holds the device row while it waits on a scope row; the intent queues behind it."""
    client = adapter_client_with_nso
    linked = (await put_link(client, 10, 5, link_body(1, "bind-first"))).json()
    device_id, control = linked["device_id"], linked["control_link_seq"]
    url = f"/api/v1/devices/{device_id}/vlan-intent"
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as holder:
        await holder.execute(sa.select(ManagedScope).where(ManagedScope.device_id == device_id).with_for_update())
        bind = asyncio.create_task(put_link(client, 10, 6, link_body(1, "bind-first", attributes=("mtu",))))
        await _wait_for_lock_wait(rival_engine)
        intent = asyncio.create_task(
            client.put(url, json={"vlans": [{"vlan_id": 10, "name": "ten"}]}, headers=_intent_headers(7, control))
        )
        await _wait_for_lock_wait(rival_engine, count=2)
        await holder.rollback()
    assert (await asyncio.wait_for(bind, timeout=30)).json()["control_link_seq"] == 6
    refused = await asyncio.wait_for(intent, timeout=30)
    assert refused.status_code == 409, refused.text
    assert refused.json()["error"] == {
        "code": "link_not_ready",
        "message": refused.json()["error"]["message"],
        "detail": {"control_link_seq": 6},
    }


async def test_7_a_refused_first_bind_makes_a_pending_orphan_retirement_stale(adapter_client_with_nso):
    client = adapter_client_with_nso
    orphan = await seed_device(nso_device_name="orphan-seven", netbox_device_id=10)
    await seed_device(nso_device_name="claimed-seven", netbox_device_id=99)
    pending_orphan_retirement = retire_body(32, None, None)  # written at S=6, delivered late

    refused = await put_link(client, 10, 7, link_body(1, "claimed-seven", expected=None))
    assert refused.json()["error"]["detail"] == {"reason": "identity_claimed"}
    assert await fences(1, 10) == (7, 7)
    assert await link_key(10) == (None, None)

    late = await delete_link(client, 10, 6, pending_orphan_retirement)
    assert late.json()["error"]["detail"] == {"reason": "link_stale", "admitted_link_seq": 7}
    assert (await device_row(orphan)).netbox_device_id == 10


# ── item 9: one request never outlasts the link budget ──────────────────────


@pytest.mark.parametrize("operation", ["bind", "retire"])
async def test_one_request_never_outlasts_the_link_budget(
    adapter_client_with_nso, rival_engine, monkeypatch, operation
):
    import nso_adapter.core.link as link

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "budget"))).json()["device_id"]
    monkeypatch.setattr(link, "LINK_REQUEST_BUDGET_S", 1.0)
    monkeypatch.setattr(link, "_LINK_LOCK_TIMEOUT_MS", 10_000)
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as holder:
        await holder.execute(sa.text("SELECT 1 FROM netbox_link WHERE netbox_device_id = 10 FOR UPDATE"))
        started = time.monotonic()
        if operation == "bind":
            resp = await put_link(client, 10, 6, link_body(1, "budget", attributes=("mtu",)))
        else:
            resp = await delete_link(client, 10, 6, retire_body(31, 1, mkey(1)))
        elapsed = time.monotonic() - started
        await holder.rollback()
    assert resp.status_code == 409, resp.text
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert elapsed < 6.0
    assert await _claim_rows() == []
    assert await fences(1, 10) == (5, 5)
    assert await scope_of(device_id) == ["description"]
    async with session() as db:
        assert await db.get(Device, device_id) is not None


async def test_a_claim_release_outlasts_a_cancelled_effect_that_ends_within_its_statement_bound(
    adapter_client_with_nso, rival_engine, monkeypatch
):
    """Another session holds the claim row past 3 s after the budget cancel; the release waits it out."""
    import nso_adapter.core.link as link

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "release-bound"))).json()["device_id"]
    held = asyncio.Event()
    finished: list[float] = []

    async def timed_bind():
        resp = await put_link(client, 10, 6, link_body(1, "release-bound", attributes=("mtu",)))
        finished.append(time.monotonic())
        return resp

    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as claim_holder:

        async def hold_claim():
            row = sa.text("SELECT 1 FROM device_claim WHERE device_id = :id FOR UPDATE")
            assert await claim_holder.scalar(row, {"id": device_id}) == 1
            held.set()

        effect_started = _effect_budget(monkeypatch, 1.0, before=hold_claim)
        bind = asyncio.create_task(timed_bind())
        await asyncio.wait_for(held.wait(), timeout=30)
        started = effect_started[0]
        # The holder ends after the old 3 s release bound and inside the new one.
        await asyncio.sleep(max(0.0, started + 1.0 + 4.0 - time.monotonic()))
        await claim_holder.rollback()
        resp = await asyncio.wait_for(bind, timeout=10)
    assert await _claim_rows() == []
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert finished[0] - started >= 1.0 + 4.0
    assert finished[0] - started < 1.0 + link.RELEASE_LOCK_TIMEOUT_MS / 1000 + 1.0


async def test_the_reaper_clears_a_stranded_link_claim_long_before_other_claims(adapter_client_with_nso):
    from datetime import UTC, datetime, timedelta

    import nso_adapter.core.link as link
    from nso_adapter.core.claim import (
        CLAIM_STALE_AFTER,
        LINK_CLAIM_STALE_AFTER,
        acquire_claim,
        release_claim,
        revoke_stale_claims,
    )

    # A link claim never lives past the request budget and its release bound.
    assert LINK_CLAIM_STALE_AFTER > link.LINK_REQUEST_BUDGET_S + link.RELEASE_LOCK_TIMEOUT_MS / 1000 + 30
    assert LINK_CLAIM_STALE_AFTER < CLAIM_STALE_AFTER
    stranded = await seed_device(nso_device_name="stranded-link", netbox_device_id=10)
    pushing = await seed_device(nso_device_name="pushing-intent", netbox_device_id=11)
    link_claim = await acquire_claim(stranded, "link")
    intent_claim = await acquire_claim(pushing, "intent_put")
    async with session() as db:
        await db.execute(
            sa.update(DeviceClaim).values(
                heartbeat_at=datetime.now(UTC) - timedelta(seconds=LINK_CLAIM_STALE_AFTER + 10)
            )
        )
        await db.commit()

    revoked = await revoke_stale_claims()
    assert [(entry.device_id, entry.purpose) for entry in revoked] == [(stranded, "link")]
    assert await _claim_rows() == [pushing]
    await release_claim(intent_claim)
    assert link_claim is not None


# ── round 4: a device with a long history can be retired ────────────────────

_HISTORY_ROWS = 200_000
#: Other devices' current pointers: each history row's delete checks them (no index on attempt_id).
_PEER_DEVICES, _PEER_FAMILIES = 40, 25


async def _seed_refresh_history(device_id: int, rows: int) -> None:
    """Insert *rows* refresh outcomes for the device, and a production-sized pointer table."""
    async with session() as db:
        await db.execute(
            sa.text(
                "INSERT INTO refresh_outcome (device_id, family, refresh_source, source_epoch, read_outcome, "
                "started_at, result, succeeded, completed_at) "
                "SELECT :device_id, 'interface_ip', 'poll', 1, 'present', now(), 'replaced', true, now() "
                "FROM generate_series(1, :rows)"
            ),
            {"device_id": device_id, "rows": rows},
        )
        await db.execute(
            sa.text(
                "INSERT INTO refresh_outcome_pointer (device_id, family, attempt_id, updated_at) "
                "SELECT :device_id, 'interface_ip', max(id), now() FROM refresh_outcome WHERE device_id = :device_id"
            ),
            {"device_id": device_id},
        )
        await db.execute(
            sa.text(
                "INSERT INTO devices (nso_instance, nso_device_name, netbox_device_id, source_epoch, mapping_status, "
                "control_link_seq, created_at, updated_at) "
                "SELECT 'nso-dev', 'history-peer-' || g, 1000 + g, 1, 'mapped', 0, now(), now() "
                "FROM generate_series(1, :peers) AS g"
            ),
            {"peers": _PEER_DEVICES},
        )
        await db.execute(
            sa.text(
                "INSERT INTO refresh_outcome (device_id, family, refresh_source, source_epoch, read_outcome, started_at) "
                "SELECT d.id, 'f' || f, 'poll', 1, 'present', now() "
                "FROM devices AS d CROSS JOIN generate_series(1, :families) AS f "
                "WHERE d.nso_device_name LIKE 'history-peer-%'"
            ),
            {"families": _PEER_FAMILIES},
        )
        await db.execute(
            sa.text(
                "INSERT INTO refresh_outcome_pointer (device_id, family, attempt_id, updated_at) "
                "SELECT device_id, family, id, now() FROM refresh_outcome WHERE device_id <> :device_id"
            ),
            {"device_id": device_id},
        )
        await db.commit()


async def test_a_device_with_a_long_history_is_retired(adapter_client_with_nso):
    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "long-history"))).json()["device_id"]
    await _seed_refresh_history(device_id, _HISTORY_ROWS)

    started = time.monotonic()
    resp = await delete_link(client, 10, 6, retire_body(31, 1, mkey(1)))
    elapsed = time.monotonic() - started

    assert resp.status_code == 200, f"{resp.text} after {elapsed:.1f} s"
    assert resp.json() == {"outcome": "retired", "device_id": device_id, "link_seq": 6}
    assert await device_row(device_id) is None
    async with session() as db:
        history = await db.scalar(
            sa.text("SELECT count(*) FROM refresh_outcome WHERE device_id = :id"), {"id": device_id}
        )
        pointers = await db.scalar(
            sa.text("SELECT count(*) FROM refresh_outcome_pointer WHERE device_id = :id"), {"id": device_id}
        )
    assert (history, pointers) == (0, 0)


async def test_a_cancelled_effect_is_ended_even_when_its_cancel_request_is_lost(
    adapter_client_with_nso, rival_engine, monkeypatch
):
    """The driver's CancelRequest never reaches the server; the adapter cancels the backend itself."""
    import asyncpg.connect_utils
    from structlog.testing import capture_logs

    import nso_adapter.core.link as link

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "lost-cancel"))).json()["device_id"]
    effect_started = _effect_budget(monkeypatch, 1.0)
    monkeypatch.setattr(link, "_LINK_LOCK_TIMEOUT_MS", 20_000)

    async def lost_cancel_request(**_kwargs):
        return None  # the network drops the CancelRequest

    real_cancel = link._cancel_backend
    effect_pids: list[int] = []

    async def recorded_cancel(pid, backend_start):
        effect_pids.append(pid)
        await real_cancel(pid, backend_start)

    monkeypatch.setattr(asyncpg.connect_utils, "_cancel", lost_cancel_request)
    monkeypatch.setattr(link, "_cancel_backend", recorded_cancel)
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with rival_engine.connect() as probe, maker() as fence_holder:
        await fence_holder.execute(sa.text("SELECT 1 FROM netbox_link WHERE netbox_device_id = 10 FOR UPDATE"))
        with capture_logs() as logs:
            bind = put_link(client, 10, 6, link_body(1, "lost-cancel", attributes=("mtu",)))
            resp = await asyncio.wait_for(bind, timeout=30)
        elapsed = time.monotonic() - effect_started[0]
        [effect_pid] = effect_pids
        gone_by = time.monotonic() + 2.0
        while time.monotonic() < gone_by:
            await probe.rollback()  # pg_stat_activity is a snapshot per transaction
            alive = await probe.scalar(
                sa.text("SELECT count(*) FROM pg_stat_activity WHERE pid = :pid"), {"pid": effect_pid}
            )
            if not alive:
                break
            await asyncio.sleep(0.05)
        await fence_holder.rollback()
    # The driver closes the cancelled connection within its own 2 s; the rival held the lock for longer.
    assert elapsed < 1.0 + 2.0 + 2.0 + 2.0
    assert alive == 0
    exhausted = [record for record in logs if record["event"] == "link.budget_exhausted"]
    assert [record.get("backend_cancelled") for record in exhausted] == [True]
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert await _claim_rows() == []
    assert await scope_of(device_id) == ["description"]


@pytest.mark.parametrize("failure", ["pool_timeout", "hang", "too_many_connections"])
async def test_a_failed_backend_cancel_still_answers_retry(adapter_client_with_nso, rival_engine, monkeypatch, failure):
    """The cancel's pool checkout times out, hangs or is refused; the request still answers retry within its bound."""
    import contextlib

    from asyncpg.exceptions import TooManyConnectionsError
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError
    from structlog.testing import capture_logs

    import nso_adapter.core.link as link

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "cancel-fails"))).json()["device_id"]
    effect_started = _effect_budget(monkeypatch, 1.0)
    cancelling = asyncio.Event()
    real_cancel, real_session = link._cancel_backend, link.session

    async def cancel_marked(pid, backend_start):
        cancelling.set()
        try:
            await real_cancel(pid, backend_start)
        finally:
            cancelling.clear()

    @contextlib.asynccontextmanager
    async def hanging_checkout():
        await asyncio.sleep(30)
        yield None

    def checkout():
        if not cancelling.is_set():
            return real_session()
        if failure == "hang":
            return hanging_checkout()
        if failure == "too_many_connections":
            # The dialect passes a connect-time server refusal through untranslated.
            raise TooManyConnectionsError("sorry, too many clients already")
        raise PoolTimeoutError("QueuePool limit reached, connection timed out")

    monkeypatch.setattr(link, "_cancel_backend", cancel_marked)
    monkeypatch.setattr(link, "session", checkout)
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as fence_holder:
        await fence_holder.execute(sa.text("SELECT 1 FROM netbox_link WHERE netbox_device_id = 10 FOR UPDATE"))
        with capture_logs() as logs:
            request = put_link(client, 10, 6, link_body(1, "cancel-fails", attributes=("mtu",)))
            resp = await asyncio.wait_for(request, timeout=30)
        elapsed = time.monotonic() - effect_started[0]
        await fence_holder.rollback()
    assert resp.status_code == 409, resp.text
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert elapsed < 1.0 + 2.0 + 2.0 + 2.0
    failed = [record for record in logs if record["event"] == "link.backend_cancel_failed"]
    expected_reason = {
        "hang": "timeout",
        "pool_timeout": "pool_timeout",
        "too_many_connections": "TooManyConnectionsError",
    }
    assert [record["reason"] for record in failed] == [expected_reason[failure]]
    assert await _claim_rows() == []
    assert await scope_of(device_id) == ["description"]


# ── review: a cancellation never strands a claim the request committed ──────


async def _until_no_claim_rows(timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if not await _claim_rows():
            return
        await asyncio.sleep(0.05)


async def test_a_request_cancelled_after_the_claim_commit_leaves_no_claim(adapter_client_with_nso, monkeypatch):
    """The request is cancelled after the claim INSERT committed and before the attempt returned."""
    import nso_adapter.core.claim as claim
    import nso_adapter.core.link as link

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "cancel-after-commit"))).json()["device_id"]
    real_acquire = claim.acquire_claim
    request_task: list[asyncio.Task] = []

    async def committed_then_cancelled(*args, **kwargs):
        reg = await real_acquire(*args, **kwargs)
        request_task[0].cancel()
        await asyncio.sleep(0.2)
        return reg

    monkeypatch.setattr(claim, "acquire_claim", committed_then_cancelled)
    control = link.LinkControl(frozenset({"mtu"}), False, True, None, None)
    request = link.BindRequest(10, 6, 1, "nso-dev", "cancel-after-commit", device_id, control)
    request_task.append(asyncio.create_task(link.bind(request)))
    with pytest.raises(asyncio.CancelledError):
        await request_task[0]
    await _until_no_claim_rows()
    assert await _claim_rows() == []
    assert await scope_of(device_id) == ["description"]


async def test_a_claim_attempt_past_the_budget_is_left_to_finish_and_releases_its_claim(
    adapter_client_with_nso, monkeypatch
):
    """The budget never cancels a claim attempt, because a cancelled attempt can leave its COMMIT in doubt."""
    import nso_adapter.core.link as link

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "slow-attempt"))).json()["device_id"]
    monkeypatch.setattr(link, "LINK_REQUEST_BUDGET_S", 1.0)
    real_acquire = link.acquire_claim_resolving
    cancelled: list[bool] = []
    acquired = asyncio.Event()

    async def slow_checkout_then_acquire(*args, **kwargs):
        try:
            await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            cancelled.append(True)
            raise
        reg = await real_acquire(*args, **kwargs)
        acquired.set()
        return reg

    monkeypatch.setattr(link, "acquire_claim_resolving", slow_checkout_then_acquire)
    started = time.monotonic()
    resp = await put_link(client, 10, 6, link_body(1, "slow-attempt", attributes=("mtu",)))
    elapsed = time.monotonic() - started
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert elapsed < 1.0 + 1.0
    await asyncio.wait_for(acquired.wait(), timeout=10)
    await _until_no_claim_rows()
    assert cancelled == []
    assert await _claim_rows() == []
    assert await scope_of(device_id) == ["description"]


# ── review: the request budget covers every step before the commit ─────────


async def _answered_within(request: asyncio.Task, bound_s: float) -> bool:
    done, _pending = await asyncio.wait({request}, timeout=bound_s)
    return request in done


@pytest.mark.parametrize("operation", ["bind", "retire"])
@pytest.mark.parametrize("table", ["netbox_link", "devices"], ids=["replay-read", "discovery"])
async def test_a_stalled_read_before_the_claims_answers_retry_within_the_budget(
    adapter_client_with_nso, rival_engine, monkeypatch, operation, table
):
    import nso_adapter.core.link as link

    client = adapter_client_with_nso
    (await put_link(client, 10, 5, link_body(1, "stalled-read"))).json()
    monkeypatch.setattr(link, "LINK_REQUEST_BUDGET_S", 1.0)
    if operation == "bind":
        send = put_link(client, 10, 6, link_body(1, "stalled-read", attributes=("mtu",)))
    else:
        send = delete_link(client, 10, 6, retire_body(31, 1, mkey(1)))
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as holder:
        await holder.execute(sa.text(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        request = asyncio.create_task(send)
        answered = await _answered_within(request, 1.0 + 2.0 + 2.0)
        await holder.rollback()
    resp = await asyncio.wait_for(request, timeout=30)
    assert answered, "the request outlived its budget behind a stalled read"
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert await _claim_rows() == []
    assert await fences(1, 10) == (5, 5)


async def test_a_stalled_claim_wait_answers_retry_within_the_budget(adapter_client_with_nso, rival_engine, monkeypatch):
    """The device is claimed, and the existence check of the claim wait stalls behind a table lock."""
    import nso_adapter.core.link as link
    from nso_adapter.config import get_config
    from nso_adapter.core.claim import acquire_claim, release_claim

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "stalled-claim"))).json()["device_id"]
    monkeypatch.setattr(link, "LINK_REQUEST_BUDGET_S", 1.0)
    get_config().intent_claim_wait_seconds = 10.0
    real_acquire = link.acquire_claim_resolving
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    sync = await acquire_claim(device_id, "job")
    async with maker() as holder:

        async def contended_then_stalled(*args, **kwargs):
            reg = await real_acquire(*args, **kwargs)
            if reg is None:
                await holder.execute(sa.text("LOCK TABLE devices IN ACCESS EXCLUSIVE MODE"))
            return reg

        monkeypatch.setattr(link, "acquire_claim_resolving", contended_then_stalled)
        request = asyncio.create_task(put_link(client, 10, 6, link_body(1, "stalled-claim", attributes=("mtu",))))
        answered = await _answered_within(request, 1.0 + 2.0 + 2.0)
        await holder.rollback()
    resp = await asyncio.wait_for(request, timeout=30)
    await release_claim(sync)
    assert answered, "the request outlived its budget in the claim wait"
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert await _claim_rows() == []
    assert await scope_of(device_id) == ["description"]


async def test_a_stalled_connection_checkout_of_the_effect_answers_retry_within_the_budget(
    adapter_client_with_nso, monkeypatch
):
    """The claims are held, and the pool checkout of the effect transaction does not return."""
    from sqlalchemy import event
    from sqlalchemy.util import await_only

    import nso_adapter.core.link as link
    from nso_adapter.store.db import get_engine

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "stalled-checkout"))).json()["device_id"]
    monkeypatch.setattr(link, "LINK_REQUEST_BUDGET_S", 1.0)
    real_acquire = link._acquire_claims
    claimed = asyncio.Event()

    async def acquire_then_mark(*args):
        held = await real_acquire(*args)
        claimed.set()
        return held

    def stall_the_next_checkout(*_args):
        if claimed.is_set():
            claimed.clear()
            await_only(asyncio.sleep(30))

    monkeypatch.setattr(link, "_acquire_claims", acquire_then_mark)
    engine = get_engine().sync_engine
    event.listen(engine, "checkout", stall_the_next_checkout)
    try:
        request = asyncio.create_task(put_link(client, 10, 6, link_body(1, "stalled-checkout", attributes=("mtu",))))
        answered = await _answered_within(request, 1.0 + 2.0 + 2.0)
        resp = await asyncio.wait_for(request, timeout=60)
    finally:
        event.remove(engine, "checkout", stall_the_next_checkout)
    assert answered, "the request outlived its budget in the checkout of its effect"
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert await _claim_rows() == []
    assert await scope_of(device_id) == ["description"]


async def test_a_cancel_call_that_stalls_mid_statement_ends_within_its_bound_and_the_driver_close(
    adapter_client_with_nso, rival_engine, monkeypatch
):
    """The cancel statement still runs at its bound and the driver's cancel request is lost.

    The cancel invalidates the connection, so the close is the driver's 2 s close, not a rollback.
    """
    import contextlib
    from datetime import UTC, datetime

    import asyncpg.connect_utils
    from structlog.testing import capture_logs

    import nso_adapter.core.link as link

    async def lost_cancel_request(**_kwargs):
        return None

    real_session = link.session

    @contextlib.asynccontextmanager
    async def stalled_statement():
        async with real_session() as db:
            real_scalar = db.scalar

            async def stalled(*args, **kwargs):
                await real_scalar(sa.text("SELECT pg_sleep(10)"))
                return await real_scalar(*args, **kwargs)

            db.scalar = stalled
            yield db

    monkeypatch.setattr(asyncpg.connect_utils, "_cancel", lost_cancel_request)
    monkeypatch.setattr(link, "session", stalled_statement)
    started = time.monotonic()
    with capture_logs() as logs:
        await link._cancel_backend(0, datetime.now(UTC))
    elapsed = time.monotonic() - started
    async with rival_engine.connect() as probe:
        await probe.execute(
            sa.text(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = current_database() AND query = 'SELECT pg_sleep(10)'"
            )
        )
    assert link._CANCEL_BOUND_S <= elapsed < link._CANCEL_BOUND_S + 2.0 + 1.0
    assert [record["reason"] for record in logs if record["event"] == "link.backend_cancel_failed"] == ["timeout"]


@contextlib.contextmanager
def _stall_once(engine, event_name: str, matches):
    """Stall the next matching engine event once the yielded switch is armed."""
    from sqlalchemy import event
    from sqlalchemy.util import await_only

    armed: list[bool] = []

    def stall(*args):
        if armed and matches(*args):
            armed.clear()
            await_only(asyncio.sleep(30))

    event.listen(engine, event_name, stall)
    try:
        yield armed
    finally:
        event.remove(engine, event_name, stall)


@pytest.mark.parametrize("cause", ["claim_lost", "stale_in_effect", "admission_exhausted", "lock_timeout"])
async def test_a_stalled_rollback_in_the_effect_answers_retry_within_the_budget(
    adapter_client_with_nso, rival_engine, monkeypatch, cause
):
    """The pass restarts, meets a lock timeout or a newer fence, or the sync admission fails; the rollback stalls."""
    import nso_adapter.core.jobs as jobs
    import nso_adapter.core.link as link

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "stalled-rollback"))).json()["device_id"]
    monkeypatch.setattr(link, "LINK_REQUEST_BUDGET_S", 1.0)
    if cause == "admission_exhausted":
        monkeypatch.setattr(jobs, "_ADMISSION_RETRIES", 0)
    monkeypatch.setattr(link, "_LINK_LOCK_TIMEOUT_MS", 200)
    real_acquire = link._acquire_claims
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as fence_holder:
        if cause == "lock_timeout":
            await fence_holder.execute(sa.text("SELECT 1 FROM link_head WHERE management_key = 1 FOR UPDATE"))
        answered, resp = await _stalled_rollback_request(client, link, real_acquire, rival_engine, monkeypatch, cause)
        await fence_holder.rollback()
    assert answered, "the request outlived its budget in a rollback of its effect"
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    await _until_no_claim_rows()
    assert await _claim_rows() == []
    assert await scope_of(device_id) == ["description"]


async def _stalled_rollback_request(client, link, real_acquire, rival_engine, monkeypatch, cause):
    from nso_adapter.store.db import get_engine

    with _stall_once(get_engine().sync_engine, "rollback", lambda _conn: True) as armed:

        async def acquire_then_interfere(*args):
            held = await real_acquire(*args)
            async with rival_engine.begin() as rival:
                if cause == "claim_lost":
                    await rival.execute(sa.delete(DeviceClaim).where(DeviceClaim.claim_token == held[0].token))
                elif cause == "stale_in_effect":
                    await rival.execute(
                        sa.text(
                            "UPDATE netbox_link SET link_seq = 9, last_op_kind = 'retire', last_op_id = '40', "
                            "key_management = NULL WHERE netbox_device_id = 10"
                        )
                    )
            armed.append(True)
            return held

        monkeypatch.setattr(link, "_acquire_claims", acquire_then_interfere)
        request = asyncio.create_task(put_link(client, 10, 6, link_body(1, "stalled-rollback", attributes=("mtu",))))
        answered = await _answered_within(request, 1.0 + 2.0 + 2.0)
        return answered, await asyncio.wait_for(request, timeout=60)


async def test_a_stalled_fence_flush_of_a_claimless_bind_answers_retry_within_the_budget(
    adapter_client_with_nso, monkeypatch
):
    """A first bind holds no claim, so no statement after the fence advance flushes it before the commit."""
    import nso_adapter.core.link as link
    from nso_adapter.store.db import get_engine

    client = adapter_client_with_nso
    monkeypatch.setattr(link, "LINK_REQUEST_BUDGET_S", 1.0)
    with _stall_once(
        get_engine().sync_engine,
        "before_cursor_execute",
        lambda _conn, _cursor, statement, *_rest: statement.startswith("UPDATE link_head"),
    ) as armed:
        armed.append(True)
        request = asyncio.create_task(put_link(client, 10, 5, link_body(1, "claimless-flush")))
        answered = await _answered_within(request, 1.0 + 2.0 + 2.0)
        resp = await asyncio.wait_for(request, timeout=60)
    assert answered, "the request outlived its budget in the flush before its commit"
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert await owner_of(10) is None
    assert await fences(1, 10) == (None, None)


async def test_every_step_spends_one_shared_budget(adapter_client_with_nso, rival_engine, monkeypatch):
    """The replay read waits 2 s of a 3 s budget and discovery stalls: a budget per step would answer after 5 s."""
    import nso_adapter.core.link as link

    client = adapter_client_with_nso
    (await put_link(client, 10, 5, link_body(1, "shared-budget"))).json()
    monkeypatch.setattr(link, "LINK_REQUEST_BUDGET_S", 3.0)
    maker = async_sessionmaker(rival_engine, expire_on_commit=False)
    async with maker() as replay_holder, maker() as discovery_holder:
        await replay_holder.execute(sa.text("LOCK TABLE netbox_link IN ACCESS EXCLUSIVE MODE"))
        await discovery_holder.execute(sa.text("LOCK TABLE devices IN ACCESS EXCLUSIVE MODE"))
        started = time.monotonic()
        request = asyncio.create_task(put_link(client, 10, 6, link_body(1, "shared-budget", attributes=("mtu",))))
        await _wait_for_lock_wait(rival_engine)  # the budget runs from before this wait
        await asyncio.sleep(2.0)  # the replay read waits 2 s of its budget
        await replay_holder.rollback()
        answered = await _answered_within(request, 1.8)
        elapsed = time.monotonic() - started
        await discovery_holder.rollback()
    resp = await asyncio.wait_for(request, timeout=30)
    assert answered, f"the request answered only after {elapsed:.1f} s"
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert await fences(1, 10) == (5, 5)


async def test_an_effect_that_resumes_after_the_budget_does_not_commit(adapter_client_with_nso, monkeypatch):
    """The event loop is blocked past the budget after the last statement of the effect; the timer has not run."""
    from sqlalchemy import event

    import nso_adapter.core.link as link
    from nso_adapter.store.db import get_engine

    client = adapter_client_with_nso
    device_id = (await put_link(client, 10, 5, link_body(1, "late-resume"))).json()["device_id"]
    _effect_budget(monkeypatch, 1.0)
    blocked: list[bool] = []
    real_cancel = link._cancel_backend
    cancels: list[int] = []

    async def counted_cancel(pid, backend_start):
        cancels.append(pid)
        await real_cancel(pid, backend_start)

    # No statement runs on the server, and a backend cancel could reach the next borrower of the connection.
    monkeypatch.setattr(link, "_cancel_backend", counted_cancel)

    def block_after_the_claim_drop(_conn, _cursor, statement, *_rest):
        if not blocked and statement.startswith("DELETE FROM device_claim"):
            blocked.append(True)
            time.sleep(1.2)

    engine = get_engine().sync_engine
    event.listen(engine, "after_cursor_execute", block_after_the_claim_drop)
    try:
        resp = await put_link(client, 10, 6, link_body(1, "late-resume", attributes=("mtu",)))
    finally:
        event.remove(engine, "after_cursor_execute", block_after_the_claim_drop)
    assert blocked
    assert resp.json()["error"]["detail"] == {"reason": "retry"}
    assert cancels == []
    await _until_no_claim_rows()
    assert await _claim_rows() == []
    assert await scope_of(device_id) == ["description"]
    assert await fences(1, 10) == (5, 5)
