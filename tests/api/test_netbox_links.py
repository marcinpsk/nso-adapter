# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""The link endpoint (#1930): one fenced transaction binds a management row to its adapter device.

``PUT /api/v1/netbox-devices/{N}/link`` resolves the target by owner and identity, never by
the plugin's stored id, replaces the control state and admits the sync, all in one
transaction under two fences. ``DELETE`` on the same path retires the device of N by
compare-and-set on the key that holds it.
"""

from __future__ import annotations

import uuid

import pytest
import sqlalchemy as sa

from nso_adapter.store.models import (
    DbInterface,
    Device,
    DeviceClaim,
    DeviceFailover,
    DeviceSettings,
    DeviceSettleCounter,
    Job,
    JobStatus,
    JobType,
    LinkHead,
    ManagedScope,
    NetboxLink,
)
from tests._secret_discipline import assert_text_omits
from tests.conftest import VALID_TOKEN, seed_device, session

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}


def link_body(
    management_key: int,
    name: str,
    *,
    instance: str = "nso-dev",
    expected: int | None = None,
    attributes: tuple[str, ...] = ("description",),
    auto_apply: bool = False,
    sync_before_apply: bool = True,
    primary_ip: str | None = None,
    oob_ip: str | None = None,
) -> dict:
    return {
        "management_key": management_key,
        "identity": {"nso_instance": instance, "nso_device_name": name},
        "expected_device_id": expected,
        "control": {
            "attributes": list(attributes),
            "auto_apply": auto_apply,
            "sync_before_apply": sync_before_apply,
            "primary_ip": primary_ip,
            "oob_ip": oob_ip,
        },
    }


def retire_body(retirement_id: int, management_key: int | None, *expected: dict | None) -> dict:
    return {"retirement_id": retirement_id, "management_key": management_key, "expected_keys": list(expected)}


def mkey(management_key: int) -> dict:
    return {"kind": "management", "management_key": management_key}


def pkey(attempt: uuid.UUID) -> dict:
    return {"kind": "provision", "provision_attempt_id": str(attempt)}


async def put_link(client, netbox_device_id: int, seq: int, body: dict):
    return await client.put(
        f"/api/v1/netbox-devices/{netbox_device_id}/link", json=body, headers={**AUTH, "X-Link-Seq": str(seq)}
    )


async def delete_link(client, netbox_device_id: int, seq: int, body: dict):
    return await client.request(
        "DELETE",
        f"/api/v1/netbox-devices/{netbox_device_id}/link",
        json=body,
        headers={**AUTH, "X-Link-Seq": str(seq)},
    )


async def device_row(device_id: int) -> Device | None:
    async with session() as db:
        return await db.get(Device, device_id)


async def owner_of(netbox_device_id: int) -> Device | None:
    async with session() as db:
        return await db.scalar(sa.select(Device).where(Device.netbox_device_id == netbox_device_id))


async def scope_of(device_id: int) -> list[str]:
    async with session() as db:
        rows = await db.scalars(sa.select(ManagedScope.attribute).where(ManagedScope.device_id == device_id))
        return sorted(rows.all())


async def fences(management_key: int | None, netbox_device_id: int) -> tuple[int | None, int | None]:
    async with session() as db:
        head = await db.get(LinkHead, management_key) if management_key is not None else None
        link = await db.get(NetboxLink, netbox_device_id)
        return (head.link_seq if head else None), (link.link_seq if link else None)


async def link_key(netbox_device_id: int) -> tuple[int | None, uuid.UUID | None] | None:
    async with session() as db:
        link = await db.get(NetboxLink, netbox_device_id)
        return None if link is None else (link.key_management, link.key_provision_attempt)


async def queued_syncs(device_id: int) -> list[int]:
    async with session() as db:
        rows = await db.scalars(
            sa.select(Job.id).where(
                Job.device_id == device_id, Job.job_type == JobType.sync, Job.status == JobStatus.queued
            )
        )
        return list(rows.all())


async def set_owner(device_id: int, netbox_device_id: int | None) -> None:
    async with session() as db:
        await db.execute(sa.update(Device).where(Device.id == device_id).values(netbox_device_id=netbox_device_id))
        await db.commit()


# ── contract ─────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("seq", [None, "0", "-1", str(2**63)], ids=["absent", "zero", "negative", "overflow"])
async def test_a_link_without_a_valid_sequence_is_refused(adapter_client_with_nso, seq):
    headers = AUTH if seq is None else {**AUTH, "X-Link-Seq": seq}
    resp = await adapter_client_with_nso.put(
        "/api/v1/netbox-devices/10/link", json=link_body(1, "contract"), headers=headers
    )
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "validation_error"
    assert await fences(1, 10) == (None, None)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda body: body.pop("control"),
        lambda body: body["control"].pop("oob_ip"),
        lambda body: body.update(extra=1),
        lambda body: body.update(management_key=0),
        lambda body: body["control"].update(attributes=["x" * 65]),
    ],
    ids=["no-control", "partial-control", "extra-field", "bad-key", "long-attribute"],
)
async def test_a_malformed_link_is_refused_before_any_lock(adapter_client_with_nso, mutate):
    body = link_body(1, "contract")
    mutate(body)
    resp = await put_link(adapter_client_with_nso, 10, 5, body)
    assert resp.status_code == 422, resp.text
    assert await fences(1, 10) == (None, None)


@pytest.mark.parametrize("field", ["primary_ip", "oob_ip"])
@pytest.mark.parametrize("address", ["not-an-address", "192.0.2.1/32", "", " 192.0.2.1 "])
async def test_an_invalid_management_address_is_refused(adapter_client_with_nso, field, address):
    body = link_body(1, "contract")
    body["control"][field] = address
    resp = await put_link(adapter_client_with_nso, 10, 5, body)
    assert resp.status_code == 422, resp.text
    locations = [error["loc"] for error in resp.json()["error"]["detail"]["errors"]]
    assert ["body", "control", field] in [loc[:3] for loc in locations], locations
    assert await owner_of(10) is None


async def test_an_unknown_nso_instance_is_refused(adapter_client_with_nso):
    resp = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "contract", instance="nso-nowhere"))
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "validation_error"
    assert_text_omits(resp.text, ["nso-nowhere"])
    assert await fences(1, 10) == (None, None)


# ── resolution cases (v2 r1 table) ───────────────────────────────────────────


async def test_case_i_creates_the_device_and_admits_its_sync(adapter_client_with_nso):
    resp = await put_link(
        adapter_client_with_nso,
        10,
        5,
        link_body(1, "case-i", attributes=("description", "mtu"), auto_apply=True, primary_ip="192.0.2.1"),
    )
    assert resp.status_code == 200, resp.text
    out = resp.json()
    device = await owner_of(10)
    assert out == {
        "device_id": device.id,
        "source_epoch": 1,
        "link_seq": 5,
        "control_link_seq": 5,
        "created": True,
        "rebound": True,
        "identity_changed": False,
        "sync_job_id": out["sync_job_id"],
    }
    assert (device.nso_instance, device.nso_device_name, device.control_link_seq) == ("nso-dev", "case-i", 5)
    assert await scope_of(device.id) == ["description", "mtu"]
    assert await queued_syncs(device.id) == [out["sync_job_id"]]
    async with session() as db:
        settings = await db.scalar(sa.select(DeviceSettings).where(DeviceSettings.device_id == device.id))
        failover = await db.scalar(sa.select(DeviceFailover).where(DeviceFailover.device_id == device.id))
    assert (settings.auto_apply, settings.sync_before_apply) == (True, True)
    assert (failover.primary_ip, failover.oob_ip) == ("192.0.2.1", None)
    assert await fences(1, 10) == (5, 5)
    assert await link_key(10) == (1, None)
    async with session() as db:
        assert await db.get(DeviceSettleCounter, device.id) is not None
        assert await db.scalar(sa.select(DeviceClaim.device_id)) is None


async def test_case_ii_adopts_an_identity_without_owner(adapter_client_with_nso):
    leftover = await seed_device(nso_device_name="case-ii", netbox_device_id=None, attributes=[])
    resp = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "case-ii"))
    assert resp.status_code == 200, resp.text
    out = resp.json()
    assert (out["device_id"], out["created"], out["rebound"], out["identity_changed"]) == (leftover, False, True, False)
    assert (await device_row(leftover)).netbox_device_id == 10
    assert await scope_of(leftover) == ["description"]


async def test_case_iii_refuses_an_identity_another_owner_holds(adapter_client_with_nso):
    foreign = await seed_device(nso_device_name="case-iii", netbox_device_id=99)
    resp = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "case-iii", expected=foreign))
    assert resp.status_code == 409
    error = resp.json()["error"]
    assert (error["code"], error["detail"]) == ("conflict", {"reason": "identity_claimed"})
    assert_text_omits(error["message"], ["99"])
    assert (await device_row(foreign)).netbox_device_id == 99
    assert await owner_of(10) is None
    # A refused bind advances both fences and leaves the key (v2 r3 change 8).
    assert await fences(1, 10) == (5, 5)
    assert await link_key(10) == (None, None)
    replay = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "case-iii", expected=foreign))
    assert (replay.status_code, replay.json()) == (409, resp.json())


async def test_case_iv_replaces_control_only(adapter_client_with_nso):
    first = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "case-iv"))).json()
    device_id = first["device_id"]
    resp = await put_link(
        adapter_client_with_nso, 10, 6, link_body(1, "case-iv", expected=device_id, attributes=("mtu",))
    )
    assert resp.status_code == 200, resp.text
    out = resp.json()
    assert (out["device_id"], out["created"], out["rebound"], out["identity_changed"]) == (
        device_id,
        False,
        False,
        False,
    )
    assert (out["source_epoch"], out["control_link_seq"]) == (1, 6)
    assert await scope_of(device_id) == ["mtu"]


async def test_a_no_op_link_keeps_the_control_link_sequence(adapter_client_with_nso):
    body = link_body(1, "no-op", primary_ip="192.0.2.1", oob_ip="198.51.100.1")
    device_id = (await put_link(adapter_client_with_nso, 10, 5, body)).json()["device_id"]
    body["expected_device_id"] = device_id
    resp = await put_link(adapter_client_with_nso, 10, 6, body)
    assert resp.status_code == 200
    assert (resp.json()["link_seq"], resp.json()["control_link_seq"]) == (6, 5)
    assert (await device_row(device_id)).control_link_seq == 5


async def test_case_v_rekeys_the_owned_device(adapter_client_with_nso):
    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "case-v-old"))).json()["device_id"]
    async with session() as db:
        db.add(DbInterface(device_id=device_id, name="GigabitEthernet0/1", kind="physical"))
        await db.commit()
    resp = await put_link(adapter_client_with_nso, 10, 6, link_body(1, "case-v-new", expected=device_id))
    assert resp.status_code == 200, resp.text
    out = resp.json()
    assert (out["device_id"], out["source_epoch"], out["identity_changed"], out["created"]) == (
        device_id,
        2,
        True,
        False,
    )
    device = await device_row(device_id)
    assert device.nso_device_name == "case-v-new"
    async with session() as db:
        assert await db.scalar(sa.select(DbInterface.id).where(DbInterface.device_id == device_id)) is None
        jobs = (await db.scalars(sa.select(Job.id).where(Job.device_id == device_id))).all()
    assert jobs == [out["sync_job_id"]]
    assert await scope_of(device_id) == ["description"]


async def test_the_control_document_replaces_settings_and_addresses(adapter_client_with_nso):
    first = link_body(
        1, "control", auto_apply=True, sync_before_apply=False, primary_ip="2001:DB8::1", oob_ip="2001:db8::2"
    )
    device_id = (await put_link(adapter_client_with_nso, 10, 5, first)).json()["device_id"]
    async with session() as db:
        failover = await db.scalar(sa.select(DeviceFailover).where(DeviceFailover.device_id == device_id))
    assert (failover.primary_ip, failover.oob_ip) == ("2001:db8::1", "2001:db8::2")

    second = link_body(1, "control", expected=device_id, attributes=())
    out = (await put_link(adapter_client_with_nso, 10, 6, second)).json()
    assert out["control_link_seq"] == 6
    async with session() as db:
        settings = await db.scalar(sa.select(DeviceSettings).where(DeviceSettings.device_id == device_id))
        failover = await db.scalar(sa.select(DeviceFailover).where(DeviceFailover.device_id == device_id))
    assert (settings.auto_apply, settings.sync_before_apply) == (False, True)
    assert (failover.primary_ip, failover.oob_ip) == (None, None)
    assert await scope_of(device_id) == []


async def test_a_queued_sync_is_the_admission_of_the_next_link(adapter_client_with_nso):
    first = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "queued-sync"))).json()
    second = (
        await put_link(
            adapter_client_with_nso, 10, 6, link_body(1, "queued-sync", expected=first["device_id"], attributes=())
        )
    ).json()
    assert second["sync_job_id"] == first["sync_job_id"]
    assert await queued_syncs(first["device_id"]) == [first["sync_job_id"]]


def test_every_link_refusal_reason_is_in_the_api_contract():
    from pathlib import Path

    from nso_adapter.api.netbox_links import _MESSAGES

    contract = (Path(__file__).resolve().parents[2] / "docs" / "api-contract.md").read_text()
    for reason in _MESSAGES:
        assert f"`{reason}`" in contract, reason


async def test_case_vi_refuses_a_leftover_identity(adapter_client_with_nso):
    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "case-vi-own"))).json()["device_id"]
    leftover = await seed_device(nso_device_name="case-vi-leftover", netbox_device_id=None, attributes=[])
    resp = await put_link(adapter_client_with_nso, 10, 6, link_body(1, "case-vi-leftover", expected=device_id))
    assert resp.status_code == 409
    assert resp.json()["error"]["detail"] == {"reason": "identity_leftover"}
    assert (await device_row(device_id)).nso_device_name == "case-vi-own"
    assert (await device_row(leftover)).netbox_device_id is None
    assert await fences(1, 10) == (6, 6)
    assert await link_key(10) == (1, None)


async def test_case_vii_refuses_an_identity_of_another_owner(adapter_client_with_nso):
    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "case-vii-own"))).json()["device_id"]
    foreign = await seed_device(nso_device_name="case-vii-foreign", netbox_device_id=99)
    resp = await put_link(adapter_client_with_nso, 10, 6, link_body(1, "case-vii-foreign", expected=device_id))
    assert resp.status_code == 409
    assert resp.json()["error"]["detail"] == {"reason": "identity_claimed"}
    assert (await device_row(device_id)).nso_device_name == "case-vii-own"
    foreign_row = await device_row(foreign)
    assert (foreign_row.netbox_device_id, foreign_row.source_epoch) == (99, 1)
    assert await scope_of(foreign) == ["description"]


async def test_the_plugins_stored_id_never_selects_a_device(adapter_client_with_nso):
    foreign = await seed_device(nso_device_name="stored-id-foreign", netbox_device_id=99, attributes=["mtu"])
    resp = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "stored-id-own", expected=foreign))
    assert resp.status_code == 200, resp.text
    out = resp.json()
    assert out["device_id"] != foreign
    assert (out["created"], out["rebound"]) == (True, True)
    foreign_row = await device_row(foreign)
    assert (foreign_row.nso_device_name, foreign_row.netbox_device_id) == ("stored-id-foreign", 99)
    assert await scope_of(foreign) == ["mtu"]


# ── fences ───────────────────────────────────────────────────────────────────


async def test_a_sequence_at_or_below_either_fence_is_stale(adapter_client_with_nso):
    first = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "fence"))
    device_id = first.json()["device_id"]

    older = await put_link(adapter_client_with_nso, 10, 4, link_body(1, "fence", attributes=("mtu",)))
    assert older.status_code == 409
    assert older.json()["error"]["detail"] == {"reason": "link_stale", "admitted_link_seq": 5}

    # Another management row for the same NetBox device meets NetboxLink[N].
    other_row = await put_link(adapter_client_with_nso, 10, 5, link_body(2, "fence", expected=device_id))
    assert other_row.status_code == 409
    assert other_row.json()["error"]["detail"]["reason"] == "link_stale"

    # The same management row for another NetBox device meets LinkHead[M].
    moved = await put_link(adapter_client_with_nso, 11, 3, link_body(1, "fence-moved"))
    assert moved.status_code == 409
    assert moved.json()["error"]["detail"] == {"reason": "link_stale", "admitted_link_seq": 5}

    assert await scope_of(device_id) == ["description"]
    assert await owner_of(11) is None
    assert await fences(1, 10) == (5, 5)
    assert await fences(2, 11) == (None, None)


async def test_an_equal_sequence_from_the_same_row_replays_the_stored_result(adapter_client_with_nso):
    first = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "replay"))
    device_id = first.json()["device_id"]
    async with session() as db:
        await db.execute(sa.update(Job).where(Job.device_id == device_id).values(status=JobStatus.running))
        await db.commit()

    replay = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "replay"))
    assert (replay.status_code, replay.json()) == (200, first.json())
    assert await queued_syncs(device_id) == []


async def test_job_admission_exhaustion_commits_nothing(adapter_client_with_nso, monkeypatch):
    import nso_adapter.core.jobs as jobs

    monkeypatch.setattr(jobs, "_ADMISSION_RETRIES", 0)
    resp = await put_link(adapter_client_with_nso, 10, 5, link_body(1, "exhausted"))
    assert resp.status_code == 503
    assert resp.json()["error"]["code"] == "job_admission_exhausted"
    assert await owner_of(10) is None
    assert await fences(1, 10) == (None, None)
    async with session() as db:
        assert await db.scalar(sa.select(Device.id).where(Device.nso_device_name == "exhausted")) is None


async def test_a_claimed_device_answers_device_busy_with_no_effect(adapter_client_with_nso):
    from nso_adapter.config import get_config
    from nso_adapter.core.claim import acquire_claim, release_claim

    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "busy"))).json()["device_id"]
    get_config().intent_claim_wait_seconds = 0.2
    sync = await acquire_claim(device_id, "job")
    try:
        resp = await put_link(adapter_client_with_nso, 10, 6, link_body(1, "busy-new", attributes=("mtu",)))
    finally:
        await release_claim(sync)
    assert resp.status_code == 409
    assert resp.json()["error"]["detail"] == {"reason": "device_busy"}
    assert (await device_row(device_id)).nso_device_name == "busy"
    assert await scope_of(device_id) == ["description"]
    assert await fences(1, 10) == (5, 5)


async def test_an_active_oob_replacement_is_refused_with_no_control_effect(adapter_client_with_nso):
    body = link_body(1, "oob", primary_ip="192.0.2.1", oob_ip="198.51.100.1")
    device_id = (await put_link(adapter_client_with_nso, 10, 5, body)).json()["device_id"]
    async with session() as db:
        await db.execute(
            sa.update(DeviceFailover).where(DeviceFailover.device_id == device_id).values(active_address="oob")
        )
        await db.commit()

    moved = link_body(1, "oob", expected=device_id, attributes=("mtu",), primary_ip="192.0.2.1", oob_ip="198.51.100.9")
    resp = await put_link(adapter_client_with_nso, 10, 6, moved)
    assert resp.status_code == 409
    assert resp.json()["error"]["detail"] == {"reason": "active_oob_conflict"}
    async with session() as db:
        failover = await db.scalar(sa.select(DeviceFailover).where(DeviceFailover.device_id == device_id))
    assert (failover.oob_ip, failover.failback_blocked_reason) == ("198.51.100.1", None)
    assert await scope_of(device_id) == ["description"]
    assert await fences(1, 10) == (6, 6)


# ── retirement ───────────────────────────────────────────────────────────────


async def test_a_retirement_with_the_holding_key_offboards_the_device(adapter_client_with_nso):
    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "retire-hit"))).json()["device_id"]
    resp = await delete_link(adapter_client_with_nso, 10, 6, retire_body(31, 1, mkey(1)))
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"outcome": "retired", "device_id": device_id, "link_seq": 6}
    assert await device_row(device_id) is None
    assert await fences(1, 10) == (6, 6)
    assert await link_key(10) == (None, None)
    replay = await delete_link(adapter_client_with_nso, 10, 6, retire_body(31, 1, mkey(1)))
    assert (replay.status_code, replay.json()) == (200, resp.json())


async def test_a_retirement_after_another_row_bound_the_device_is_superseded(adapter_client_with_nso):
    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(2, "retire-miss"))).json()["device_id"]
    resp = await delete_link(adapter_client_with_nso, 10, 6, retire_body(31, 1, mkey(1)))
    assert resp.status_code == 200
    assert resp.json() == {"outcome": "superseded", "device_id": None, "link_seq": 6}
    assert (await device_row(device_id)).netbox_device_id == 10
    # A superseded retirement advances LinkHead[M] only (v2 r3 change 8).
    assert await fences(1, 10) == (6, 5)
    assert await link_key(10) == (2, None)
    delayed_bind = await put_link(adapter_client_with_nso, 11, 4, link_body(1, "retire-miss-late"))
    assert delayed_bind.json()["error"]["detail"]["reason"] == "link_stale"


async def test_a_stale_retirement_is_refused(adapter_client_with_nso):
    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "retire-stale"))).json()["device_id"]
    resp = await delete_link(adapter_client_with_nso, 10, 4, retire_body(31, 1, mkey(1)))
    assert resp.status_code == 409
    assert resp.json()["error"]["detail"] == {"reason": "link_stale", "admitted_link_seq": 5}
    assert await device_row(device_id) is not None


async def test_a_retirement_stale_on_the_row_fence_leaves_the_device_mapped(adapter_client_with_nso):
    """M moved from N 10 to N 11 at a higher sequence; the delayed retirement of N 10 is stale and retires nothing."""
    device_id = (await put_link(adapter_client_with_nso, 10, 10, link_body(1, "stale-row-n10"))).json()["device_id"]
    await put_link(adapter_client_with_nso, 11, 12, link_body(1, "stale-row-n11"))
    resp = await delete_link(adapter_client_with_nso, 10, 11, retire_body(31, 1, mkey(1)))
    assert resp.status_code == 409
    assert resp.json()["error"]["detail"] == {"reason": "link_stale", "admitted_link_seq": 12}
    assert (await device_row(device_id)).netbox_device_id == 10
    assert await link_key(10) == (1, None)
    orphan = await delete_link(adapter_client_with_nso, 10, 13, retire_body(32, None, mkey(1)))
    assert orphan.json() == {"outcome": "retired", "device_id": device_id, "link_seq": 13}


async def test_a_set_valued_expected_key_matches_a_provision_key(adapter_client_with_nso):
    attempt = uuid.uuid4()
    device_id = await seed_device(nso_device_name="retire-provisioned", netbox_device_id=10)
    async with session() as db:
        db.add(
            NetboxLink(
                netbox_device_id=10,
                link_seq=4,
                last_op_kind="provision",
                last_op_id=str(attempt),
                last_result={"status_code": 200, "body": {"device_id": device_id}},
                admitted_at=sa.func.now(),
                key_provision_attempt=attempt,
            )
        )
        await db.commit()
    resp = await delete_link(adapter_client_with_nso, 10, 6, retire_body(31, 1, mkey(1), pkey(attempt)))
    assert resp.json() == {"outcome": "retired", "device_id": device_id, "link_seq": 6}
    assert await device_row(device_id) is None


async def test_an_orphan_retirement_of_a_device_without_a_key_offboards_it(adapter_client_with_nso):
    """A device created before the link fences reports a null key; the orphan pass sends null."""
    device_id = await seed_device(nso_device_name="retire-orphan", netbox_device_id=10)
    resp = await delete_link(adapter_client_with_nso, 10, 6, retire_body(32, None, None))
    assert resp.json() == {"outcome": "retired", "device_id": device_id, "link_seq": 6}
    assert await device_row(device_id) is None
    assert await fences(None, 10) == (None, 6)


async def test_an_orphan_retirement_misses_a_device_a_row_has_bound(adapter_client_with_nso):
    device_id = (await put_link(adapter_client_with_nso, 10, 5, link_body(1, "orphan-miss"))).json()["device_id"]
    resp = await delete_link(adapter_client_with_nso, 10, 6, retire_body(32, None, None))
    assert resp.json() == {"outcome": "superseded", "device_id": None, "link_seq": 6}
    assert await device_row(device_id) is not None
    assert await fences(None, 10) == (None, 5)


async def test_a_retirement_needs_an_expected_key(adapter_client_with_nso):
    resp = await delete_link(adapter_client_with_nso, 10, 6, retire_body(32, None))
    assert resp.status_code == 422


# ── restore read ─────────────────────────────────────────────────────────────


async def test_the_fence_maximum_covers_both_fences(adapter_client_with_nso):
    empty = await adapter_client_with_nso.get("/api/v1/netbox-devices/link-fence", headers=AUTH)
    assert empty.json() == {"max_link_seq": 0}
    await put_link(adapter_client_with_nso, 10, 5, link_body(1, "fence-max"))
    await put_link(adapter_client_with_nso, 11, 7, link_body(2, "fence-max-2"))
    await delete_link(adapter_client_with_nso, 12, 9, retire_body(33, 3, mkey(3)))
    resp = await adapter_client_with_nso.get("/api/v1/netbox-devices/link-fence", headers=AUTH)
    assert resp.json() == {"max_link_seq": 9}
