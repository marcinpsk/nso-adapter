# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""The link transaction owns its commit (#1930): its device helpers write and never commit."""

from __future__ import annotations

from sqlalchemy import select

from nso_adapter.store.models import Device, DeviceClaim, ManagedScope
from tests.conftest import seed_device, session


async def test_rekey_leaves_the_commit_to_its_caller(adapter_client_with_nso):
    from nso_adapter.core.onboarding import rekey_device

    device_id = await seed_device(nso_device_name="rekey-local", netbox_device_id=601)
    async with session() as db:
        device = await db.get(Device, device_id)
        rekeyed = await rekey_device(db, device, nso_device_name="rekey-target")
        assert (rekeyed.nso_device_name, rekeyed.source_epoch) == ("rekey-target", 2)
        await db.rollback()

    async with session() as db:
        stored = await db.get(Device, device_id)
        assert (stored.nso_device_name, stored.source_epoch) == ("rekey-local", 1)
        assert await db.scalar(select(ManagedScope.id).where(ManagedScope.device_id == device_id)) is not None


async def test_a_same_source_rekey_leaves_the_transaction_open(adapter_client_with_nso):
    from nso_adapter.core.onboarding import rekey_device

    device_id = await seed_device(nso_device_name="rekey-noop", netbox_device_id=602)
    async with session() as db:
        device = await db.get(Device, device_id)
        db.add(ManagedScope(device_id=device_id, attribute="uncommitted"))
        await db.flush()
        same = await rekey_device(db, device, nso_device_name="rekey-noop")
        assert same.source_epoch == 1
        await db.rollback()

    async with session() as db:
        stored = (await db.scalars(select(ManagedScope.attribute).where(ManagedScope.device_id == device_id))).all()
        assert stored == ["description"]


async def test_set_scope_leaves_the_commit_to_its_caller(adapter_client_with_nso):
    from nso_adapter.core.onboarding import set_scope

    device_id = await seed_device(nso_device_name="scope-local", netbox_device_id=603, attributes=["description"])
    async with session() as db:
        device = await db.get(Device, device_id)
        rows = await set_scope(db, device, ["mtu"])
        assert {row.attribute for row in rows} == {"mtu"}
        await db.rollback()

    async with session() as db:
        stored = (await db.scalars(select(ManagedScope.attribute).where(ManagedScope.device_id == device_id))).all()
        assert stored == ["description"]


async def test_offboard_runs_inside_the_callers_claim_and_transaction(adapter_client_with_nso):
    """The caller holds the claim; the helper takes no claim of its own and does not commit."""
    from nso_adapter.core.claim import acquire_claim, lock_claim, release_claim
    from nso_adapter.core.onboarding import offboard_device

    device_id = await seed_device(nso_device_name="offboard-local", netbox_device_id=604)
    reg = await acquire_claim(device_id, "link")
    assert reg is not None
    async with session() as db:
        await lock_claim(db, reg)
        await offboard_device(db, await db.get(Device, device_id))
        assert await db.get(Device, device_id) is None
        await db.rollback()

    async with session() as db:
        assert await db.get(Device, device_id) is not None
        claim = await db.scalar(select(DeviceClaim).where(DeviceClaim.device_id == device_id))
        assert (claim.claim_token, claim.purpose) == (reg.token, "link")
    await release_claim(reg)


async def test_the_bare_id_delete_still_takes_the_teardown_claim(adapter_client_with_nso):
    """Provision cleanup keeps the bare-id DELETE (#1937), and it refuses a claimed device."""
    from nso_adapter.config import get_config
    from nso_adapter.core.claim import acquire_claim, release_claim
    from tests.conftest import VALID_TOKEN

    get_config().intent_claim_wait_seconds = 0.2
    device_id = await seed_device(nso_device_name="bare-delete", netbox_device_id=605)
    rival = await acquire_claim(device_id, "job")
    try:
        busy = await adapter_client_with_nso.delete(
            f"/api/v1/devices/{device_id}", headers={"Authorization": f"Bearer {VALID_TOKEN}"}
        )
    finally:
        await release_claim(rival)
    assert busy.status_code == 409
    assert busy.json()["error"]["detail"] == {"reason": "device_claimed"}

    gone = await adapter_client_with_nso.delete(
        f"/api/v1/devices/{device_id}", headers={"Authorization": f"Bearer {VALID_TOKEN}"}
    )
    assert gone.status_code == 204
    async with session() as db:
        assert await db.get(Device, device_id) is None
        assert await db.scalar(select(DeviceClaim).where(DeviceClaim.device_id == device_id)) is None
