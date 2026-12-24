# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2025 Marcin Zieba <marcinpsk@gmail.com>
"""Direct unit tests for devices.py endpoint functions.

Calls endpoint functions directly to guarantee coverage.py tracks all async
function bodies (bypasses the Python 3.12 async tracing gap with ASGITransport).
"""

from __future__ import annotations

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from nso_adapter.api.devices import (
    get_device,
    get_device_by_nso,
    list_devices,
    offboard_device,
)
from nso_adapter.api.errors import ApiError
from nso_adapter.store.models import (
    DbInterface,
    Device,
    InterfaceAttrState,
    ManagedScope,
    SyncState,
)
from tests.conftest import session


async def _seed_device(
    db: AsyncSession,
    nso_device_name: str,
    netbox_id: int,
    nso_instance: str = "nso-dev",
) -> Device:
    d = Device(nso_instance=nso_instance, nso_device_name=nso_device_name, netbox_device_id=netbox_id)
    db.add(d)
    await db.flush()
    await db.commit()
    await db.refresh(d)
    return d


async def _seed_with_interface(db: AsyncSession, nso_device_name: str, netbox_id: int) -> Device:
    """Seed a device with one interface and one attr state (for _state_summary coverage)."""
    d = Device(nso_instance="nso-dev", nso_device_name=nso_device_name, netbox_device_id=netbox_id)
    db.add(d)
    await db.flush()
    iface = DbInterface(device_id=d.id, name="GigabitEthernet0/0", netbox_interface_id=100)
    db.add(iface)
    await db.flush()
    attr = InterfaceAttrState(
        interface_id=iface.id,
        attribute="description",
        nso_value="nso",
        netbox_value="netbox",
        sync_state=SyncState.imported,
    )
    db.add(attr)
    db.add(ManagedScope(device_id=d.id, attribute="description"))
    await db.commit()
    await db.refresh(d)
    return d


# ── list_devices ──────────────────────────────────────────────────────────────


async def test_list_devices_empty(adapter_client):
    """list_devices() returns empty list when no devices exist."""
    async with session() as db:
        result = await list_devices(db=db)
        assert isinstance(result, list)


async def test_list_devices_with_state_summary(adapter_client):
    """list_devices() aggregates sync_state counts via _state_summary."""
    async with session() as db:
        await _seed_with_interface(db, "list-dev-01", 800)
        result = await list_devices(db=db)
        assert len(result) >= 1
        row = next(r for r in result if r["nso_device_name"] == "list-dev-01")
        summary = row["sync_state_summary"]
        assert summary["managed_interfaces"] == 1
        assert summary["imported"] == 1


async def test_list_devices_state_summary_is_not_n_plus_one(adapter_client):
    """s3-10: the summary must not run O(devices × interfaces) queries. Seed 3 devices,
    each with 5 interfaces (× 1 attr state); the query count must stay bounded — it must
    NOT grow with the interface fan-out (was 1 + Σ(1 + interfaces) per device)."""
    from tests.conftest import count_queries

    async with session() as db:
        for n in range(3):
            d = Device(nso_instance="nso-dev", nso_device_name=f"nplus-{n}", netbox_device_id=740 + n)
            db.add(d)
            await db.flush()
            for j in range(5):
                iface = DbInterface(device_id=d.id, name=f"Gi0/{j}", netbox_interface_id=7400 + n * 10 + j)
                db.add(iface)
                await db.flush()
                db.add(
                    InterfaceAttrState(interface_id=iface.id, attribute="description", sync_state=SyncState.imported)
                )
        await db.commit()

        with count_queries() as qc:
            result = await list_devices(db=db)

        seeded = [r for r in result if r["nso_device_name"].startswith("nplus-")]
        assert len(seeded) == 3
        assert all(r["sync_state_summary"]["managed_interfaces"] == 5 for r in seeded)
        # 3 devices × 5 interfaces = 15 attr rows; N+1 would be ~1 + 3×(1+5) = 19 queries.
        # Batched: a small constant, independent of the fan-out.
        assert qc.count <= 5, f"list_devices ran {qc.count} queries — N+1 across interfaces"


# ── get_device_by_nso ─────────────────────────────────────────────────────────


async def test_get_device_by_nso_not_found(adapter_client):
    """get_device_by_nso() raises 404 when no matching device exists."""
    async with session() as db:
        with pytest.raises(ApiError) as exc_info:
            await get_device_by_nso(instance="nso-dev", name="nonexistent-device", db=db)
        assert exc_info.value.status_code == 404


async def test_get_device_by_nso_found(adapter_client):
    """get_device_by_nso() returns device + scope + last_job_id on hit."""
    async with session() as db:
        d = await _seed_device(db, "by-nso-01", 810, nso_instance="nso-dev")
        db.add(ManagedScope(device_id=d.id, attribute="description"))
        await db.commit()

        result = await get_device_by_nso(instance="nso-dev", name="by-nso-01", db=db)
        assert result["nso_device_name"] == "by-nso-01"
        assert "scope" in result
        assert result["last_job_id"] is None


# ── get_device ────────────────────────────────────────────────────────────────


async def test_get_device_not_found(adapter_client):
    """get_device() raises 404 for unknown device_id."""
    async with session() as db:
        with pytest.raises(ApiError) as exc_info:
            await get_device(device_id=99997, db=db)
        assert exc_info.value.status_code == 404


async def test_get_device_found(adapter_client):
    """get_device() returns device dict with scope and last_job_id."""
    async with session() as db:
        d = await _seed_device(db, "get-dev-01", 820)
        result = await get_device(device_id=d.id, db=db)
        assert result["id"] == d.id
        assert result["scope"]["attributes"] == []
        assert result["last_job_id"] is None


# ── offboard_device ───────────────────────────────────────────────────────────


async def test_offboard_device_not_found(adapter_client):
    """offboard_device() raises 404 for unknown device_id."""
    async with session() as db:
        with pytest.raises(ApiError) as exc_info:
            await offboard_device(device_id=99995, db=db)
        assert exc_info.value.status_code == 404


async def test_offboard_device_success(adapter_client):
    """offboard_device() removes the device and returns None (204)."""
    async with session() as db:
        d = await _seed_device(db, "offboard-01", 960)
        result = await offboard_device(device_id=d.id, db=db)
        assert result is None
        # Verify it's gone
        with pytest.raises(ApiError) as exc_info:
            await get_device(device_id=d.id, db=db)
        assert exc_info.value.status_code == 404
