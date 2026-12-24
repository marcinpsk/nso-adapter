# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2025 Marcin Zieba <marcinpsk@gmail.com>
"""Direct unit tests for scope.py endpoint functions.

These tests call get_scope() directly with a real
SQLAlchemy session, bypassing FastAPI's HTTP layer.  This approach
guarantees coverage.py tracks all lines in async function bodies.
"""

from __future__ import annotations

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from nso_adapter.api.errors import ApiError
from nso_adapter.api.scope import get_scope
from nso_adapter.store.models import Device, DeviceSettings, ManagedScope
from tests.conftest import session


async def _seed(db: AsyncSession, nso_device_name: str, netbox_id: int, attrs: list[str]) -> int:
    """Insert a device with managed scope and return its id."""
    d = Device(nso_instance="nso-dev", nso_device_name=nso_device_name, netbox_device_id=netbox_id)
    db.add(d)
    await db.flush()
    for attr in attrs:
        db.add(ManagedScope(device_id=d.id, attribute=attr))
    await db.commit()
    await db.refresh(d)
    return d.id


# ── get_scope ─────────────────────────────────────────────────────────────────


async def test_get_scope_returns_correct_attributes(adapter_client):
    """get_scope() returns device_id, attributes list, auto_apply=False."""
    async with session() as db:
        device_id = await _seed(db, "scope-direct-01", 700, ["description", "enabled"])
        result = await get_scope(device_id=device_id, db=db)
        assert result["device_id"] == device_id
        assert set(result["attributes"]) == {"description", "enabled"}
        assert result["auto_apply"] is False
        assert "updated_at" in result


async def test_get_scope_empty_attributes(adapter_client):
    """get_scope() with no managed attrs returns empty list."""
    async with session() as db:
        device_id = await _seed(db, "scope-direct-02", 701, [])
        result = await get_scope(device_id=device_id, db=db)
        assert result["attributes"] == []


async def test_get_scope_unknown_device_raises_404(adapter_client):
    """get_scope() with non-existent device_id raises ApiError 404."""
    async with session() as db:
        with pytest.raises(ApiError) as exc_info:
            await get_scope(device_id=99999, db=db)
        assert exc_info.value.status_code == 404


async def test_get_scope_respects_auto_apply_from_settings(adapter_client):
    """get_scope() picks up auto_apply from DeviceSettings when present."""
    async with session() as db:
        device_id = await _seed(db, "scope-direct-03", 702, ["description"])
        db.add(DeviceSettings(device_id=device_id, auto_apply=True))
        await db.commit()

        result = await get_scope(device_id=device_id, db=db)
        assert result["auto_apply"] is True
