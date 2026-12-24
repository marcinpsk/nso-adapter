# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2025 Marcin Zieba <marcinpsk@gmail.com>
"""Tests for the scope read endpoint: GET /api/v1/devices/{id}/scope."""

from __future__ import annotations

from tests.conftest import VALID_TOKEN, seed_device

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}


# ── GET /api/v1/devices/{id}/scope ──────────────────────────────────────────


async def test_get_scope_returns_attributes(adapter_client):
    """GET scope returns the managed attribute list and auto_apply flag."""
    device_id = await seed_device(
        nso_instance="nso-dev",
        nso_device_name="scope-get-device",
        netbox_device_id=600,
        attributes=["description", "enabled"],
    )
    resp = await adapter_client.get(f"/api/v1/devices/{device_id}/scope", headers=AUTH)
    assert resp.status_code == 200
    body = resp.json()
    assert body["device_id"] == device_id
    assert set(body["attributes"]) == {"description", "enabled"}
    assert body["auto_apply"] is False
    # Default sync-before-apply is on (no DeviceSettings row yet).
    assert body["sync_before_apply"] is True
    assert "updated_at" in body


async def test_get_scope_empty_device(adapter_client):
    """GET scope on a device with no scope rows returns empty list."""
    device_id = await seed_device(
        nso_instance="nso-dev",
        nso_device_name="scope-get-empty",
        netbox_device_id=601,
        attributes=[],
    )
    resp = await adapter_client.get(f"/api/v1/devices/{device_id}/scope", headers=AUTH)
    assert resp.status_code == 200
    assert resp.json()["attributes"] == []


async def test_get_scope_unknown_device_returns_404(adapter_client):
    """GET scope for non-existent device → 404."""
    resp = await adapter_client.get("/api/v1/devices/9999/scope", headers=AUTH)
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "not_found"


async def test_get_scope_requires_auth(adapter_client):
    """GET scope without auth → 401."""
    resp = await adapter_client.get("/api/v1/devices/1/scope")
    assert resp.status_code == 401
