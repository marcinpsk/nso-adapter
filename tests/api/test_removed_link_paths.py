# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""The old plugin link path is gone (#1930): the link endpoint is the only plugin-driven writer."""

from __future__ import annotations

import pytest

from tests.conftest import VALID_TOKEN, seed_device

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}


@pytest.mark.parametrize(
    ("method", "path", "body", "status"),
    [
        ("POST", "/api/v1/devices", {"nso_instance": "nso-dev", "nso_device_name": "x", "netbox_device_id": 1}, 405),
        ("PATCH", "/api/v1/devices/{id}", {"nso_device_name": "x"}, 405),
        ("PUT", "/api/v1/devices/{id}/scope", {"attributes": ["description"]}, 405),
        ("POST", "/api/v1/devices/{id}/sync-notify", None, 404),
    ],
    ids=["onboard", "rekey", "scope-put", "sync-notify"],
)
async def test_the_old_link_writes_are_not_routed(adapter_client_with_nso, method, path, body, status):
    device_id = await seed_device(nso_device_name="old-path", netbox_device_id=700)
    response = await adapter_client_with_nso.request(method, path.format(id=device_id), json=body, headers=AUTH)
    assert response.status_code == status


async def test_the_scope_read_stays(adapter_client):
    device_id = await seed_device(nso_device_name="scope-read", netbox_device_id=701)
    response = await adapter_client.get(f"/api/v1/devices/{device_id}/scope", headers=AUTH)
    assert response.status_code == 200
    assert response.json()["attributes"] == ["description"]


def test_the_scheduler_writes_no_plugin_scope():
    """The plugin link owns scope, settings and addresses; no snapshot pass writes them."""
    from nso_adapter.core import scheduler

    assert "scope_reconcile" not in {spec.job_id for spec in scheduler._JOB_SPECS}
    assert not hasattr(scheduler, "_scheduled_scope_reconcile")
