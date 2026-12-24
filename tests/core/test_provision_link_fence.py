# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""The provision mapping is fenced on the NetBox device (#1930, v2 r5 change 1).

The plugin allocates a link sequence when it creates the attempt and sends it on the provision
request. The mapping consults ``netbox_link`` only, as operation ``("provision", attempt id)``,
and sets the device's key to the attempt.
"""

from __future__ import annotations

import uuid
from unittest.mock import AsyncMock

import pytest
import sqlalchemy as sa

from nso_adapter.nso.client import NsoClient
from nso_adapter.store.models import Device, Job, NetboxLink
from tests.conftest import VALID_TOKEN, session, start_job

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}


def _nso_boundary() -> AsyncMock:
    """The NSO transport: a spec-bound fake of the real external client."""
    client = AsyncMock(spec=NsoClient)
    client.device_exists.return_value = False
    client.sync_from.return_value = False
    return client


def _provision_body(attempt: uuid.UUID, name: str, **extra) -> dict:
    return {
        "provision_attempt_id": str(attempt),
        "nso_instance": "nso-dev",
        "device_name": name,
        "address": "192.0.2.10",
        "ned_id": "cisco-ios-cli-6.95",
        "authgroup": "placeholder-authgroup",
        **extra,
    }


@pytest.mark.parametrize(
    "extra",
    [{"netbox_device_id": 10}, {"link_seq": 7}],
    ids=["netbox-device-without-sequence", "sequence-without-netbox-device"],
)
async def test_a_provision_mapping_needs_its_link_sequence(adapter_client_with_nso, extra):
    resp = await adapter_client_with_nso.post(
        "/api/v1/devices/provision", json=_provision_body(uuid.uuid4(), "fence-contract", **extra), headers=AUTH
    )
    assert resp.status_code == 422, resp.text
    async with session() as db:
        assert await db.scalar(sa.select(Job.id)) is None


async def test_the_runner_maps_under_the_attempts_fence_and_a_lower_attempt_is_stale(
    adapter_client_with_nso, monkeypatch
):
    from nso_adapter.core.claim import ClaimRegistration
    from nso_adapter.core.jobs import _run_provision

    monkeypatch.setattr("nso_adapter.core.importer.get_nso_client", lambda name: _nso_boundary())
    first_attempt, second_attempt = uuid.uuid4(), uuid.uuid4()

    admitted = await adapter_client_with_nso.post(
        "/api/v1/devices/provision",
        json=_provision_body(first_attempt, "fenced", netbox_device_id=10, link_seq=7),
        headers=AUTH,
    )
    assert admitted.status_code == 202, admitted.text
    job_id = int(admitted.json()["job_id"])
    async with session() as db:
        assert (await db.get(Job, job_id)).context["link_seq"] == 7
    await _run_provision(job_id, None, ClaimRegistration(run_attempt=await start_job(job_id)))

    async with session() as db:
        job = await db.get(Job, job_id)
        device = await db.scalar(sa.select(Device).where(Device.netbox_device_id == 10))
        link = await db.get(NetboxLink, 10)
    assert job.result["device_id"] == device.id
    assert {"step": "adapter_mapping", "status": "ok"} in job.result["steps"]
    assert (link.link_seq, link.key_provision_attempt, link.key_management) == (7, first_attempt, None)
    assert (link.last_op_kind, link.last_op_id) == ("provision", str(first_attempt))

    lower = await adapter_client_with_nso.post(
        "/api/v1/devices/provision",
        json=_provision_body(second_attempt, "fenced-older", netbox_device_id=10, link_seq=6),
        headers=AUTH,
    )
    lower_job = int(lower.json()["job_id"])
    await _run_provision(lower_job, None, ClaimRegistration(run_attempt=await start_job(lower_job)))
    async with session() as db:
        result = (await db.get(Job, lower_job)).result
        devices = (await db.scalars(sa.select(Device.nso_device_name))).all()
    assert result["device_id"] is None
    stale = next(step for step in result["steps"] if step["step"] == "adapter_mapping")
    assert (stale["status"], stale["reason"]) == ("stale", "link_stale")
    assert devices == ["fenced"]
