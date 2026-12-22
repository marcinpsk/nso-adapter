# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2025 Marcin Zieba <marcinpsk@gmail.com>
"""Tests for the bare-id offboard endpoint: DELETE /api/v1/devices/{id}."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from tests.conftest import VALID_TOKEN, seed_device, session

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}


# ── DELETE /api/v1/devices/{id} (offboard) ──────────────────────────────────


async def test_offboard_device_happy_path(adapter_client_with_nso):
    """DELETE existing device → 204 and device gone."""
    device_id = await seed_device(nso_instance="nso-dev", nso_device_name="to-delete", netbox_device_id=400)
    resp = await adapter_client_with_nso.delete(
        f"/api/v1/devices/{device_id}",
        headers=AUTH,
    )
    assert resp.status_code == 204

    # Confirm gone
    check = await adapter_client_with_nso.get(f"/api/v1/devices/{device_id}", headers=AUTH)
    assert check.status_code == 404


async def test_offboard_device_terminalizes_and_detaches_running_orphan(adapter_client_with_nso):
    """DELETE terminalizes and detaches a stale running job."""
    from nso_adapter.store.models import Job, JobStatus, JobType

    device_id = await seed_device(nso_instance="nso-dev", nso_device_name="active-job-dev", netbox_device_id=401)

    job_id = None
    async with session() as db:
        stale_at = datetime.now(UTC) - timedelta(days=1)
        job = Job(
            device_id=device_id,
            job_type=JobType.sync,
            status=JobStatus.running,
            coalescible=True,
            run_attempt=1,
            started_at=stale_at,
            heartbeat_at=stale_at,
        )
        db.add(job)
        await db.commit()
        await db.refresh(job)
        job_id = job.id

    resp = await adapter_client_with_nso.delete(f"/api/v1/devices/{device_id}", headers=AUTH)
    assert resp.status_code == 204

    async with session() as db:
        surviving_job = await db.get(Job, job_id)
        assert surviving_job is not None, "job row must survive offboard"
        assert surviving_job.status is JobStatus.failed
        assert surviving_job.device_id is None
        assert surviving_job.error == {
            "code": "device_offboarded_orphan",
            "message": "The device was offboarded after this job lost its worker",
            "detail": {},
        }


async def test_offboard_device_unknown_returns_404(adapter_client):
    """DELETE on non-existent device → 404."""
    resp = await adapter_client.delete("/api/v1/devices/9999", headers=AUTH)
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "not_found"


async def test_offboard_requires_auth(adapter_client):
    """DELETE without auth → 401."""
    resp = await adapter_client.delete("/api/v1/devices/1")
    assert resp.status_code == 401
