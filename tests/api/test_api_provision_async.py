# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2025 Marcin Zieba <marcinpsk@gmail.com>
"""POST /api/v1/devices/provision is now async: it enqueues a ``provision`` job and
returns 202 + job_id instead of running the (slow) onboarding inline. These tests pin
the new contract and prove the durable worker drains the job end-to-end against the
real store (the only mock is the NSO HTTP boundary, spec-bound to NsoClient)."""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from sqlalchemy import select

from nso_adapter.core.claim import ClaimRegistration
from nso_adapter.nso.client import NsoClient
from nso_adapter.store.models import Device, Job, JobStatus, JobType
from tests._secret_discipline import assert_text_free_of
from tests.conftest import VALID_TOKEN, session, start_job

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}

_PROVISION_BODY = {
    "provision_attempt_id": "5f0e6c1a-7d4b-4c3e-9a2f-1b8d6e4c2a90",
    "nso_instance": "nso-dev",
    "device_name": "new-rtr",
    "address": "10.0.0.5",
    "ned_id": "cisco-ios-cli-6.114:cisco-ios-cli-6.114",
    "authgroup": "network",
}


def _ok_nso_client():
    """A spec=NsoClient AsyncMock with the onboarding methods stubbed to succeed."""
    c = AsyncMock(spec=NsoClient)
    c.device_exists.return_value = False
    c.sync_from.return_value = True
    return c


async def _active_provision_jobs():
    async with session() as db:
        rows = await db.execute(select(Job).where(Job.job_type == JobType.provision))
        return list(rows.scalars().all())
    return []


# ── 202 contract + enqueue ──────────────────────────────────────────────────


async def test_provision_returns_202_and_enqueues_job(adapter_client_with_nso):
    """POST /provision → 202 with a job_id; a queued provision Job carries the params."""
    resp = await adapter_client_with_nso.post("/api/v1/devices/provision", json=_PROVISION_BODY, headers=AUTH)
    assert resp.status_code == 202, resp.text
    body = resp.json()
    assert body["status"] == "queued"
    assert body["nso_device_name"] == "new-rtr"
    assert body["job_id"]

    jobs = await _active_provision_jobs()
    assert len(jobs) == 1
    job = jobs[0]
    assert str(job.id) == body["job_id"]
    assert job.job_type == JobType.provision
    assert job.status == JobStatus.queued
    assert job.device_id is None  # no adapter Device row exists yet at enqueue time
    assert job.context["nso_instance"] == "nso-dev"
    assert job.context["device_name"] == "new-rtr"
    assert job.context["ned_id"] == _PROVISION_BODY["ned_id"]


async def test_provision_dedup_same_device_returns_same_job(adapter_client_with_nso):
    """A double-submit of the same attempt returns the in-flight job."""
    first = await adapter_client_with_nso.post("/api/v1/devices/provision", json=_PROVISION_BODY, headers=AUTH)
    second = await adapter_client_with_nso.post("/api/v1/devices/provision", json=_PROVISION_BODY, headers=AUTH)
    assert first.status_code == 202 and second.status_code == 202
    assert first.json()["job_id"] == second.json()["job_id"]
    assert len(await _active_provision_jobs()) == 1, "must not enqueue a second provision for the same device"


async def test_provision_retry_matches_equivalent_ipv6_addresses(adapter_client_with_nso):
    first = await adapter_client_with_nso.post(
        "/api/v1/devices/provision",
        json={**_PROVISION_BODY, "address": "2001:DB8:0:0::1", "oob_ip": "2001:DB8:0:0::2"},
        headers=AUTH,
    )
    retry = await adapter_client_with_nso.post(
        "/api/v1/devices/provision",
        json={**_PROVISION_BODY, "address": "2001:db8::1", "oob_ip": "2001:db8::2"},
        headers=AUTH,
    )

    assert first.status_code == retry.status_code == 202
    assert first.json()["job_id"] == retry.json()["job_id"]
    (job,) = await _active_provision_jobs()
    assert job.context["address"] == "2001:db8::1"
    assert job.context["oob_ip"] == "2001:db8::2"


async def test_provision_unknown_instance_returns_422(adapter_client):
    """An NSO instance not in config → 422 (no job enqueued)."""
    resp = await adapter_client.post(
        "/api/v1/devices/provision",
        json={**_PROVISION_BODY, "nso_instance": "ghost-nso"},
        headers=AUTH,
    )
    assert_text_free_of(resp.text, ["ghost-nso"])
    assert resp.status_code == 422
    error = resp.json()["error"]
    assert error["code"] == "validation_error"
    assert error["message"] == "The requested NSO instance is not configured"


async def test_provision_requires_auth(adapter_client):
    resp = await adapter_client.post("/api/v1/devices/provision", json=_PROVISION_BODY)
    assert resp.status_code == 401


# ── worker drains the provision job end-to-end ──────────────────────────────


async def test_worker_runs_provision_job_creates_device(adapter_client_with_nso):
    """Enqueue → run the provision runner → job succeeds and the adapter Device row exists.

    Drives the real ``_run_provision`` runner (the worker's registered runner) against the
    real store; only the NSO HTTP client is faked (spec=NsoClient). Proves the async path
    actually provisions + maps, not just that a row was inserted.
    """
    from nso_adapter.core.jobs import _JOB_RUNNERS

    body = {**_PROVISION_BODY, "device_name": "drained-rtr", "netbox_device_id": 555, "link_seq": 1}
    resp = await adapter_client_with_nso.post("/api/v1/devices/provision", json=body, headers=AUTH)
    job_id = int(resp.json()["job_id"])

    client = _ok_nso_client()
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        await start_job(job_id)  # the worker head's transition, which this test stands in for
        await _JOB_RUNNERS[JobType.provision](job_id, None, ClaimRegistration())

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.succeeded, job.error
        assert job.result["ok"] is True
        steps = {s["step"]: s["status"] for s in job.result["steps"]}
        assert steps["create"] == "ok" and steps["adapter_mapping"] == "ok"
        # The provision created the adapter Device row, and the job is now linked to it.
        assert job.result["device_id"] is not None
        assert job.device_id == job.result["device_id"]
        dev = (await db.execute(select(Device).where(Device.nso_device_name == "drained-rtr"))).scalar_one_or_none()
        assert dev is not None and dev.netbox_device_id == 555

    # The NSO node was actually created + synced over the faked boundary.
    client.create_device.assert_awaited_once()
    client.sync_from.assert_awaited()


async def test_worker_provision_job_records_blocking_step_failure(adapter_client_with_nso):
    """A blocking step (create fails) → job SUCCEEDS (it ran) with result.ok False + steps.

    The provision core never raises for a blocking step; it returns ok=False so the plugin
    can show the steps. The job itself only fails on a crash/timeout.
    """
    from nso_adapter.core.jobs import _JOB_RUNNERS

    body = {**_PROVISION_BODY, "device_name": "boom-rtr"}
    resp = await adapter_client_with_nso.post("/api/v1/devices/provision", json=body, headers=AUTH)
    job_id = int(resp.json()["job_id"])

    client = _ok_nso_client()
    client.create_device.side_effect = RuntimeError("unreachable")
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        await start_job(job_id)  # the worker head's transition, which this test stands in for
        await _JOB_RUNNERS[JobType.provision](job_id, None, ClaimRegistration())

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.succeeded
        assert job.result["ok"] is False
        assert {s["step"]: s["status"] for s in job.result["steps"]}["create"] == "failed"


# ── the step detail carries no server bytes ─────────────────────────

#: What a proxy or a NED can put in a host-key answer. Not UTF-8, so the parse raises.
_SERVER_BYTES = b"\xffplaceholder-server-secret"


def _provision_transport(host_key_answer: httpx.Response) -> httpx.MockTransport:
    """Real NSO wire: the node is created and unlocked, then the host-key action answers
    *host_key_answer*. Every call is one factory, because httpx reads the body once."""

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/ssh/fetch-host-keys"):
            return httpx.Response(host_key_answer.status_code, content=host_key_answer.content)
        if request.method == "GET":
            return httpx.Response(404)  # device_exists → the create branch
        return httpx.Response(204)  # create (PUT) and admin-state (PATCH)

    return httpx.MockTransport(handle)


async def _drain_provision(client_http, device_name: str, transport: httpx.MockTransport) -> Job:
    """Enqueue a provision over the real API and run the real runner against *transport*."""
    from nso_adapter.core.importer import get_nso_client
    from nso_adapter.core.jobs import _JOB_RUNNERS

    resp = await client_http.post(
        "/api/v1/devices/provision", json={**_PROVISION_BODY, "device_name": device_name}, headers=AUTH
    )
    job_id = int(resp.json()["job_id"])
    nso = get_nso_client("nso-dev")  # the REAL client the lifespan registered
    nso._client = lambda timeout=None: httpx.AsyncClient(transport=transport, base_url="http://nso-dev:8080")
    with patch("nso_adapter.core.onboarding.asyncio.sleep", new=AsyncMock()):
        await start_job(job_id)
        await _JOB_RUNNERS[JobType.provision](job_id, None, ClaimRegistration())
    async with session() as db:
        return await db.get(Job, job_id)


async def test_provision_step_detail_carries_no_bytes_from_the_host_key_answer(adapter_client_with_nso):
    """A malformed host-key body raises UnicodeDecodeError, whose repr COPIES the server's
    bytes. That repr reached the step detail, so it landed in the persisted job result and
    in every answer that serves it. The step must carry the classification alone."""
    transport = _provision_transport(httpx.Response(200, content=_SERVER_BYTES))
    job = await _drain_provision(adapter_client_with_nso, "badkey-rtr", transport)

    assert job.status == JobStatus.succeeded
    assert job.result["ok"] is False
    step = next(s for s in job.result["steps"] if s["step"] == "fetch_host_keys")
    assert step["status"] == "failed"
    assert_text_free_of(job.result, ["placeholder-server-secret"])
    assert step["failure"] == "UnicodeDecodeError", "the step must still name WHAT failed"


async def test_provision_step_detail_keeps_the_ADAPTER_AUTHORED_host_key_refusal(adapter_client_with_nso):
    """The other half of the inversion: our own refusal IS the diagnostic and must survive.

    NSO answers 200 with ``result: failed``; the client refuses it with a message the adapter
    wrote, which names the action and the failure kind and repeats nothing the action said."""
    answer = httpx.Response(200, json={"tailf-ncs:output": {"result": "failed", "info": "placeholder-server-secret"}})
    job = await _drain_provision(adapter_client_with_nso, "nokey-rtr", _provision_transport(answer))

    assert_text_free_of(job.result, ["placeholder-server-secret"])
    assert job.result["ok"] is False
    step = next(s for s in job.result["steps"] if s["step"] == "fetch_host_keys")
    assert "did not report a stored key" in step["failure"], "the authored refusal is the diagnostic"


@pytest.mark.parametrize("field,value", [("address", "nso-host.example"), ("oob_ip", "10.0.0.1/24")])
async def test_provision_rejects_non_ip_hosts_before_admission(adapter_client_with_nso, field, value):
    response = await adapter_client_with_nso.post(
        "/api/v1/devices/provision", json={**_PROVISION_BODY, field: value}, headers=AUTH
    )
    assert response.status_code == 422, response.text
    assert await _active_provision_jobs() == []


@pytest.mark.parametrize(
    "mapping",
    [{"netbox_device_id": 555}, {"link_seq": 1}, {"netbox_device_id": 555, "link_seq": 0}],
    ids=["netbox_device_id_without_link_seq", "link_seq_without_netbox_device_id", "link_seq_below_range"],
)
async def test_provision_refuses_an_unfenced_mapping_before_admission(adapter_client_with_nso, mapping):
    """A mapping is ordered by its link sequence, so the two fields come together or not at all."""
    response = await adapter_client_with_nso.post(
        "/api/v1/devices/provision", json={**_PROVISION_BODY, **mapping}, headers=AUTH
    )
    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "validation_error"
    assert await _active_provision_jobs() == []


@pytest.mark.parametrize("field,value", [("address", "nso-host.example"), ("oob_ip", "10.0.0.1/24")])
def test_provision_model_refuses_non_ip_hosts(field, value):
    from pydantic import ValidationError

    from nso_adapter.api.devices import DeviceProvision

    with pytest.raises(ValidationError):
        DeviceProvision.model_validate({**_PROVISION_BODY, field: value})


@pytest.mark.parametrize("address,oob_ip", [("198.18.0.1", "198.18.0.2"), ("2001:db8:0:0::1", "2001:db8::2")])
async def test_provision_canonical_ip_hosts_run_from_stored_context(adapter_client_with_nso, address, oob_ip):
    from ipaddress import ip_address

    from nso_adapter.core.importer import get_nso_client
    from nso_adapter.core.jobs import _JOB_RUNNERS

    response = await adapter_client_with_nso.post(
        "/api/v1/devices/provision",
        json={**_PROVISION_BODY, "address": address, "oob_ip": oob_ip, "sync": False},
        headers=AUTH,
    )
    assert response.status_code == 202, response.text
    job_id = int(response.json()["job_id"])
    (job,) = await _active_provision_jobs()
    assert job.context["address"] == str(ip_address(address))
    assert job.context["oob_ip"] == str(ip_address(oob_ip))
    async with session() as db:
        stored = await db.get(Job, job_id)
        stored.context = {**stored.context, "address": address, "oob_ip": oob_ip}
        await db.commit()
    requests = []

    def handle(request):
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(404)
        if request.url.path.endswith("/ssh/fetch-host-keys"):
            return httpx.Response(
                200, json={"tailf-ncs:output": {"result": "updated", "fingerprint": "placeholder-fingerprint"}}
            )
        return httpx.Response(204)

    nso = get_nso_client("nso-dev")
    nso._client = lambda timeout=None: httpx.AsyncClient(
        transport=httpx.MockTransport(handle), base_url="https://nso.example.test"
    )
    await start_job(job_id)
    await _JOB_RUNNERS[JobType.provision](job_id, None, ClaimRegistration())
    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.succeeded
        assert job.result["ok"] is True
    created = [json.loads(request.content) for request in requests if request.method == "PUT"]
    assert created[0]["tailf-ncs:device"][0]["address"] == str(ip_address(address))
