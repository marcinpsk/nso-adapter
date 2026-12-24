# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2025 Marcin Zieba <marcinpsk@gmail.com>
"""Unit tests for core/onboarding.provision_nso_device — the NSO-side onboard
orchestrator (create node → fetch-host-keys → unlock → sync-from → map)."""

from __future__ import annotations

import json
from ipaddress import ip_address
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx
import pytest

from nso_adapter.core.claim import ClaimRegistration
from nso_adapter.nso.client import NsoClient
from tests.conftest import session


def _mock_client(*, exists=False, create=None, fetch=None, admin=None, sync=True):
    """An AsyncMock NsoClient (a real external HTTP boundary) with the onboarding methods
    stubbed. spec=NsoClient binds it to the real interface, so a stubbed/called method that
    drifts from NsoClient raises AttributeError instead of silently fabricating."""
    c = AsyncMock(spec=NsoClient)
    c.device_exists.return_value = exists
    c.create_device.side_effect = create
    c.fetch_host_keys.side_effect = fetch
    c.set_admin_state.side_effect = admin
    c.sync_from.return_value = sync
    return c


def _steps(result):
    return {s["step"]: s["status"] for s in result["steps"]}


def test_provision_job_context_restores_ip_objects():
    from nso_adapter.core.provision_attempt import ProvisionJobParams

    params = ProvisionJobParams(
        nso_instance="nso-dev",
        device_name="placeholder-device",
        address=ip_address("2001:DB8:0:0::1"),
        oob_ip=ip_address("2001:DB8:0:0::2"),
        ned_id="cisco-ios-cli-6.114:cisco-ios-cli-6.114",
        authgroup="placeholder-authgroup",
    )
    context = params.model_dump(mode="json")
    assert context["address"] == "2001:db8::1"
    assert context["oob_ip"] == "2001:db8::2"
    restored = ProvisionJobParams.model_validate(context).model_dump()
    assert restored["address"] == ip_address("2001:db8::1")
    assert restored["oob_ip"] == ip_address("2001:db8::2")


async def test_provision_ip_objects_reach_nso_as_canonical_strings(monkeypatch):
    from nso_adapter.config import NsoInstanceConfig, SchedulerConfig
    from nso_adapter.core.onboarding import provision_nso_device
    from nso_adapter.domain.diagnostics import register_device_ref_key

    monkeypatch.setattr("nso_adapter.domain.diagnostics._device_ref_key", None)
    register_device_ref_key("placeholder-diagnostic-key")
    instance = NsoInstanceConfig(
        name="nso-dev",
        base_url="https://nso.example.test",
        username_ref="NSO_USERNAME",
        password_ref="NSO_PASSWORD",
    )
    config = SimpleNamespace(nso_instances=[instance], scheduler=SchedulerConfig(enable_failover=True))
    monkeypatch.setattr("nso_adapter.core.onboarding.get_config", lambda: config)
    requests = []

    def handle(request):
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(404)
        if request.url.path.endswith("/connect"):
            return httpx.Response(200, json={"tailf-ncs:output": {"result": False}})
        if request.url.path.endswith("/ssh/fetch-host-keys"):
            return httpx.Response(
                200, json={"tailf-ncs:output": {"result": "updated", "fingerprint": "placeholder-fingerprint"}}
            )
        return httpx.Response(204)

    client = NsoClient(instance, "placeholder-user", "placeholder-password")
    client._client = lambda timeout=None: httpx.AsyncClient(
        transport=httpx.MockTransport(handle), base_url=instance.base_url
    )
    monkeypatch.setattr("nso_adapter.core.importer.get_nso_client", lambda name: client)

    result = await provision_nso_device(
        None,
        nso_instance="nso-dev",
        device_name="placeholder-device",
        address=ip_address("2001:DB8:0:0::1"),
        oob_ip=ip_address("2001:DB8:0:0::2"),
        ned_id="cisco-ios-cli-6.114:cisco-ios-cli-6.114",
        authgroup="placeholder-authgroup",
        do_sync=False,
        provision_attempt_id=uuid4(),
        reg=ClaimRegistration(),
    )

    assert result["ok"] is True
    created = [json.loads(request.content) for request in requests if request.method == "PUT"]
    assert created[0]["tailf-ncs:device"][0]["address"] == "2001:db8::1"
    changed = [
        json.loads(request.content)
        for request in requests
        if request.method == "PATCH" and "address" in json.loads(request.content)["tailf-ncs:device"][0]
    ]
    assert changed == [{"tailf-ncs:device": [{"name": "placeholder-device", "address": "2001:db8::2"}]}]


async def test_provision_happy_path(adapter_client_with_nso):
    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client()
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="new-rtr",
                address=ip_address("10.0.0.5"),
                ned_id="cisco-ios-cli-6.114:cisco-ios-cli-6.114",
                authgroup="network",
                netbox_device_id=99,
                link_seq=1,
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )

    assert res["ok"] is True
    s = _steps(res)
    assert s == {
        "create": "ok",
        "fetch_host_keys": "ok",
        "admin_state": "ok",
        "sync_from": "ok",
        "adapter_mapping": "ok",
    }
    assert res["device_id"] is not None
    client.create_device.assert_awaited_once()
    client.fetch_host_keys.assert_awaited_once()
    client.set_admin_state.assert_awaited_once_with("new-rtr", "unlocked")
    client.sync_from.assert_awaited_once()


async def test_provision_derives_netconf_transport_from_ned_id(adapter_client_with_nso):
    """Regression (rd2): a netconf NED must onboard as device-type netconf, not cli.

    No ned_type is passed — it is derived from the ned_id. The old default of
    ``cli`` produced ``device-type cli ned-id juniper-junos-nc-4.19``, an invalid
    transport that left the device unable to sync its netconf config.
    """
    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client()
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="junos-rtr",
                address=ip_address("10.0.0.9"),
                ned_id="juniper-junos-nc-4.19:juniper-junos-nc-4.19",
                authgroup="network",
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )
    assert res["ok"] is True
    _, kwargs = client.create_device.call_args
    assert kwargs["ned_type"] == "netconf"


async def test_provision_rejects_transport_contradicting_ned_id(adapter_client_with_nso):
    """An explicit ned_type that disagrees with the ned_id raises (no mis-onboard)."""
    import pytest

    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client()
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        async with session() as db:
            with pytest.raises(ValueError, match="contradicts"):
                await provision_nso_device(
                    db,
                    nso_instance="nso-dev",
                    device_name="bad-junos",
                    address=ip_address("10.0.0.9"),
                    ned_id="juniper-junos-nc-4.19",
                    authgroup="network",
                    ned_type="cli",
                    provision_attempt_id=uuid4(),
                    reg=ClaimRegistration(),
                )
    client.create_device.assert_not_awaited()


async def test_provision_idempotent_existing_device(adapter_client_with_nso):
    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client(exists=True)
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="dev-exists",
                address=ip_address("198.18.0.1"),
                ned_id="x",
                authgroup="network",
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )
    assert res["ok"] is True
    assert _steps(res)["create"] == "exists"
    client.create_device.assert_not_awaited()


async def test_provision_aborts_on_create_failure(adapter_client_with_nso):
    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client(create=RuntimeError("boom"))
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="bad",
                address=ip_address("198.18.0.1"),
                ned_id="x",
                authgroup="network",
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )
    assert res["ok"] is False
    assert _steps(res)["create"] == "failed"
    client.fetch_host_keys.assert_not_awaited()


async def test_provision_aborts_on_fetch_host_keys_failure(adapter_client_with_nso):
    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client(fetch=RuntimeError("unreachable"))
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="unreach",
                address=ip_address("198.18.0.1"),
                ned_id="x",
                authgroup="network",
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )
    assert res["ok"] is False
    s = _steps(res)
    # admin-state unlock now precedes fetch-host-keys (a southbound-locked device
    # cannot be reached for fetch), so on a fetch failure the device is already
    # unlocked and only sync-from is skipped.
    assert s["create"] == "ok" and s["admin_state"] == "ok" and s["fetch_host_keys"] == "failed"
    client.set_admin_state.assert_awaited_once()
    client.sync_from.assert_not_awaited()


async def test_oob_bootstrap_fetch_failure_preserves_mapping_without_seeding(adapter_client_with_nso, monkeypatch):
    """Host-key failure preserves the mapping; scope ingestion creates the failover row."""
    from sqlalchemy import select

    from nso_adapter.config import get_config
    from nso_adapter.core.onboarding import provision_nso_device
    from nso_adapter.store.models import Device, DeviceFailover

    monkeypatch.setattr(get_config().scheduler, "enable_failover", True)

    async def _probe_down(client, name, timeout=None):
        return False, "down", 0.0

    monkeypatch.setattr("nso_adapter.nso.actions.probe_reachable", _probe_down)

    client = _mock_client(fetch=RuntimeError("still down over oob"))
    with (
        patch("nso_adapter.core.importer.get_nso_client", return_value=client),
        patch("nso_adapter.core.onboarding.asyncio.sleep", new=AsyncMock()),
    ):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="oob-strand",
                address=ip_address("10.0.0.5"),
                ned_id="cisco-ios-cli-6.114:cisco-ios-cli-6.114",
                authgroup="network",
                netbox_device_id=999,
                oob_ip=ip_address("192.0.2.5"),
                link_seq=1,
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )

    assert res["ok"] is False
    assert _steps(res)["fetch_host_keys"] == "failed"
    # The bootstrap flipped NSO onto the OOB address (primary probed unreachable).
    client.set_address.assert_awaited_once_with("oob-strand", "192.0.2.5")

    # The plugin supplies failover IPs through scope ingestion after mapping.
    async with session() as db:
        dev = (await db.execute(select(Device).where(Device.nso_device_name == "oob-strand"))).scalar_one_or_none()
        assert dev is not None, "adapter mapping not created — failover can't manage the OOB-pinned device"
        fo = (await db.execute(select(DeviceFailover).where(DeviceFailover.device_id == dev.id))).scalar_one_or_none()
        assert fo is None


async def test_provision_unlocks_before_fetch_host_keys(adapter_client_with_nso):
    """Regression: unlock MUST happen before fetch-host-keys (locked device blocks SSH)."""
    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client()
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        async with session() as db:
            await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="ordered",
                address=ip_address("198.18.0.1"),
                ned_id="x",
                authgroup="network",
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )
    # The client AsyncMock records every onboarding call in order — no separate parent Mock
    # needed: assert the unlock (set_admin_state) precedes fetch_host_keys.
    order = [c[0] for c in client.mock_calls]
    assert order.index("set_admin_state") < order.index("fetch_host_keys")


async def test_provision_sync_failure_is_nonfatal(adapter_client_with_nso):
    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client(sync=False)
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="nosync",
                address=ip_address("198.18.0.1"),
                ned_id="x",
                authgroup="network",
                netbox_device_id=77,
                link_seq=1,
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )
    assert res["ok"] is True  # sync-from failure does not block onboarding
    assert _steps(res)["sync_from"] == "failed"
    assert res["device_id"] is not None  # mapping still created


async def test_provision_unknown_instance_raises(adapter_client):
    from nso_adapter.core.onboarding import provision_nso_device
    from tests._secret_discipline import assert_chain_free_of

    unknown_instance = "placeholder-unknown-provision-instance"
    async with session() as db:
        with pytest.raises(ValueError) as caught:
            await provision_nso_device(
                db,
                nso_instance=unknown_instance,
                device_name="x",
                address=ip_address("198.18.0.1"),
                ned_id="x",
                authgroup="network",
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )

    assert_chain_free_of(caught.value, [unknown_instance])


async def test_provision_retries_fetch_host_keys_once(adapter_client_with_nso):
    """First fetch-host-keys reset is retried once (with backoff) and then succeeds."""
    from unittest.mock import AsyncMock

    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client()
    client.fetch_host_keys.side_effect = [RuntimeError("connection reset"), {"result": "updated"}]
    with (
        patch("nso_adapter.core.importer.get_nso_client", return_value=client),
        patch("nso_adapter.core.onboarding.asyncio.sleep", new=AsyncMock()),
    ):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="retry-ok",
                address=ip_address("198.18.0.1"),
                ned_id="x",
                authgroup="network",
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )
    assert res["ok"] is True
    assert _steps(res)["fetch_host_keys"] == "ok"
    assert client.fetch_host_keys.await_count == 2


async def test_provision_fetch_host_keys_fails_after_one_retry(adapter_client_with_nso):
    """If both fetch attempts fail, the step fails and provision aborts (exactly 2 tries)."""
    from unittest.mock import AsyncMock

    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client(fetch=RuntimeError("still down"))
    with (
        patch("nso_adapter.core.importer.get_nso_client", return_value=client),
        patch("nso_adapter.core.onboarding.asyncio.sleep", new=AsyncMock()),
    ):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="retry-bad",
                address=ip_address("198.18.0.1"),
                ned_id="x",
                authgroup="network",
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )
    assert res["ok"] is False
    assert _steps(res)["fetch_host_keys"] == "failed"
    assert client.fetch_host_keys.await_count == 2


async def test_provision_retries_sync_from_once(adapter_client_with_nso):
    """sync-from returning False on the first attempt is retried once and then succeeds."""
    from unittest.mock import AsyncMock

    from nso_adapter.core.onboarding import provision_nso_device

    client = _mock_client()
    client.sync_from.side_effect = [False, True]
    with (
        patch("nso_adapter.core.importer.get_nso_client", return_value=client),
        patch("nso_adapter.core.onboarding.asyncio.sleep", new=AsyncMock()),
    ):
        async with session() as db:
            res = await provision_nso_device(
                db,
                nso_instance="nso-dev",
                device_name="sync-retry",
                address=ip_address("198.18.0.1"),
                ned_id="x",
                authgroup="network",
                provision_attempt_id=uuid4(),
                reg=ClaimRegistration(),
            )
    assert _steps(res)["sync_from"] == "ok"
    assert client.sync_from.await_count == 2
