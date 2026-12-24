# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Intent admission checks the control state it was formed under (#1930, v2 r2 change 8, r3 change 4).

Every in-protocol intent PUT carries ``X-Link-Control-Seq``: the device's
``control_link_seq`` the plugin recorded when its link was served. Replay detection runs
first, so a committed push always replays; a new admission under another control state is a
409 ``link_not_ready`` with no effect.
"""

from __future__ import annotations

import pytest
import sqlalchemy as sa

from tests.conftest import VALID_TOKEN, seed_device, session
from tests.core.test_receipt_admission import MINIMAL_BODIES, _projection_stream, _receipt, _url

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}


async def _set_control_link_seq(device_id: int, value: int) -> None:
    from nso_adapter.store.models import Device

    async with session() as db:
        await db.execute(sa.update(Device).where(Device.id == device_id).values(control_link_seq=value))
        await db.commit()


def _headers(push_seq: int, control_seq: int) -> dict[str, str]:
    return {**AUTH, "X-Push-Seq": str(push_seq), "X-Link-Control-Seq": str(control_seq)}


@pytest.mark.parametrize("path", sorted(MINIMAL_BODIES))
async def test_an_intent_formed_under_other_control_is_refused_with_no_effect(adapter_client, path):
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS

    stream = INTENT_PUT_ENDPOINTS[path].stream
    device_id = await seed_device(nso_device_name=f"lnr-{stream}", netbox_device_id=None)
    await _set_control_link_seq(device_id, 5)

    refused = await adapter_client.put(_url(path, device_id), json=MINIMAL_BODIES[path], headers=_headers(7, 4))
    assert refused.status_code == 409, refused.text
    error = refused.json()["error"]
    assert error["code"] == "link_not_ready"
    assert error["detail"] == {"control_link_seq": 5}
    assert await _receipt(device_id, stream) is None
    assert await _projection_stream(device_id, stream) is None

    admitted = await adapter_client.put(_url(path, device_id), json=MINIMAL_BODIES[path], headers=_headers(7, 5))
    assert admitted.status_code == 200, admitted.text


async def test_a_committed_push_replays_under_a_stale_control_header(adapter_client):
    """The drain freezes the header in its claim; a takeover after a control change still replays."""
    device_id = await seed_device(nso_device_name="lnr-replay", netbox_device_id=None)
    url = f"/api/v1/devices/{device_id}/vlan-intent"
    body = {"vlans": [{"vlan_id": 10, "name": "ten"}]}
    await _set_control_link_seq(device_id, 3)

    first = await adapter_client.put(url, json=body, headers=_headers(7, 3))
    assert first.status_code == 200, first.text
    await _set_control_link_seq(device_id, 4)

    replay = await adapter_client.put(url, json=body, headers=_headers(7, 3))
    assert replay.status_code == 200
    assert replay.json() == first.json()

    newer = await adapter_client.put(url, json=body, headers=_headers(8, 3))
    assert newer.status_code == 409
    assert newer.json()["error"]["code"] == "link_not_ready"
    assert (await _receipt(device_id, "vlan")).push_seq == 7


async def test_a_delivery_without_the_control_header_is_refused(adapter_client):
    device_id = await seed_device(nso_device_name="lnr-missing", netbox_device_id=None)
    resp = await adapter_client.put(
        f"/api/v1/devices/{device_id}/vlan-intent",
        json={"vlans": [{"vlan_id": 10, "name": "ten"}]},
        headers={**AUTH, "X-Push-Seq": "7"},
    )
    assert resp.status_code == 422, resp.text
    errors = resp.json()["error"]["detail"]["errors"]
    assert any(error["loc"][-1] == "X-Link-Control-Seq" for error in errors), errors
    assert await _receipt(device_id, "vlan") is None
