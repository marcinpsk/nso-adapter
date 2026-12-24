# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Receipt admission across the WHOLE in-protocol intent vocabulary (#1558 items 8-10).

Three things are pinned here, all against the real app over real HTTP:

* the stream vocabulary is derived from the intent-PUT ENDPOINTS, not from the removal
  scopes — so ``ip`` and ``isis_flex_algo``, which have a PUT and no removal scope, are
  admissible, and a future endpoint cannot silently fall out of the protocol;
* every in-protocol endpoint admits, replays and refuses, not just the vlan vertical;
* the receipt's identity includes the request MODE, so one sequence carrying one body
  cannot alias a store-only, a delete-origin and a networked operation.
"""

from __future__ import annotations

import inspect

import pytest
import sqlalchemy as sa
from fastapi.routing import iter_route_contexts

from tests.conftest import VALID_TOKEN, seed_device, session
from tests.core.test_generation_protocol import generations, put_vlans, seed_settings

pytestmark = pytest.mark.anyio

AUTH = {"Authorization": f"Bearer {VALID_TOKEN}"}

#: One minimal, valid body per in-protocol intent PUT. Empty payloads on purpose: what is
#: under test is admission, and an empty full-replace is a legal delivery for every family.
MINIMAL_BODIES: dict[str, dict] = {
    "/api/v1/devices/{device_id}/bfd-intent": {"interfaces": []},
    "/api/v1/devices/{device_id}/bgp-intent": {"routers": []},
    "/api/v1/devices/{device_id}/intent": {"attributes": []},
    "/api/v1/devices/{device_id}/interface-mtu-intent": {"interfaces": []},
    "/api/v1/devices/{device_id}/ip-intent": {"addresses": []},
    "/api/v1/devices/{device_id}/isis-flex-algo-intent": {"flex_algos": []},
    "/api/v1/devices/{device_id}/isis-interface-intent": {"interfaces": []},
    "/api/v1/devices/{device_id}/l2-sap-intent": {"saps": []},
    "/api/v1/devices/{device_id}/logging-intent": {"hosts": []},
    "/api/v1/devices/{device_id}/ospf-intent": {},
    "/api/v1/devices/{device_id}/route-policy-intent": {"objects": []},
    "/api/v1/devices/{device_id}/snmp-intent": {},
    "/api/v1/devices/{device_id}/static-route-intent": {"routes": [], "deleted_routes": []},
    "/api/v1/devices/{device_id}/subinterface-intent": {"interfaces": []},
    "/api/v1/devices/{device_id}/svi-intent": {"interfaces": []},
    "/api/v1/devices/{device_id}/vlan-intent": {"vlans": []},
}


def _put_routes():
    from nso_adapter.main import create_app

    return [r for r in iter_route_contexts(create_app().routes) if "PUT" in (r.methods or ())]


def _walk_dependant(dependant):
    for dep in dependant.dependencies:
        yield dep.call
        yield from _walk_dependant(dep)


async def _receipt(device_id: int, stream: str):
    from nso_adapter.store.models import IntentPushReceipt

    async with session() as db:
        return await db.scalar(
            sa.select(IntentPushReceipt).where(
                IntentPushReceipt.device_id == device_id,
                IntentPushReceipt.section == stream,
            )
        )


async def _projection_stream(device_id: int, stream: str):
    """The row ``note_write`` creates. Absent = the handler never ran, on ANY endpoint."""
    from nso_adapter.store.models import DeviceProjectionStream

    async with session() as db:
        return await db.scalar(
            sa.select(DeviceProjectionStream).where(
                DeviceProjectionStream.device_id == device_id,
                DeviceProjectionStream.stream == stream,
            )
        )


def _url(path: str, device_id: int) -> str:
    return path.replace("{device_id}", str(device_id))


# ── item 10: the vocabulary comes from the endpoints ──────────────────────────


def test_every_in_protocol_intent_put_has_an_admissible_stream():
    """A PUT that is neither registered nor explicitly out of protocol fails HERE.

    The vocabulary used to be derived from the removal scopes, which have no entry for the
    interface-IP or the IS-IS flex-algo PUT — both keyed by the plugin, both unadmittable.
    """
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS, OUT_OF_PROTOCOL_PUTS

    live = {route.path for route in _put_routes()}
    assert live - OUT_OF_PROTOCOL_PUTS == set(INTENT_PUT_ENDPOINTS)
    assert OUT_OF_PROTOCOL_PUTS <= live, "an out-of-protocol exemption names a route that no longer exists"


def test_the_stream_vocabulary_is_the_sixteen_endpoint_streams():
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS, INTENT_STREAMS

    assert INTENT_STREAMS == {endpoint.stream for endpoint in INTENT_PUT_ENDPOINTS.values()}
    assert len(INTENT_STREAMS) == len(INTENT_PUT_ENDPOINTS) == 16
    # The two the removal-scope derivation could never reach.
    assert {"ip", "isis_flex_algo"} <= INTENT_STREAMS


def test_protocol_docs_do_not_copy_the_endpoint_count():
    from nso_adapter.core import generation, receipt

    for module in (generation, receipt):
        source = inspect.getsource(module)
        assert "fourteen intent PUT" not in source
        assert "sixteen intent PUT" not in source


def test_every_intent_stream_promotes_a_real_projection_family():
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS
    from nso_adapter.core.projection import projection_sections, projection_streams

    known = projection_sections()
    for path, endpoint in INTENT_PUT_ENDPOINTS.items():
        assert endpoint.promotes in known, f"{path} promotes unknown projection section {endpoint.promotes!r}"
    assert projection_streams() == {endpoint.stream for endpoint in INTENT_PUT_ENDPOINTS.values()} | {
        "switchport",
        "lag",
    }


def test_the_out_of_protocol_apply_posts_name_live_routes():
    """The route path is the source, so the derived stream set cannot drift from it."""
    from nso_adapter.core.intent_protocol import OUT_OF_PROTOCOL_APPLY_POSTS, OUT_OF_PROTOCOL_STREAMS
    from nso_adapter.main import create_app

    live = {route.path for route in iter_route_contexts(create_app().routes) if "POST" in (route.methods or ())}
    assert set(OUT_OF_PROTOCOL_APPLY_POSTS) <= live, "an Apply POST entry names a route that no longer exists"
    assert OUT_OF_PROTOCOL_APPLY_POSTS == {
        "/api/v1/devices/{device_id}/lag-config/apply": "lag",
        "/api/v1/devices/{device_id}/switchport/apply": "switchport",
    }
    assert OUT_OF_PROTOCOL_STREAMS == frozenset(OUT_OF_PROTOCOL_APPLY_POSTS.values())


def test_every_in_protocol_put_injects_the_delivery_dependency():
    """The admission seam is a dependency, so an endpoint cannot join without one."""
    from nso_adapter.api.intent_push import get_intent_delivery
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS

    for route in _put_routes():
        if route.path not in INTENT_PUT_ENDPOINTS:
            continue
        assert get_intent_delivery in set(_walk_dependant(route.dependant)), (
            f"{route.path} does not inject get_intent_delivery"
        )


def test_every_in_protocol_put_uses_the_shared_delivery_seam():
    """Projection locking and receipt admission stay ordered in one module."""
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS

    for route in _put_routes():
        if route.path not in INTENT_PUT_ENDPOINTS:
            continue
        sources = [inspect.getsource(inspect.unwrap(route.endpoint))]
        if route.path == "/api/v1/devices/{device_id}/static-route-intent":
            from nso_adapter.api.static_route import _apply_static_route_intent

            assert "return await _apply_static_route_intent(" in sources[0]
            sources.append(inspect.getsource(_apply_static_route_intent))
        assert "await begin_delivery(" in sources[-1], f"{route.path} bypasses begin_delivery"
        assert "await record_response(" in sources[-1], f"{route.path} bypasses record_response"
        for source in sources:
            assert "note_write" not in source, f"{route.path} owns projection-write ordering again"


async def test_shared_delivery_seam_records_the_required_delivery_sequence(adapter_client):
    """Admission records the sequence carried by the immutable delivery object."""
    from nso_adapter.api.intent_push import begin_delivery
    from nso_adapter.core.receipt import IntentDelivery, PushIdentity

    device_id = await seed_device(nso_device_name="rcp-shared-sequence", netbox_device_id=None)
    delivery = IntentDelivery(
        stream="vlan",
        identity=PushIdentity(
            seq=73,
            digest="0" * 64,
            store_only=False,
            delete_origin=False,
            backfill_only=False,
        ),
        control_link_seq=0,
    )

    async with session() as db:
        assert await begin_delivery(db, device_id, delivery) is None
        await db.commit()

    stream = await _projection_stream(device_id, "vlan")
    assert stream.source_push_seq == 73


def test_the_minimal_body_table_covers_every_in_protocol_endpoint():
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS

    assert set(MINIMAL_BODIES) == set(INTENT_PUT_ENDPOINTS)


# ── item 9: admission is not a single-vertical deferral ───────────────────────


@pytest.mark.parametrize("path", sorted(MINIMAL_BODIES))
async def test_every_in_protocol_endpoint_admits_replays_and_refuses(adapter_client, path):
    """One keyed delivery per endpoint: admitted, replayed verbatim, then refused as stale."""
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS

    stream = INTENT_PUT_ENDPOINTS[path].stream
    device_id = await seed_device(nso_device_name=f"rcp-{stream}", netbox_device_id=None)
    url = _url(path, device_id)
    body = MINIMAL_BODIES[path]

    first = await adapter_client.put(url, json=body, headers={**AUTH, "X-Push-Seq": "7", "X-Link-Control-Seq": "0"})
    assert first.status_code == 200, first.text
    receipt = await _receipt(device_id, stream)
    assert receipt is not None, f"{path} accepted a keyed push without writing a receipt"
    assert receipt.push_seq == 7

    replay = await adapter_client.put(url, json=body, headers={**AUTH, "X-Push-Seq": "7", "X-Link-Control-Seq": "0"})
    assert replay.status_code == 200
    assert replay.json() == first.json(), f"{path} did not replay the stored response"

    stale = await adapter_client.put(url, json=body, headers={**AUTH, "X-Push-Seq": "6", "X-Link-Control-Seq": "0"})
    assert stale.status_code == 409
    assert stale.json()["error"]["code"] == "stale"


@pytest.mark.parametrize("path", sorted(MINIMAL_BODIES))
async def test_a_delivery_without_the_sequence_header_is_refused_with_no_effect(adapter_client, path):
    """O3.2 — a header-less in-protocol PUT is a 422, not an unkeyed write.

    An admitted-but-unkeyed mutation is unresolvable: it commits without a receipt, so a
    lost response makes the plugin's retry a SECOND operation rather than a replay.
    """
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS

    stream = INTENT_PUT_ENDPOINTS[path].stream
    device_id = await seed_device(nso_device_name=f"rcp-unkeyed-{stream}", netbox_device_id=None)

    resp = await adapter_client.put(_url(path, device_id), json=MINIMAL_BODIES[path], headers=AUTH)
    assert resp.status_code == 422, resp.text
    envelope = resp.json()["error"]
    assert envelope["code"] == "validation_error"
    assert any(error["loc"][-1] == "X-Push-Seq" for error in envelope["detail"]["errors"]), envelope

    assert await _receipt(device_id, stream) is None
    assert await _projection_stream(device_id, stream) is None, f"{path} mutated on a refused delivery"


# ── item 8: the mode is part of the receipt identity ──────────────────────────


@pytest.mark.parametrize("query", ["?store_only=true", "?delete_origin=true"])
async def test_the_same_sequence_and_body_in_another_mode_is_refused(adapter_client, query):
    """Same seq, same bytes, different operation — refused, never replayed as the first one."""
    device_id = await seed_device(nso_device_name=f"rcp-mode{query[1:6]}", netbox_device_id=None)
    body = {"vlans": [{"vlan_id": 10, "name": "ten"}]}
    url = f"/api/v1/devices/{device_id}/vlan-intent"

    assert (
        await adapter_client.put(url, json=body, headers={**AUTH, "X-Push-Seq": "5", "X-Link-Control-Seq": "0"})
    ).status_code == 200

    resp = await adapter_client.put(
        url + query, json=body, headers={**AUTH, "X-Push-Seq": "5", "X-Link-Control-Seq": "0"}
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "sequence_reuse"


async def test_a_replay_in_the_same_mode_still_returns_the_stored_response(adapter_client):
    device_id = await seed_device(nso_device_name="rcp-mode-replay", netbox_device_id=None)
    body = {"vlans": [{"vlan_id": 10, "name": "ten"}]}
    url = f"/api/v1/devices/{device_id}/vlan-intent?store_only=true"

    first = await adapter_client.put(url, json=body, headers={**AUTH, "X-Push-Seq": "5", "X-Link-Control-Seq": "0"})
    assert first.status_code == 200
    replay = await adapter_client.put(url, json=body, headers={**AUTH, "X-Push-Seq": "5", "X-Link-Control-Seq": "0"})
    assert replay.status_code == 200
    assert replay.json() == first.json()

    receipt = await _receipt(device_id, "vlan")
    assert receipt.store_only is True
    assert receipt.delete_origin is False


async def test_a_receipt_without_a_recorded_response_reexecutes_the_delivery(adapter_client):
    """A partial receipt cannot replay JSON null as a successful intent response."""
    from nso_adapter.store.models import IntentPushReceipt

    device_id = await seed_device(nso_device_name="rcp-missing-response", netbox_device_id=None)
    body = {"vlans": [{"vlan_id": 10, "name": "ten"}]}
    url = f"/api/v1/devices/{device_id}/vlan-intent"
    headers = {**AUTH, "X-Push-Seq": "5", "X-Link-Control-Seq": "0"}

    first = await adapter_client.put(url, json=body, headers=headers)
    assert first.status_code == 200
    async with session() as db:
        receipt = await db.scalar(
            sa.select(IntentPushReceipt).where(
                IntentPushReceipt.device_id == device_id,
                IntentPushReceipt.section == "vlan",
            )
        )
        receipt.response = None
        await db.commit()

    repeated = await adapter_client.put(url, json=body, headers=headers)
    assert repeated.status_code == 200
    assert repeated.json() == first.json()
    assert (await _receipt(device_id, "vlan")).response == first.json()


async def test_the_receipt_records_the_mode_the_delivery_carried(adapter_client):
    device_id = await seed_device(nso_device_name="rcp-mode-columns", netbox_device_id=None)
    url = f"/api/v1/devices/{device_id}/vlan-intent"
    assert (
        await adapter_client.put(
            url, json={"vlans": []}, headers={**AUTH, "X-Push-Seq": "1", "X-Link-Control-Seq": "0"}
        )
    ).status_code == 200

    receipt = await _receipt(device_id, "vlan")
    assert (receipt.store_only, receipt.delete_origin) == (False, False)

    resp = await adapter_client.put(
        url + "?delete_origin=true", json={"vlans": []}, headers={**AUTH, "X-Push-Seq": "2", "X-Link-Control-Seq": "0"}
    )
    assert resp.status_code == 200
    receipt = await _receipt(device_id, "vlan")
    assert (receipt.store_only, receipt.delete_origin) == (False, True)


async def test_two_endpoints_of_one_promotion_family_keep_separate_receipts(adapter_client):
    """``interface`` and ``ip`` promote one family but are two outbox streams.

    Sharing a receipt row would make the second endpoint's own sequence read as stale.
    """
    device_id = await seed_device(nso_device_name="rcp-two-streams", netbox_device_id=None)

    resp = await adapter_client.put(
        f"/api/v1/devices/{device_id}/intent",
        json={"attributes": []},
        headers={**AUTH, "X-Push-Seq": "40", "X-Link-Control-Seq": "0"},
    )
    assert resp.status_code == 200
    resp = await adapter_client.put(
        f"/api/v1/devices/{device_id}/ip-intent",
        json={"addresses": []},
        headers={**AUTH, "X-Push-Seq": "3", "X-Link-Control-Seq": "0"},
    )
    assert resp.status_code == 200, "the ip stream was judged against the interface stream's sequence"

    assert (await _receipt(device_id, "interface_config")).push_seq == 40
    assert (await _receipt(device_id, "ip")).push_seq == 3


async def test_the_batched_receipt_read_resolves_every_stream_in_one_query(adapter_client):
    """A manual Apply names several streams at once; one round trip, not one per stream."""
    from nso_adapter.core.receipt import latest_receipts
    from tests.conftest import count_queries

    device_id = await seed_device(nso_device_name="rcp-batched", netbox_device_id=None)
    for path, body, seq in (
        ("intent", {"attributes": []}, 11),
        ("ip-intent", {"addresses": []}, 12),
        ("vlan-intent", {"vlans": []}, 13),
    ):
        resp = await adapter_client.put(
            f"/api/v1/devices/{device_id}/{path}",
            json=body,
            headers={**AUTH, "X-Push-Seq": str(seq), "X-Link-Control-Seq": "0"},
        )
        assert resp.status_code == 200, resp.text

    async with session() as db:
        with count_queries() as counted:
            found = await latest_receipts(db, device_id, ("interface_config", "ip", "vlan", "snmp"))

    # snmp was never pushed: absent from the mapping, not a wrong row.
    assert {stream: receipt.push_seq for stream, receipt in found.items()} == {
        "interface_config": 11,
        "ip": 12,
        "vlan": 13,
    }
    assert counted.count == 1, f"four streams cost {counted.count} queries"


# ── the generation a push authorized ──────────────────────────────────────────


async def _stamped_job_type(receipt):
    """The job type of the generation a receipt names. Proves WHICH link was stamped."""
    from nso_adapter.store.models import DeploymentGeneration, Job

    async with session() as db:
        generation = await db.get(DeploymentGeneration, receipt.generation_id)
        return (await db.get(Job, generation.job_id)).job_type


async def test_the_receipt_names_the_apply_generation_an_auto_apply_push_enqueued(adapter_client):
    """The tail of the chain: a push that reaches its apply is stamped with THAT generation.

    An intent PUT enqueues removals before the apply, so "the last generation this push
    enqueued" is the apply whenever auto-apply fired.
    """
    from nso_adapter.store.models import JobType

    device_id = await seed_device(nso_device_name="rcp-gen-apply", netbox_device_id=9840)
    await seed_settings(device_id)

    assert (await put_vlans(adapter_client, device_id, [10], seq=1)).status_code == 200

    chain = await generations(device_id)
    receipt = await _receipt(device_id, "vlan")
    assert receipt.generation_id == chain[-1].id
    assert await _stamped_job_type(receipt) is JobType.apply


async def test_the_receipt_names_the_removal_generation_when_no_apply_follows(adapter_client):
    """With auto-apply off, the shrink's removal IS the last generation the push enqueued."""
    from nso_adapter.store.models import JobType

    device_id = await seed_device(nso_device_name="rcp-gen-removal", netbox_device_id=9841)
    await seed_settings(device_id, auto_apply=False)

    assert (await put_vlans(adapter_client, device_id, [10, 20], seq=1)).status_code == 200
    assert (await _receipt(device_id, "vlan")).generation_id is None, "a push that enqueued nothing stamped a link"

    assert (await put_vlans(adapter_client, device_id, [10], seq=2)).status_code == 200

    chain = await generations(device_id)
    receipt = await _receipt(device_id, "vlan")
    assert receipt.generation_id == chain[-1].id
    assert await _stamped_job_type(receipt) is JobType.removal


async def test_a_store_only_push_names_no_generation(adapter_client):
    """Store-only authorizes no deployment, so there is no link to name."""
    device_id = await seed_device(nso_device_name="rcp-gen-store-only", netbox_device_id=9842)
    await seed_settings(device_id)

    resp = await put_vlans(adapter_client, device_id, [10], seq=1, query="?store_only=true")
    assert resp.status_code == 200

    assert await generations(device_id) == []
    assert (await _receipt(device_id, "vlan")).generation_id is None


async def test_a_later_push_that_enqueues_nothing_does_not_inherit_the_earlier_stamp(adapter_client):
    """The stamp is request-scoped: the second delivery must not read the first one's link."""
    device_id = await seed_device(nso_device_name="rcp-gen-no-leak", netbox_device_id=9843)
    await seed_settings(device_id)

    assert (await put_vlans(adapter_client, device_id, [10], seq=1)).status_code == 200
    assert (await _receipt(device_id, "vlan")).generation_id is not None

    resp = await put_vlans(adapter_client, device_id, [10], seq=2, query="?store_only=true")
    assert resp.status_code == 200

    assert (await _receipt(device_id, "vlan")).generation_id is None


# ── the two boundary refusals ─────────────────────────────────────────────────


def test_an_unregistered_route_path_has_no_stream():
    from nso_adapter.core.intent_protocol import intent_endpoint

    with pytest.raises(RuntimeError, match="not a registered in-protocol intent PUT"):
        intent_endpoint("/api/v1/devices/{device_id}/not-an-intent")


async def test_admission_refuses_a_stream_outside_the_vocabulary(adapter_client):
    """Guessing a stream would dedupe one outbox lane against another's sequences."""
    from nso_adapter.core.receipt import IntentDelivery, PushIdentity, admit_push

    device_id = await seed_device(nso_device_name="rcp-bad-stream", netbox_device_id=None)
    delivery = IntentDelivery(
        stream="lacp",
        identity=PushIdentity(seq=1, digest="0" * 64, store_only=False, delete_origin=False, backfill_only=False),
        control_link_seq=0,
    )
    async with session() as db:
        with pytest.raises(RuntimeError, match="not an in-protocol intent stream"):
            await admit_push(db, device_id, delivery)


async def test_a_keyed_empty_json_body_is_a_validation_error(adapter_client):
    """The delivery dependency must not turn an unreadable JSON body into a server error."""
    device_id = await seed_device(nso_device_name="rcp-empty-json", netbox_device_id=None)

    response = await adapter_client.put(
        f"/api/v1/devices/{device_id}/vlan-intent",
        content=b"",
        headers={**AUTH, "Content-Type": "application/json", "X-Push-Seq": "9", "X-Link-Control-Seq": "0"},
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


async def test_a_keyed_invalid_utf8_body_is_a_validation_error(adapter_client):
    """Undecodable JSON is a client error, not an internal server failure."""
    device_id = await seed_device(nso_device_name="rcp-invalid-utf8", netbox_device_id=None)

    response = await adapter_client.put(
        f"/api/v1/devices/{device_id}/vlan-intent",
        content=b"\xff\xfe{",
        headers={**AUTH, "Content-Type": "application/json", "X-Push-Seq": "10", "X-Link-Control-Seq": "0"},
    )

    assert response.status_code == 422
    assert response.json() == {
        "error": {
            "code": "validation_error",
            "message": "Request body must contain valid JSON",
            "detail": {},
        }
    }


async def test_a_keyed_syntactically_invalid_json_body_is_a_validation_error(adapter_client):
    """Decodable text that is not JSON is a json_invalid RequestValidationError.

    Unlike the invalid-UTF8 sibling (Starlette 400 -> flat envelope), FastAPI parses a
    decodable body itself, so this path answers through the validation handler with the
    pydantic error list in ``detail``. This is still the one documented envelope.
    """
    device_id = await seed_device(nso_device_name="rcp-not-json", netbox_device_id=None)

    response = await adapter_client.put(
        f"/api/v1/devices/{device_id}/vlan-intent",
        content=b"not json",
        headers={**AUTH, "Content-Type": "application/json", "X-Push-Seq": "11", "X-Link-Control-Seq": "0"},
    )

    assert response.status_code == 422
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "validation_error"
    assert [e["type"] for e in body["error"]["detail"]["errors"]] == ["json_invalid"]


async def test_a_keyed_undecodable_body_is_a_validation_error(adapter_client):
    """An undecodable body raises UnicodeDecodeError, which is NOT a JSONDecodeError.

    The content type must not be JSON here. FastAPI parses the body itself before dependency
    solving only for a JSON content type, so any other type leaves the raw bytes for this
    dependency to read. An uncaught decode error there would be a 500; the dependency catches
    it and answers the standard ``validation_error`` 422 instead.
    """
    device_id = await seed_device(nso_device_name="rcp-bad-utf8", netbox_device_id=None)

    response = await adapter_client.put(
        f"/api/v1/devices/{device_id}/vlan-intent",
        content=b"\x80\x81",
        headers={**AUTH, "Content-Type": "text/plain", "X-Push-Seq": "9", "X-Link-Control-Seq": "0"},
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


# ── O2b.7: the header is DECLARED, not an undocumented convention ─────────────


def _push_seq_parameters(schema: dict, path: str) -> list[dict]:
    operation = schema["paths"][path]["put"]
    return [p for p in operation.get("parameters", []) if p["name"] == "X-Push-Seq"]


def test_o2b_7_every_in_protocol_intent_put_declares_the_push_sequence_header():
    """O2b.7 — OpenAPI truthfulness applies to headers too (§4.4).

    The sequence is what makes a delivery replayable, so leaving it as a convention
    documented only in prose is exactly what the truthfulness program exists to prevent.
    """
    from nso_adapter.core.intent_protocol import INTENT_PUT_ENDPOINTS
    from nso_adapter.main import create_app

    schema = create_app().openapi()
    for path in INTENT_PUT_ENDPOINTS:
        declared = _push_seq_parameters(schema, path)
        assert len(declared) == 1, f"{path} does not declare X-Push-Seq"
        assert declared[0]["in"] == "header"
        assert declared[0]["required"] is True, f"{path} declares X-Push-Seq as optional"


def test_o2b_7_the_out_of_protocol_puts_declare_no_push_sequence_header():
    """O2b.7 control — a claim-less delivery must not appear to be on the sequence path."""
    from nso_adapter.core.intent_protocol import OUT_OF_PROTOCOL_PUTS
    from nso_adapter.main import create_app

    schema = create_app().openapi()
    for path in OUT_OF_PROTOCOL_PUTS:
        assert _push_seq_parameters(schema, path) == [], f"{path} declares X-Push-Seq"


def test_o2b_7_the_declared_domain_is_the_one_the_receipt_column_can_hold():
    """O2b.7 — the bounds are declared, so a client reads them instead of discovering them."""
    from nso_adapter.core.request_flags import MAX_PUSH_SEQ, MIN_PUSH_SEQ
    from nso_adapter.main import create_app

    declared = _push_seq_parameters(create_app().openapi(), "/api/v1/devices/{device_id}/vlan-intent")[0]
    bounds = [sub for sub in declared["schema"].get("anyOf", [declared["schema"]]) if sub.get("type") == "integer"]

    assert bounds, declared["schema"]
    assert (bounds[0]["minimum"], bounds[0]["maximum"]) == (MIN_PUSH_SEQ, MAX_PUSH_SEQ)


# ── what the refusal envelope may say ─────────────────────────────────────────


async def test_the_reuse_envelope_reports_the_digest_the_receipts_endpoint_already_serves(adapter_client):
    """``admitted_digest`` is what the caller must compare, and it is not a disclosure.

    The refusal says "seq 5 landed with a different body"; without the admitted digest the
    caller can tell a MODE difference from the three admitted flags but not a body one. The
    same value is served, under the same bearer dependency, by the receipts endpoint, so the
    envelope tells an authenticated caller nothing it cannot already read.
    """
    device_id = await seed_device(nso_device_name="rcp-digest-envelope", netbox_device_id=None)
    url = f"/api/v1/devices/{device_id}/vlan-intent"
    headers = {**AUTH, "X-Push-Seq": "5", "X-Link-Control-Seq": "0"}

    first = await adapter_client.put(url, json={"vlans": [{"vlan_id": 10, "name": "ten"}]}, headers=headers)
    assert first.status_code == 200

    refused = await adapter_client.put(url, json={"vlans": [{"vlan_id": 11, "name": "eleven"}]}, headers=headers)
    assert refused.status_code == 409
    error = refused.json()["error"]
    assert error["code"] == "sequence_reuse"
    admitted_digest = error["detail"]["admitted_digest"]

    unauthenticated = await adapter_client.put(
        url, json={"vlans": [{"vlan_id": 11, "name": "eleven"}]}, headers={"X-Push-Seq": "5", "X-Link-Control-Seq": "0"}
    )
    assert unauthenticated.status_code == 401, "the envelope is never served without the token"

    receipts = await adapter_client.get(f"/api/v1/intent-receipts?device_id={device_id}", headers=AUTH)
    assert receipts.status_code == 200
    served = [r["request_digest"] for r in receipts.json()["receipts"] if r["section"] == "vlan"]
    assert served == [admitted_digest], "the same caller reads the same digest from the receipts endpoint"
