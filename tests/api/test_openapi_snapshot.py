# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2025 Marcin Zieba <marcinpsk@gmail.com>
"""S4 schema gates for the auto-generated OpenAPI document.

Three invariants on ``create_app().openapi()``:

1. It matches the committed snapshot (``openapi_snapshot.json``). This is a
   deliberate schema-change REVIEW gate: a change to any route, request/response
   model, or per-endpoint error declaration re-renders the schema and this test
   fails until the snapshot is regenerated on purpose. Framing (plan F8): the
   snapshot CANNOT catch a dropped response field — a handler returning a key
   its model lacks leaves the schema identical; the ``test_golden_*`` bodies are
   that drop guard.
2. No component name is disambiguation-qualified (F8): two distinct models
   sharing a class name make FastAPI/pydantic mint module-qualified keys like
   ``pkg__mod__Clash``, silently splitting what should be one contract type.
   (Our own model names never contain ``__``, so its presence means a collision.)
3. Every internal ``$ref`` resolves to a node in the document (no dangling
   references), across all ``#/components/*`` sections, not just schemas.
"""

from __future__ import annotations

import difflib

import pytest

from nso_adapter.main import create_app
from tests.api.gen_openapi import SNAPSHOT_PATH, normalize


@pytest.fixture(scope="module")
def openapi_schema() -> dict:
    return create_app().openapi()


#: The path-item keys that are operations; the rest are shared parameters and metadata.
_HTTP_METHODS = frozenset({"get", "put", "post", "patch", "delete", "head", "options", "trace"})


def _iter_refs(node):
    """Yield every ``$ref`` string reachable in an OpenAPI (sub)document."""
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str):
                yield value
            else:
                yield from _iter_refs(value)
    elif isinstance(node, list):
        for item in node:
            yield from _iter_refs(item)


def _unified_diff(expected: str, current: str, limit: int = 80) -> str:
    lines = list(
        difflib.unified_diff(
            expected.splitlines(keepends=True),
            current.splitlines(keepends=True),
            fromfile="committed snapshot",
            tofile="live schema",
        )
    )
    shown = "".join(lines[:limit])
    if len(lines) > limit:
        shown += f"\n... ({len(lines) - limit} more diff lines)\n"
    return shown


def test_openapi_matches_committed_snapshot(openapi_schema):
    current = normalize(openapi_schema)
    expected = SNAPSHOT_PATH.read_text()
    if current != expected:
        raise AssertionError(
            "OpenAPI schema drifted from the committed snapshot. If the change is "
            "intentional, regenerate it:\n"
            "    uv run --system-certs -- python -m tests.api.gen_openapi --write\n\n"
            + _unified_diff(expected, current)
        )


def test_execution_evidence_schemas_are_closed(openapi_schema):
    import inspect

    from pydantic import BaseModel

    from nso_adapter.api import execution

    names = [
        name
        for name, model in vars(execution).items()
        if inspect.isclass(model) and issubclass(model, BaseModel) and model.__module__ == execution.__name__
    ]
    schemas = openapi_schema["components"]["schemas"]
    published = [name for name in names if name in schemas]
    assert len(published) >= 7
    assert {name: schemas[name].get("additionalProperties") for name in published} == dict.fromkeys(published, False)


@pytest.mark.parametrize(
    ("response_name", "observation_name", "family", "document_name"),
    [
        (
            "InterfacesDocOut",
            "InterfaceAttributesObservationOut",
            "interface_attributes",
            "InterfaceAttributesDocument",
        ),
        ("InterfaceIpsOut", "InterfaceIpObservationOut", "interface_ip", "InterfaceIpDocument"),
    ],
)
def test_family_observation_schema_is_typed(openapi_schema, response_name, observation_name, family, document_name):
    schemas = openapi_schema["components"]["schemas"]
    response = schemas[response_name]
    assert "observation" in response["required"]
    assert response["properties"]["observation"]["anyOf"] == [
        {"$ref": f"#/components/schemas/{observation_name}"},
        {"type": "null"},
    ]
    observation = schemas[observation_name]
    assert set(observation["required"]) == {
        "family",
        "revision",
        "source_epoch",
        "digest",
        "observed_at",
        "coverage",
        "document",
    }
    assert observation["properties"]["family"]["const"] == family
    assert observation["properties"]["digest"]["pattern"] == "^[0-9a-f]{64}$"
    assert observation["properties"]["observed_at"]["format"] == "date-time"
    assert observation["properties"]["document"]["$ref"] == f"#/components/schemas/{document_name}"
    assert "observation" not in schemas["InterfaceOut"]["properties"]


def test_generation_actions_document_the_generation_cas(openapi_schema):
    schemas = openapi_schema["components"]["schemas"]
    assert schemas["BarrierActionIn"]["required"] == ["generation_id"]
    assert schemas["BarrierActionOut"]["required"] == ["generation_id", "seq", "job_id"]

    for action in ("retry-generation", "abandon-generation"):
        operation = openapi_schema["paths"][f"/api/v1/devices/{{device_id}}/actions/{action}"]["post"]
        description = operation["description"]

        assert operation["requestBody"] == {
            "content": {
                "application/json": {
                    "schema": {"$ref": "#/components/schemas/BarrierActionIn"},
                }
            },
            "required": True,
        }
        assert operation["responses"]["409"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/ErrorEnvelope"
        }
        assert "error.detail.head_status" in description
        assert "error.detail.head_generation_id" in description


def test_action_apply_requires_skipped_detail(openapi_schema):
    schema = openapi_schema["components"]["schemas"]["ActionApplyOut"]

    assert "skipped_detail" in schema["required"]
    assert {"type": "null"} in schema["properties"]["skipped_detail"]["anyOf"]


def test_action_apply_requires_an_attempt_id(openapi_schema):
    schema = openapi_schema["components"]["schemas"]["ActionApplyIn"]

    assert schema["additionalProperties"] is False
    assert schema["required"] == ["selected", "apply_attempt_id", "preflight_identity"]
    assert schema["properties"]["apply_attempt_id"] == {
        "format": "uuid",
        "title": "Apply Attempt Id",
        "type": "string",
    }


def test_candidate_preflight_declares_delivery_effect(openapi_schema):
    schemas = openapi_schema["components"]["schemas"]
    response = schemas["ApplyPreflightOut"]
    assert response["properties"]["delivery_effect"]["anyOf"] == [
        {"$ref": "#/components/schemas/DeliveryEffectOut"},
        {"type": "null"},
    ]
    assert "delivery_effect" not in response["required"]
    effect = schemas["DeliveryEffectOut"]
    assert effect["required"] == ["promotes"]
    assert effect["properties"]["promotes"]["type"] == "boolean"
    assert effect["properties"]["effects"]["items"] == {"$ref": "#/components/schemas/DeliveryPromotionOut"}
    assert schemas["DeliveryPromotionOut"]["required"] == ["stream", "kind"]


def test_action_apply_documents_both_selection_identities(openapi_schema):
    """A selection is a push sequence or a prepared revision; the schema must name both."""
    from nso_adapter.core.intent_protocol import OUT_OF_PROTOCOL_STREAMS

    description = " ".join(openapi_schema["components"]["schemas"]["ActionApplyIn"]["description"].split())

    assert "push sequence" in description
    assert "selection_revision" in description
    # Derived from the constant, so a third out-of-protocol stream fails until it is documented.
    for stream in sorted(OUT_OF_PROTOCOL_STREAMS):
        assert f"``{stream}``" in description, f"{stream} is out-of-protocol but undocumented"


def test_api_contract_documents_the_generation_action_cas():
    contract = (SNAPSHOT_PATH.parents[2] / "docs" / "api-contract.md").read_text()
    actions_table = contract.split("### Execution and admission", maxsplit=1)[1].split(
        "### `POST /api/v1/devices/{id}/actions/sync`",
        maxsplit=1,
    )[0]
    moved_head_sentence = (
        "The request names the generation to act on; when it is not the current head, the 409 "
        "carries `error.detail.head_generation_id` naming the head."
    )
    for action in ("retry-generation", "abandon-generation"):
        row = next(line for line in actions_table.splitlines() if f"`actions/{action}`" in line)
        assert moved_head_sentence in row

    section = contract.split(
        "### `POST /api/v1/devices/{id}/actions/{retry,abandon}-generation`",
        maxsplit=1,
    )[1].split("\n### ", maxsplit=1)[0]
    section = " ".join(section.split())

    assert '`{ "generation_id": <int> }`' in section
    assert '`202 { "generation_id": <int>, "seq": <int>, "job_id": <int|null> }`' in section
    assert "error.detail.head_status" in section
    assert "error.detail.head_generation_id" in section


def test_api_contract_documents_the_skipped_detail_null_shape():
    contract = (SNAPSHOT_PATH.parents[2] / "docs" / "api-contract.md").read_text()
    section = contract.split("### `POST /api/v1/devices/{id}/actions/apply`", maxsplit=1)[1].split(
        "\n### ", maxsplit=1
    )[0]

    assert "only its CONTENT is conditional" in section
    assert "The value is\n`null` when no member qualifies" in section
    assert '"skipped_detail": null' in section


def test_api_contract_documents_apply_attempt_identity_and_recovery():
    contract = (SNAPSHOT_PATH.parents[2] / "docs" / "api-contract.md").read_text()
    section = contract.split("### `POST /api/v1/devices/{id}/actions/apply`", maxsplit=1)[1].split(
        "\n### ", maxsplit=1
    )[0]
    section = " ".join(section.split())

    assert '"apply_attempt_id": "8a2c9231-7ad8-4b17-a4b8-f5b4df745dd8"' in section
    assert "`apply_attempt_id` is required" in section
    assert "same device and complete canonical `selected`" in section
    assert "stored HTTP status and response body byte for byte" in section
    assert "No revision field is accepted" in section


def test_no_disambiguation_qualified_component_names(openapi_schema):
    schemas = openapi_schema["components"]["schemas"]
    # A same-name/different-shape collision is the only thing that makes
    # FastAPI/pydantic *introduce* ``__`` into a component key (as a
    # ``<module>__<ClassName>`` disambiguator). Since our own model names never
    # contain ``__``, any ``__`` here signals such a collision. (Pydantic v2's
    # ``-Input``/``-Output`` mode-suffixes are a different, legitimate mechanism
    # and correctly do not trip this gate.)
    qualified = sorted(name for name in schemas if "__" in name)
    assert not qualified, (
        "OpenAPI component names were disambiguation-qualified, meaning two "
        f"distinct models share a class name: {qualified}. Give each response/"
        "request model a globally-unique class name (plan F8)."
    )


def test_action_apply_sequence_schema_preserves_the_exact_receipt_bound(openapi_schema):
    from nso_adapter.core.request_flags import MAX_PUSH_SEQ, MIN_PUSH_SEQ

    selected = openapi_schema["components"]["schemas"]["ActionApplyIn"]["properties"]["selected"]
    sequence = selected["additionalProperties"]

    assert sequence["minimum"] == MIN_PUSH_SEQ
    assert sequence["maximum"] == MAX_PUSH_SEQ
    assert isinstance(sequence["minimum"], int)
    assert isinstance(sequence["maximum"], int)


def _lossy_integer_bounds(node, path="#"):
    """Yield each integer bound that FastAPI rendered as a float above the exact float range."""
    if isinstance(node, dict):
        if node.get("type") == "integer":
            for key in ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"):
                value = node.get(key)
                if isinstance(value, float) and abs(value) > 2**53:
                    yield f"{path}/{key}"
        for key, value in node.items():
            yield from _lossy_integer_bounds(value, f"{path}/{key}")
    elif isinstance(node, list):
        for index, item in enumerate(node):
            yield from _lossy_integer_bounds(item, f"{path}/{index}")


def test_no_integer_bound_loses_precision(openapi_schema):
    assert list(_lossy_integer_bounds(openapi_schema)) == []


@pytest.mark.parametrize(
    ("module", "model", "field"),
    [
        ("nso_adapter.api.settlement_observation", "SettlementObservationIn", "after_settle_seq"),
        ("nso_adapter.api.lag_config", "LagConfigApplyRequest", "source_revision"),
        ("nso_adapter.api.vlan", "SwitchportApplyRequest", "source_revision"),
        ("nso_adapter.api.netbox_links", "LinkIn", "management_key"),
        ("nso_adapter.api.netbox_links", "RetireIn", "retirement_id"),
    ],
)
def test_wide_integer_fields_publish_their_model_bounds(openapi_schema, module, model, field):
    import importlib

    declared = getattr(importlib.import_module(module), model).model_json_schema()["properties"][field]
    published = openapi_schema["components"]["schemas"][model]["properties"][field]

    assert (published["minimum"], published["maximum"]) == (declared["minimum"], declared["maximum"])
    assert isinstance(published["minimum"], int)
    assert isinstance(published["maximum"], int)


def test_action_apply_documents_its_internal_error_envelope(openapi_schema):
    responses = openapi_schema["paths"]["/api/v1/devices/{device_id}/actions/apply"]["post"]["responses"]

    assert responses["500"] == {
        "description": "Internal adapter invariant failed",
        "content": {
            "application/json": {
                "schema": {"$ref": "#/components/schemas/ErrorEnvelope"},
            }
        },
    }


def test_action_abandon_documents_the_successor_carrier_identity(openapi_schema):
    operation = openapi_schema["paths"]["/api/v1/devices/{device_id}/actions/abandon-generation"]["post"]
    description = " ".join(operation["description"].split())

    assert "``job_id`` identifies the successor carrier this action released, or is ``null``" in description


def test_action_conflict_descriptions_match_their_admission_rules(openapi_schema):
    queued_action = "A job of the requested type is already queued for this device"
    trigger_paths = (
        "/api/v1/devices/{device_id}/actions/sync",
        "/api/v1/devices/{device_id}/actions/sync-from-nso",
        "/api/v1/devices/{device_id}/actions/detect-drift",
        "/api/v1/devices/{device_id}/actions/connect",
    )
    for path in trigger_paths:
        assert openapi_schema["paths"][path]["post"]["responses"]["409"]["description"] == queued_action


def test_device_generation_limit_schema_matches_the_runtime_bounds(openapi_schema):
    from nso_adapter.api.pagination import LIMIT_MAX, LIMIT_MIN

    parameters = openapi_schema["paths"]["/api/v1/devices/{device_id}/generations"]["get"]["parameters"]
    limit = next(parameter for parameter in parameters if parameter["name"] == "limit")

    assert limit["schema"]["minimum"] == LIMIT_MIN
    assert limit["schema"]["maximum"] == LIMIT_MAX


def _resolve_pointer(doc, ref: str) -> bool:
    """True iff a local ``#/...`` JSON-pointer ``$ref`` resolves in ``doc`` (RFC 6901)."""
    node = doc
    for raw in ref[2:].split("/"):
        token = raw.replace("~1", "/").replace("~0", "~")
        if isinstance(node, dict):
            if token not in node:
                return False
            node = node[token]
        elif isinstance(node, list):
            if not token.isdigit() or int(token) >= len(node):
                return False
            node = node[int(token)]
        else:
            return False
    return True


def test_all_internal_refs_resolve(openapi_schema):
    internal = {ref for ref in _iter_refs(openapi_schema) if ref.startswith("#/")}
    dangling = sorted(ref for ref in internal if not _resolve_pointer(openapi_schema, ref))
    assert not dangling, f"OpenAPI $ref targets not present in the document: {dangling}"


def test_normalize_masks_the_release_version(openapi_schema):
    # semantic-release bumps the package version each release; the review gate
    # must not fail on that bump (it did once: v0.2.0 broke main's CI).
    bumped = {**openapi_schema, "info": {**openapi_schema["info"], "version": "99.99.99"}}
    assert normalize(bumped) == normalize(openapi_schema)


def test_the_document_declares_the_bearer_requirement_globally(openapi_schema):
    """The runtime enforces the token on every endpoint but one; the document must say so.

    Without a global requirement a generated client sends no ``Authorization`` header and
    gets a 401 it cannot explain from the schema.
    """
    scheme = next(iter(openapi_schema["components"]["securitySchemes"]))
    assert openapi_schema["components"]["securitySchemes"][scheme]["scheme"] == "bearer"
    assert openapi_schema["security"] == [{scheme: []}]

    exempt = {
        f"{method.upper()} {path}"
        for path, item in openapi_schema["paths"].items()
        for method, operation in item.items()
        if method in _HTTP_METHODS and operation.get("security") == []
    }
    assert exempt == {"GET /healthz"}, "only the unauthenticated health probe opts out"

    for path, item in openapi_schema["paths"].items():
        for method, operation in item.items():
            if method in _HTTP_METHODS and path != "/healthz":
                assert operation.get("security"), f"{method.upper()} {path} declares no requirement"


def test_the_exempt_operations_are_the_ones_with_no_token_dependency():
    """Derived from the routes, so an endpoint that forgets the dependency changes this set."""
    from nso_adapter.main import _unauthenticated_paths, create_app

    assert _unauthenticated_paths(create_app()) == frozenset({"/healthz"})


def test_lag_apply_contract_excludes_read_only_fields():
    import json
    import re

    from nso_adapter.api.lag_config import LagConfigApplyRequest

    contract = (SNAPSHOT_PATH.parents[2] / "docs" / "api-contract.md").read_text()
    section = contract.split("### `POST /api/v1/devices/{id}/lag-config/apply`", 1)[1].split("\n---", 1)[0]
    assert "excluding read-only `vpc_sensitive`" in section
    examples = [json.loads(body) for body in re.findall(r"```json\n(.*?)\n```", section, re.DOTALL)]
    request = next(body for body in examples if "bundles" in body)
    assert LagConfigApplyRequest.model_validate(request).bundles


@pytest.mark.parametrize(
    "path,method",
    [
        ("bgp-config", "get"),
        ("redistribution", "get"),
        ("bgp-intent", "put"),
        ("ospf-intent", "put"),
        ("isis-interface-intent", "put"),
        ("isis-flex-algo-intent", "put"),
        ("intent", "put"),
        ("actions/apply", "post"),
        ("actions/apply-diff", "get"),
    ],
)
def test_asn_refusal_operations_declare_error_envelope(openapi_schema, path, method):
    operation = openapi_schema["paths"][f"/api/v1/devices/{{device_id}}/{path}"][method]
    response = operation["responses"].get("409")
    assert response is not None
    assert response["content"]["application/json"]["schema"] == {"$ref": "#/components/schemas/ErrorEnvelope"}


def test_settlement_envelopes_and_observation_publish_closed_roots(openapi_schema):
    schemas = openapi_schema["components"]["schemas"]
    names = (
        "JobEvidenceOut",
        "DeviceGenerationEvidenceOut",
        "DeploymentHeadEvidenceOut",
        "DeploymentGenerationEvidenceOut",
        "DeploymentAttemptEvidenceOut",
        "SettlementReceiptEvidenceOut",
    )
    for name in names:
        schema = schemas[name]
        assert schema["additionalProperties"] is False
        fields = {"identity", "projection", "evidence_error", "digest"}
        if name == "DeploymentAttemptEvidenceOut":
            fields.add("generations")
        assert set(schema["required"]) == fields
    assert set(schemas["EvidenceErrorOut"]["properties"]["code"]["enum"]) == {
        "projection_construction",
        "schema_validation",
        "execution_contract",
        "attempt_generation_membership",
    }
    assert schemas["SettlementObservationIn"]["additionalProperties"] is False
    assert schemas["SettlementObservationOut"]["additionalProperties"] is False
    operation = openapi_schema["paths"]["/api/v1/devices/{device_id}/settlement-observation"]["post"]
    assert operation["responses"]["200"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/SettlementObservationOut",
    }
