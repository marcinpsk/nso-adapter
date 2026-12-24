# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Every adapter endpoint that the agent instructions name is a live route."""

from __future__ import annotations

import re
from http import HTTPMethod
from pathlib import Path

from fastapi.routing import iter_route_contexts

from nso_adapter.main import create_app

_INSTRUCTIONS = Path(__file__).resolve().parents[2] / ".github" / "copilot-instructions.md"
_METHOD = "(?:" + "|".join(method.value for method in HTTPMethod) + ")"
_MENTION = re.compile(rf"\b({_METHOD}(?:/{_METHOD})*) +(/(?:api|devices)[A-Za-z0-9_{{}}/.-]*)")


def _template(path: str) -> str:
    return re.sub(r"\{[^}]*\}", "{}", path.rstrip("/"))


def _named_endpoints(text: str) -> set[tuple[str, str]]:
    # A bare /devices path is the shorthand for the /api/v1 resource.
    return {
        (method, _template(path if path.startswith("/api") else f"/api/v1{path}"))
        for methods, path in _MENTION.findall(text)
        for method in methods.split("/")
    }


def test_a_combined_mention_names_every_method():
    text = (
        "Use PUT/GET /api/v1/devices/{id}/scope, then POST/DELETE /devices/{id}/x and GET /devices for the list,"
        " and PATCH/HEAD /api/v1/devices/{id}/y and GET/TRACE /api/v1/z"
    )
    assert _named_endpoints(text) == {
        ("GET", "/api/v1/z"),
        ("TRACE", "/api/v1/z"),
        ("PATCH", "/api/v1/devices/{}/y"),
        ("HEAD", "/api/v1/devices/{}/y"),
        ("PUT", "/api/v1/devices/{}/scope"),
        ("GET", "/api/v1/devices/{}/scope"),
        ("POST", "/api/v1/devices/{}/x"),
        ("DELETE", "/api/v1/devices/{}/x"),
        ("GET", "/api/v1/devices"),
    }


def test_every_endpoint_the_agent_instructions_name_exists():
    routes = {
        (method, _template(route.path))
        for route in iter_route_contexts(create_app().routes)
        for method in route.methods
    }
    named = _named_endpoints(_INSTRUCTIONS.read_text(encoding="utf-8"))
    assert named
    assert sorted(named - routes) == []
