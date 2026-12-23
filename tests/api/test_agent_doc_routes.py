# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Every adapter endpoint that the agent instructions name is a live route."""

from __future__ import annotations

import re
from pathlib import Path

from fastapi.routing import iter_route_contexts

from nso_adapter.main import create_app

_INSTRUCTIONS = Path(__file__).resolve().parents[2] / ".github" / "copilot-instructions.md"
_MENTION = re.compile(r"\b(GET|POST|PUT|PATCH|DELETE) +(/(?:api|devices)[A-Za-z0-9_{}/.-]*)")


def _template(path: str) -> str:
    return re.sub(r"\{[^}]*\}", "{}", path.rstrip("/"))


def test_every_endpoint_the_agent_instructions_name_exists():
    routes = {
        (method, _template(route.path))
        for route in iter_route_contexts(create_app().routes)
        for method in route.methods
    }
    mentions = _MENTION.findall(_INSTRUCTIONS.read_text(encoding="utf-8"))
    assert mentions
    # A bare /devices path is the shorthand for the /api/v1 resource.
    named = {(method, _template(path if path.startswith("/api") else f"/api/v1{path}")) for method, path in mentions}
    assert sorted(named - routes) == []
