# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""The wire form of a link key (#1930): what holds a NetBox device in the adapter.

One definition for the inventory that reports a key and the retirement that compares one.
"""

from __future__ import annotations

from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from nso_adapter.core.link_fence import LinkKey


class ManagementLinkKey(BaseModel):
    """The plugin management row that bound the NetBox device."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["management"]
    management_key: int = Field(ge=1)


class ProvisionLinkKey(BaseModel):
    """The provision attempt that mapped the NetBox device before its first bind."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["provision"]
    provision_attempt_id: UUID


LinkKeyWire = Annotated[ManagementLinkKey | ProvisionLinkKey, Field(discriminator="kind")]


def key_to_wire(key: LinkKey | None) -> dict | None:
    if key is None:
        return None
    if key.management_key is not None:
        return {"kind": "management", "management_key": key.management_key}
    return {"kind": "provision", "provision_attempt_id": str(key.provision_attempt_id)}


def key_from_wire(wire: ManagementLinkKey | ProvisionLinkKey | None) -> LinkKey | None:
    if wire is None:
        return None
    if isinstance(wire, ManagementLinkKey):
        return LinkKey(management_key=wire.management_key)
    return LinkKey(provision_attempt_id=wire.provision_attempt_id)
