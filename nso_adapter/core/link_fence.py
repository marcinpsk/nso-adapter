# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""The link fences (#1930): order the plugin's link operations per management row and NetBox device.

Every fenced operation carries a plugin sequence (``X-Link-Seq``) and an operation identity.
The adapter refuses a sequence at or below any fence the operation consults, accepts an
equal sequence from the same operation identity as a replay of the stored answer, and
otherwise advances the fences it consults. ``link_head`` orders one management row,
``netbox_link`` orders one NetBox device and holds the key of the operation that holds it.

Lock order inside a link transaction: device claims, ``link_head``, ``netbox_link``, family
fences, device rows, scope, settings and addresses, job admission last.
"""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from nso_adapter.store.models import LinkHead, LinkOperation, NetboxLink

#: The wire domain of a link sequence, the same as X-Push-Seq's.
MIN_LINK_SEQ = 1
MAX_LINK_SEQ = 2**63 - 1


@dataclass(frozen=True)
class LinkOp:
    """One plugin operation: a bind of a management row, a retirement row, or a provision attempt."""

    kind: LinkOperation
    id: str


@dataclass(frozen=True)
class LinkKey:
    """What holds a NetBox device: the management row that bound it, or the provision attempt that mapped it."""

    management_key: int | None = None
    provision_attempt_id: uuid.UUID | None = None

    def __post_init__(self) -> None:
        if (self.management_key is None) == (self.provision_attempt_id is None):
            raise ValueError("a link key names exactly one management row or one provision attempt")


class Verdict(enum.Enum):
    ADMIT = "admit"
    REPLAY = "replay"
    STALE = "stale"


async def lock_head(db: AsyncSession, management_key: int) -> LinkHead:
    """Insert-or-lock the fence of one management row, held to the caller's commit."""
    await db.execute(pg_insert(LinkHead).values(management_key=management_key, link_seq=0).on_conflict_do_nothing())
    head = await db.scalar(
        select(LinkHead)
        .where(LinkHead.management_key == management_key)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if head is None:  # pragma: no cover - the insert above proved the row exists
        raise RuntimeError(f"link head {management_key} vanished under its insert")
    return head


async def lock_netbox_link(db: AsyncSession, netbox_device_id: int) -> NetboxLink:
    """Insert-or-lock the fence of one NetBox device, held to the caller's commit."""
    await db.execute(
        pg_insert(NetboxLink).values(netbox_device_id=netbox_device_id, link_seq=0).on_conflict_do_nothing()
    )
    link = await db.scalar(
        select(NetboxLink)
        .where(NetboxLink.netbox_device_id == netbox_device_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if link is None:  # pragma: no cover - the insert above proved the row exists
        raise RuntimeError(f"netbox link {netbox_device_id} vanished under its insert")
    return link


def judge(
    seq: int, op: LinkOp, primary: LinkHead | NetboxLink | None, *fences: LinkHead | NetboxLink | None
) -> Verdict:
    """Decide one operation against the fences it consults; replay is detected on *primary*.

    A missing fence row reads as sequence 0 with no operation, so the verdict of a lock-free
    read stays true: fences only increase and a stored answer never changes for its sequence.
    """
    if (
        primary is not None
        and primary.link_seq == seq
        and (primary.last_op_kind, primary.last_op_id) == (op.kind.value, op.id)
    ):
        return Verdict.REPLAY
    if any(fence is not None and seq <= fence.link_seq for fence in (primary, *fences)):
        return Verdict.STALE
    return Verdict.ADMIT


def admitted_seq(*fences: LinkHead | NetboxLink | None) -> int:
    """Return the highest sequence the consulted fences hold: what a stale request is told."""
    return max((fence.link_seq for fence in fences if fence is not None), default=0)


def stored_result(fence: LinkHead | NetboxLink) -> dict[str, Any]:
    """Return the outcome document the fence's last admitted operation answered."""
    if fence.last_result is None:  # pragma: no cover - ck_*_admission ties it to the sequence
        raise RuntimeError("an admitted link fence carries no stored result")
    return dict(fence.last_result)


def advance(fence: LinkHead | NetboxLink, seq: int, op: LinkOp, result: dict[str, Any]) -> None:
    """Move *fence* to *seq* and store the outcome its replay returns. The trigger refuses a regression."""
    fence.link_seq = seq
    fence.last_op_kind = op.kind.value
    fence.last_op_id = op.id
    fence.last_result = result
    fence.admitted_at = datetime.now(UTC)


def current_key(link: NetboxLink | None) -> LinkKey | None:
    """Return the key that holds the NetBox device; a missing fence row reads as no key."""
    if link is None or (link.key_management is None and link.key_provision_attempt is None):
        return None
    return LinkKey(management_key=link.key_management, provision_attempt_id=link.key_provision_attempt)


def set_key(link: NetboxLink, key: LinkKey | None) -> None:
    link.key_management = key.management_key if key is not None else None
    link.key_provision_attempt = key.provision_attempt_id if key is not None else None


async def max_link_seq(db: AsyncSession) -> int:
    """Return the highest sequence any fence holds; the plugin restore advances its sequence above it."""
    heads = await db.scalar(select(func.coalesce(func.max(LinkHead.link_seq), 0)))
    links = await db.scalar(select(func.coalesce(func.max(NetboxLink.link_seq), 0)))
    return max(int(heads or 0), int(links or 0))
