# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Link API (#1930): bind and retire the adapter device of one NetBox device, read the fence maximum.

The plugin's link runner is the only caller. Every request carries ``X-Link-Seq``.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, Path
from pydantic import BaseModel, ConfigDict, Field, IPvAnyAddress
from sqlalchemy.ext.asyncio import AsyncSession

from nso_adapter.api.deps import get_read_db, verify_token
from nso_adapter.api.errors import RESP_401, RESP_422_VALIDATION, ErrorEnvelope, ResponseSpec, api_error
from nso_adapter.api.link_wire import LinkKeyWire, key_from_wire
from nso_adapter.core.link_fence import MAX_LINK_SEQ, MIN_LINK_SEQ

router = APIRouter(prefix="/api/v1/netbox-devices", tags=["links"])

_LINK_SEQ_HEADER = Header(
    alias="X-Link-Seq",
    ge=MIN_LINK_SEQ,
    le=MAX_LINK_SEQ,
    description=(
        "The plugin's link sequence for this operation (1 … 2^63-1). A value at or below a fence the "
        "operation consults is refused as link_stale; an equal value from the same operation replays "
        "the stored answer."
    ),
)
_NETBOX_DEVICE_ID = Path(ge=1, le=2**31 - 1, description="The NetBox device id (N).")

RESP_409_LINK: ResponseSpec = {
    409: {
        "model": ErrorEnvelope,
        "description": (
            "detail.reason names the refusal: link_stale (detail.admitted_link_seq), identity_claimed, "
            "identity_leftover, active_oob_conflict, device_busy or retry"
        ),
    }
}
RESP_409_RETIRE: ResponseSpec = {
    409: {
        "model": ErrorEnvelope,
        "description": "detail.reason names the refusal: link_stale (detail.admitted_link_seq), device_busy or retry",
    }
}
RESP_503_ADMISSION: ResponseSpec = {
    503: {
        "model": ErrorEnvelope,
        "description": "The sync job could not be admitted; nothing was committed and the link stays owed",
    }
}

_MESSAGES = {
    "link_stale": "A newer link operation for this management row or NetBox device was admitted",
    "identity_claimed": "The NSO identity is linked to another NetBox device",
    "identity_leftover": "The NSO identity belongs to an adapter device without a NetBox link",
    "active_oob_conflict": "The device runs on its out-of-band address, which this link may not replace now",
    "device_busy": "The device is busy with another operation; retry",
    "retry": "The link targets changed while the request waited; retry",
}


class LinkIdentityIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    nso_instance: str = Field(min_length=1, max_length=128)
    nso_device_name: str = Field(min_length=1, max_length=256)


class LinkControlIn(BaseModel):
    """The full control document; every field is required and replaces the stored one."""

    model_config = ConfigDict(extra="forbid")

    attributes: list[Annotated[str, Field(min_length=1, max_length=64)]]
    auto_apply: bool
    sync_before_apply: bool
    primary_ip: IPvAnyAddress | None
    oob_ip: IPvAnyAddress | None


class LinkIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    management_key: int = Field(ge=1, le=MAX_LINK_SEQ, description="The plugin management row (M).")
    identity: LinkIdentityIn
    expected_device_id: int | None = Field(
        description="The adapter device id the plugin holds. It never selects a device; it only sets rebound."
    )
    control: LinkControlIn


class LinkOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    device_id: int
    source_epoch: int
    link_seq: int
    control_link_seq: int = Field(description="Send this value as X-Link-Control-Seq on intent deliveries.")
    created: bool
    rebound: bool = Field(description="device_id differs from expected_device_id.")
    identity_changed: bool
    sync_job_id: int


class RetireIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    retirement_id: int = Field(ge=1, le=MAX_LINK_SEQ, description="The plugin retirement row: the operation id.")
    management_key: int | None = Field(
        ge=1, le=MAX_LINK_SEQ, description="The retired management row (M), or null for an orphan retirement."
    )
    expected_keys: list[LinkKeyWire | None] = Field(
        min_length=1,
        max_length=8,
        description="The device of N is offboarded only when the key that holds N is one of these (null: no key).",
    )


class RetireOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    outcome: Literal["retired", "superseded"]
    device_id: int | None
    link_seq: int


class LinkFenceOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_link_seq: int


def _conflict(reason: str, **detail: int):
    return api_error(409, "conflict", _MESSAGES[reason], {"reason": reason, **detail})


def _decided(outcome: Any) -> dict[str, Any]:
    """Raise the 409 of a stale or refused operation; return the outcome document of a completed one."""
    from nso_adapter.core.link import Stale

    if isinstance(outcome, Stale):
        raise _conflict("link_stale", admitted_link_seq=outcome.admitted_link_seq)
    if outcome["outcome"] == "refused":
        raise _conflict(outcome["reason"])
    return outcome


@router.put(
    "/{netbox_device_id}/link",
    dependencies=[Depends(verify_token)],
    response_model=LinkOut,
    responses={**RESP_401, **RESP_409_LINK, **RESP_422_VALIDATION, **RESP_503_ADMISSION},
)
async def put_link(
    body: LinkIn,
    netbox_device_id: Annotated[int, _NETBOX_DEVICE_ID],
    x_link_seq: Annotated[int, _LINK_SEQ_HEADER],
):
    """Bind management row M to the adapter device of NetBox device N, replace its control and admit a sync.

    One transaction. The target is resolved by owner N and by the NSO identity: create (i),
    adopt an identity without owner (ii), refuse an identity another owner holds (iii, vii),
    replace control only (iv), rekey the device of N (v), refuse a leftover identity (vi).
    A refused bind advances both fences and keeps the key. ``control_link_seq`` moves only
    when the device's binding or control state changed.
    """
    from nso_adapter.config import get_config
    from nso_adapter.core.link import (
        AdmissionExhausted,
        BindRequest,
        LinkBusy,
        LinkControl,
        LinkRetry,
        bind,
    )

    if body.identity.nso_instance not in {instance.name for instance in get_config().nso_instances}:
        raise api_error(422, "validation_error", "The requested NSO instance is not configured")
    request = BindRequest(
        netbox_device_id=netbox_device_id,
        seq=x_link_seq,
        management_key=body.management_key,
        nso_instance=body.identity.nso_instance,
        nso_device_name=body.identity.nso_device_name,
        expected_device_id=body.expected_device_id,
        control=LinkControl(
            attributes=frozenset(body.control.attributes),
            auto_apply=body.control.auto_apply,
            sync_before_apply=body.control.sync_before_apply,
            primary_ip=body.control.primary_ip,
            oob_ip=body.control.oob_ip,
        ),
    )
    refused = None
    try:
        outcome = await bind(request)
    except LinkBusy:
        refused = _conflict("device_busy")
    except LinkRetry:
        refused = _conflict("retry")
    except AdmissionExhausted:
        refused = api_error(
            503, "job_admission_exhausted", "The sync job could not be admitted; nothing was committed; retry"
        )
    if refused is not None:
        raise refused
    linked = _decided(outcome)
    return LinkOut.model_validate({key: value for key, value in linked.items() if key != "outcome"})


@router.delete(
    "/{netbox_device_id}/link",
    dependencies=[Depends(verify_token)],
    response_model=RetireOut,
    responses={**RESP_401, **RESP_409_RETIRE, **RESP_422_VALIDATION},
)
async def delete_link(
    body: RetireIn,
    netbox_device_id: Annotated[int, _NETBOX_DEVICE_ID],
    x_link_seq: Annotated[int, _LINK_SEQ_HEADER],
):
    """Retire the adapter device of NetBox device N by compare-and-set on the key that holds N.

    The device of N is offboarded when that key is one of ``expected_keys``: ``retired``.
    Otherwise nothing is deleted: ``superseded``, which advances only the management row's
    fence. A retirement with ``management_key`` consults both fences; an orphan retirement
    (null) consults only N's.
    """
    from nso_adapter.core.link import LinkBusy, LinkRetry, RetireRequest, retire

    request = RetireRequest(
        netbox_device_id=netbox_device_id,
        seq=x_link_seq,
        retirement_id=body.retirement_id,
        management_key=body.management_key,
        expected_keys=frozenset(key_from_wire(key) for key in body.expected_keys),
    )
    refused = None
    try:
        outcome = await retire(request)
    except LinkBusy:
        refused = _conflict("device_busy")
    except LinkRetry:
        refused = _conflict("retry")
    if refused is not None:
        raise refused
    return RetireOut.model_validate(_decided(outcome))


@router.get(
    "/link-fence",
    dependencies=[Depends(verify_token)],
    response_model=LinkFenceOut,
    responses={**RESP_401},
)
async def get_link_fence(db: AsyncSession = Depends(get_read_db)):
    """Return the highest link sequence any fence holds; the plugin restore advances its sequence above it."""
    from nso_adapter.core.link_fence import max_link_seq

    return {"max_link_seq": await max_link_seq(db)}
