# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""The adapter link for one management row (#1930, design docs/design/adapter-link-job.md in the plugin).

One bind request binds the plugin management row M to the adapter device of NetBox device N,
replaces that device's control state (scope, settings, management addresses) and admits a
sync, in ONE transaction. One retirement request offboards the device of N when the key that
holds N is one the plugin expects. Both are ordered by the link fences (:mod:`core.link_fence`).

The target is resolved by owner (``netbox_device_id == N``) and by identity (the NSO
instance and device name), never by an id the plugin stored. Only devices owned by N or by
nobody are written.

Transaction rules (v2 r3 change 12): device execution claims first, in ascending device id,
with a bounded wait; then ``link_head``, ``netbox_link``, the family fences, the device rows,
scope, settings and addresses, and job admission last. The claims are released inside the
effect transaction. A pass whose targets moved outside the held claims rolls back, releases
every claim and starts again. A replay or a stale request is answered from a lock-free read
before any claim, and one request never spends more than ``LINK_REQUEST_BUDGET_S`` from that
read to its commit: at the budget a read or the effect in progress is cancelled, the backend
of a cancelled effect is cancelled explicitly, and a claim attempt is left to finish.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from ipaddress import IPv4Address, IPv6Address
from typing import Any

import asyncpg
import structlog
from sqlalchemy import delete, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession

from nso_adapter.config import get_config
from nso_adapter.core.claim import (
    CLAIM_WAIT_POLL_INTERVAL_S,
    ClaimLostError,
    ClaimRegistration,
    acquire_claim_resolving,
    lock_claim,
    release_claim,
)
from nso_adapter.core.families import ALL_FAMILY_KEYS
from nso_adapter.core.link_fence import (
    LinkKey,
    LinkOp,
    Verdict,
    admitted_seq,
    advance,
    current_key,
    judge,
    lock_head,
    lock_netbox_link,
    set_key,
    stored_result,
)
from nso_adapter.store import outcome_store
from nso_adapter.store.db import _violated_constraint, session
from nso_adapter.store.device_settle import create_counter
from nso_adapter.store.models import (
    Device,
    DeviceClaim,
    DeviceFailover,
    DeviceSettings,
    JobType,
    LinkHead,
    LinkOperation,
    ManagedScope,
    MappingStatus,
    NetboxLink,
)

logger = structlog.get_logger(__name__)

#: How often one request re-resolves its targets before it answers ``retry``.
_PASSES = 3
#: The whole time one request may spend before its commit; the plugin's client timeout must exceed it.
LINK_REQUEST_BUDGET_S = 20.0
#: The server bound of one lock wait inside an effect transaction.
_LINK_LOCK_TIMEOUT_MS = 3_000
#: The claim release waits for the explicit cancel of a cancelled effect to take effect.
RELEASE_LOCK_TIMEOUT_MS = 6_000
#: The explicit cancel of a cancelled effect is best effort within this bound.
_CANCEL_BOUND_S = 2.0
#: Retirements wait briefly for a busy device and rely on the plugin's backoff (v2 r4 change 5).
RETIREMENT_CLAIM_WAIT_S = 1.0
#: Lock timeout, deadlock and statement timeout: the pass ended with nothing written.
_TRANSIENT_SQLSTATES = frozenset({"55P03", "40P01", "57014"})
_IDENTITY_CONSTRAINT = "uq_device_nso_identity"
#: Claim attempts a request stopped waiting for, and the releases they started; held so they finish.
_LEFT_RUNNING: set[asyncio.Future] = set()


@dataclass(frozen=True)
class LinkControl:
    """The full control document of one management row."""

    attributes: frozenset[str]
    auto_apply: bool
    sync_before_apply: bool
    primary_ip: IPv4Address | IPv6Address | None
    oob_ip: IPv4Address | IPv6Address | None


@dataclass(frozen=True)
class BindRequest:
    netbox_device_id: int
    seq: int
    management_key: int
    nso_instance: str
    nso_device_name: str
    expected_device_id: int | None
    control: LinkControl

    @property
    def op(self) -> LinkOp:
        return LinkOp(LinkOperation.bind, str(self.management_key))


@dataclass(frozen=True)
class RetireRequest:
    netbox_device_id: int
    seq: int
    retirement_id: int
    management_key: int | None
    expected_keys: frozenset[LinkKey | None]

    @property
    def op(self) -> LinkOp:
        return LinkOp(LinkOperation.retire, str(self.retirement_id))


@dataclass(frozen=True)
class Stale:
    """A sequence at or below a fence the request consults; nothing was written."""

    admitted_link_seq: int


class LinkBusy(Exception):
    """A device the request must write stayed claimed for the whole wait; nothing was written."""


class LinkRetry(Exception):
    """The targets kept moving outside the held claims, or a lock wait timed out; nothing was written."""


class AdmissionExhausted(Exception):
    """The sync job could not be admitted; the whole link transaction was rolled back."""


class _Restart(Exception):
    """End this pass with nothing written and start again from discovery."""


class _Gone(Exception):
    """A device to claim was deleted after discovery; discover again."""


@dataclass(frozen=True)
class _Targets:
    owner_id: int | None
    identity_id: int | None
    identity_owner: int | None

    @property
    def claim_ids(self) -> frozenset[int]:
        """Return the devices the request may write: the owner of N, else an identity without owner."""
        if self.owner_id is not None:
            return frozenset({self.owner_id})
        if self.identity_id is not None and self.identity_owner is None:
            return frozenset({self.identity_id})
        return frozenset()

    def refusal(self) -> str | None:
        """Return the refusal reason of cases iii, vi and vii, or None for cases i, ii, iv and v."""
        if self.identity_id is None or self.identity_id == self.owner_id:
            return None
        if self.identity_owner is not None:
            return "identity_claimed"  # iii and vii
        return "identity_leftover" if self.owner_id is not None else None  # vi, else ii


async def _targets(db: AsyncSession, netbox_device_id: int, nso_instance: str, nso_device_name: str) -> _Targets:
    owner_id = await db.scalar(select(Device.id).where(Device.netbox_device_id == netbox_device_id))
    identity = (
        await db.execute(
            select(Device.id, Device.netbox_device_id).where(
                Device.nso_instance == nso_instance, Device.nso_device_name == nso_device_name
            )
        )
    ).one_or_none()
    return _Targets(owner_id, identity.id if identity else None, identity.netbox_device_id if identity else None)


async def _owner_targets(db: AsyncSession, netbox_device_id: int) -> _Targets:
    owner_id = await db.scalar(select(Device.id).where(Device.netbox_device_id == netbox_device_id))
    return _Targets(owner_id, None, None)


def _remaining_ms(deadline: float) -> int:
    return max(1, int((deadline - time.monotonic()) * 1000))


def _budget_spent() -> LinkRetry:
    logger.warning("link.budget_exhausted", budget_s=LINK_REQUEST_BUDGET_S)
    return LinkRetry("the link request used its whole budget")


@asynccontextmanager
async def _within_budget(deadline: float) -> AsyncIterator[None]:
    """Run one read before the effect within what is left of the request budget; at the budget answer retry."""
    try:
        async with asyncio.timeout(max(0.0, deadline - time.monotonic())):
            yield
    except TimeoutError as exc:
        raise _budget_spent() from exc


async def _acquire_claims(
    device_ids: frozenset[int], claim_deadline: float, deadline: float
) -> list[ClaimRegistration]:
    """Take every claim in ascending device id within the claim wait and the request budget."""
    held: list[ClaimRegistration] = []
    try:
        for device_id in sorted(device_ids):
            while True:
                reg = await _attempt_claim(device_id, claim_deadline, deadline)
                if reg is not None:
                    held.append(reg)
                    break
                async with _within_budget(deadline):
                    if not await _device_exists(device_id):
                        raise _Gone
                    if time.monotonic() >= claim_deadline:
                        logger.warning("link.claim_timeout", device_id=device_id)
                        raise LinkBusy(f"device {device_id} is claimed by another operation")
                    await asyncio.sleep(min(CLAIM_WAIT_POLL_INTERVAL_S, max(0.0, claim_deadline - time.monotonic())))
    except BaseException:
        await _release(held)
        raise
    return held


async def _attempt_claim(device_id: int, claim_deadline: float, deadline: float) -> ClaimRegistration | None:
    """Run one claim attempt; at the budget or on a cancellation stop waiting, but never cancel the attempt.

    A cancelled attempt can leave its COMMIT in doubt. An attempt left running releases the claim it takes.
    """
    attempt = asyncio.create_task(
        acquire_claim_resolving(device_id, "link", lock_timeout_ms=_remaining_ms(claim_deadline))
    )
    try:
        await asyncio.wait({attempt}, timeout=max(0.0, deadline - time.monotonic()))
    except BaseException:
        _release_when_done(attempt)
        raise
    if not attempt.done():
        _release_when_done(attempt)
        raise _budget_spent()
    return attempt.result()


def _release_when_done(attempt: asyncio.Future) -> None:
    def finished(done: asyncio.Future) -> None:
        _LEFT_RUNNING.discard(done)
        if done.cancelled():
            return
        if (exc := done.exception()) is not None:
            logger.warning("link.claim_attempt_left_running_failed", error=type(exc).__name__)
            return
        if (reg := done.result()) is not None:
            release = asyncio.create_task(_release([reg]))
            _LEFT_RUNNING.add(release)
            release.add_done_callback(_LEFT_RUNNING.discard)

    _LEFT_RUNNING.add(attempt)
    attempt.add_done_callback(finished)


async def _device_exists(device_id: int) -> bool:
    async with session() as db:
        found = await db.scalar(select(Device.id).where(Device.id == device_id))
        await db.rollback()
    return found is not None


async def _release(claims: list[ClaimRegistration]) -> None:
    for reg in claims:
        await release_claim(reg, lock_timeout_ms=RELEASE_LOCK_TIMEOUT_MS)


async def _begin_effect(db: AsyncSession, claims: list[ClaimRegistration]) -> None:
    await db.execute(text(f"SET LOCAL lock_timeout = '{_LINK_LOCK_TIMEOUT_MS}ms'"))
    for reg in claims:
        await lock_claim(db, reg)


async def _drop_claims(db: AsyncSession, claims: list[ClaimRegistration]) -> None:
    """Release the claims inside the effect transaction: they go with its commit."""
    for reg in claims:
        await db.execute(
            delete(DeviceClaim).where(DeviceClaim.device_id == reg.device_id, DeviceClaim.claim_token == reg.token)
        )


async def _lock_devices(db: AsyncSession, device_ids: frozenset[int]) -> None:
    for device_id in sorted(device_ids):
        for family in ALL_FAMILY_KEYS:
            await outcome_store.acquire_family_fence(db, device_id, family)
    await db.execute(select(Device.id).where(Device.id.in_(device_ids)).order_by(Device.id).with_for_update())


async def _early_answer(
    seq: int, op: LinkOp, management_key: int | None, netbox_device_id: int, deadline: float
) -> Any:
    """Answer a replay or a stale request from a lock-free read, before any claim; None admits.

    Replay is detected on the management row's fence when the operation names one, else on N's.
    """
    async with _within_budget(deadline), session() as db:
        link = await db.get(NetboxLink, netbox_device_id)
        head = await db.get(LinkHead, management_key) if management_key is not None else None
        primary = head if management_key is not None else link
        verdict = judge(seq, op, primary, link)
        answer: Any = None
        if verdict is Verdict.REPLAY and primary is not None:
            answer = stored_result(primary)
        elif verdict is Verdict.STALE:
            answer = Stale(admitted_seq(head, link))
        await db.rollback()
    return answer


async def _run_passes(effect, discover, claim_wait_s: float, deadline: float) -> Any:
    """Run discovery, claims and the effect transaction until a pass completes, within one budget.

    Every step up to the commit runs under the request budget; a cancellation there is provably
    not committed. The commit and the claim releases run outside it.
    """
    claim_deadline = min(deadline, time.monotonic() + claim_wait_s)
    for _ in range(_PASSES):
        async with _within_budget(deadline), session() as db:
            planned = await discover(db)
            await db.rollback()
        try:
            claims = await _acquire_claims(planned.claim_ids, claim_deadline, deadline)
        except _Gone:
            logger.info("link.pass_restarted", reason="device_gone")
            continue
        claims_open = True
        try:
            async with session() as db:
                decided = await _effect_within(db, effect, claims, deadline)
                if decided is not None:
                    answer, write = decided
                    if write:
                        await db.commit()
                        claims_open = False
                        logger.info("link.committed", outcome=answer["outcome"])
                    return answer
        finally:
            if claims_open:
                await _release(claims)
    raise LinkRetry("the link targets kept changing")


async def _effect_within(db: AsyncSession, effect, claims: list[ClaimRegistration], deadline: float) -> Any:
    """Return ``(answer, write)``, or None when the pass must restart with nothing written."""
    async with _within_budget(deadline):
        backend = (
            await db.execute(text("SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"))
        ).one()
    budget_spent = False
    try:
        async with asyncio.timeout(max(0.0, deadline - time.monotonic())):
            try:
                decided = await effect(db, claims)
                if decided[1]:
                    await db.flush()  # the commit after the budget then sends only COMMIT
                else:
                    await db.rollback()
            except (_Restart, ClaimLostError) as exc:
                await db.rollback()
                logger.info("link.pass_restarted", reason=type(exc).__name__)
                return None
            except DBAPIError as exc:
                await db.rollback()
                sqlstate = getattr(exc.orig, "sqlstate", None)
                if sqlstate not in _TRANSIENT_SQLSTATES:
                    raise
                logger.info("link.pass_restarted", reason="transient", sqlstate=sqlstate)
                return None
            except Exception:
                await db.rollback()
                raise
    except TimeoutError:
        budget_spent = True
    if budget_spent:
        await _cancel_backend(backend.pid, backend.backend_start)
        raise LinkRetry("the link request used its whole budget")
    if decided[1] and time.monotonic() >= deadline:
        # Resumed after the budget, before the timeout callback ran: no statement runs, so nothing to cancel.
        raise _budget_spent()
    return decided


async def _cancel_backend(pid: int, backend_start: datetime) -> None:
    """End the cancelled effect's statement on the server, also when the driver's cancel request was lost.

    Best effort within a short bound: the answer stays ``retry``, and the link-claim reaper
    clears a claim the release could not. The backend start time keeps a reused process id
    from being cancelled.
    """
    cancelled = None
    failure: str | None = None
    try:
        async with asyncio.timeout(_CANCEL_BOUND_S):
            async with session() as db:
                cancelled = await db.scalar(
                    text(
                        "SELECT pg_cancel_backend(pid) FROM pg_stat_activity "
                        "WHERE pid = :pid AND backend_start = :started"
                    ),
                    {"pid": pid, "started": backend_start},
                )
                await db.rollback()
    except TimeoutError:
        failure = "timeout"
    except PoolTimeoutError:
        failure = "pool_timeout"
    except (DBAPIError, OSError, asyncpg.PostgresError, asyncpg.exceptions.InterfaceError) as exc:
        # The dialect leaves a connect-time refusal (too many clients, starting up, auth) untranslated.
        failure = type(exc).__name__
    if failure is not None:
        logger.warning("link.backend_cancel_failed", reason=failure)
    logger.warning("link.budget_exhausted", budget_s=LINK_REQUEST_BUDGET_S, backend_cancelled=bool(cancelled))


# ── bind ─────────────────────────────────────────────────────────────────────


async def bind(request: BindRequest) -> dict[str, Any] | Stale:
    """Bind M to the device of N and replace its control; return the outcome document or :class:`Stale`.

    Outcome documents: ``{"outcome": "linked", ...}`` or ``{"outcome": "refused", "reason": ...}``.
    A replay returns the stored document of the same sequence and management row.

    Raises:
        LinkBusy: a device to write stayed claimed for the whole wait.
        LinkRetry: the targets kept moving, or a lock wait timed out.
        AdmissionExhausted: the sync could not be admitted.

    """
    deadline = time.monotonic() + LINK_REQUEST_BUDGET_S
    early = await _early_answer(request.seq, request.op, request.management_key, request.netbox_device_id, deadline)
    if early is not None:
        return early

    async def discover(db: AsyncSession) -> _Targets:
        return await _targets(db, request.netbox_device_id, request.nso_instance, request.nso_device_name)

    async def effect(db: AsyncSession, claims: list[ClaimRegistration]):
        return await _bind_effect(db, request, claims)

    return await _run_passes(effect, discover, get_config().intent_claim_wait_seconds, deadline)


async def _bind_effect(
    db: AsyncSession, request: BindRequest, claims: list[ClaimRegistration]
) -> tuple[dict[str, Any] | Stale, bool]:
    await _begin_effect(db, claims)
    head = await lock_head(db, request.management_key)
    link = await lock_netbox_link(db, request.netbox_device_id)
    verdict = judge(request.seq, request.op, head, link)
    if verdict is not Verdict.ADMIT:
        answer: dict[str, Any] | Stale = (
            stored_result(head) if verdict is Verdict.REPLAY else Stale(admitted_seq(head, link))
        )
        return answer, False

    claimed = frozenset(reg.device_id for reg in claims if reg.device_id is not None)
    await _lock_devices(db, claimed)
    targets = await _targets(db, request.netbox_device_id, request.nso_instance, request.nso_device_name)
    if not targets.claim_ids <= claimed:
        raise _Restart

    reason = targets.refusal()
    if reason is None:
        try:
            async with db.begin_nested():
                result = await _apply_bind(db, request, targets)
        except _ActiveOobConflict:
            reason = "active_oob_conflict"
        except _IdentityRace as exc:
            raise _Restart from exc
    if reason is not None:
        result = {"outcome": "refused", "reason": reason, "link_seq": request.seq}
        logger.warning("link.bind_refused", reason=reason, netbox_device_id=request.netbox_device_id)
    else:
        created, winner = await _admit_sync(db, result["device_id"])
        result["sync_job_id"] = created if created is not None else winner
        set_key(link, LinkKey(management_key=request.management_key))
    advance(head, request.seq, request.op, result)
    advance(link, request.seq, request.op, result)
    await _drop_claims(db, claims)
    return result, True


class _ActiveOobConflict(Exception):
    """The device dials its stored OOB address, and the request would replace or promote it."""


class _IdentityRace(Exception):
    """Another device took the target identity after this pass resolved it."""


async def _admit_sync(db: AsyncSession, device_id: int) -> tuple[int | None, int | None]:
    from nso_adapter.core.jobs import admit_coalescible_job

    created, winner = await admit_coalescible_job(db, device_id, JobType.sync)
    if created is None and winner is None:
        raise AdmissionExhausted(f"could not admit a sync for device {device_id}")
    return (created.id if created else None), (winner.id if winner else None)


async def _apply_bind(db: AsyncSession, request: BindRequest, targets: _Targets) -> dict[str, Any]:
    """Apply cases i, ii, iv and v and replace the control; raise to roll the savepoint back."""
    from nso_adapter.core.onboarding import DeviceIdentityRefused, rekey_device

    created = identity_changed = adopted = False
    if targets.owner_id is not None:
        device = await db.get(Device, targets.owner_id)
        if device is None:  # pragma: no cover - the row is locked and its claim is held
            raise _Restart
        if targets.identity_id is None:  # v
            try:
                await rekey_device(db, device, request.nso_instance, request.nso_device_name)
            except DeviceIdentityRefused as exc:
                raise _IdentityRace from exc
            identity_changed = True
    elif targets.identity_id is not None:  # ii
        device = await db.get(Device, targets.identity_id)
        if device is None:  # pragma: no cover - the row is locked and its claim is held
            raise _Restart
        device.netbox_device_id = request.netbox_device_id
        device.mapping_status = MappingStatus.mapped
        adopted = True
    else:  # i
        device = Device(
            nso_instance=request.nso_instance,
            nso_device_name=request.nso_device_name,
            netbox_device_id=request.netbox_device_id,
            mapping_status=MappingStatus.mapped,
        )
        db.add(device)
        try:
            await db.flush()
        except IntegrityError as exc:
            if _violated_constraint(exc) != _IDENTITY_CONSTRAINT:
                raise
            raise _IdentityRace from exc
        await create_counter(db, device.id)
        created = True

    before = await _control_state(db, device.id)
    await _replace_control(db, device, request.control)
    if created or adopted or identity_changed or before != await _control_state(db, device.id):
        device.control_link_seq = request.seq
    await db.flush()
    return {
        "outcome": "linked",
        "device_id": device.id,
        "source_epoch": device.source_epoch,
        "link_seq": request.seq,
        "control_link_seq": device.control_link_seq,
        "created": created,
        "rebound": device.id != request.expected_device_id,
        "identity_changed": identity_changed,
    }


async def _control_state(db: AsyncSession, device_id: int) -> tuple:
    attributes = (await db.scalars(select(ManagedScope.attribute).where(ManagedScope.device_id == device_id))).all()
    settings = (
        await db.execute(
            select(DeviceSettings.auto_apply, DeviceSettings.sync_before_apply).where(
                DeviceSettings.device_id == device_id
            )
        )
    ).one_or_none()
    addresses = (
        await db.execute(
            select(DeviceFailover.primary_ip, DeviceFailover.oob_ip).where(DeviceFailover.device_id == device_id)
        )
    ).one_or_none()
    return (
        tuple(sorted(attributes)),
        tuple(settings) if settings is not None else None,
        tuple(addresses) if addresses is not None else (None, None),
    )


async def _replace_control(db: AsyncSession, device: Device, control: LinkControl) -> None:
    from nso_adapter.core.failover import active_oob_conflict, upsert_failover_ips
    from nso_adapter.core.onboarding import set_scope

    await set_scope(db, device, sorted(control.attributes))
    settings = await db.scalar(select(DeviceSettings).where(DeviceSettings.device_id == device.id))
    if settings is None:
        db.add(
            DeviceSettings(
                device_id=device.id, auto_apply=control.auto_apply, sync_before_apply=control.sync_before_apply
            )
        )
    else:
        settings.auto_apply = control.auto_apply
        settings.sync_before_apply = control.sync_before_apply
    await upsert_failover_ips(db, device, control.primary_ip, control.oob_ip)
    await db.flush()
    if await active_oob_conflict(db, device.id):
        raise _ActiveOobConflict


# ── retirement ───────────────────────────────────────────────────────────────


async def retire(request: RetireRequest) -> dict[str, Any] | Stale:
    """Offboard the device of N when the key that holds N is expected; else answer ``superseded``.

    Raises:
        LinkBusy: the device stayed claimed for the short retirement wait.
        LinkRetry: the owner kept moving, or a lock wait timed out.

    """
    deadline = time.monotonic() + LINK_REQUEST_BUDGET_S
    early = await _early_answer(request.seq, request.op, request.management_key, request.netbox_device_id, deadline)
    if early is not None:
        return early

    async def discover(db: AsyncSession) -> _Targets:
        return await _owner_targets(db, request.netbox_device_id)

    async def effect(db: AsyncSession, claims: list[ClaimRegistration]):
        return await _retire_effect(db, request, claims)

    return await _run_passes(effect, discover, RETIREMENT_CLAIM_WAIT_S, deadline)


async def _retire_effect(
    db: AsyncSession, request: RetireRequest, claims: list[ClaimRegistration]
) -> tuple[dict[str, Any] | Stale, bool]:
    from nso_adapter.core.onboarding import offboard_device

    await _begin_effect(db, claims)
    head = await lock_head(db, request.management_key) if request.management_key is not None else None
    link = await lock_netbox_link(db, request.netbox_device_id)
    verdict = judge(request.seq, request.op, head, link) if head is not None else judge(request.seq, request.op, link)
    if verdict is not Verdict.ADMIT:
        primary = head if head is not None else link
        consulted = (head, link) if head is not None else (link,)
        answer: dict[str, Any] | Stale = (
            stored_result(primary) if verdict is Verdict.REPLAY else Stale(admitted_seq(*consulted))
        )
        return answer, False

    claimed = frozenset(reg.device_id for reg in claims if reg.device_id is not None)
    await db.execute(select(Device.id).where(Device.id.in_(claimed)).order_by(Device.id).with_for_update())
    targets = await _owner_targets(db, request.netbox_device_id)
    if not targets.claim_ids <= claimed:
        raise _Restart

    if current_key(link) in request.expected_keys:
        owner = await db.get(Device, targets.owner_id) if targets.owner_id is not None else None
        if owner is not None:
            await offboard_device(db, owner)
        result = {"outcome": "retired", "device_id": targets.owner_id, "link_seq": request.seq}
        advance(link, request.seq, request.op, result)
        set_key(link, None)
    else:
        result = {"outcome": "superseded", "device_id": None, "link_seq": request.seq}
    if head is not None:
        advance(head, request.seq, request.op, result)
    await _drop_claims(db, claims)
    return result, True
