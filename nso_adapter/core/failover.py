# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Management-IP failover — keep NSO pointed at an address it can actually manage.

NSO probes reachability (only NSO has management-plane reach); the adapter switches the
device's management address between the NetBox **primary** IP and the **OOB** IP with
hysteresis. Cadence is keyed to *which address* is probed: the active address is a cheap
``connect``; the inactive address requires a disruptive flip (set address → connect → flip
back). See the mgmt-IP-failover plan.

This module holds (1) the pure hysteresis primitives ``step_failover`` / ``step_failback``
(transition-table testable, no I/O) and (2) the I/O tick ``run_failover_tick`` that wraps
them. ``upsert_failover_ips`` ingests the plugin-sourced IPs without touching failover state.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from ipaddress import IPv4Address, IPv6Address, ip_address
from typing import TYPE_CHECKING

import structlog
from sqlalchemy import select

from nso_adapter.domain.diagnostics import device_fields
from nso_adapter.nso.actions import ProbeStatus, ReachabilityProbe, probe_reachable
from nso_adapter.nso.client import failure_detail
from nso_adapter.store.models import ActiveAddress, DeviceFailover, FailoverConfig

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

    from nso_adapter.config import SchedulerConfig
    from nso_adapter.nso.client import NsoClient
    from nso_adapter.store.models import Device

    # What the tick + its helpers actually accept for ``cfg``: either the static SchedulerConfig
    # (defaults / tests) or the live EffectiveFailoverConfig (DB-sourced). Both expose the
    # ``failover_*`` knobs the tick reads — the honest type for those signatures. Quoted because
    # EffectiveFailoverConfig is defined below (forward ref; only read by type checkers).
    type TickConfig = SchedulerConfig | EffectiveFailoverConfig

# The enforced wall-clock lifetime of one device's tick, and the reason it exists: the tick
# holds its own device_claim row FOR UPDATE from its guard to its commit, so an independent
# heartbeat task would block on that very lock — a bound is the only option, not merely the
# preferred one. It must clear a LEGITIMATE worst-case disruptive flip — active re-probe
# (45s default) + address read (30s client default) + up to three 120s NSO actions
# (set-address, re-connect, sync-from) ≈ 435s — or it cancels a valid tick after NSO's
# address changed but before the DB commit, rolling stored state back while NSO stays
# flipped. And it must stay well under CLAIM_STALE_AFTER, or a legitimately slow tick
# becomes revocable while it is still writing. A test pins both relations.
FAILOVER_TICK_BOUND_S = 600.0

logger = structlog.get_logger(__name__)

_PRIMARY = ActiveAddress.primary.value
_OOB = ActiveAddress.oob.value


# ── Live failover config (DB FailoverConfig singleton, or static fallback) ─────


@dataclass(frozen=True)
class EffectiveFailoverConfig:
    """The live failover knobs the tick reads.

    The DB ``FailoverConfig`` row when present, else the static ``SchedulerConfig`` fallback.
    The tick-consumed fields deliberately mirror ``SchedulerConfig``'s ``failover_*`` names, so
    the tick and its helpers read either a ``SchedulerConfig`` (static / tests) or this (live)
    interchangeably (see the ``TickConfig`` alias). The two scheduler-only knobs the tick does
    *not* read — ``probe_concurrency`` / ``max_flips_per_tick`` — use the canonical model/API
    names instead (the scheduler reads them straight off this dataclass).
    """

    enabled: bool
    failover_primary_probe_interval: int
    failover_oob_probe_interval: int
    failover_failure_threshold: int
    failover_success_threshold: int
    failover_probe_timeout: float
    failover_active_probe_timeout: float
    failover_sync_from_after_switch: bool
    probe_concurrency: int
    max_flips_per_tick: int


async def load_failover_config_row(db: AsyncSession) -> FailoverConfig | None:
    """Return the one-row FailoverConfig singleton, or None if not yet written."""
    return (await db.execute(select(FailoverConfig).limit(1))).scalar_one_or_none()


async def get_effective_failover_config(db: AsyncSession, scheduler_cfg: SchedulerConfig) -> EffectiveFailoverConfig:
    """Resolve the live failover config: the DB row if present, else SchedulerConfig fallbacks."""
    row = await load_failover_config_row(db)
    if row is None:
        return EffectiveFailoverConfig(
            enabled=True,  # the deployment-level enable_failover already gates job registration
            failover_primary_probe_interval=scheduler_cfg.failover_primary_probe_interval,
            failover_oob_probe_interval=scheduler_cfg.failover_oob_probe_interval,
            failover_failure_threshold=scheduler_cfg.failover_failure_threshold,
            failover_success_threshold=scheduler_cfg.failover_success_threshold,
            failover_probe_timeout=scheduler_cfg.failover_probe_timeout,
            failover_active_probe_timeout=scheduler_cfg.failover_active_probe_timeout,
            failover_sync_from_after_switch=scheduler_cfg.failover_sync_from_after_switch,
            probe_concurrency=scheduler_cfg.failover_probe_concurrency,
            max_flips_per_tick=scheduler_cfg.failover_max_flips_per_tick,
        )
    return EffectiveFailoverConfig(
        enabled=row.enabled,
        failover_primary_probe_interval=row.primary_probe_interval,
        failover_oob_probe_interval=row.oob_probe_interval,
        failover_failure_threshold=row.failure_threshold,
        failover_success_threshold=row.success_threshold,
        failover_probe_timeout=row.probe_timeout,
        failover_active_probe_timeout=row.active_probe_timeout,
        failover_sync_from_after_switch=row.sync_from_after_switch,
        probe_concurrency=row.probe_concurrency,
        max_flips_per_tick=row.max_flips_per_tick,
    )


async def upsert_failover_config(db: AsyncSession, **fields) -> FailoverConfig:
    """Create-or-update the FailoverConfig singleton; sets only the non-None fields passed.

    Field names are the FailoverConfig columns (``primary_probe_interval``, ``enabled``, …).
    Caller commits. Returns the row.
    """
    row = await load_failover_config_row(db)
    if row is None:
        row = FailoverConfig()
        db.add(row)
    for key, value in fields.items():
        if value is not None:
            setattr(row, key, value)
    return row


class FlipBudget:
    """A per-tick allowance of disruptive flips, shared across concurrently-probed devices.

    A flip = set_address + connect. Cooperative single-threaded (asyncio) so ``take`` needs no
    lock. A flip-probe that can't get budget is skipped and left due, retried on the next tick.
    """

    def __init__(self, limit: int) -> None:
        self.remaining = limit

    def take(self) -> bool:
        if self.remaining <= 0:
            return False
        self.remaining -= 1
        return True


def _utcnow() -> datetime:
    """Aware-UTC now — every DeviceFailover DateTime column is timestamptz."""
    return datetime.now(UTC)


# ── Pure hysteresis primitives (no I/O — fully unit-testable) ─────────────────


@dataclass(frozen=True)
class CounterStep:
    """Result of one primary-reachability evaluation: new counters + whether to act."""

    failures: int
    successes: int
    act: bool  # failover (when on primary) or failback (when on OOB) should happen now


def step_failover(reachable: bool, failures: int, has_oob: bool, threshold: int) -> CounterStep:
    """On-primary: a probe of the active primary IP. Fail over after *threshold* failures.

    Reachable resets the failure count. With no OOB to fall to, keep counting (so the UI
    still shows the device unreachable) but never act.
    """
    if reachable:
        return CounterStep(0, 0, False)
    failures += 1
    if has_oob and failures >= threshold:
        return CounterStep(0, 0, True)  # counters reset on the transition
    return CounterStep(failures, 0, False)


def step_failback(reachable: bool, successes: int, threshold: int) -> CounterStep:
    """On-OOB: a flip-probe of the primary IP. Fail back after *threshold* successes.

    A single failed primary probe resets the success streak (hysteresis damps flapping).
    """
    if reachable:
        successes += 1
        if successes >= threshold:
            return CounterStep(0, 0, True)  # counters reset on the transition
        return CounterStep(0, successes, False)
    return CounterStep(0, 0, False)


# ── I/O helpers ───────────────────────────────────────────────────────────────


def _due(next_at: datetime | None, now: datetime) -> bool:
    return next_at is None or next_at <= now


def _take_flip(flip_budget: FlipBudget | None) -> bool:
    """Return True when a disruptive flip is allowed — no budget (unlimited) or budget remains."""
    return flip_budget is None or flip_budget.take()


def _next_due(now: datetime, interval_minutes: int, jitter_fraction: float) -> datetime:
    """When the next probe of this address is due: interval + a random forward jitter.

    The jitter (a fraction of the interval) de-aligns the fleet so devices don't all come due
    on the same tick. ``jitter_fraction=0`` (the default for direct/unit callers) is exact.
    """
    base = interval_minutes * 60.0
    jitter = random.uniform(0, base * jitter_fraction) if jitter_fraction > 0 else 0.0
    return now + timedelta(seconds=base + jitter)


async def _safe_disconnect(client: NsoClient, name: str, device_id: int) -> bool:
    """Drop NSO's cached session so the new address is dialed. Absent session is fine.

    Returns True when the drop completed (or there was nothing to drop as far as we can
    tell), False when the disconnect RPC raised — the caller can surface that a stale
    session may still be pinned to the old address.
    """
    try:
        await client.disconnect(name)
        return True
    except Exception as exc:  # no live session / already disconnected — usually benign
        logger.debug("failover.disconnect_ignored", **device_fields(device_id=device_id), error=failure_detail(exc))
        return False


async def _safe_sync_from(client: NsoClient, name: str, device_id: int) -> None:
    """Best-effort sync-from after a switch — a failure must not fail the switch."""
    try:
        await client.sync_from(name)
    except Exception as exc:
        logger.warning("failover.sync_from_failed", **device_fields(device_id=device_id), error=failure_detail(exc))


async def _set_address(client: NsoClient, name: str, address: str, device_id: int) -> bool:
    """Point NSO at *address* and drop the cached session. Returns the disconnect outcome."""
    await client.set_address(name, address)
    return await _safe_disconnect(client, name, device_id)


async def _revert_address(
    client: NsoClient,
    name: str,
    address: str,
    device_id: int,
    *,
    role: str | None,
) -> None:
    """Best-effort restore of NSO's address after a flip-probe — must not mask the original error.

    Called from the ``finally`` of every flip-probe so a raised probe/decision can't strand NSO
    on the temporary address. Its own failure is logged loudly (the device may then be
    unreachable) but swallowed so it doesn't replace any in-flight exception.
    """
    try:
        await _set_address(client, name, address, device_id)
    except Exception as exc:
        logger.error(
            "failover.revert_failed",
            **device_fields(device_id=device_id),
            **({"role": role} if role is not None else {}),
            error=failure_detail(exc),
        )


# Address checks report why the tick cannot proceed.
_BLOCKED_ADDRESS_UNREADABLE = "address_unreadable"
_BLOCKED_ACTIVE_OOB_CONFLICT = "active_oob_address_conflict"
_BLOCKED_STORED_ADDRESS_INVALID = "stored_address_invalid"


async def _reconcile_active_address(client: NsoClient, fo: DeviceFailover, name: str) -> bool:
    """Read NSO's active role before probing; refuse an unreadable or foreign address."""
    try:
        current = await client.get_address(name)
        current_address = ip_address(current) if current is not None else None
    except Exception as exc:
        current_address = None
        logger.warning(
            "failover.failback_blocked",
            **device_fields(device_id=fo.device_id),
            reason=_BLOCKED_ADDRESS_UNREADABLE,
            error=failure_detail(exc),
        )
    if current_address is None:
        if fo.failback_blocked_reason != _BLOCKED_ACTIVE_OOB_CONFLICT:
            fo.failback_blocked_reason = _BLOCKED_ADDRESS_UNREADABLE
        return False
    if fo.failback_blocked_reason == _BLOCKED_ADDRESS_UNREADABLE:
        fo.failback_blocked_reason = None
    role = _managed_address_role(fo, current_address)
    if role is None:
        fo.manual_override = True
        return False
    if fo.manual_override:
        logger.info(
            "failover.manual_override_cleared",
            **device_fields(device_id=fo.device_id),
            role=role,
        )
    fo.manual_override = False
    if fo.active_address != role:
        fo.active_address = role
        fo.consecutive_failures = 0
        fo.consecutive_successes = 0
        logger.info("failover.active_address_reconciled", **device_fields(device_id=fo.device_id), role=role)
    return True


def _stored_failover_address(fo: DeviceFailover, field: str) -> IPv4Address | IPv6Address | None:
    value = getattr(fo, field)
    try:
        return ip_address(value) if value is not None else None
    except ValueError as exc:
        raise ValueError(f"Invalid stored failover {field}: {exc}") from exc


def _managed_address_role(fo: DeviceFailover, address: str | IPv4Address | IPv6Address | None) -> str | None:
    if address is None:
        return None
    address = ip_address(address)
    if address == _stored_failover_address(fo, "primary_ip"):
        return _PRIMARY
    if address == _stored_failover_address(fo, "oob_ip"):
        return _OOB
    return None


def _invalid_stored_address_fields(fo: DeviceFailover) -> list[str]:
    """Identify malformed stored addresses without exposing their values."""
    invalid = []
    for field in ("primary_ip", "oob_ip"):
        try:
            _stored_failover_address(fo, field)
        except ValueError:
            invalid.append(field)
    return invalid


def _coerce_probe(outcome) -> ReachabilityProbe:
    """Accept the structured result plus legacy tuple-shaped test/external fakes."""
    if isinstance(outcome, ReachabilityProbe):
        return outcome
    reachable, detail, elapsed = outcome
    status = ProbeStatus.ok if reachable else ProbeStatus.unreachable
    return ReachabilityProbe(status, detail, elapsed)


def _record_probe(fo: DeviceFailover, now: datetime, outcome: ReachabilityProbe, target: str) -> None:
    fo.last_probe_at = now
    fo.last_probe_result = outcome.status.value
    fo.last_probe_target = target
    fo.last_probe_detail = outcome.detail or None


def _legacy_health(outcome: ReachabilityProbe) -> bool | None:
    """Map only conclusive outcomes onto the compatibility boolean."""
    if outcome.status == ProbeStatus.ok:
        return True
    if outcome.status == ProbeStatus.unreachable:
        return False
    return None


# ── State transitions (the switch + failback commit) ──────────────────────────


async def _switch_to_oob(
    client: NsoClient,
    fo: DeviceFailover,
    name: str,
    oob_ip: str,
    cfg: TickConfig,
    now: datetime,
) -> None:
    dropped = await _set_address(client, name, oob_ip, fo.device_id)
    fo.active_address = _OOB
    fo.consecutive_failures = 0
    fo.consecutive_successes = 0
    fo.last_switch_at = now
    # Make the OOB liveness probe due promptly now that OOB is the active address — but the
    # tick runs it on the NEXT tick (once the session is redialed), not this one, so it never
    # reads a session still pinned to the old primary.
    fo.next_oob_probe_at = now
    if not dropped:
        # The cached session to the OLD primary wasn't dropped; NSO may not dial the OOB
        # address until it redials. The switch IS recorded (NSO's config is now on OOB) — but
        # surface the uncertainty instead of swallowing it (the deferred next-tick OOB liveness
        # verifies against a fresh session).
        logger.warning(
            "failover.switch.session_drop_failed",
            **device_fields(device_id=fo.device_id),
            role=_OOB,
        )
    if cfg.failover_sync_from_after_switch:
        await _safe_sync_from(client, name, fo.device_id)
    logger.info("failover.switch", **device_fields(device_id=fo.device_id), to=_OOB, role=_OOB)


async def _commit_failback(client: NsoClient, fo: DeviceFailover, name: str, cfg: TickConfig, now: datetime) -> None:
    # The flip already physically set the address to primary — just commit the state.
    fo.active_address = _PRIMARY
    fo.failback_blocked_reason = None
    fo.consecutive_failures = 0
    fo.consecutive_successes = 0
    fo.last_switch_at = now
    # Re-arm the proactive OOB health probe a normal interval out so failing back doesn't
    # immediately re-flip primary→OOB→primary next tick for a health check right after the
    # failback (separate the switch from its verification — s3-19).
    fo.next_oob_probe_at = _next_due(now, cfg.failover_oob_probe_interval, 0.0)
    if cfg.failover_sync_from_after_switch:
        await _safe_sync_from(client, name, fo.device_id)
    logger.info("failover.failback", **device_fields(device_id=fo.device_id), role=_PRIMARY)


# ── Per-address probe handlers ────────────────────────────────────────────────


async def _active_primary_probe(
    client: NsoClient,
    fo: DeviceFailover,
    name: str,
    cfg: TickConfig,
    now: datetime,
    oob_ip: str | None,
    job_active: bool,
    flip_budget: FlipBudget | None,
) -> bool:
    """Cheap liveness of the active primary; switch to OOB when failures cross the threshold.

    Returns True (probe ran → advance due-time) unless a needed switch is flip-budget-capped,
    in which case it returns False so the device stays due and retries the switch next tick.
    """
    outcome = _coerce_probe(await probe_reachable(client, name, cfg.failover_active_probe_timeout))
    logger.debug(
        "failover.probe",
        **device_fields(device_id=fo.device_id),
        target=_PRIMARY,
        active=True,
        status=outcome.status.value,
        elapsed=outcome.elapsed,
    )
    _record_probe(fo, now, outcome, _PRIMARY)
    step = step_failover(outcome.reachable, fo.consecutive_failures, oob_ip is not None, cfg.failover_failure_threshold)
    fo.consecutive_failures, fo.consecutive_successes = step.failures, step.successes
    if not step.act:
        return True
    if job_active or not await _reconcile_active_address(client, fo, name):
        # Defer the switch until the device lane and current address are known.
        fo.consecutive_failures = cfg.failover_failure_threshold
        return True
    if fo.active_address != _PRIMARY:
        return True
    if not _take_flip(flip_budget):
        # Over the per-tick flip cap — keep armed and retry the switch promptly (next tick).
        fo.consecutive_failures = cfg.failover_failure_threshold
        return False
    if oob_ip is None:
        raise RuntimeError("failover switch has no OOB address")
    fo.manual_override = False
    await _switch_to_oob(client, fo, name, oob_ip, cfg, now)
    return True


async def _failback_flip_probe(
    client: NsoClient,
    fo: DeviceFailover,
    name: str,
    cfg: TickConfig,
    now: datetime,
    primary_ip: str,
    job_active: bool,
    flip_budget: FlipBudget | None,
) -> bool:
    """On OOB → flip to primary and probe; fail back after the success threshold, else revert.

    A disruptive flip: deferred under a job, and skipped (return False, retry next tick) when
    the per-tick flip budget is exhausted. A pre-flip read of NSO's current address refuses
    the flip outright when that address is unreadable.
    """
    if job_active:
        return True
    # Read the current address for both the override check and the revert target.
    try:
        address_before = await client.get_address(name)
        if address_before is not None:
            ip_address(address_before)
    except Exception as exc:
        address_before = None
        logger.warning(
            "failover.failback_blocked",
            **device_fields(device_id=fo.device_id),
            reason=_BLOCKED_ADDRESS_UNREADABLE,
            error=failure_detail(exc),
        )
    if address_before is None:
        if fo.failback_blocked_reason != _BLOCKED_ACTIVE_OOB_CONFLICT:
            fo.failback_blocked_reason = _BLOCKED_ADDRESS_UNREADABLE
        return True  # ran → re-arm normally; retried on the next interval
    if fo.failback_blocked_reason == _BLOCKED_ADDRESS_UNREADABLE:
        fo.failback_blocked_reason = None  # the read recovered; the reason is stale on every branch
    if _managed_address_role(fo, address_before) is None:
        fo.manual_override = True
        return True
    if not _take_flip(flip_budget):
        return False
    fo.manual_override = False
    await _set_address(client, name, primary_ip, fo.device_id)  # flip to primary for the probe
    committed = False
    try:
        outcome = _coerce_probe(await probe_reachable(client, name, cfg.failover_probe_timeout))
        logger.debug(
            "failover.flip_probe",
            **device_fields(device_id=fo.device_id),
            target=_PRIMARY,
            status=outcome.status.value,
            elapsed=outcome.elapsed,
        )
        _record_probe(fo, now, outcome, _PRIMARY)
        step = step_failback(outcome.reachable, fo.consecutive_successes, cfg.failover_success_threshold)
        fo.consecutive_failures, fo.consecutive_successes = step.failures, step.successes
        if step.act:
            await _commit_failback(client, fo, name, cfg, now)
            committed = True
    finally:
        if not committed:
            # Threshold not met, primary still down, OR the probe/decision raised → guaranteed
            # revert to the address NSO actually had (never the stored oob_ip, which the
            # operator may have cleared meanwhile) so the device stays reachable.
            await _revert_address(
                client,
                name,
                address_before,
                fo.device_id,
                role=_managed_address_role(fo, address_before),
            )
    return True


async def _probe_primary(
    client: NsoClient,
    fo: DeviceFailover,
    name: str,
    cfg: TickConfig,
    now: datetime,
    primary_ip: str,
    oob_ip: str | None,
    job_active: bool,
    flip_budget: FlipBudget | None,
) -> bool:
    """Probe the primary IP and drive the failover/failback decision. Returns whether it ran."""
    if fo.active_address == _PRIMARY:
        return await _active_primary_probe(client, fo, name, cfg, now, oob_ip, job_active, flip_budget)
    return await _failback_flip_probe(client, fo, name, cfg, now, primary_ip, job_active, flip_budget)


async def _probe_oob(
    client: NsoClient,
    fo: DeviceFailover,
    name: str,
    cfg: TickConfig,
    now: datetime,
    primary_ip: str | None,
    oob_ip: str,
    job_active: bool,
    flip_budget: FlipBudget | None,
) -> bool:
    """Probe the OOB IP — liveness when on OOB, proactive fallback-health flip when on primary."""
    if fo.active_address == _OOB:
        # Cheap liveness of the active OOB (surfaces the both-down case; no state change).
        outcome = _coerce_probe(await probe_reachable(client, name, cfg.failover_active_probe_timeout))
        logger.debug(
            "failover.probe",
            **device_fields(device_id=fo.device_id),
            target=_OOB,
            active=True,
            status=outcome.status.value,
            elapsed=outcome.elapsed,
        )
        _record_probe(fo, now, outcome, _OOB)
        fo.oob_healthy = _legacy_health(outcome)
        fo.oob_health_result = outcome.status.value
        fo.oob_health_detail = outcome.detail or None
        fo.oob_health_checked_at = now
        return True

    # On primary → proactive fallback-health flip-probe of OOB. Mutates address; defer/cap.
    if primary_ip is None:
        raise RuntimeError("proactive OOB flip-probe without a primary address")
    if job_active:
        return True
    try:
        address_before = await client.get_address(name)
        if address_before is not None:
            ip_address(address_before)
    except Exception as exc:
        address_before = None
        logger.warning(
            "failover.oob_probe_blocked",
            **device_fields(device_id=fo.device_id),
            reason=_BLOCKED_ADDRESS_UNREADABLE,
            error=failure_detail(exc),
        )
    if address_before is None:
        if fo.failback_blocked_reason != _BLOCKED_ACTIVE_OOB_CONFLICT:
            fo.failback_blocked_reason = _BLOCKED_ADDRESS_UNREADABLE
        return True
    if _managed_address_role(fo, address_before) is None:
        fo.manual_override = True
        return True
    if not _take_flip(flip_budget):
        return False
    fo.manual_override = False
    await _set_address(client, name, oob_ip, fo.device_id)  # flip to OOB for the health probe
    try:
        outcome = _coerce_probe(await probe_reachable(client, name, cfg.failover_probe_timeout))
        logger.debug(
            "failover.flip_probe",
            **device_fields(device_id=fo.device_id),
            target=_OOB,
            status=outcome.status.value,
            elapsed=outcome.elapsed,
        )
        fo.oob_healthy = _legacy_health(outcome)
        fo.oob_health_result = outcome.status.value
        fo.oob_health_detail = outcome.detail or None
        fo.oob_health_checked_at = now
    finally:
        # Restore the address NSO held before this temporary health probe.
        await _revert_address(
            client, name, address_before, fo.device_id, role=_managed_address_role(fo, address_before)
        )
    return True


# ── Tick orchestrator ─────────────────────────────────────────────────────────


def _oob_probe_interval(fo: DeviceFailover, cfg: TickConfig) -> int:
    """Use the active cadence on OOB and the fallback cadence on primary."""
    return cfg.failover_primary_probe_interval if fo.active_address == _OOB else cfg.failover_oob_probe_interval


async def run_failover_tick(
    device: Device,
    fo: DeviceFailover,
    client: NsoClient,
    cfg: TickConfig,
    *,
    now: datetime | None = None,
    job_active: bool = False,
    flip_budget: FlipBudget | None = None,
    jitter_fraction: float = 0.0,
) -> None:
    """Process one failover tick for *device*, mutating *fo* in place (caller commits).

    Runs only the per-address probes that are *due*; switches/flips are deferred when a
    sync/apply job holds the device's one-per-device lane (*job_active*) or when the per-tick
    *flip_budget* is exhausted. A budget-skipped flip leaves the address due (retry next tick);
    a probe that ran advances the due-time by the interval plus *jitter_fraction* forward jitter.
    """
    now = now or _utcnow()
    invalid_fields = _invalid_stored_address_fields(fo)
    if invalid_fields:
        fo.failback_blocked_reason = _BLOCKED_STORED_ADDRESS_INVALID
        logger.error("failover.stored_address_invalid", **device_fields(device_id=fo.device_id), fields=invalid_fields)
        if fo.primary_ip is not None:
            fo.next_primary_probe_at = _next_due(now, cfg.failover_primary_probe_interval, jitter_fraction)
        if fo.oob_ip is not None:
            fo.next_oob_probe_at = _next_due(now, _oob_probe_interval(fo, cfg), jitter_fraction)
        return
    primary_address = _stored_failover_address(fo, "primary_ip")
    oob_address = _stored_failover_address(fo, "oob_ip")
    name = device.nso_device_name
    # Normalize a freshly-created (not-yet-flushed) row whose column defaults haven't
    # materialized — the scheduler's loaded rows already carry these.
    fo.active_address = fo.active_address or _PRIMARY
    fo.consecutive_failures = fo.consecutive_failures or 0
    fo.consecutive_successes = fo.consecutive_successes or 0
    primary_ip = fo.primary_ip
    oob_ip = fo.oob_ip if oob_address != primary_address else None
    if primary_ip is None and oob_ip is None:
        return
    primary_due = primary_ip is not None and _due(fo.next_primary_probe_at, now)
    oob_due = oob_ip is not None and _due(fo.next_oob_probe_at, now)
    if not (primary_due or oob_due or fo.manual_override):
        return
    stored_role = fo.active_address
    if not await _reconcile_active_address(client, fo, name):
        if primary_due:
            fo.next_primary_probe_at = _next_due(now, cfg.failover_primary_probe_interval, jitter_fraction)
        if oob_due:
            fo.next_oob_probe_at = _next_due(now, _oob_probe_interval(fo, cfg), jitter_fraction)
        return
    if stored_role != fo.active_address and fo.active_address == _OOB:
        # Verify the observed OOB before attempting failback on a later interval.
        fo.next_primary_probe_at = _next_due(now, cfg.failover_primary_probe_interval, jitter_fraction)
        fo.next_oob_probe_at = now

    addr_before = fo.active_address
    if primary_ip is not None and _due(fo.next_primary_probe_at, now):
        ran = await _probe_primary(client, fo, name, cfg, now, primary_ip, oob_ip, job_active, flip_budget)
        if ran:
            fo.next_primary_probe_at = _next_due(now, cfg.failover_primary_probe_interval, jitter_fraction)

    # A primary-probe-driven switch/failback just changed the active address. Defer the OOB
    # probe to the next tick so it runs against a freshly redialed session: no same-tick OOB
    # liveness on a maybe-stale session (s3-18), and no failback→OOB re-flip (s3-19). The switch
    # left next_oob_probe_at due, so the deferred probe fires on the very next tick.
    address_changed = fo.active_address != addr_before

    if oob_ip is not None and not address_changed and _due(fo.next_oob_probe_at, now):
        ran = await _probe_oob(client, fo, name, cfg, now, primary_ip, oob_ip, job_active, flip_budget)
        if ran:
            fo.next_oob_probe_at = _next_due(now, _oob_probe_interval(fo, cfg), jitter_fraction)


# ── IP ingestion (plugin → adapter) ───────────────────────────────────────────


async def _get_or_create_failover(db: AsyncSession, device_id: int) -> DeviceFailover:
    row = (await db.execute(select(DeviceFailover).where(DeviceFailover.device_id == device_id))).scalar_one_or_none()
    if row is None:
        row = DeviceFailover(device_id=device_id)
        db.add(row)
    return row


async def active_oob_conflict(db: AsyncSession, device_id: int) -> bool:
    """Return whether the last address report conflicts with the OOB address the device dials.

    :func:`upsert_failover_ips` sets or clears the flag on every report, so read it after one.
    """
    reason = await db.scalar(
        select(DeviceFailover.failback_blocked_reason).where(DeviceFailover.device_id == device_id)
    )
    return reason == _BLOCKED_ACTIVE_OOB_CONFLICT


async def upsert_failover_ips(
    db: AsyncSession,
    device: Device,
    primary_ip: str | IPv4Address | IPv6Address | None,
    oob_ip: str | IPv4Address | IPv6Address | None,
) -> bool:
    """Persist the plugin-sourced primary/OOB IPs onto the device's failover row.

    Touches ONLY the IPs and their probe scheduling — never the active address. A CHANGED
    address re-arms its own probe to fire promptly: the probe schedule backs off while an
    address is absent/dead, so a freshly configured OOB would otherwise sit behind hours of
    accumulated deferral — and the operator typically adds an OOB precisely when the device
    is unreachable and needs the flip now (sw03).

    A changed address also drops every verdict about the OLD one, because none of it
    describes the new address: the OOB leg resets ``oob_healthy``, and the PRIMARY leg
    resets the consecutive-failure/success counters. Re-arming the probe while keeping the
    old address's failure count meant the operator's fix — repointing a dead device at a
    working management IP — flipped to OOB on the FIRST probe of the new address if it so
    much as blipped: the counter was already at (or one below) the threshold, so the
    hysteresis that threshold exists to provide was spent on the address that is gone.

    Does NOT create a row when there is nothing to store (both IPs None and no existing
    row) — so the per-device scope reconcile doesn't litter empty rows for devices an
    older plugin reports without IPs.

    While the device is active on OOB, its stored OOB address is also the address NSO is
    dialing. A conflicting report cannot replace that address or promote it into the
    primary role. A distinct reported primary can replace the stored primary as the future
    failback target. The conflict is surfaced on the row. Returns True if anything changed.
    """
    primary_address = ip_address(primary_ip) if primary_ip is not None else None
    oob_address = ip_address(oob_ip) if oob_ip is not None else None
    primary_ip = str(primary_address) if primary_address is not None else None
    oob_ip = str(oob_address) if oob_address is not None else None
    existing = (
        await db.execute(select(DeviceFailover).where(DeviceFailover.device_id == device.id))
    ).scalar_one_or_none()
    if existing is None and primary_ip is None and oob_ip is None:
        return False
    fo = existing
    if fo is None:
        fo = DeviceFailover(device_id=device.id)
        db.add(fo)

    invalid_fields = _invalid_stored_address_fields(fo)
    stored_primary = None if "primary_ip" in invalid_fields else _stored_failover_address(fo, "primary_ip")
    stored_oob = None if "oob_ip" in invalid_fields else _stored_failover_address(fo, "oob_ip")
    active_oob_conflict = bool(
        fo.active_address == _OOB
        and stored_oob is not None
        and (oob_address != stored_oob or primary_address == stored_oob)
    )
    accepted_primary = stored_primary if active_oob_conflict and primary_address == stored_oob else primary_address
    accepted_oob = stored_oob if active_oob_conflict else oob_address
    accepted_primary_ip = str(accepted_primary) if accepted_primary is not None else None
    accepted_oob_ip = str(accepted_oob) if accepted_oob is not None else None

    now = _utcnow()
    changed = False
    if active_oob_conflict:
        logger.warning(
            "failover.active_oob_change_refused",
            device_id=device.id,
            stored_primary=fo.primary_ip,
            stored_oob=fo.oob_ip,
            reported_primary=primary_ip,
            reported_oob=oob_ip,
        )
        if fo.failback_blocked_reason != _BLOCKED_ACTIVE_OOB_CONFLICT:
            fo.failback_blocked_reason = _BLOCKED_ACTIVE_OOB_CONFLICT
            changed = True
    elif fo.failback_blocked_reason == _BLOCKED_ACTIVE_OOB_CONFLICT:
        fo.failback_blocked_reason = None
        changed = True

    if "primary_ip" in invalid_fields or stored_primary != accepted_primary:
        fo.primary_ip = accepted_primary_ip
        # The counters described the address that just went away — a new address starts with
        # its full hysteresis budget, exactly as the OOB leg drops oob_healthy below.
        fo.consecutive_failures = 0
        fo.consecutive_successes = 0
        fo.last_probe_at = None
        fo.last_probe_result = None
        fo.last_probe_target = None
        fo.last_probe_detail = None
        if accepted_primary_ip:
            fo.next_primary_probe_at = now
        changed = True
    if "oob_ip" in invalid_fields or stored_oob != accepted_oob:
        fo.oob_ip = accepted_oob_ip
        fo.oob_healthy = None
        fo.oob_health_result = None
        fo.oob_health_detail = None
        fo.oob_health_checked_at = None
        if accepted_oob_ip:
            fo.next_oob_probe_at = now
        changed = True
    for field, value in (("primary_ip", accepted_primary_ip), ("oob_ip", accepted_oob_ip)):
        if getattr(fo, field) != value:
            setattr(fo, field, value)
            changed = True
    if fo.failback_blocked_reason == _BLOCKED_STORED_ADDRESS_INVALID and not _invalid_stored_address_fields(fo):
        fo.failback_blocked_reason = None
        changed = True
    return changed
