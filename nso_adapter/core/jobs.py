# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Own Job construction, queue admission, and background task runners.

Coalescible admission atomically returns the same-type queued winner. Dedicated
admission always creates a fresh carrier for one removal or recovery generation.
Provision keeps its separate pre-device context-pair admission.

Execution is handled by the durable worker pool (``core.worker``): these interfaces
only insert ``queued`` rows; a worker claims and runs them.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import structlog
from sqlalchemy import exists, literal_column, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from nso_adapter.core.claim import (
    UNSET,
    BookkeepingOutcomeUnknown,
    ClaimLostError,
    ClaimRegistration,
    ClaimUnavailableError,
    JobError,
    error_envelope,
    lock_claim,
    terminalize,
)
from nso_adapter.core.provision_attempt import ProvisionAttemptConflict, ProvisionAttemptEvidence, ProvisionJobParams
from nso_adapter.domain.diagnostics import device_fields
from nso_adapter.nso.client import failure_detail
from nso_adapter.store.models import Device, Job, JobStatus, JobType

logger = structlog.get_logger(__name__)

FOLLOWUP_OF_JOB_ID = "followup_of_job_id"


async def get_queued_job_of_type(device_id: int, job_type: JobType, db: AsyncSession) -> Job | None:
    """Return the queued job of *job_type* — the exact cause of a same-type refusal.

    This is the only correct answer for a 409: telling a caller about some unrelated job
    that happens to be active gives it nothing to wait on or retry against. Ordered so two
    exempt rows (removals) still yield a deterministic answer rather than raising.
    """
    result = await db.execute(
        select(Job)
        .where(Job.device_id == device_id, Job.job_type == job_type, Job.status == JobStatus.queued)
        .order_by(Job.created_at, Job.id)
        .limit(1)
    )
    return result.scalar_one_or_none()


async def has_any_active_job(device_id: int, db: AsyncSession) -> bool:
    """Is anything queued or running for this device? A cheap EXISTS pre-filter.

    Deliberately a boolean and not a row: several rows can legitimately match (removals are
    exempt from queued uniqueness, one per scope), so anything returning "the" active job is
    unsound. Note it is only a PRE-filter for serialization decisions — an apply goes
    terminal while its claim is still held through the post-apply refresh, so a job-status
    query reads "idle" while the device is genuinely busy. The claim is the real gate.
    """
    return bool(
        await db.scalar(
            select(
                exists().where(
                    Job.device_id == device_id,
                    Job.status.in_([JobStatus.queued, JobStatus.running]),
                )
            )
        )
    )


async def get_head_queued_job(device_id: int, db: AsyncSession) -> Job | None:
    """Return the oldest queued job for this device: the per-device FIFO head.

    Worker-internal.
    """
    result = await db.execute(
        select(Job)
        .where(Job.device_id == device_id, Job.status == JobStatus.queued)
        .order_by(Job.created_at, Job.id)
        .limit(1)
    )
    return result.scalar_one_or_none()


# The inference target must match the queued-coalescible partial index.
_QUEUED_DEDUPE_ELEMENTS = (Job.device_id, Job.job_type)
_QUEUED_DEDUPE_PREDICATE = text("status = 'queued' AND coalescible")

# Bounds applied ONLY to a transaction that ends up holding the queued-winner row lock.
# Production declares no statement or transaction timeout on the engine, so a hung request
# holding that row would starve the job indefinitely. SET LOCAL scopes both to this
# transaction and needs no reset before the connection returns to the pool — a session-level
# value would, and a short idle-transaction bound set session-wide would also kill the
# capability refresh, which legitimately holds one transaction across a 120s NSO action.
_WINNER_LOCK_STATEMENT_TIMEOUT_MS = 60_000
_WINNER_LOCK_IDLE_TX_TIMEOUT_MS = 120_000

_ADMISSION_RETRIES = 3


async def _lock_queued_winner(db: AsyncSession, device_id: int, job_type: JobType) -> Job | None:
    """Row-lock the queued job that won admission, and hold it to the caller's commit.

    That lock is the handoff guarantee (F6): the worker cannot start the winner until the
    caller's own intent mutation is visible, so the job it runs can never carry a snapshot
    older than the request that admitted it.

    Zero rows means the winner is no longer queued — it went running or terminal between the
    failed insert and this lookup — and the caller should retry admission to create a
    successor. ``FOR UPDATE`` re-checks the predicate after acquiring the lock, so this
    cannot return a row that has since changed status.
    """
    return await db.scalar(
        select(Job)
        .where(
            Job.device_id == device_id,
            Job.job_type == job_type,
            Job.status == JobStatus.queued,
            Job.coalescible.is_(True),
        )
        .order_by(Job.created_at, Job.id)
        .limit(1)
        .with_for_update()
    )


async def admit_coalescible_job(
    db: AsyncSession,
    device_id: int,
    job_type: JobType,
    *,
    context: dict | None = None,
) -> tuple[Job | None, Job | None]:
    """Atomically admit a queued job of *job_type*, or hand back the queued winner.

    Returns ``(created, winner)`` with exactly one of them set. The insert runs inside a
    SAVEPOINT so a conflict cannot poison the caller's transaction — every auto-apply
    endpoint calls this with intent rows already mutated and uncommitted, and losing those
    is a silent data loss, not a retryable error.

    Device-bound admission takes ``devices FOR KEY SHARE`` before the insert, so teardown
    and job creation follow the shared device-before-job lock graph.

    Does NOT commit: the caller owns its transaction boundary.
    """
    if job_type in (JobType.removal, JobType.provision):
        raise ValueError(f"{job_type.value} jobs are not coalescible")
    await db.execute(select(Device.id).where(Device.id == device_id).with_for_update(read=True, key_share=True))
    for _attempt in range(_ADMISSION_RETRIES):
        values: dict = {
            "job_type": job_type,
            "device_id": device_id,
            "status": JobStatus.queued,
            "coalescible": True,
        }
        if context is not None:
            values["context"] = context

        async with db.begin_nested():
            job_id = await db.scalar(
                pg_insert(Job)
                .values(**values)
                .on_conflict_do_nothing(
                    index_elements=_QUEUED_DEDUPE_ELEMENTS,
                    index_where=_QUEUED_DEDUPE_PREDICATE,
                )
                .returning(Job.id)
            )

        if job_id is not None:
            created = await db.get(Job, job_id)
            if created is None:  # INSERT .. RETURNING proved this row exists
                raise RuntimeError(f"newly admitted job {job_id} disappeared")
            return created, None

        # Lost to an existing queued row. Bound this transaction before parking on its lock.
        await db.execute(text(f"SET LOCAL statement_timeout = '{_WINNER_LOCK_STATEMENT_TIMEOUT_MS}ms'"))
        await db.execute(text(f"SET LOCAL idle_in_transaction_session_timeout = '{_WINNER_LOCK_IDLE_TX_TIMEOUT_MS}ms'"))
        winner = await _lock_queued_winner(db, device_id, job_type)
        if winner is not None:
            return None, winner
        # The winner started running: our caller's intent is newer than its snapshot, so a
        # successor is the correct answer — never "blocked".
        logger.debug("job.admission.winner_started", device_id=device_id, job_type=str(job_type))

    logger.warning("job.admission.retries_exhausted", device_id=device_id, job_type=str(job_type))
    return None, None


async def create_dedicated_job(
    db: AsyncSession,
    device_id: int,
    job_type: JobType,
    *,
    context: dict | None = None,
) -> Job:
    """Create one queued dedicated removal or recovery carrier. Caller commits."""
    if job_type not in (JobType.apply, JobType.removal):
        raise ValueError(f"dedicated jobs must be apply or removal, got {job_type!r}")
    job = Job(
        job_type=job_type,
        device_id=device_id,
        status=JobStatus.queued,
        coalescible=False,
        context=context,
    )
    db.add(job)
    await db.flush()
    return job


async def create_followup_sync(db: AsyncSession, device_id: int, followup_of_job_id: int) -> Job:
    """Create one queued non-coalescible sync linked to its removal job. Caller commits."""
    job = Job(
        job_type=JobType.sync,
        device_id=device_id,
        status=JobStatus.queued,
        coalescible=False,
        context={FOLLOWUP_OF_JOB_ID: followup_of_job_id},
    )
    db.add(job)
    await db.flush()
    return job


async def enqueue_job(
    device_id: int,
    job_type: JobType,
    db: AsyncSession,
    *,
    context: dict | None = None,
) -> tuple[Job, bool]:
    """Admit a queued coalescible job. Returns (job, created).

    A queued coalescible job of the same type returns as the winner with
    ``created=False``. A running job permits a queued successor, and jobs of other types
    coexist. The durable worker pool serializes execution with the device claim.
    """
    if job_type not in _JOB_RUNNERS:
        raise ValueError(f"No runner registered for job type {job_type!r}")

    # Atomic same-type queued dedupe. No check-then-insert: the DB decides, so no TOCTOU
    # window exists and a conflict never surfaces as an IntegrityError the caller must
    # recover from. A queued removal does not refuse a sync, and a running job does not
    # refuse its own successor — the device claim serializes execution.
    created, winner = await admit_coalescible_job(db, device_id, job_type, context=context)
    if winner is not None:
        logger.debug("job.enqueue.race_lost", device_id=device_id, winner_id=winner.id)
        await db.commit()  # release the winner lock; this helper owns its transaction
        return winner, False
    if created is None:  # pragma: no cover - retries exhausted under sustained contention
        raise RuntimeError(f"could not admit a {job_type} job for device {device_id}")

    # This helper owns the outer commit and its API/scheduler callers depend on that:
    # get_db does not auto-commit.
    await db.commit()
    await db.refresh(created)
    return created, True


# The provision dedupe index's expressions and predicate, verbatim and defined ONCE, so the
# active-pair lookup can never drift from what the database actually enforces.
_PROVISION_PAIR_ELEMENTS: tuple[Any, Any] = (
    literal_column("(context ->> 'nso_instance')"),
    literal_column("(context ->> 'device_name')"),
)
_PROVISION_DEDUPE_PREDICATE = text("status IN ('queued', 'running') AND job_type = 'provision'")


async def get_active_provision_job(nso_instance: str, device_name: str, db: AsyncSession) -> Job | None:
    """Return the queued/running provision job for (instance, device_name), or None.

    Provision jobs run *before* the adapter ``Device`` row exists, so they carry no
    ``device_id`` — the de-dup key lives in ``Job.context`` instead. Scoped to the
    two context fields that uniquely identify the in-flight onboarding.

    Ordered and limited rather than ``scalar_one_or_none``: rows admitted before
    ``uq_job_active_provision_pair`` existed can still be duplicated, and a lookup that
    raises on them would take out every subsequent onboarding of that node.
    """
    return await db.scalar(
        select(Job)
        .where(
            _PROVISION_DEDUPE_PREDICATE,
            _PROVISION_PAIR_ELEMENTS[0] == nso_instance,
            _PROVISION_PAIR_ELEMENTS[1] == device_name,
        )
        .order_by(Job.created_at, Job.id)
        .limit(1)
    )


async def get_provision_attempt_job(provision_attempt_id: uuid.UUID, db: AsyncSession) -> Job | None:
    """Return the provision job that carries *provision_attempt_id*, or None."""
    return await db.scalar(select(Job).where(Job.provision_attempt_id == provision_attempt_id))


async def enqueue_provision_job(
    provision_attempt_id: uuid.UUID, params: ProvisionJobParams, db: AsyncSession
) -> tuple[Job, bool]:
    """Admit the provision job of one plugin attempt.  Returns (job, created).

    Unlike :func:`enqueue_job`, a provision runs before the device exists, so the job has
    ``device_id=None`` and carries its parameters in ``context``.

    The attempt id is the idempotency key: a retry with the same id and the same
    parameters returns that attempt's job in any status (created=False) and never starts a
    second provision. The same id with other parameters raises
    :class:`ProvisionAttemptConflict` (``provision_attempt_mismatch``). A new attempt for a
    node that already has an active provision raises it too (``provision_active``): the
    active job belongs to another attempt, so it is not an answer for this one.

    The DB decides, not a preceding lookup: the insert skips on either unique index and
    the lookups then name the winner. Zero rows with no match means the pair's winner
    reached a terminal status between the two statements; a fresh admission is then correct.
    """
    context = params.model_dump(mode="json")
    for _attempt in range(_ADMISSION_RETRIES):
        async with db.begin_nested():
            job_id = await db.scalar(
                pg_insert(Job)
                .values(
                    job_type=JobType.provision,
                    device_id=None,
                    status=JobStatus.queued,
                    coalescible=False,
                    context=context,
                    provision_attempt_id=provision_attempt_id,
                )
                .on_conflict_do_nothing()
                .returning(Job.id)
            )
        if job_id is not None:
            await db.commit()
            job = await db.get(Job, job_id)
            if job is None:  # INSERT .. RETURNING proved this row exists
                raise RuntimeError(f"newly admitted provision job {job_id} disappeared")
            return job, True

        existing = await get_provision_attempt_job(provision_attempt_id, db)
        if existing is not None:
            if existing.context != context:
                raise ProvisionAttemptConflict("provision_attempt_mismatch", existing)
            return existing, False
        active = await get_active_provision_job(params.nso_instance, params.device_name, db)
        if active is not None:
            if active.provision_attempt_id == provision_attempt_id:
                if active.context != context:
                    raise ProvisionAttemptConflict("provision_attempt_mismatch", active)
                return active, False
            raise ProvisionAttemptConflict("provision_active", active)
        logger.debug(
            "job.provision_admission.winner_finished",
            **device_fields(
                nso_instance=params.nso_instance,
                nso_device_name=params.device_name,
            ),
        )

    logger.warning(
        "job.provision_admission.retries_exhausted",
        **device_fields(
            nso_instance=params.nso_instance,
            nso_device_name=params.device_name,
        ),
    )
    raise RuntimeError("could not admit a provision job")


# ── Job runners ───────────────────────────────────────────────────────────────
#
# Every runner takes the worker's live ClaimRegistration, uniformly, so the worker never
# has to decide by job type which runners want one. Only provision reads it today: it is
# the one runner that starts claimless and acquires its claim mid-run.


async def _mark_job_failed(
    db: AsyncSession,
    job_id: int,
    error: dict,
    reg: ClaimRegistration | None = None,
) -> None:
    """Record a terminal ``failed`` status on *job_id*, tolerating a poisoned session.

    A DB-origin error inside a runner's ``try`` leaves the AsyncSession in a
    needs-rollback state; committing the failed status without rolling back first
    would itself re-raise (PendingRollbackError) and strand the job in ``running``.
    Roll back, re-fetch the (possibly expired) job, then commit the terminal status.
    Same fix as :func:`core.apply.run_apply` (finding #11); shared so the other
    runners stay consistent.

    This is an effectful transaction on a claimed device, so it takes the claim row lock
    when *reg* is supplied — after the rollback, before the re-fetch, leaving the
    rollback-first contract intact. Without the lock the concrete failure is: recovery
    revokes a stale sync's claim and requeues the job, the old runner raises
    ``ClaimLostError``, its wrapper converts that into a call here, and this write
    overwrites recovery's disposition — or a fresh worker's ``running``.

    The compare-and-set on ``(running, run_attempt)`` is the rest of that guard, and it is
    what covers the claimless lane, which has no claim row to lock at all.
    """
    await db.rollback()
    if reg is not None:
        try:
            await lock_claim(db, reg)
        except ClaimLostError:
            logger.warning("job.mark_failed_claim_lost", job_id=job_id, device_id=reg.device_id)
            return
    await terminalize(
        db,
        job_id,
        status=JobStatus.failed,
        expect=JobStatus.running,
        run_attempt=reg.run_attempt if reg is not None else None,
        error=error,
    )
    await db.commit()


async def _run_with_db(
    job_id: int,
    device_id: int,
    coro_factory,
    *,
    timeout: float = 600.0,
    reg: ClaimRegistration | None = None,
) -> None:
    """Run *coro_factory* under a total job budget and write its terminal status.

    *reg* names the execution this run belongs to. Without it the terminal write has no
    way to say which run it reports, and an abandoned runner could suppress the rerun
    recovery mandated or clobber the successor that replaced it.
    """
    from nso_adapter.store.db import session

    # Total job timeout, default 10 minutes: guards against NSO hung connections that
    # outlast the per-request httpx timeout (e.g. TCP keepalive issues or mid-response
    # stalls). The comprehensive runners (sync_now, sync_from_nso) pass 900s — their
    # legal child waits alone sum to ~720s (NED resolve 30 + sync-from 120 + attrs
    # 30+180 escalation + atomic action 360; codex S5a R1-F3).
    async with session() as db:
        if await db.scalar(select(Job.id).where(Job.id == job_id)) is None:
            return
        logger.info("job.budget", job_id=job_id, device_id=device_id, timeout=timeout)
        try:
            result = await asyncio.wait_for(coro_factory(device_id, db), timeout=timeout)
            write = await terminalize(
                db,
                job_id,
                status=JobStatus.succeeded,
                expect=JobStatus.running,
                run_attempt=reg.run_attempt if reg is not None else None,
                result=result,
            )
            if write is not None:
                await db.commit()
            else:
                # Refused: recovery re-dispositioned the job mid-run. The session's writes
                # belong to an execution that lost ownership, so the transaction is discarded.
                await db.rollback()
        except TimeoutError:
            logger.error("job.timeout", job_id=job_id, device_id=device_id, timeout=timeout)
            await _mark_job_failed(
                db,
                job_id,
                {"code": "timeout", "message": f"Job exceeded {int(timeout)}s timeout", "detail": {}},
                reg,
            )
        except ClaimLostError:
            # Revocation is not a runner error: recovery already owns the disposition.
            raise
        except BookkeepingOutcomeUnknown:
            # R2 §4.6 / Appendix S §3.3: the terminal transaction did not complete after its
            # effect was performed. A second write here reports a failure for work that
            # really landed; recovery re-dispositions a job still `running` instead.
            raise
        except Exception as exc:
            logger.error("job.failed", job_id=job_id, device_id=device_id, error=failure_detail(exc))
            await _mark_job_failed(db, job_id, error_envelope(exc), reg)


async def _run_sync(job_id: int, device_id: int, reg: ClaimRegistration | None = None) -> None:
    from nso_adapter.core.importer import sync_device

    logger.info("job.sync.start", job_id=job_id, device_id=device_id)
    await _run_with_db(job_id, device_id, sync_device, reg=reg)


async def _run_sync_now(job_id: int, device_id: int, reg: ClaimRegistration | None = None) -> None:
    """Operator Sync-Now: grain-c atomic AND comprehensive (S5a).

    One atomic ``device-state-read`` covering ALL surfaces, not just the lean routing
    set — the doc families have no other read source on quiet devices.
    """
    from nso_adapter.core.importer import sync_device

    logger.info("job.sync_now.start", job_id=job_id, device_id=device_id)

    async def _atomic_sync(device_id_: int, db) -> dict:
        return await sync_device(device_id_, db, atomic=True, comprehensive=True)

    await _run_with_db(job_id, device_id, _atomic_sync, timeout=900.0, reg=reg)


async def _run_sync_from_nso(job_id: int, device_id: int, reg: ClaimRegistration | None = None) -> None:
    """Operator "Sync from NSO" (S5a B): comprehensive CDB-only mirror read.

    All surfaces from ONE atomic ``device-state-read`` — NO device ``sync-from``, no
    ``last_sync_*`` writes (those describe device-reread truthfulness, which this job
    does not perform). A TOTAL supplier failure (the one read itself failed — nothing
    refreshed) FAILS the job honestly instead of reporting green success (codex R1-F2).
    """
    from nso_adapter.core.importer import get_netbox_client, get_nso_client, refresh_all_surfaces_for_device
    from nso_adapter.store.models import Device

    logger.info("job.sync_from_nso.start", job_id=job_id, device_id=device_id)

    async def _mirror_read(device_id_: int, db) -> dict:
        device = await db.get(Device, device_id_)
        if not device:
            raise JobError("not_found", f"Device {device_id_} not found")
        client = get_nso_client(device.nso_instance)
        failed, supplier_outcome = await refresh_all_surfaces_for_device(
            db, device, client, refresh_source="sync_from_nso", atomic=True
        )
        if supplier_outcome is not None:
            raise JobError("read_unavailable", "NSO read unavailable — nothing refreshed; last-known data kept")
        nb_client = get_netbox_client()
        if nb_client and device.netbox_device_id:
            try:
                await nb_client.notify_sync_complete(device.netbox_device_id)
            except Exception as exc:  # noqa: BLE001 — best-effort; the mirror is refreshed
                logger.warning("netbox.sync_complete_notify_failed", device_id=device_id_, error=failure_detail(exc))
        return {"degraded_surfaces": sorted(failed)}

    await _run_with_db(job_id, device_id, _mirror_read, timeout=900.0, reg=reg)


async def _run_detect_drift(job_id: int, device_id: int, reg: ClaimRegistration | None = None) -> None:
    from nso_adapter.core.importer import detect_drift

    logger.info("job.detect_drift.start", job_id=job_id, device_id=device_id)
    await _run_with_db(job_id, device_id, detect_drift, reg=reg)


async def _run_connect(job_id: int, device_id: int, reg: ClaimRegistration | None = None) -> None:
    from nso_adapter.core.importer import get_nso_client
    from nso_adapter.nso.actions import connect
    from nso_adapter.store.db import session
    from nso_adapter.store.models import Device

    _JOB_TIMEOUT = 600.0

    logger.info("job.connect.start", job_id=job_id, device_id=device_id)

    async with session() as db:
        if await db.scalar(select(Job.id).where(Job.id == job_id)) is None:
            return
        try:
            device = await db.get(Device, device_id)
            if not device:
                raise JobError("not_found", f"Device {device_id} not found")
            client = get_nso_client(device.nso_instance)

            async def _do_connect(dev_id: int, _db) -> dict:
                output = await connect(client, device.nso_device_name)
                return {"output": output}

            result = await asyncio.wait_for(_do_connect(device_id, db), timeout=_JOB_TIMEOUT)
            write = await terminalize(
                db,
                job_id,
                status=JobStatus.succeeded,
                expect=JobStatus.running,
                run_attempt=reg.run_attempt if reg is not None else None,
                result=result,
            )
            if write is not None:
                await db.commit()
            else:
                # Refused: same discard rule as _run_with_db above.
                await db.rollback()
        except TimeoutError:
            logger.error("job.connect.timeout", job_id=job_id, timeout=_JOB_TIMEOUT)
            await _mark_job_failed(
                db,
                job_id,
                {"code": "timeout", "message": f"Connect exceeded {int(_JOB_TIMEOUT)}s timeout", "detail": {}},
                reg,
            )
        except ClaimLostError:
            # Revocation is not a runner error: recovery already owns the disposition.
            raise
        except BookkeepingOutcomeUnknown:
            # R2 §4.6 / Appendix S §3.3: the terminal transaction did not complete after its
            # effect was performed. A second write here reports a failure for work that
            # really landed; recovery re-dispositions a job still `running` instead.
            raise
        except Exception as exc:
            logger.error("job.connect.failed", job_id=job_id, error=failure_detail(exc))
            await _mark_job_failed(db, job_id, error_envelope(exc), reg)


async def _run_apply(job_id: int, device_id: int, reg: ClaimRegistration | None = None) -> None:
    from nso_adapter.core.apply import run_apply

    logger.info("job.apply.start", job_id=job_id, device_id=device_id)
    # The claim registration goes THROUGH to the runner: R1 kept it here, so no write the
    # runner makes could be claim-scoped. R2's carrier/CAS transactions need the token.
    await run_apply(job_id, device_id, reg=reg)


async def _run_removal(job_id: int, device_id: int, reg: ClaimRegistration | None = None) -> None:
    from nso_adapter.core.removal import run_removal

    logger.info("job.removal.start", job_id=job_id, device_id=device_id)
    await run_removal(job_id, device_id, reg=reg)


_TERMINAL_PROVISION = frozenset({JobStatus.succeeded, JobStatus.failed})


async def _notify_provision_complete(job_id: int) -> None:
    """Best-effort: post the terminal attempt evidence to the plugin's provision-complete callback.

    A callback failure must not fail the job: the plugin also polls the attempt. No-op when
    the NetBox client is unset, when recovery left the job non-terminal, or for a provision
    admitted before attempts existed (no id to correlate).
    """
    from nso_adapter.core.importer import get_netbox_client
    from nso_adapter.store.db import session

    nb = get_netbox_client()
    if nb is None:
        return
    try:
        async with session() as db:
            job = await db.get(Job, job_id)
        if job is None or job.provision_attempt_id is None or job.status not in _TERMINAL_PROVISION:
            return
        await nb.notify_provision_complete(ProvisionAttemptEvidence.from_job(job).model_dump(mode="json"))
    except Exception as exc:  # noqa: BLE001 - best-effort callback; never fail the job on it
        logger.warning("netbox.provision_complete_notify_failed", job_id=job_id, error=failure_detail(exc))


async def _run_provision(job_id: int, device_id: int | None, reg: ClaimRegistration) -> None:
    """Run a queued device-onboarding job from its stored ``context`` parameters.

    Provision has no ``device_id`` (the adapter Device row may be created mid-job);
    the parameters live in ``Job.context``. The whole create→fetch-keys→unlock→
    sync-from sequence can be slow (probe-then-OOB-bootstrap + a full sync-from), so it
    runs under the same 600s guard as the other long jobs. The provision core never
    raises for a blocking step — it returns ``{ok: False, steps: [...]}`` — so the job
    *succeeds* (the work ran) and the caller inspects ``result.ok``; only an unexpected
    crash or the timeout marks the job failed.

    The only runner that starts CLAIMLESS and acquires mid-run, which is why it is handed
    the worker's live ``ClaimRegistration``: everything from the mapping onwards runs under
    the device claim, and the heartbeat and terminal writer read that same object live.
    Contention on the device is one such honest failure — see ``device_busy`` below.
    """
    from nso_adapter.core.onboarding import provision_nso_device
    from nso_adapter.store.db import session

    _JOB_TIMEOUT = 600.0
    logger.info("job.provision.start", job_id=job_id)

    async with session() as db:
        stored = (await db.execute(select(Job.context, Job.provision_attempt_id).where(Job.id == job_id))).one_or_none()
        if stored is None:
            return
        context, provision_attempt_id = stored
        try:
            params = ProvisionJobParams.model_validate(context)
            if provision_attempt_id is None:
                raise ValueError("a provision job carries its attempt id")
            result = await asyncio.wait_for(
                provision_nso_device(
                    db, **params.model_dump(), provision_attempt_id=provision_attempt_id, reg=reg, job_id=job_id
                ),
                timeout=_JOB_TIMEOUT,
            )
            # The terminal write is an effect performed on behalf of the claim once the run
            # has one, so it takes the row lock like every other guarded write. Without it a
            # run whose stale claim was revoked, and whose job recovery already
            # re-dispositioned, still commits `succeeded` over that disposition.
            await lock_claim(db, reg)
            # The device this run created is attached in the SAME statement as the terminal
            # status. UNSET means "leave it attached" — never "set NULL".
            provisioned_device_id = result.get("device_id")
            write = await terminalize(
                db,
                job_id,
                status=JobStatus.succeeded,
                expect=JobStatus.running,
                run_attempt=reg.run_attempt,
                result=result,
                set_device_id=provisioned_device_id if provisioned_device_id is not None else UNSET,
            )
            if write is not None:
                await db.commit()
            else:
                # Refused: recovery re-dispositioned the job mid-run. The session's writes
                # belong to an execution that lost ownership, so the transaction is discarded.
                await db.rollback()
        except ClaimUnavailableError as exc:
            # The device stayed claimed for the whole OQ6 budget, so the mapping was refused
            # and NOTHING was written. Honestly retryable — and terminal, so the pair's
            # admission slot frees for the retry. Necessarily still claimless: this is
            # raised by the acquisition itself, which is exactly why the registration must
            # ride along — with no claim row to lock, the attempt on it is the only proof
            # this write belongs to THIS run and not to the successor that replaced it.
            logger.warning("job.provision.device_busy", job_id=job_id, error=failure_detail(exc))
            await _mark_job_failed(
                db,
                job_id,
                {
                    "code": "device_busy",
                    "message": "The device is busy — another operation holds it",
                    "detail": {"reason": "claim_unavailable", "retryable": True},
                },
                reg,
            )
        except TimeoutError:
            logger.error("job.provision.timeout", job_id=job_id, timeout=_JOB_TIMEOUT)
            await _mark_job_failed(
                db,
                job_id,
                {"code": "timeout", "message": f"Provision exceeded {int(_JOB_TIMEOUT)}s timeout", "detail": {}},
                reg,
            )
        except ClaimLostError:
            # Revocation is not a runner error: recovery already owns the disposition.
            raise
        except BookkeepingOutcomeUnknown:
            # R2 §4.6 / Appendix S §3.3: the terminal transaction did not complete after its
            # effect was performed. A second write here reports a failure for work that
            # really landed; recovery re-dispositions a job still `running` instead.
            raise
        except Exception as exc:
            logger.error("job.provision.failed", job_id=job_id, error=failure_detail(exc))
            await _mark_job_failed(db, job_id, error_envelope(exc), reg)

    # Tell the plugin the provision job reached a terminal state (any branch above) so it advances
    # the gated onboarding row off the dashboard-poll path. Best-effort — the plugin's device-tab
    # self-heal and hourly sweep still catch a missed callback.
    await _notify_provision_complete(job_id)


_JOB_RUNNERS = {
    JobType.sync: _run_sync,
    JobType.sync_now: _run_sync_now,
    JobType.sync_from_nso: _run_sync_from_nso,
    JobType.detect_drift: _run_detect_drift,
    JobType.connect: _run_connect,
    JobType.apply: _run_apply,
    JobType.removal: _run_removal,
    JobType.provision: _run_provision,
}
