# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2025 Marcin Zieba <marcinpsk@gmail.com>
"""Unit tests for core/jobs.py — enqueue_job, _run_with_db, _run_connect, runners."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy import update as sa_update
from structlog.testing import capture_logs

from nso_adapter.core.claim import ClaimRegistration
from nso_adapter.core.jobs import (
    _run_apply,
    _run_connect,
    _run_detect_drift,
    _run_provision,
    _run_sync,
    _run_with_db,
    enqueue_job,
    get_head_queued_job,
    get_queued_job_of_type,
    has_any_active_job,
)
from nso_adapter.nso.client import NsoClient
from nso_adapter.store.device_settle import create_counter
from nso_adapter.store.models import Device, Job, JobStatus, JobType
from tests._secret_discipline import assert_records_free_of, assert_text_free_of
from tests.conftest import session


async def _seed_device(nso_device_name: str = "test-rtr", netbox_id: int = 1) -> int:
    """Insert a device and return its id."""
    async with session() as db:
        d = Device(nso_instance="nso-dev", nso_device_name=nso_device_name, netbox_device_id=netbox_id)
        db.add(d)
        await db.flush()
        await create_counter(db, d.id)
        await db.commit()
        await db.refresh(d)
        return d.id


async def _seed_job(device_id: int, status: JobStatus = JobStatus.queued) -> int:
    """Insert a job and return its id.

    ``JobStatus.running`` seeds it as the WORKER HEAD leaves it — started, at attempt 1.
    A directly-invoked runner never performs that transition, and every terminal write
    compares against it (Appendix S §3.1).
    """
    async with session() as db:
        j = Job(
            job_type=JobType.sync,
            device_id=device_id,
            status=status,
            coalescible=True,
            run_attempt=1 if status is JobStatus.running else 0,
        )
        db.add(j)
        await db.commit()
        await db.refresh(j)
        return j.id


def _assert_logs_classify_only(records, secret: str, event: str) -> None:
    """The failure is logged as its classification: no exception text, no traceback."""
    assert_records_free_of(records, [secret])
    assert [record["error"] for record in records if record["event"] == event] == ["RuntimeError"]
    assert [record["event"] for record in records if record.get("exc_info")] == []


# ── JobType enum invariant ──────────────────────────────────────────────────────


def test_job_type_value_equals_name_for_all_members():
    """Every JobType value must equal its name: SQLAlchemy's Enum(JobType) persists the member
    NAME, so a divergent value (detect_drift = "detect-drift") silently misses a raw-value
    filter/write against the DB or DataErrors (s3-9)."""
    diverged = {m.name: m.value for m in JobType if m.value != m.name}
    assert not diverged, f"JobType members whose value != name: {diverged}"


# ── the multiplicity-safe lookups ─────────────────────────────────────────────


async def test_queued_job_of_type_returns_queued(adapter_client):
    """The queued job of that type is what a same-type enqueue must be refused with."""
    device_id = await _seed_device("rtr-01", 11)
    job_id = await _seed_job(device_id, JobStatus.queued)

    async with session() as db:
        result = await get_queued_job_of_type(device_id, JobType.sync, db)
        assert result is not None
        assert result.id == job_id
        assert (await get_head_queued_job(device_id, db)).id == job_id


async def test_lookups_ignore_terminal_jobs(adapter_client):
    """A terminal job blocks nothing and leaves the device idle."""
    device_id = await _seed_device("rtr-02", 12)
    await _seed_job(device_id, JobStatus.succeeded)

    async with session() as db:
        assert await get_queued_job_of_type(device_id, JobType.sync, db) is None
        assert await has_any_active_job(device_id, db) is False


async def test_a_running_job_is_busy_but_does_not_refuse_a_successor(adapter_client):
    """The semantic split: a running job keeps the device busy, but admission is about
    QUEUED rows only — the successor is what carries the newer intent, and execution is
    serialized by the device claim rather than by refusing to enqueue."""
    device_id = await _seed_device("rtr-03", 13)
    await _seed_job(device_id, JobStatus.running)

    async with session() as db:
        assert await has_any_active_job(device_id, db) is True
        assert await get_queued_job_of_type(device_id, JobType.sync, db) is None


# ── enqueue_job ───────────────────────────────────────────────────────────────


async def test_enqueue_job_creates_new_job(adapter_client):
    """enqueue_job creates a queued job for the worker pool to drain."""
    device_id = await _seed_device("rtr-04", 14)

    async with session() as db:
        job, created = await enqueue_job(device_id, JobType.sync, db)
        assert created is True
        assert job.status == JobStatus.queued


async def test_enqueue_job_returns_existing_when_same_type_is_queued(adapter_client):
    """enqueue_job returns the queued same-type winner with created=False."""
    device_id = await _seed_device("rtr-05", 15)
    existing_id = await _seed_job(device_id, JobStatus.queued)

    async with session() as db:
        job, created = await enqueue_job(device_id, JobType.sync, db)
        assert created is False
        assert job.id == existing_id


async def test_queued_coalescible_index_rejects_a_second_of_the_same_type(adapter_client):
    """The DB permits one queued coalescible job per device and job type.

    A running job must not refuse its successor. The per-device claim serializes execution
    across the full run.
    """
    from sqlalchemy.exc import IntegrityError

    device_id = await _seed_device("dup-active", 4100)
    await _seed_job(device_id, JobStatus.queued)

    async with session() as db:
        db.add(Job(job_type=JobType.sync, device_id=device_id, status=JobStatus.queued, coalescible=True))
        with pytest.raises(IntegrityError):
            await db.commit()
        await db.rollback()


async def test_queued_coalescible_index_permits_a_successor_while_one_runs(adapter_client):
    """The other half of the narrowing, and the behavior change worth pinning."""
    device_id = await _seed_device("dup-succ", 4101)
    await _seed_job(device_id, JobStatus.running)

    async with session() as db:
        db.add(Job(job_type=JobType.sync, device_id=device_id, status=JobStatus.queued, coalescible=True))
        await db.commit()  # must not raise


async def test_queued_coalescible_index_exempts_dedicated_removal(adapter_client):
    """Dedicated removal jobs stay outside queued coalescible uniqueness."""
    device_id = await _seed_device("removal-multi", 4103)

    async with session() as db:
        db.add(
            Job(
                job_type=JobType.removal,
                device_id=device_id,
                status=JobStatus.queued,
                coalescible=False,
                context={"scope": "bgp"},
            )
        )
        db.add(
            Job(
                job_type=JobType.removal,
                device_id=device_id,
                status=JobStatus.queued,
                coalescible=False,
                context={"scope": "isis"},
            )
        )
        await db.commit()  # Dedicated removal jobs are outside the coalescible index.
        removals = (
            (await db.execute(select(Job).where(Job.device_id == device_id, Job.job_type == JobType.removal)))
            .scalars()
            .all()
        )
        assert len(removals) == 2


async def test_queued_coalescible_index_allows_new_after_terminal(adapter_client):
    """A terminal job does not block a fresh queued job of the same type."""
    device_id = await _seed_device("dup-terminal", 4101)
    await _seed_job(device_id, JobStatus.succeeded)

    async with session() as db:
        db.add(Job(job_type=JobType.sync, device_id=device_id, status=JobStatus.queued, coalescible=True))
        await db.commit()  # Terminal jobs are outside the queued predicate.
        queued = (
            (await db.execute(select(Job).where(Job.device_id == device_id, Job.status == JobStatus.queued)))
            .scalars()
            .all()
        )
        assert len(queued) == 1


async def test_enqueue_job_returns_the_winner_after_a_conflicting_insert(adapter_client):
    """A conflicting insert returns the queued winner instead of an IntegrityError."""
    device_id = await _seed_device("race", 4102)
    existing_id = await _seed_job(device_id, JobStatus.queued)

    async with session() as db:
        job, created = await enqueue_job(device_id, JobType.sync, db)
        assert created is False
        assert job.id == existing_id
        actives = (
            (
                await db.execute(
                    select(Job).where(
                        Job.device_id == device_id,
                        Job.status.in_([JobStatus.queued, JobStatus.running]),
                    )
                )
            )
            .scalars()
            .all()
        )
        assert len(actives) == 1


async def test_enqueue_job_raises_on_unknown_type(adapter_client):
    """enqueue_job raises ValueError for unregistered job type."""
    device_id = await _seed_device("rtr-06", 16)

    async with session() as db:
        with patch("nso_adapter.core.jobs._JOB_RUNNERS", {}):
            with pytest.raises(ValueError, match="No runner registered"):
                await enqueue_job(device_id, JobType.sync, db)


# ── _run_with_db ──────────────────────────────────────────────────────────────


async def test_run_with_db_success(adapter_client):
    """_run_with_db marks job succeeded and stores result."""
    device_id = await _seed_device("rtr-10", 20)
    job_id = await _seed_job(device_id, JobStatus.running)

    async def success_factory(dev_id, db):
        return {"outcome": "ok"}

    await _run_with_db(job_id, device_id, success_factory)

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.succeeded
        assert job.result == {"outcome": "ok"}


async def test_run_with_db_failure(adapter_client):
    """_run_with_db marks the job failed with a client-safe error: type only, no text.

    The raised message stands in for a secret (a RESTCONF error echoes the request, an
    httpx error its headers). Forbidden: any of it reaching the persisted job error.
    """
    import json

    device_id = await _seed_device("rtr-11", 21)
    job_id = await _seed_job(device_id, JobStatus.running)

    async def fail_factory(dev_id, db):
        raise RuntimeError("Bearer sekrit-credential")

    with capture_logs() as records:
        await _run_with_db(job_id, device_id, fail_factory)

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.failed
        assert job.error["code"] == "internal"
        assert_text_free_of(json.dumps(job.error), ["sekrit-credential"])
        assert "RuntimeError" in job.error["message"]
    _assert_logs_classify_only(records, "sekrit-credential", "job.failed")


async def test_a_refused_terminal_write_discards_the_runner_transaction(adapter_client):
    """S1 — a stale runner's success must not commit its session writes under a refused CAS.

    The job's ``run_attempt`` moved to a successor while this run was in flight, so the
    terminal CAS is refused. Any write the runner staged in the session (here a marker on
    the device row) belongs to an execution that lost its ownership. Forbidden: committing
    those writes anyway, without a terminal status.
    """
    from sqlalchemy import update

    device_id = await _seed_device("rtr-stale", 31)
    job_id = await _seed_job(device_id, JobStatus.running)
    async with session() as db:
        await db.execute(update(Job).where(Job.id == job_id).values(run_attempt=2))
        await db.commit()

    async def write_then_succeed(dev_id, db):
        device = await db.get(Device, dev_id)
        device.sw_version = "tail-write"
        return {"outcome": "ok"}

    await _run_with_db(job_id, device_id, write_then_succeed, reg=ClaimRegistration(run_attempt=1))

    async with session() as db:
        job = await db.get(Job, job_id)
        device = await db.get(Device, device_id)
    assert job.status is JobStatus.running, "the refused write must leave the successor's row alone"
    assert job.result is None and job.settle_seq is None
    assert device.sw_version is None, "the discarded transaction leaked a runner write"


async def test_run_with_db_timeout(adapter_client):
    """_run_with_db marks job failed on timeout."""
    device_id = await _seed_device("rtr-12", 22)
    job_id = await _seed_job(device_id, JobStatus.running)

    async def slow_factory(dev_id, db):
        await asyncio.sleep(9999)

    # Patch asyncio.wait_for in the module namespace to raise TimeoutError
    async def mock_wait_for(coro, timeout):
        coro.close()
        raise TimeoutError

    with patch("asyncio.wait_for", side_effect=mock_wait_for):
        await _run_with_db(job_id, device_id, slow_factory)

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.failed
        assert job.error["code"] == "timeout"


async def test_run_with_db_job_not_found(adapter_client):
    """_run_with_db returns early when job doesn't exist."""
    device_id = await _seed_device("rtr-13", 23)

    async def success_factory(dev_id, db):
        return {"outcome": "ok"}

    # Should not raise — just return early
    await _run_with_db(99999, device_id, success_factory)


async def test_run_with_db_marks_failed_even_when_session_poisoned(adapter_client):
    """A DB-origin error inside the factory poisons the session (needs-rollback); the failure
    handler must rollback before the failed-status commit, or that commit itself re-raises and
    the job is stranded 'running' (s3-5 — same fix as run_apply #11)."""
    device_id = await _seed_device("rtr-poison-db", 71)
    job_id = await _seed_job(device_id, JobStatus.running)

    async def poison_factory(dev_id, db):
        # A duplicate PK insert → IntegrityError → AsyncSession enters needs-rollback,
        # exactly like a failed flush mid-sync.
        db.add(
            Job(
                id=job_id,
                job_type=JobType.sync,
                device_id=dev_id,
                status=JobStatus.queued,
                coalescible=True,
            )
        )
        await db.flush()

    await _run_with_db(job_id, device_id, poison_factory)

    async with session() as db:
        assert (await db.get(Job, job_id)).status == JobStatus.failed


# ── _run_sync and _run_detect_drift ───────────────────────────────────────


async def test_run_sync_calls_run_with_db(adapter_client):
    """_run_sync delegates to _run_with_db with sync_device."""
    device_id = await _seed_device("rtr-20", 30)
    job_id = await _seed_job(device_id, JobStatus.running)

    with patch("nso_adapter.core.jobs._run_with_db", new_callable=AsyncMock) as mock_run:
        await _run_sync(job_id, device_id)
        mock_run.assert_called_once()
        assert mock_run.call_args[0][0] == job_id
        assert mock_run.call_args[0][1] == device_id


async def test_run_sync_now_uses_the_900s_budget(adapter_client):
    """A2 (codex R1-F3): the comprehensive runner's legal child waits sum to ~720s — the
    default 600s budget would cancel a slow-but-valid whale run."""
    from nso_adapter.core.jobs import _run_sync_now

    device_id = await _seed_device()
    job_id = await _seed_job(device_id, JobStatus.running)

    with patch("nso_adapter.core.jobs._run_with_db", new_callable=AsyncMock) as rwd:
        await _run_sync_now(job_id, device_id)

    rwd.assert_awaited_once()
    assert rwd.await_args.kwargs.get("timeout") == 900.0


async def test_sync_now_timeout_leaves_last_sync_pair_untouched(adapter_client):
    """A2 regression (codex R2-F8, red against the pre-move importer.py:824): a job-budget
    cancel mid-fan-out must NOT leave an ADVANCED last_sync_at under the OLD status — the
    operator would see a fresh timestamp, a stale status, and a failed job."""
    from datetime import UTC, datetime

    from nso_adapter.core import importer as imp
    from nso_adapter.core.importer import sync_device
    from nso_adapter.store.models import LastSyncStatus

    prior_ts = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    async with session() as db:
        d = Device(
            nso_instance="nso-dev",
            nso_device_name="t-rtr",
            netbox_device_id=1,
            ned_id="cisco-ios-cli-6.95",
            last_sync_at=prior_ts,
            last_sync_status=LastSyncStatus.succeeded,
        )
        db.add(d)
        await db.flush()
        await create_counter(db, d.id)
        await db.commit()
        await db.refresh(d)
        device_id = d.id
    job_id = await _seed_job(device_id, JobStatus.running)

    client = AsyncMock(spec=NsoClient)
    client.get_device_ned_id = AsyncMock(return_value="cisco-ios-cli-6.95")
    client.run_device_state_read = AsyncMock(
        return_value={
            "atomic": True,
            "interface-attributes": {
                "status": "ok",
                "device-name": "t-rtr",
                "interface": [],
            },
        }
    )
    imp._nso_clients["nso-dev"] = client
    imp._netbox_client = None

    async def _stalled_fanout(*a, **k):
        await asyncio.sleep(30)
        return []

    async def _factory(device_id_: int, db) -> dict:
        return await sync_device(device_id_, db, atomic=True, comprehensive=True)

    with (
        patch("nso_adapter.core.importer.nso_actions.sync_from", new=AsyncMock(return_value={"result": True})),
        patch("nso_adapter.core.importer._apply_projected", side_effect=_stalled_fanout),
    ):
        await _run_with_db(job_id, device_id, _factory, timeout=0.5)

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.failed
        assert job.error["code"] == "timeout"
        device = await db.get(Device, device_id)
        assert device.last_sync_status == LastSyncStatus.succeeded
        assert device.last_sync_at == prior_ts, "timestamp must not advance on a cancelled sync"


async def test_run_sync_from_nso_reads_all_surfaces_without_device_contact(adapter_client):
    """S5a B: the runner is a comprehensive CDB-only mirror read — refresh_all_surfaces
    atomic, NO device sync-from, no last_sync_* writes; notify best-effort."""
    from nso_adapter.core import importer as imp
    from nso_adapter.core.jobs import _run_sync_from_nso
    from nso_adapter.nso.client import NsoClient as _NsoClient

    device_id = await _seed_device("sfn-rtr", 91)
    job_id = await _seed_job(device_id, JobStatus.running)

    client = AsyncMock(spec=_NsoClient)
    imp._nso_clients["nso-dev"] = client
    nb = AsyncMock()
    imp._netbox_client = nb

    with (
        patch(
            "nso_adapter.core.importer.refresh_all_surfaces_for_device",
            new_callable=AsyncMock,
            return_value=(["bgp"], None),
        ) as fanout,
        patch("nso_adapter.core.importer.nso_actions.sync_from", new_callable=AsyncMock) as sf,
    ):
        await _run_sync_from_nso(job_id, device_id)

    fanout.assert_awaited_once()
    assert fanout.await_args.kwargs.get("atomic") is True
    assert fanout.await_args.kwargs.get("refresh_source") == "sync_from_nso"
    sf.assert_not_awaited()  # pins the no-device-round-trip contract

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.succeeded
        assert job.result == {"degraded_surfaces": ["bgp"]}
        device = await db.get(Device, device_id)
        assert device.last_sync_at is None  # grain (b) never claims a device sync
    nb.notify_sync_complete.assert_awaited_once()


async def test_run_sync_from_nso_fails_job_on_total_supplier_failure(adapter_client):
    """S5a B (codex R1-F2/R2-F4): an export/action outage refreshed NOTHING — the job
    must FAIL with an honest message, never report green success."""
    from nso_adapter.core import importer as imp
    from nso_adapter.core.jobs import _run_sync_from_nso
    from nso_adapter.nso.client import NsoClient as _NsoClient
    from nso_adapter.nso.read_outcome import (
        WHOLE_DEVICE,
        ReadFailure,
        ReadOperation,
        Unavailable,
        UnavailableReason,
    )

    device_id = await _seed_device("sfn-rtr-down", 92)
    job_id = await _seed_job(device_id, JobStatus.running)

    client = AsyncMock(spec=_NsoClient)
    imp._nso_clients["nso-dev"] = client
    imp._netbox_client = None

    supplier = Unavailable(
        UnavailableReason.read_error,
        failure=ReadFailure(
            operation=ReadOperation.device_state_read,
            device="sfn-rtr-down",
            family=WHOLE_DEVICE,
            error_type="HTTPStatusError",
            http_status=503,
        ),
    )
    all_kept = [
        "static_route",
        "isis",
        "bgp",
        "ospf",
        "redistribution",
        "route_policy",
        "snmp",
        "logging",
        "bfd",
        "interface_ip",
        "vlan",
        "svi",
        "subinterface",
        "interface_mtu",
        "switchport",
        "l2_service",
        "lag_topology",
        "lag_config",
    ]
    with patch(
        "nso_adapter.core.importer.refresh_all_surfaces_for_device",
        new_callable=AsyncMock,
        return_value=(all_kept, supplier),
    ):
        await _run_sync_from_nso(job_id, device_id)

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.failed
        assert "nothing refreshed" in job.error["message"].lower()


async def test_run_sync_now_requests_comprehensive_atomic(adapter_client):
    """A1 (READSEM S5a, codex R1-F9): the RUNNER must pass BOTH flags — a direct
    sync_device test alone stays green if the runner edit is forgotten."""
    from nso_adapter.core.jobs import _run_sync_now

    device_id = await _seed_device()
    job_id = await _seed_job(device_id, JobStatus.running)

    with patch("nso_adapter.core.importer.sync_device", new_callable=AsyncMock, return_value={}) as sd:
        await _run_sync_now(job_id, device_id)

    sd.assert_awaited_once()
    assert sd.await_args.kwargs.get("atomic") is True
    assert sd.await_args.kwargs.get("comprehensive") is True


async def test_run_detect_drift_calls_run_with_db(adapter_client):
    """_run_detect_drift delegates to _run_with_db."""
    device_id = await _seed_device("rtr-21", 31)
    job_id = await _seed_job(device_id, JobStatus.running)

    with patch("nso_adapter.core.jobs._run_with_db", new_callable=AsyncMock) as mock_run:
        await _run_detect_drift(job_id, device_id)
        mock_run.assert_called_once()
        assert mock_run.call_args[0][0] == job_id


# ── _run_connect ──────────────────────────────────────────────────────────────


def _nso_client_for_connect(output: dict) -> MagicMock:
    """A spec'd NsoClient (real external HTTP boundary) whose pooled client yields a REAL
    httpx.Response, so nso.actions.connect runs end-to-end: URL build from _base, the
    `async with client._client(...)` pool, raise_for_status, and the tailf-ncs:output
    extraction. Only the HTTP socket is faked — bound to NsoClient via spec=."""
    client = MagicMock(spec=NsoClient)
    client._base = "http://nso"  # instance attr — set explicitly (spec= permits SET)
    client._action_timeout = 5.0
    resp = httpx.Response(
        200,
        json={"tailf-ncs:output": output},
        request=httpx.Request("POST", "http://nso/connect"),
    )
    http = AsyncMock()
    http.post.return_value = resp
    client._client.return_value.__aenter__.return_value = http
    return client


async def test_run_connect_success(adapter_client):
    """_run_connect runs the real connect action and threads its output onto the job."""
    device_id = await _seed_device("rtr-30", 40)
    job_id = await _seed_job(device_id, JobStatus.running)

    client = _nso_client_for_connect({"result": "connected"})
    with patch("nso_adapter.core.importer.get_nso_client", return_value=client):
        await _run_connect(job_id, device_id)

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.succeeded
        # The real connect extracts tailf-ncs:output; _run_connect stores it under "output".
        assert job.result == {"output": {"result": "connected"}}


async def test_run_connect_device_not_found(adapter_client):
    """_run_connect marks job failed when get_nso_client raises."""
    device_id = await _seed_device("rtr-31", 41)
    job_id = await _seed_job(device_id, JobStatus.running)

    with patch("nso_adapter.core.importer.get_nso_client", side_effect=KeyError("nso-dev not found")):
        await _run_connect(job_id, device_id)

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.failed


async def test_run_connect_failure_logs_only_the_classification(adapter_client):
    """The connect runner's generic failure log carries the exception type, never its text."""
    device_id = await _seed_device("rtr-31-log", 48)
    job_id = await _seed_job(device_id, JobStatus.running)

    with (
        patch("nso_adapter.core.importer.get_nso_client", side_effect=RuntimeError("Bearer connect-secret")),
        capture_logs() as records,
    ):
        await _run_connect(job_id, device_id)

    async with session() as db:
        assert (await db.get(Job, job_id)).status == JobStatus.failed
    _assert_logs_classify_only(records, "connect-secret", "job.connect.failed")


async def test_run_connect_device_not_in_db(adapter_client):
    """_run_connect marks job failed when device_id doesn't exist in DB."""
    # Seed a device just to have the job FK work, then use non-existent device_id
    device_id = await _seed_device("rtr-34", 44)
    job_id = await _seed_job(device_id, JobStatus.running)
    non_existent_device_id = 99998

    await _run_connect(job_id, non_existent_device_id)

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.failed
        assert "not found" in job.error["message"]


async def test_run_connect_job_not_found(adapter_client):
    """_run_connect returns early when the job id doesn't exist in DB."""
    device_id = await _seed_device("rtr-32", 42)
    # Don't seed a job — use a non-existent job_id
    await _run_connect(99999, device_id)  # should not raise


async def test_run_connect_timeout(adapter_client):
    """_run_connect marks job failed on timeout."""
    device_id = await _seed_device("rtr-33", 43)
    job_id = await _seed_job(device_id, JobStatus.running)

    async def mock_wait_for(coro, timeout):
        coro.close()
        raise TimeoutError

    # wait_for short-circuits before connect touches the client, so it's only a spec'd
    # NsoClient placeholder here (bound so a renamed member still couldn't be fabricated).
    client = MagicMock(spec=NsoClient)
    with (
        patch("nso_adapter.core.importer.get_nso_client", return_value=client),
        patch("asyncio.wait_for", side_effect=mock_wait_for),
    ):
        await _run_connect(job_id, device_id)

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.failed
        assert job.error["code"] == "timeout"


async def test_run_connect_marks_failed_even_when_session_poisoned(adapter_client):
    """Same poisoned-session guard for _run_connect (s3-5). The connect boundary doesn't take
    the runner's db, so a capturing session wrapper hands the poison stub the real session
    to fail a flush on — proving the runner rolls back before committing the failed status."""
    device_id = await _seed_device("rtr-poison-c", 72)
    job_id = await _seed_job(device_id, JobStatus.running)

    from nso_adapter.store import db as db_mod

    real_session = db_mod.session
    captured: dict = {}

    @asynccontextmanager
    async def capturing_session():
        async with real_session() as db:
            captured["db"] = db
            yield db

    async def poison_connect(client, name):
        db = captured["db"]
        db.add(
            Job(
                id=job_id,
                job_type=JobType.connect,
                device_id=device_id,
                status=JobStatus.queued,
                coalescible=True,
            )
        )
        await db.flush()  # duplicate PK → session poisoned

    with (
        patch("nso_adapter.store.db.session", capturing_session),
        patch("nso_adapter.core.importer.get_nso_client", return_value=object()),
        patch("nso_adapter.nso.actions.connect", poison_connect),
    ):
        await _run_connect(job_id, device_id)

    async with session() as db:
        assert (await db.get(Job, job_id)).status == JobStatus.failed


# ── _run_apply ────────────────────────────────────────────────────────────────


async def test_run_apply_calls_run_apply(adapter_client):
    """_run_apply delegates to core.apply.run_apply."""
    device_id = await _seed_device("rtr-40", 50)
    job_id = await _seed_job(device_id, JobStatus.running)

    with patch("nso_adapter.core.apply.run_apply", new_callable=AsyncMock) as mock_run:
        await _run_apply(job_id, device_id)
        mock_run.assert_called_once_with(job_id, device_id, reg=None)


# ── _run_provision ──────────────────────────────────────────────────────────────


async def test_run_provision_marks_failed_even_when_session_poisoned(adapter_client):
    """Same poisoned-session guard for _run_provision (s3-5). provision_nso_device takes the
    runner's db, so a poisoning stub leaves the session needs-rollback; the runner must
    rollback before committing the failed status or the provision job hangs 'running'."""
    async with session() as db:
        j = Job(
            provision_attempt_id=uuid.uuid4(),
            job_type=JobType.provision,
            device_id=None,
            status=JobStatus.running,
            coalescible=False,
            run_attempt=1,
            context={
                "address": "198.18.0.1",
                "ned_id": "cisco-ios-cli-6.114:cisco-ios-cli-6.114",
                "authgroup": "placeholder-authgroup",
                "nso_instance": "nso-dev",
                "device_name": "prov-poison",
            },
        )
        db.add(j)
        await db.commit()
        await db.refresh(j)
        job_id = j.id

    poisoned = []

    async def poison_provision(db, **params):
        poisoned.append(job_id)
        db.add(Job(id=job_id, job_type=JobType.provision, status=JobStatus.queued, coalescible=False))
        await db.flush()  # duplicate PK → session poisoned

    with patch("nso_adapter.core.onboarding.provision_nso_device", poison_provision):
        await _run_provision(job_id, None, ClaimRegistration())

    assert poisoned == [job_id], "the runner never reached the provision, so the test proves nothing"
    async with session() as db:
        assert (await db.get(Job, job_id)).status == JobStatus.failed


class _FakeNb:
    """Real-shape async fake of the NetBox client — records provision-complete callbacks."""

    def __init__(self):
        self.calls = []

    async def notify_provision_complete(self, evidence):
        self.calls.append(evidence)


async def _queue_provision_job(device_name: str, *, provision_attempt_id: uuid.UUID | None = None) -> int:
    """A provision job as the CLAIMLESS worker head leaves it: started, at attempt 1."""
    async with session() as db:
        j = Job(
            provision_attempt_id=provision_attempt_id or uuid.uuid4(),
            job_type=JobType.provision,
            device_id=None,
            status=JobStatus.running,
            coalescible=False,
            run_attempt=1,
            context={
                "address": "198.18.0.1",
                "ned_id": "cisco-ios-cli-6.114:cisco-ios-cli-6.114",
                "authgroup": "placeholder-authgroup",
                "nso_instance": "nso-dev",
                "device_name": device_name,
            },
        )
        db.add(j)
        await db.commit()
        await db.refresh(j)
    return j.id


async def test_run_provision_notifies_plugin_on_success(adapter_client):
    """A successful provision posts the attempt's success evidence to the plugin callback."""
    attempt = uuid.uuid4()
    job_id = await _queue_provision_job("prov-notify-ok", provision_attempt_id=attempt)
    fake = _FakeNb()

    async def ok_provision(db, **params):
        return {"ok": True, "steps": [{"step": "create", "status": "ok"}], "device_id": None}

    with (
        patch("nso_adapter.core.onboarding.provision_nso_device", ok_provision),
        patch("nso_adapter.core.importer.get_netbox_client", lambda: fake),
    ):
        await _run_provision(job_id, None, ClaimRegistration())

    async with session() as db:
        assert (await db.get(Job, job_id)).status == JobStatus.succeeded
    assert fake.calls == [
        {
            "provision_attempt_id": str(attempt),
            "status": "succeeded",
            "job_id": job_id,
            "result": {"ok": True, "device_id": None, "steps": [{"step": "create", "status": "ok"}]},
            "error": None,
        }
    ]


async def test_run_provision_notifies_plugin_on_failure(adapter_client):
    """Even when provisioning fails, the runner still fires the callback so the plugin marks it failed."""
    attempt = uuid.uuid4()
    job_id = await _queue_provision_job("prov-notify-fail", provision_attempt_id=attempt)
    fake = _FakeNb()

    async def boom_provision(db, **params):
        raise RuntimeError("nso unreachable")

    with (
        patch("nso_adapter.core.onboarding.provision_nso_device", boom_provision),
        patch("nso_adapter.core.importer.get_netbox_client", lambda: fake),
    ):
        await _run_provision(job_id, None, ClaimRegistration())

    async with session() as db:
        job = await db.get(Job, job_id)
    assert job.status == JobStatus.failed
    [evidence] = fake.calls
    assert (evidence["provision_attempt_id"], evidence["status"], evidence["job_id"]) == (
        str(attempt),
        "failed",
        job_id,
    )
    assert evidence["result"] is None and evidence["error"] == job.error


async def test_run_provision_without_an_attempt_fails_and_posts_no_callback(adapter_client):
    """A provision job with no attempt id cannot fence its mapping, and the plugin cannot correlate it."""
    job_id = await _queue_provision_job("prov-notify-legacy")
    async with session() as db:
        await db.execute(sa_update(Job).where(Job.id == job_id).values(provision_attempt_id=None))
        await db.commit()
    fake = _FakeNb()
    provisioned = []

    async def ok_provision(db, **params):
        provisioned.append(params)
        return {"ok": True, "steps": [], "device_id": None}

    with (
        patch("nso_adapter.core.onboarding.provision_nso_device", ok_provision),
        patch("nso_adapter.core.importer.get_netbox_client", lambda: fake),
    ):
        await _run_provision(job_id, None, ClaimRegistration())

    async with session() as db:
        assert (await db.get(Job, job_id)).status == JobStatus.failed
    assert provisioned == []
    assert fake.calls == []


class _EchoingNb:
    """A NetBox client whose callbacks fail with the protected text in the message."""

    def __init__(self, secret: str):
        self.secret = secret

    async def notify_provision_complete(self, evidence):
        raise RuntimeError(f"callback refused: {self.secret}")

    async def notify_sync_complete(self, netbox_device_id):
        raise RuntimeError(f"callback refused: {self.secret}")


async def test_run_provision_failure_logs_only_the_classification(adapter_client):
    """Neither the provision failure nor the failed callback logs exception text."""
    job_id = await _queue_provision_job("prov-log-fail")

    async def boom_provision(db, **params):
        raise RuntimeError("Bearer provision-secret")

    with (
        patch("nso_adapter.core.onboarding.provision_nso_device", boom_provision),
        patch("nso_adapter.core.importer.get_netbox_client", lambda: _EchoingNb("provision-secret")),
        capture_logs() as records,
    ):
        await _run_provision(job_id, None, ClaimRegistration())

    async with session() as db:
        assert (await db.get(Job, job_id)).status == JobStatus.failed
    _assert_logs_classify_only(records, "provision-secret", "job.provision.failed")
    _assert_logs_classify_only(records, "provision-secret", "netbox.provision_complete_notify_failed")


async def test_run_provision_device_busy_logs_only_the_classification(adapter_client):
    """A busy-claim refusal logs its type, never the refusal's text."""
    from nso_adapter.core.claim import ClaimUnavailableError

    job_id = await _queue_provision_job("prov-log-busy")

    async def busy_provision(db, **params):
        raise ClaimUnavailableError("claim held for busy-secret")

    with (
        patch("nso_adapter.core.onboarding.provision_nso_device", busy_provision),
        patch("nso_adapter.core.importer.get_netbox_client", lambda: None),
        capture_logs() as records,
    ):
        await _run_provision(job_id, None, ClaimRegistration())

    async with session() as db:
        job = await db.get(Job, job_id)
        assert job.status == JobStatus.failed
        assert job.error["code"] == "device_busy"
    assert_records_free_of(records, ["busy-secret"])
    assert [r["error"] for r in records if r["event"] == "job.provision.device_busy"] == ["ClaimUnavailableError"]


async def test_run_sync_from_nso_notify_failure_logs_only_the_classification(adapter_client):
    """A failed sync-complete callback logs its type, never the callback's error text."""
    from nso_adapter.core import importer as imp
    from nso_adapter.core.jobs import _run_sync_from_nso
    from nso_adapter.nso.client import NsoClient as _NsoClient

    device_id = await _seed_device("sfn-rtr-log", 93)
    job_id = await _seed_job(device_id, JobStatus.running)
    imp._nso_clients["nso-dev"] = AsyncMock(spec=_NsoClient)
    imp._netbox_client = _EchoingNb("notify-secret")

    with (
        patch(
            "nso_adapter.core.importer.refresh_all_surfaces_for_device",
            new_callable=AsyncMock,
            return_value=([], None),
        ),
        capture_logs() as records,
    ):
        await _run_sync_from_nso(job_id, device_id)

    async with session() as db:
        assert (await db.get(Job, job_id)).status == JobStatus.succeeded
    _assert_logs_classify_only(records, "notify-secret", "netbox.sync_complete_notify_failed")
