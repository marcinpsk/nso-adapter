# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""#1973: a stored attempt that this release cannot read ends alone; every recovery loop goes on."""

import copy
from contextlib import contextmanager
from datetime import timedelta
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine

from nso_adapter.core import scheduler, worker
from nso_adapter.core.claim import (
    CLAIM_STALE_AFTER,
    ClaimOutcome,
    ClaimRegistration,
    mark_failed_and_release,
    revoke_stale_claims,
)
from nso_adapter.core.projection import hydrate_section
from nso_adapter.nso.execution_contract import validate_result
from nso_adapter.store import execution_attempt_store, execution_bookkeeping
from nso_adapter.store.execution_attempt_store import dispose_execution_attempt
from nso_adapter.store.models import (
    DeploymentGeneration,
    DeviceClaim,
    DeviceProjectionStream,
    GenerationStatus,
    JobStatus,
    RowOutcome,
    SyncState,
)
from tests.conftest import seed_device
from tests.core.test_tombstone_sweep import _removal_jobs, _seed_tombstone
from tests.store import test_execution_disposition as disposition
from tests.store.test_execution_attempts import APPLIED, _prepare, _seed
from tests.store.test_stored_refusals import _checkpoint, _healthy_job, create_counter

pytestmark = pytest.mark.anyio

CHECKPOINTS = {"checkpoint_list": [], "checkpoint_text": "refused", "checkpoint_null": None, "checkpoint_empty": {}}
#: The writer that an earlier release replaced, and the shape that it wrote.
WRITERS = {
    "membership_without_row": ("logical_record", lambda record: _without(record, "row")),
    "membership_with_a_retired_member": ("logical_record", lambda record: {**record, "retired": 1}),
    "membership_of_a_retired_stream": ("logical_record", lambda record: _of_stream(record, "retired_stream")),
    "carriers_without_row": ("_carrier_records", lambda records: [_without(record, "row") for record in records]),
    "origins_without_row": ("origin_records", lambda records: [_without(record, "row") for record in records]),
    "origins_not_a_list": ("origin_records", lambda _records: {}),
    "bookkeeping_of_a_retired_table": ("snapshot_bookkeeping", lambda records: _of_table(records, "retired_intent")),
    "bookkeeping_of_a_retired_column": ("snapshot_bookkeeping", lambda records: _of_column(records, "retired")),
    "bookkeeping_without_fence": ("snapshot_bookkeeping", lambda records: [_without(r, "fence") for r in records]),
}
PARTS = (*CHECKPOINTS, *WRITERS, "document_with_a_retired_column")


def _without(record, member):
    return {key: value for key, value in record.items() if key != member}


def _of_stream(record, stream):
    return {**record, "stream": stream, "carrier": {**record["carrier"], "stream": stream}}


def _of_table(records, table):
    return [{**record, "fence": {**record["fence"], "table": table}} for record in records]


def _of_column(records, column):
    changed = copy.deepcopy(records)
    for record in changed:
        record["fence"]["interface_context"]["columns"].append(column)
    return changed


@contextmanager
def _earlier_writer(part):
    """Let one writer of the preparation store the shape of an earlier release."""
    name, change = WRITERS[part]
    present = getattr(execution_attempt_store, name)

    async def snapshot(*args):
        return change(await present(*args))

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            execution_attempt_store,
            name,
            snapshot if name == "snapshot_bookkeeping" else lambda value: change(present(value)),
        )
        yield


@contextmanager
def _earlier_schema():
    """Freeze a document under a schema whose static-route table still has one more column."""

    def hydrate(document, section):
        known = copy.deepcopy(document)
        for row in known[section]["static_route_intent"]:
            del row["retired_column"]
        return hydrate_section(known, section)

    present = disposition._row_dict
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(disposition, "_row_dict", lambda row: {**present(row), "retired_column": 1})
        patch.setattr(execution_bookkeeping, "hydrate_section", hydrate)
        patch.setattr("nso_adapter.core.projection.hydrate_section", hydrate)
        yield


async def _unreadable(db, part):
    """Leave one interrupted attempt behind whose *part* this release cannot read."""
    if part == "document_with_a_retired_column":
        with _earlier_schema():
            _device, job, generation, token, *_rest, attempt, _client, _transport = await disposition._route_baseline(
                db, acknowledge=False
            )
        return SimpleNamespace(job=job, generation=generation, attempt=attempt, token=token, row=None, state=None)
    seeded = await _seed(db, attribute=True)
    job, generation, row, state, token, _origins, _logical = seeded
    if part in CHECKPOINTS:
        await create_counter(db, job.device_id)
        attempt = await _prepare(db, seeded)
        attempt.response_classification = {"commit": CHECKPOINTS[part]}
        attempt.response_phase, attempt.phase = "commit", "response_recorded"
        await db.commit()
    else:
        with _earlier_writer(part):
            attempt = await _checkpoint(db, seeded, "earlier_text", "commit")
    return SimpleNamespace(job=job, generation=generation, attempt=attempt, token=token, row=row, state=state)


async def _expire(db, *, claimless=False):
    if claimless:
        await db.execute(sa.delete(DeviceClaim))
    else:
        old = sa.func.now() - timedelta(seconds=CLAIM_STALE_AFTER + 60)
        await db.execute(sa.update(DeviceClaim).values(heartbeat_at=old))
    await db.commit()


async def _run(lane):
    """Run one recovery loop as production starts it, without a worker that drains jobs."""
    if lane == "orphan_scan":
        await worker.requeue_orphaned_jobs()
    elif lane == "claim_revoke":
        await revoke_stale_claims()
    elif lane == "periodic_tick":
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(worker, "ensure_workers", lambda: None)
            await scheduler._scheduled_orphan_reap()
    else:
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(worker, "_worker_loop", _idle)
            await worker.start_workers()
            assert len(worker._workers) == 1, "the adapter must start"
            await worker.stop_workers()


async def _idle(_worker_id, stop):
    await stop.wait()


@pytest.mark.parametrize("part", PARTS)
@pytest.mark.parametrize("lane", ["orphan_scan", "claim_revoke", "periodic_tick", "startup"])
async def test_an_unreadable_part_ends_only_its_own_attempt(db_session, debug_logs, lane, part):
    broken = await _unreadable(db_session, part)
    healthy = await _healthy_job(db_session)
    await _expire(db_session, claimless=lane == "orphan_scan")

    await _run(lane)

    for record in (broken.job, broken.generation, broken.attempt, healthy):
        await db_session.refresh(record)
    assert healthy.status == JobStatus.queued, "one unreadable attempt must not hold the next device"
    assert broken.job.status == JobStatus.failed
    assert broken.job.error == {
        "code": "attribution_failed",
        "message": "The stored execution evidence is unreadable",
        "detail": {},
    }
    assert broken.generation.status == GenerationStatus.outcome_unknown and broken.attempt.phase == "terminal"
    assert validate_result(broken.job.result)["refusals"] == []
    assert await db_session.scalar(sa.select(sa.func.count()).select_from(DeviceClaim)) == 0
    outcomes = list(await db_session.scalars(sa.select(RowOutcome)))
    expected = [] if part.startswith(("membership", "carriers")) else [("unavailable", [])]
    assert [(outcome.disposition, outcome.refusals) for outcome in outcomes] == expected
    assert [row["disposition"] for row in broken.job.result["row_outcomes"]] == [state for state, _causes in expected]
    if part == "document_with_a_retired_column":
        assert "static_route_results" not in broken.job.result
    else:
        await db_session.refresh(broken.row)
        await db_session.refresh(broken.state)
        restored = SyncState.deploying if part.startswith("bookkeeping") else SyncState.in_sync
        assert broken.state.sync_state == restored
        assert (broken.row.last_apply_at, broken.row.last_apply_error) == (APPLIED, {"code": "prior"})
    logged = [record for record in debug_logs if record["event"] == "execution.stored_evidence_unreadable"]
    assert [(record["attempt_id"], record["job_id"]) for record in logged] == [(broken.attempt.id, broken.job.id)]


@contextmanager
def _ownership_writes():
    """Record the order of the terminal job write, the claim release and the commit."""
    seen = []

    def write(_conn, _cursor, statement, parameters, _context, _executemany):
        text = statement.lower()
        if text.startswith("update jobs") and "status=" in text.replace(" ", "") and "failed" in str(parameters):
            seen.append("job failed")
        elif text.startswith("update deployment_generation") and "outcome_unknown" in str(parameters):
            seen.append("generation blocked")
        elif text.startswith("delete from device_claim"):
            seen.append("claim released")

    def commit(_conn):
        if seen:
            seen.append("commit")

    sa.event.listen(Engine, "before_cursor_execute", write)
    sa.event.listen(Engine, "commit", commit)
    try:
        yield seen
    finally:
        sa.event.remove(Engine, "before_cursor_execute", write)
        sa.event.remove(Engine, "commit", commit)


@pytest.mark.parametrize("part", ["retired_id", *PARTS])
@pytest.mark.parametrize("owner", ["claim_revoke", "runner"])
async def test_an_unreadable_attempt_keeps_its_claim_until_it_is_settled(db_session, owner, part):
    """The refusal case and every other part release the claim in the settlement transaction, not before it."""
    if part == "retired_id":
        seeded = await _seed(db_session, attribute=True)
        attempt = await _checkpoint(db_session, seeded, part, "commit")
        broken = SimpleNamespace(job=seeded[0], token=seeded[4], attempt=attempt)
    else:
        broken = await _unreadable(db_session, part)

    if owner == "claim_revoke":
        assert await revoke_stale_claims() == [], "a live claim keeps its unreadable attempt"
        await db_session.refresh(broken.job)
        assert broken.job.status == JobStatus.running
        await _expire(db_session)
        with _ownership_writes() as seen:
            await revoke_stale_claims()
    else:
        registration = ClaimRegistration(broken.job.device_id, broken.token, 1)
        with _ownership_writes() as seen:
            outcome = await mark_failed_and_release(broken.job.id, "internal", "The run failed", registration)
        assert outcome is ClaimOutcome.COMMIT_ACKNOWLEDGED

    assert seen == ["job failed", "generation blocked", "claim released", "commit"]


@pytest.mark.parametrize("lane", ["periodic_tick", "startup"])
@pytest.mark.parametrize("checkpoint", [[], "refused", None])
async def test_an_unreadable_checkpoint_blocks_only_its_own_removal(adapter_client, db_session, lane, checkpoint):
    """The sweep reads the checkpoints of earlier removals, also of attempts that are terminal."""
    held, free = [await seed_device(nso_device_name=f"placeholder-{name}", netbox_device_id=None) for name in "ab"]
    tombstone = await _seed_tombstone(held, route_id=7)
    await _seed_tombstone(free, route_id=8)
    db_session.add(_terminal_removal(held, tombstone, {"commit": checkpoint}, await _generation(db_session, held)))
    await db_session.commit()

    await _run(lane)

    assert await _removal_jobs(held) == [], "an unreadable response is not a proof that the removal did not run"
    assert len(await _removal_jobs(free)) == 1


async def _generation(db, device_id):
    generation = DeploymentGeneration(
        device_id=device_id,
        seq=1,
        mode="networked",
        status=GenerationStatus.settled,
        document={},
        digest="a" * 64,
        stream_revisions={},
        source_push_seq={},
    )
    db.add(generation)
    await db.flush()
    return generation.id


def _terminal_removal(device_id, tombstone_id, classification, generation_id):
    return execution_attempt_store.ApplyExecutionAttempt(
        device_id=device_id,
        generation_id=generation_id,
        job_id=None,
        job_correlation_id=1,
        run_attempt=1,
        operation_kind="removal",
        document_digest="a" * 64,
        claim_token="placeholder-claim",
        stream_revisions={},
        generation_authorities=[],
        removal_tombstone_ids=[tombstone_id],
        logical_membership=[],
        attempted_carriers=[],
        safe_origins=[],
        prior_bookkeeping=[],
        phase="terminal",
        response_phase="commit",
        response_classification=classification,
    )


@pytest.mark.parametrize("lane", ["periodic_tick", "startup"])
async def test_an_unreadable_authorized_document_holds_only_its_own_sweep(adapter_client, db_session, debug_logs, lane):
    held, free = [await seed_device(nso_device_name=f"placeholder-{name}", netbox_device_id=None) for name in "ab"]
    await _seed_tombstone(held, route_id=7)
    await _seed_tombstone(free, route_id=8)
    stream = await db_session.scalar(
        sa.select(DeviceProjectionStream).where(
            DeviceProjectionStream.device_id == held, DeviceProjectionStream.stream == "static_route"
        )
    )
    document = copy.deepcopy(stream.authorized_document)
    for record in document["static_route_tombstone"]:
        record["retired_column"] = 1
    stream.authorized_document = document
    await db_session.commit()

    await _run(lane)

    assert await _removal_jobs(held) == []
    assert len(await _removal_jobs(free)) == 1
    logged = [record for record in debug_logs if record["event"] == "tombstone_sweep.stored_document_unreadable"]
    assert [record["device_id"] for record in logged] == [held]


async def test_an_unreadable_origin_history_does_not_stop_the_next_apply(db_session, debug_logs):
    """The history only names origins, so its loss is the state of a device without an earlier attempt."""
    (
        device,
        _job,
        generation,
        token,
        encoded,
        _logical,
        attempt,
        _client,
        _transport,
    ) = await disposition._route_baseline(db_session, acknowledge=False)
    attempt.response_classification = {
        "commit": {"kind": "acknowledged"},
        "origin_history": [{"family": "static-route"}],
    }
    attempt.response_phase, attempt.phase, attempt.commit_acknowledged = "commit", "response_recorded", True
    assert await dispose_execution_attempt(db_session, attempt.job_id, 1, token, "cancelled") == "settled"
    await db_session.commit()
    bound = dict(encoded.origins.bindings)

    await execution_attempt_store.bind_historical_origins(db_session, device.id, encoded.origins, generation)

    assert encoded.origins.bindings == bound
    logged = [record for record in debug_logs if record["event"] == "execution.origin_history_unreadable"]
    assert [(record["attempt_id"], record["device_id"]) for record in logged] == [(attempt.id, device.id)]
