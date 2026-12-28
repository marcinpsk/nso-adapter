# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""#1973: a stored attempt that this release cannot read ends alone; every recovery loop goes on."""

import copy
import functools
import json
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
from nso_adapter.nso.execution_contract import validate_result
from nso_adapter.store import execution_attempt_store
from nso_adapter.store.execution_attempt_store import dispose_execution_attempt
from nso_adapter.store.json_codec import MAX_STORED_JSON_DEPTH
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

CHECKPOINTS = {
    "checkpoint_list": [],
    "checkpoint_text": "refused",
    "checkpoint_null": None,
    "checkpoint_empty": {},
    "checkpoint_retired_kind": {"kind": "retired"},
}
GONE = object()


def _put(value, *path):
    """Return a change that stores *value* at *path*, or removes that member."""

    def change(stored):
        if not path:
            return value
        changed = copy.deepcopy(stored)
        target = changed
        for step in path[:-1]:
            target = target[step]
        if value is GONE:
            del target[path[-1]]
        else:
            target[path[-1]] = value
        return changed

    return change


def _all(*changes):
    def change(stored):
        for each in changes:
            stored = each(stored)
        return stored

    return change


#: Every column of an attempt, its generation and its projection that names the stream.
STREAM_COLUMNS = (
    (
        "stream_revisions",
        "generation_authorities",
        "logical_membership",
        "attempted_carriers",
        "safe_origins",
        "prior_bookkeeping",
    ),
    ("stream_revisions", "source_push_seq"),
    ("stream",),
)


def _of_a_retired_stream(stored):
    return json.loads(json.dumps(stored).replace('"interface_config"', '"retired_stream"'))


#: One child table that the fence of an interface row never has, under a column that is gone.
RETIRED_PARENT = [{"table": "bgp_peer_af_intent", "parent_column": "retired", "rows": []}]
#: A list that the store keeps as text, because it is nested deeper than the safe depth.
TOO_DEEP = functools.reduce(lambda inner, _level: [inner], range(MAX_STORED_JSON_DEPTH + 1), [])
#: The columns of an attempt that an earlier release, or a defect, left in another shape.
ATTEMPTS = {
    "membership_without_row": {"logical_membership": _put(GONE, 0, "row")},
    "membership_with_a_retired_member": {"logical_membership": _put(1, 0, "retired")},
    "membership_with_a_number_as_text": {"logical_membership": _put("7", 0, "frozen_revision")},
    "membership_with_a_text_for_a_time": {"logical_membership": _put("yesterday", 0, "acceptance_identity")},
    "membership_with_a_time_without_a_zone": {
        "logical_membership": _put("2026-08-02T00:00:00", 0, "acceptance_identity")
    },
    "membership_with_another_time_form": {
        "logical_membership": _put("2026-08-02T00:00:00Z", 0, "sources", 0, "accepted_at")
    },
    "membership_of_a_retired_stream": {
        "logical_membership": _all(_put("retired", 0, "stream"), _put("retired", 0, "carrier", "stream"))
    },
    "membership_of_another_generation_revision": {
        "logical_membership": _all(_put(8, 0, "frozen_revision"), _put(8, 0, "carrier", "frozen_revision")),
        "attempted_carriers": _put(8, 0, "frozen_revision"),
    },
    "membership_twice": {"logical_membership": lambda records: records * 2},
    "carriers_without_row": {"attempted_carriers": _put(GONE, 0, "row")},
    "origins_without_row": {"safe_origins": _put(GONE, 0, "row")},
    "origins_not_a_list": {"safe_origins": _put({})},
    "origins_of_another_source": {"safe_origins": _put("b" * 64, 0, "logical_rows", 0, "carrier_content_identity")},
    "bookkeeping_of_a_retired_table": {"prior_bookkeeping": _put("retired_intent", 0, "fence", "table")},
    "bookkeeping_of_a_retired_column": {
        "prior_bookkeeping": _put(["retired"], 0, "fence", "interface_context", "columns")
    },
    "bookkeeping_of_a_retired_parent": {"prior_bookkeeping": _put(RETIRED_PARENT, 0, "fence", "children")},
    "bookkeeping_of_a_retired_state": {"prior_bookkeeping": _put("retired", 0, "attribute", "prior_sync_state")},
    "bookkeeping_without_fence": {"prior_bookkeeping": _put(GONE, 0, "fence")},
    "bookkeeping_too_deep": {"prior_bookkeeping": _put(TOO_DEEP)},
    "carriers_too_deep": {"attempted_carriers": _put(TOO_DEEP)},
    "classification_too_deep": {"response_classification": _put({"commit": TOO_DEEP})},
    "membership_too_deep": {"logical_membership": _put(TOO_DEEP)},
    "origins_too_deep": {"safe_origins": _put(TOO_DEEP)},
}
#: The document of a generation: the realistic case is a column that a migration removed.
ROUTES = ("static_route", "static_route_intent")
DOCUMENTS = {
    "document_too_deep": _put(TOO_DEEP),
    "document_null": _put(None),
    "document_section_list": _put(["retired"], "static_route"),
    "document_section_text": _put("retired", "static_route"),
    "document_table_null": _put(None, *ROUTES),
    "document_table_object": _put({}, *ROUTES),
    "document_row_text": _put("retired", *ROUTES, 0),
    "document_row_id_list": _put([1], *ROUTES, 0, "id"),
    "document_dialect_list": _put([], "static_route", "_execution", "context", "dialect"),
    "document_dialect_retired": _put("retired", "static_route", "_execution", "context", "dialect"),
    "document_column_retired": _put(1, *ROUTES, 0, "retired_column"),
    "document_time_unreadable": _put("yesterday", *ROUTES, 0, "accepted_at"),
    "document_table_of_another_section": _put([{"id": 1, "asn": "retired"}], "static_route", "bgp_router_intent"),
}
PARTS = (*CHECKPOINTS, *ATTEMPTS, "membership_and_generation_of_a_retired_stream", *DOCUMENTS)


async def _rewrite(db, record, changes):
    """Store another shape in columns that the present writers and triggers keep immutable."""
    table = record.__tablename__
    await db.execute(sa.text(f"ALTER TABLE {table} DISABLE TRIGGER USER"))
    values = {column: change(getattr(record, column)) for column, change in changes.items()}
    await db.execute(sa.update(type(record)).where(type(record).id == record.id).values(**values))
    await db.execute(sa.text(f"ALTER TABLE {table} ENABLE TRIGGER USER"))
    await db.commit()
    await db.refresh(record)


async def _unreadable(db, part):
    """Leave one interrupted attempt behind whose *part* this release cannot read."""
    if part in DOCUMENTS:
        _device, job, generation, token, *_rest, attempt, _client, _transport = await disposition._route_baseline(
            db, acknowledge=False
        )
        await _rewrite(db, generation, {"document": DOCUMENTS[part]})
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
        attempt = await _checkpoint(db, seeded, "earlier_text", "commit")
        if part in ATTEMPTS:
            await _rewrite(db, attempt, ATTEMPTS[part])
        else:
            projection = await db.scalar(sa.select(DeviceProjectionStream))
            for record, columns in zip((attempt, generation, projection), STREAM_COLUMNS, strict=True):
                await _rewrite(db, record, dict.fromkeys(columns, _of_a_retired_stream))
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
    if part in DOCUMENTS:
        assert "static_route_results" not in broken.job.result
    else:
        await db_session.refresh(broken.row)
        await db_session.refresh(broken.state)
        restored = SyncState.deploying if part.startswith("bookkeeping") else SyncState.in_sync
        assert broken.state.sync_state == restored
        assert (broken.row.last_apply_at, broken.row.last_apply_error) == (APPLIED, {"code": "prior"})
    logged = [record for record in debug_logs if record["event"] == "execution.stored_evidence_unreadable"]
    assert [(record["attempt_id"], record["job_id"]) for record in logged] == [(broken.attempt.id, broken.job.id)]


@pytest.mark.parametrize("stored", [TOO_DEEP, None], ids=["too_deep", "null"])
@pytest.mark.parametrize("column", ["stream_revisions", "source_push_seq"])
@pytest.mark.parametrize("lane", ["orphan_scan", "claim_revoke", "periodic_tick", "startup"])
async def test_an_unreadable_generation_authority_holds_only_its_own_device(db_session, lane, column, stored):
    """The authority is the proof of ownership, so the attempt is not settled without it."""
    seeded = await _seed(db_session, attribute=True)
    attempt = await _checkpoint(db_session, seeded, "earlier_text", "commit")
    await _rewrite(db_session, seeded[1], {column: _put(sa.JSON.NULL if stored is None else stored)})
    healthy = await _healthy_job(db_session)
    await _expire(db_session, claimless=lane == "orphan_scan")

    await _run(lane)

    for record in (*seeded[:2], attempt, healthy):
        await db_session.refresh(record)
    assert healthy.status == JobStatus.queued, "one unreadable attempt must not hold the next device"
    assert (seeded[0].status, seeded[1].status) == (JobStatus.failed, GenerationStatus.outcome_unknown)
    assert attempt.phase == "response_recorded" and list(await db_session.scalars(sa.select(RowOutcome))) == []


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
@pytest.mark.parametrize(
    ("checkpoint", "defect"),
    [
        pytest.param([], ".commit: dict_type", id="list"),
        pytest.param("refused", ".commit: dict_type", id="text"),
        pytest.param(None, ".commit: dict_type", id="null"),
        pytest.param(TOO_DEEP, ": not a readable object", id="too_deep"),
        pytest.param({"kind": "retired"}, ".commit.kind: literal_error", id="retired_kind"),
    ],
)
async def test_an_unreadable_checkpoint_blocks_only_its_own_removal(
    adapter_client, db_session, debug_logs, lane, checkpoint, defect
):
    """The sweep reads the checkpoints of earlier removals, also of attempts that are terminal."""
    held, free = [await seed_device(nso_device_name=f"placeholder-{name}", netbox_device_id=None) for name in "ab"]
    tombstone = await _seed_tombstone(held, route_id=7)
    await _seed_tombstone(free, route_id=8)
    attempt = _terminal_removal(held, tombstone, {"commit": checkpoint}, await _generation(db_session, held))
    db_session.add(attempt)
    await db_session.commit()

    await _run(lane)

    assert await _removal_jobs(held) == [], "an unreadable response is not a proof that the removal did not run"
    assert len(await _removal_jobs(free)) == 1
    logged = [record for record in debug_logs if record["event"] == "execution.removal_checkpoint_unreadable"]
    assert logged == [
        {
            "event": "execution.removal_checkpoint_unreadable",
            "log_level": "error",
            "attempt_id": attempt.id,
            "device_id": held,
            "tombstone_id": tombstone,
            "defect": f"response_classification{defect}",
        }
    ]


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


TOMBSTONES = "static_route_tombstone"


@pytest.mark.parametrize("lane", ["periodic_tick", "startup"])
@pytest.mark.parametrize(
    "change",
    [
        pytest.param(_put(1, TOMBSTONES, 0, "retired_column"), id="retired_column"),
        pytest.param(_put(None, TOMBSTONES), id="table_null"),
        pytest.param(_put({}, TOMBSTONES), id="table_object"),
        pytest.param(_put("retired", TOMBSTONES, 0), id="row_text"),
        pytest.param(_put(GONE, "_execution"), id="no_execution"),
        pytest.param(_put([], "_execution", "proof"), id="proof_list"),
        pytest.param(_put({"interfaces": ["retired"]}, "_execution", "proof"), id="proof_interfaces_list"),
        pytest.param(_put({"interfaces": {"1": "retired"}}, "_execution", "proof"), id="proof_interface_text"),
        pytest.param(_put({}, "_execution", "operation"), id="operation_plane"),
        pytest.param(_put(["retired"]), id="fragment_list"),
        pytest.param(_put(TOO_DEEP), id="fragment_too_deep"),
        pytest.param(_put([{"id": 1, "asn": "retired"}], "bgp_router_intent"), id="table_of_another_section"),
    ],
)
async def test_an_unreadable_authorized_document_holds_only_its_own_sweep(
    adapter_client, db_session, debug_logs, lane, change
):
    held, free = [await seed_device(nso_device_name=f"placeholder-{name}", netbox_device_id=None) for name in "ab"]
    await _seed_tombstone(held, route_id=7)
    await _seed_tombstone(free, route_id=8)
    stream = await db_session.scalar(
        sa.select(DeviceProjectionStream).where(
            DeviceProjectionStream.device_id == held, DeviceProjectionStream.stream == "static_route"
        )
    )
    stream.authorized_document = change(stream.authorized_document)
    await db_session.commit()

    await _run(lane)

    assert await _removal_jobs(held) == []
    assert len(await _removal_jobs(free)) == 1
    logged = [record for record in debug_logs if record["event"] == "tombstone_sweep.stored_document_unreadable"]
    assert [record["device_id"] for record in logged] == [held]


@pytest.mark.parametrize("lane", ["orphan_scan", "claim_revoke", "periodic_tick", "startup"])
async def test_an_attribute_snapshot_of_a_row_without_attributes_ends_only_its_own_attempt(db_session, lane):
    """Only an interface row has attribute state, so a VLAN snapshot that names one is unreadable."""
    seeded = await _seed(db_session)
    job, generation, row = seeded[:3]
    await create_counter(db_session, job.device_id)
    attempt = await _prepare(db_session, seeded)
    attribute = {"id": 1, "prior_sync_state": "in_sync", "expected": {}}
    await _rewrite(db_session, attempt, {"prior_bookkeeping": _put(attribute, 0, "attribute")})
    healthy = await _healthy_job(db_session)
    await _expire(db_session, claimless=lane == "orphan_scan")

    await _run(lane)

    for record in (job, generation, attempt, healthy, row):
        await db_session.refresh(record)
    assert healthy.status == JobStatus.queued, "one unreadable attempt must not hold the next device"
    assert (job.status, job.error["message"]) == (JobStatus.failed, "The stored execution evidence is unreadable")
    assert generation.status == GenerationStatus.outcome_unknown and attempt.phase == "terminal"
    assert (row.last_apply_at, row.last_apply_error) == (APPLIED, {"code": "prior"})


@pytest.mark.parametrize("stored", [[], "refused", 1, sa.JSON.NULL], ids=["list", "text", "number", "null"])
async def test_the_database_refuses_a_classification_that_is_not_an_object(db_session, stored):
    """No reader and no trigger can settle such an attempt, so it must never be stored."""
    attempt = await _prepare(db_session, await _seed(db_session, attribute=True))

    with pytest.raises(sa.exc.IntegrityError, match="ck_execution_attempt_response_classification"):
        await _rewrite(db_session, attempt, {"response_classification": _put(stored)})


async def test_a_snapshot_is_not_restored_when_the_readable_membership_is_empty(db_session):
    """An empty membership is readable: it covers no row, unlike a membership that cannot be read."""
    seeded = await _seed(db_session, attribute=True)
    job, state = seeded[0], seeded[3]
    await create_counter(db_session, job.device_id)
    attempt = await _prepare(db_session, seeded)
    changes = {"logical_membership": [], "attempted_carriers": [], "response_classification": {"commit": []}}
    await _rewrite(db_session, attempt, {column: _put(value) for column, value in changes.items()})
    await _expire(db_session)

    await revoke_stale_claims()

    for record in (job, attempt, state):
        await db_session.refresh(record)
    assert (job.status, job.error["code"], attempt.phase) == (JobStatus.failed, "attribution_failed", "terminal")
    assert state.sync_state == SyncState.deploying


@pytest.mark.parametrize(("classification", "code"), [({}, "unavailable"), ({"commit": []}, "attribution_failed")])
async def test_a_snapshot_of_a_row_outside_the_membership_is_not_restored(db_session, classification, code):
    """The snapshot is readable, but no outcome says that its row was not applied."""
    seeded = await _seed(db_session, attribute=True)
    job, state = seeded[0], seeded[3]
    await create_counter(db_session, job.device_id)
    attempt = await _prepare(db_session, seeded)
    await _rewrite(db_session, attempt, {"prior_bookkeeping": _put("Ethernet2", 0, "contributors", 0, "row", "key")})
    await _rewrite(db_session, attempt, {"response_classification": _put(classification)})
    await _expire(db_session)

    await revoke_stale_claims()

    for record in (job, attempt, state):
        await db_session.refresh(record)
    assert (job.status, job.error["code"], attempt.phase) == (JobStatus.failed, code, "terminal")
    assert [outcome.disposition for outcome in await db_session.scalars(sa.select(RowOutcome))] == ["unavailable"]
    assert state.sync_state == SyncState.deploying


@pytest.mark.parametrize("history", [[{"family": "static-route"}], TOO_DEEP], ids=["shape", "too_deep"])
async def test_an_unreadable_origin_history_does_not_stop_the_next_apply(db_session, debug_logs, history):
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
        "origin_history": history,
    }
    attempt.response_phase, attempt.phase, attempt.commit_acknowledged = "commit", "response_recorded", True
    assert await dispose_execution_attempt(db_session, attempt.job_id, 1, token, "cancelled") == "settled"
    await db_session.commit()
    await db_session.refresh(attempt)
    bound = dict(encoded.origins.bindings)

    await execution_attempt_store.bind_historical_origins(db_session, device.id, encoded.origins, generation)

    assert encoded.origins.bindings == bound
    logged = [record for record in debug_logs if record["event"] == "execution.origin_history_unreadable"]
    assert [(record["attempt_id"], record["device_id"]) for record in logged] == [(attempt.id, device.id)]
