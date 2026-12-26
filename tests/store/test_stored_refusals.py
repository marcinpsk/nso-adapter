# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""#1970, #1961: a catalog change must not make stored refusals stop recovery or readers."""

from contextlib import contextmanager
from dataclasses import replace
from uuid import uuid4

import pytest
import sqlalchemy as sa

from nso_adapter.core import worker
from nso_adapter.core.claim import revoke_stale_claims
from nso_adapter.nso import refusal_protocol as protocol
from nso_adapter.nso.refusals import DefiniteRefusal
from nso_adapter.store.device_settle import create_counter
from nso_adapter.store.execution_attempt_store import dispose_execution_attempt, record_classified_response
from nso_adapter.store.execution_evidence import refusals_from_payload
from nso_adapter.store.json_codec import StoredEvidenceError
from nso_adapter.store.models import (
    Device,
    DeviceClaim,
    GenerationStatus,
    Job,
    JobStatus,
    JobType,
    RowOutcome,
    SyncState,
)
from tests.api.evidence import valid_projection
from tests.conftest import AUTH
from tests.store.test_execution_attempts import APPLIED, _prepare, _seed

pytestmark = pytest.mark.anyio

EARLIER_TEXT = "The text of an earlier catalog."
EARLIER_REASON = "unreadable-state"
RETIRED_ID = "interface.retired-cause"


@contextmanager
def earlier_catalog():
    """Give the writers the catalog of an earlier release: one other text and one id that is gone now."""
    present = protocol.MESSAGES["write-blocked"]
    assert (present.reason, present.text) != (EARLIER_REASON, EARLIER_TEXT) and RETIRED_ID not in protocol.MESSAGES
    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(protocol.MESSAGES, present.id, replace(present, reason=EARLIER_REASON, text=EARLIER_TEXT))
        patch.setitem(
            protocol.MESSAGES, RETIRED_ID, protocol.Message(RETIRED_ID, "interface", EARLIER_REASON, "A retired cause.")
        )
        yield


async def _checkpoint(db, seeded, fault, phase):
    """Commit the durable refusal that an interrupted run leaves behind."""
    job, _generation, _row, _state, token, _origins, logical = seeded
    await create_counter(db, job.device_id)
    attempt = await _prepare(db, seeded)
    if phase == "post_commit_verification":
        await record_classified_response(
            db, attempt.id, job.id, 1, token, None, sender_phase="commit", commit_acknowledged=True
        )
    if fault == "malformed":
        attempt.response_classification = {
            **attempt.response_classification,
            phase: {"kind": "refused", "refusals": [{"family": "interface"}]},
        }
        attempt.response_phase, attempt.phase = phase, "response_recorded"
    else:
        with earlier_catalog():
            cause = protocol.refusal("interface", logical.row, RETIRED_ID if fault == "retired_id" else "write-blocked")
            await record_classified_response(
                db, attempt.id, job.id, 1, token, DefiniteRefusal((cause,)), sender_phase=phase
            )
    await db.commit()
    return attempt


async def _recover(db, lane, jobs):
    """Run one recovery pass over *jobs*, none of which has a live owner."""
    if lane == "claimless":
        await db.execute(sa.delete(DeviceClaim))
        await db.commit()
        await worker.requeue_orphaned_jobs()
    else:
        assert {revoked.job_id for revoked in await revoke_stale_claims(cutoff_seconds=0)} == {job.id for job in jobs}


async def _healthy_job(db):
    device = Device(nso_instance="test", nso_device_name="placeholder-healthy-device")
    db.add(device)
    await db.flush()
    job = Job(device_id=device.id, job_type=JobType.sync, status=JobStatus.running, run_attempt=1, coalescible=True)
    db.add(job)
    await db.flush()
    db.add(DeviceClaim(device_id=device.id, job_id=job.id, claim_token=str(uuid4()), purpose="job"))
    await db.commit()
    return job


@pytest.mark.parametrize("phase", ["commit", "post_commit_verification"])
@pytest.mark.parametrize("lane", ["claimless", "expired"])
async def test_recovery_settles_a_refusal_with_an_earlier_text(db_session, lane, phase):
    seeded = await _seed(db_session, attribute=True)
    job, generation, row, state, _token, _origins, logical = seeded
    attempt = await _checkpoint(db_session, seeded, "earlier_text", phase)
    healthy = await _healthy_job(db_session)

    await _recover(db_session, lane, (job, healthy))

    for record in (job, generation, row, state, attempt, healthy):
        await db_session.refresh(record)
    present = protocol.refusal("interface", logical.row, "write-blocked")
    assert healthy.status == JobStatus.queued, "one stale checkpoint must not hold the next device"
    assert job.status == JobStatus.failed and attempt.phase == "terminal"
    assert attempt.response_classification[phase]["refusals"][0]["message"] == EARLIER_TEXT
    outcomes = list(await db_session.scalars(sa.select(RowOutcome)))
    if phase == "commit":
        assert job.error["code"] == "refused" and generation.status == GenerationStatus.failed
        assert [outcome.disposition for outcome in outcomes] == ["refused"]
        shown = [outcomes[0].refusals[0], row.last_apply_error["refusals"][0], job.result["refusals"][0]]
        assert state.sync_state == SyncState.apply_failed
    else:
        assert job.error["code"] == "post_commit_unavailable"
        assert generation.status == GenerationStatus.outcome_unknown
        assert [outcome.disposition for outcome in outcomes] == ["unavailable"]
        shown = job.result["refusals"]
    assert {(cause["reason"], cause["message"]) for cause in shown} == {(present.reason, present.message)}


@pytest.mark.parametrize("phase", ["commit", "post_commit_verification"])
@pytest.mark.parametrize("fault", ["retired_id", "malformed"])
@pytest.mark.parametrize("lane", ["claimless", "expired"])
async def test_recovery_ends_an_unreadable_refusal_and_goes_on(db_session, debug_logs, lane, fault, phase):
    seeded = await _seed(db_session, attribute=True)
    job, generation, row, state, _token, _origins, _logical = seeded
    attempt = await _checkpoint(db_session, seeded, fault, phase)
    recorded = attempt.response_classification[phase]
    healthy = await _healthy_job(db_session)

    await _recover(db_session, lane, (job, healthy))

    for record in (job, generation, row, state, attempt, healthy):
        await db_session.refresh(record)
    assert healthy.status == JobStatus.queued, "one unreadable checkpoint must not hold the next device"
    assert (job.status, job.error["code"]) == (JobStatus.failed, "attribution_failed")
    assert generation.status == GenerationStatus.outcome_unknown and attempt.phase == "terminal"
    assert attempt.response_classification[phase] == recorded, "the recorded evidence is immutable"
    outcomes = list(await db_session.scalars(sa.select(RowOutcome)))
    assert [(outcome.disposition, outcome.refusals) for outcome in outcomes] == [("unavailable", [])]
    assert job.result["refusals"] == []
    assert job.result["commit_acknowledged"] is (phase == "post_commit_verification")
    assert state.sync_state == SyncState.in_sync
    assert (row.last_apply_at, row.last_apply_error) == (APPLIED, {"code": "prior"})
    logged = [record for record in debug_logs if record["event"] == "execution.stored_evidence_unreadable"]
    assert [(record["attempt_id"], record["job_id"]) for record in logged] == [(attempt.id, job.id)]


async def settled_earlier(db, fault):
    """Settle one refused job under the earlier catalog, beside an ordinary job of the same device."""
    seeded = await _seed(db, attribute=True)
    job, token = seeded[0], seeded[4]
    db.add(
        Job(
            device_id=job.device_id,
            job_type=JobType.sync,
            status=JobStatus.succeeded,
            run_attempt=1,
            coalescible=True,
        )
    )
    await _checkpoint(db, seeded, fault, "commit")
    with earlier_catalog():
        assert await dispose_execution_attempt(db, job.id, 1, token, "cancelled") == "settled"
        await db.commit()
    return job, seeded[1]


async def evidence_readers(client, device_id):
    jobs = await client.get("/api/v1/jobs", params={"device_id": device_id}, headers=AUTH)
    deployment = await client.post(
        f"/api/v1/devices/{device_id}/deployment-evidence", json={"apply_attempt_ids": []}, headers=AUTH
    )
    assert jobs.status_code == deployment.status_code == 200, (jobs.text, deployment.text)
    return {item["identity"]["id"]: item for item in jobs.json()}, deployment.json()["head"]


async def test_readers_serve_an_earlier_text_verbatim(adapter_client, db_session):
    """The plugin compares these bytes with its certificate, so a catalog change must not change them."""
    job, generation = await settled_earlier(db_session, "earlier_text")
    with earlier_catalog():
        before = await evidence_readers(adapter_client, job.device_id)
    jobs, head = after = await evidence_readers(adapter_client, job.device_id)
    assert after == before, "a digest or a projection changed with the catalog"
    assert valid_projection(jobs[job.id])["refusals"][0]["message"] == EARLIER_TEXT
    assert valid_projection(head)["generation_id"] == generation.id


@pytest.mark.parametrize("payload", [None, {}, [], "refused", [None], [{"family": "interface"}]])
async def test_a_stored_payload_without_records_is_unreadable(payload):
    with pytest.raises(StoredEvidenceError):
        refusals_from_payload(payload)


async def test_a_new_outcome_takes_only_the_present_text(db_session):
    seeded = await _seed(db_session, attribute=True)
    attempt = await _prepare(db_session, seeded)
    logical = seeded[-1]
    with earlier_catalog():
        cause = protocol.refusal("interface", logical.row, "write-blocked")
    record = {
        "family": cause.family,
        "row": {"subject": cause.row.subject, "key": cause.row.key},
        "field": None,
        "reason": cause.reason,
        "message_id": cause.message_id,
        "message": cause.message,
        "related": None,
    }
    assert refusals_from_payload([record]) == (protocol.refusal("interface", logical.row, "write-blocked"),)
    db_session.add(
        RowOutcome(
            execution_attempt_id=attempt.id,
            stream=logical.stream,
            row_subject=logical.row.subject,
            row_key=logical.row.key,
            source_identity=[],
            logical_identity=logical.public_record(),
            carrier_identity=logical.carrier.public_record(),
            disposition="refused",
            refusals=[record],
        )
    )
    with pytest.raises(ValueError, match="codec catalog"):
        await db_session.flush()
