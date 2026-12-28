# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Execution evidence helpers in a caller-owned transaction.

The caller commits preparation before sending. It commits response checkpoints before
settlement. The terminal writer owns outcomes, restoration, stamps, and lifecycle writes.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, Literal, NamedTuple

import structlog
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nso_adapter.core.projection import (
    hydrate_section,
    section_operation,
    section_registry,
    stream_result_key,
    stream_section,
)
from nso_adapter.nso.origins import (
    AttributedRefusal,
    AttributionFailure,
    LogicalRow,
    OriginIndex,
    content_digest,
    resolve_refusals,
)
from nso_adapter.nso.refusal_protocol import Refusal
from nso_adapter.nso.refusals import DefiniteRefusal, ErrorClassification, OrdinaryRejection, ProtocolFault, Unavailable
from nso_adapter.store.execution_bookkeeping import (
    BookkeepingRecord,
    bookkeeping_from_records,
    restore_bookkeeping,
    snapshot_bookkeeping,
    stamp_refused_bookkeeping,
)
from nso_adapter.store.execution_evidence import (
    CheckpointRecord,
    attributed_catalog_records,
    catalog_records,
    checkpoints_from_record,
    logical_record,
    membership_from_records,
    origin_records,
    origins_from_records,
    refusals_from_payload,
)
from nso_adapter.store.execution_history import (
    automatic_removal_reissue_blocked as automatic_removal_reissue_blocked,
)
from nso_adapter.store.execution_history import (
    bind_historical_origins as bind_historical_origins,
)
from nso_adapter.store.execution_history import (
    record_acknowledged_origins as record_acknowledged_origins,
)
from nso_adapter.store.json_codec import StoredEvidenceError
from nso_adapter.store.models import (
    ApplyExecutionAttempt,
    DeploymentGeneration,
    Device,
    DeviceClaim,
    GenerationStatus,
    Job,
    JobStatus,
    JobType,
    RowOutcome,
    StaticRouteIntent,
    StaticRouteTombstone,
)

logger = structlog.get_logger(__name__)


class AttemptOwnershipLost(RuntimeError):
    """The caller must roll back all staged settlement effects."""


async def _lock_run(
    db: AsyncSession, job_id: int, run_attempt: int, token: str | None, generation_id: int
) -> tuple[Job, list[DeploymentGeneration]]:
    if token is None:
        device_id = await db.scalar(select(Job.device_id).where(Job.id == job_id))
        # The device lock excludes a new claim insertion through its foreign key.
        await db.scalar(select(Device.id).where(Device.id == device_id).with_for_update())
    claim = await db.scalar(
        select(DeviceClaim)
        .where(DeviceClaim.device_id == select(Job.device_id).where(Job.id == job_id).scalar_subquery())
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    job = await db.scalar(
        select(Job)
        .where(Job.id == job_id, Job.status == JobStatus.running, Job.run_attempt == run_attempt)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    generations = list(
        await db.scalars(
            select(DeploymentGeneration)
            .where(DeploymentGeneration.job_id == job_id)
            .order_by(DeploymentGeneration.seq)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    )
    if (
        (claim is not None if token is None else claim is None or claim.claim_token != token or claim.job_id != job_id)
        or job is None
        or not generations
        or generations[-1].id != generation_id
        or (
            any(generation.device_id != job.device_id for generation in generations)
            or job.job_type not in (JobType.apply, JobType.removal)
        )
    ):
        raise AttemptOwnershipLost("Execution attempt no longer owns this job and generation")
    return job, generations


def _generation_authorities(generations: list[DeploymentGeneration]) -> list[dict]:
    return [
        {
            "generation_id": generation.id,
            "document_digest": generation.digest,
            "stream_revisions": generation.stream_revisions,
            "source_push_seq": generation.source_push_seq,
            "settlement_cohort": generation.settlement_cohort,
        }
        for generation in generations
    ]


def validate_logical_membership(generations: Sequence[DeploymentGeneration], logicals: Sequence[LogicalRow]) -> None:
    """Refuse a membership that is not unique or does not match its frozen generation authority."""
    by_id = {carried.id: carried for carried in generations}
    if len({(logical.stream, logical.row, logical.settlement_cohort) for logical in logicals}) != len(logicals):
        raise ValueError("Attempted logical membership must be unique")
    for logical in logicals:
        authority = by_id.get(logical.generation_id) if logical.generation_id is not None else None
        if (
            authority is None
            or logical.stream not in authority.stream_revisions
            or logical.frozen_revision != authority.stream_revisions.get(logical.stream)
            or logical.source_push_seq != authority.source_push_seq.get(logical.stream)
            or logical.settlement_cohort != authority.settlement_cohort
            or logical.carrier.generation_id != authority.id
            or logical.carrier.stream != logical.stream
            or logical.carrier.frozen_revision != logical.frozen_revision
            or logical.carrier.settlement_cohort != logical.settlement_cohort
            or logical.carrier.source_push_seq != logical.source_push_seq
        ):
            raise ValueError("Logical membership does not match the frozen generation")


def _carrier_records(logicals: Sequence[LogicalRow]) -> list[dict]:
    return [
        {**carrier.public_record(), "source_table": carrier.source_table, "content_identity": carrier.content_identity}
        for carrier in dict.fromkeys(logical.carrier for logical in logicals)
    ]


def _attempted_membership(
    attempt: ApplyExecutionAttempt, generations: Sequence[DeploymentGeneration]
) -> tuple[LogicalRow, ...]:
    """Read the frozen membership, and refuse one that this release cannot settle."""
    logicals = membership_from_records(attempt.logical_membership)
    defect = None
    try:
        validate_logical_membership(generations, logicals)
        for logical in logicals:
            stream_section(logical.stream)
    except ValueError as exc:
        defect = str(exc)
    if defect is not None:
        raise StoredEvidenceError(f"logical_membership: {defect}")
    if attempt.attempted_carriers != _carrier_records(logicals):
        raise StoredEvidenceError("attempted_carriers: not the carriers of the logical membership")
    return logicals


async def prepare_execution_attempt(
    db: AsyncSession,
    job_id: int,
    run_attempt: int,
    claim_token: str,
    generation_id: int,
    *,
    origins: OriginIndex,
    logical_rows: Iterable[LogicalRow],
) -> ApplyExecutionAttempt:
    """Freeze all carried authorities and the highest document without committing."""
    job, generations = await _lock_run(db, job_id, run_attempt, claim_token, generation_id)
    generation = generations[-1]
    logicals = tuple(logical_rows)
    validate_logical_membership(generations, logicals)
    tombstone_ids = (
        sorted(
            {
                identity
                for section in generation.document
                if section in section_registry()
                for identity in section_operation(generation.document, section).get("tombstone_ids", [])
            }
        )
        if job.job_type == JobType.removal
        else []
    )
    if any(type(identity) is not int or identity <= 0 for identity in tombstone_ids):
        raise ValueError("Removal authority requires concrete tombstone identities")
    if tombstone_ids:
        owned = list(
            await db.scalars(
                select(StaticRouteTombstone.id)
                .where(
                    StaticRouteTombstone.id.in_(tombstone_ids),
                    StaticRouteTombstone.device_id == job.device_id,
                    StaticRouteTombstone.job_id == job_id,
                )
                .with_for_update()
            )
        )
        if set(owned) != set(tombstone_ids):
            raise AttemptOwnershipLost("Removal attempt no longer owns its tombstones")
    attempt = ApplyExecutionAttempt(
        device_id=job.device_id,
        generation_id=generation.id,
        job_id=job.id,
        job_correlation_id=job.id,
        run_attempt=run_attempt,
        operation_kind=job.job_type.value,
        document_digest=generation.digest,
        claim_token=claim_token,
        stream_revisions={
            stream: revision for carried in generations for stream, revision in carried.stream_revisions.items()
        },
        generation_authorities=_generation_authorities(generations),
        manual_attempt_id=generation.apply_attempt_id,
        removal_tombstone_ids=tombstone_ids,
        logical_membership=[logical_record(logical) for logical in logicals],
        attempted_carriers=_carrier_records(logicals),
        safe_origins=origin_records(origins),
        prior_bookkeeping=await snapshot_bookkeeping(db, generation, origins, logicals),
    )
    db.add(attempt)
    await db.flush()
    return attempt


async def _owned_attempt(
    db: AsyncSession, attempt_id: int, job_id: int, run_attempt: int, token: str
) -> ApplyExecutionAttempt:
    generation_id = await db.scalar(
        select(ApplyExecutionAttempt.generation_id).where(ApplyExecutionAttempt.id == attempt_id)
    )
    if generation_id is None:
        raise AttemptOwnershipLost("Execution attempt is absent")
    job, generations = await _lock_run(db, job_id, run_attempt, token, generation_id)
    attempt = await db.scalar(
        select(ApplyExecutionAttempt)
        .where(ApplyExecutionAttempt.id == attempt_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if (
        attempt is None
        or (attempt.job_id, attempt.run_attempt, attempt.claim_token, attempt.document_digest)
        != (job.id, run_attempt, token, generations[-1].digest)
        or attempt.generation_authorities != _generation_authorities(generations)
        or attempt.phase == "terminal"
    ):
        raise AttemptOwnershipLost("Execution attempt no longer owns this settlement")
    return attempt


async def record_classified_response(
    db: AsyncSession,
    attempt_id: int,
    job_id: int,
    run_attempt: int,
    claim_token: str,
    classification: ErrorClassification | None,
    *,
    sender_phase: Literal["pre_commit_dry_run", "commit", "post_commit_verification"],
    commit_acknowledged: bool = False,
) -> None:
    """Checkpoint safe classification and a separate commit acknowledgement."""
    attempt = await _owned_attempt(db, attempt_id, job_id, run_attempt, claim_token)
    checkpoint: CheckpointRecord
    if isinstance(classification, DefiniteRefusal):
        if not classification.records:
            raise ValueError("A refusal checkpoint requires codec catalog records")
        checkpoint = {"kind": "refused", "refusals": catalog_records(classification.records)}
    elif isinstance(classification, ProtocolFault):
        checkpoint = {"kind": "protocol_fault"}
    elif isinstance(classification, Unavailable):
        checkpoint = {"kind": "unavailable"}
    elif isinstance(classification, OrdinaryRejection):
        checkpoint = {"kind": "rejected"}
    elif classification is None and sender_phase == "post_commit_verification":
        checkpoint = {"kind": "verified"}
    elif classification is None and sender_phase == "commit" and commit_acknowledged:
        checkpoint = {"kind": "acknowledged"}
    else:
        raise ValueError("A response checkpoint requires safe classification")
    if sender_phase in attempt.response_classification:
        raise ValueError("A recorded response checkpoint is immutable")
    if commit_acknowledged and checkpoint["kind"] != "acknowledged":
        raise ValueError("Commit acknowledgement requires a successful commit response")
    if sender_phase == "post_commit_verification" and not attempt.commit_acknowledged:
        raise ValueError("Verification requires a recorded commit acknowledgement")
    attempt.response_classification = {**attempt.response_classification, sender_phase: checkpoint}
    attempt.response_phase = sender_phase
    attempt.commit_acknowledged = attempt.commit_acknowledged or commit_acknowledged
    attempt.phase = "response_recorded"
    await db.flush()


async def stage_row_outcome(
    db: AsyncSession,
    attempt_id: int,
    job_id: int,
    run_attempt: int,
    claim_token: str,
    logical: LogicalRow,
    disposition: Literal["in_sync", "refused", "not_applied", "unavailable"],
    *,
    refusals: Iterable[Refusal] = (),
) -> RowOutcome:
    """Stage one frozen logical outcome without changing its carrier or committing."""
    attempt = await _owned_attempt(db, attempt_id, job_id, run_attempt, claim_token)
    return await _stage_outcome(db, attempt, logical, disposition, refusals)


async def _stage_outcome(
    db: AsyncSession,
    attempt: ApplyExecutionAttempt,
    logical: LogicalRow,
    disposition: Literal["in_sync", "refused", "not_applied", "unavailable"],
    refusals: Iterable[Refusal],
) -> RowOutcome:
    identity = logical_record(logical)
    if identity not in attempt.logical_membership:
        raise ValueError("Row outcome is outside attempted logical membership")
    causes = catalog_records(refusals)
    for cause in causes:
        if not any(
            origin.get("family") == cause["family"]
            and origin.get("row") == cause["row"]
            and origin.get("field") == cause["field"]
            and identity in origin["logical_rows"]
            for origin in attempt.safe_origins
        ):
            raise ValueError("Refusal site does not belong to this logical outcome")
    outcome = RowOutcome(
        execution_attempt_id=attempt.id,
        stream=logical.stream,
        row_subject=logical.row.subject,
        row_key=logical.row.key,
        settlement_cohort=logical.settlement_cohort,
        source_identity=identity["sources"],
        logical_identity=logical.public_record(),
        carrier_identity=logical.carrier.public_record(),
        disposition=disposition,
        refusals=causes,
    )
    db.add(outcome)
    await db.flush()
    return outcome


async def restore_prior_bookkeeping(
    db: AsyncSession, attempt_id: int, job_id: int, run_attempt: int, claim_token: str
) -> set[tuple[str, int]]:
    """Keep frozen outcomes on a row CAS miss; ownership loss requires caller rollback."""
    attempt = await _owned_attempt(db, attempt_id, job_id, run_attempt, claim_token)
    return await _restore_attempt_bookkeeping(db, attempt)


async def _restore_attempt_bookkeeping(db: AsyncSession, attempt: ApplyExecutionAttempt) -> set[tuple[str, int]]:
    outcomes = list(await db.scalars(select(RowOutcome).where(RowOutcome.execution_attempt_id == attempt.id)))
    dispositions = {
        (outcome.stream, outcome.row_subject, outcome.row_key, outcome.settlement_cohort): outcome.disposition
        for outcome in outcomes
    }
    membership = {_identity(logical) for logical in attempt.logical_membership}
    if set(dispositions) != membership:
        raise ValueError("Restoration requires the complete staged logical outcome set")
    unnamed = [
        snapshot
        for snapshot in attempt.prior_bookkeeping
        if all(
            dispositions.get(_identity(logical)) in ("not_applied", "unavailable")
            for logical in snapshot["contributors"]
        )
    ]
    return await restore_bookkeeping(db, attempt.device_id, unnamed)


ExitReason = Literal["cancelled", "timeout", "runner_failed", "removal_failed", "disposed", "orphaned", "claim_expired"]
_EXIT_MESSAGES = {
    "cancelled": "Execution cancelled",
    "timeout": "Execution budget expired",
    "runner_failed": "Execution runner failed",
    "removal_failed": "Removal runner failed",
    "disposed": "Execution ownership disposed",
    "orphaned": "Execution interrupted by restart",
    "claim_expired": "Execution claim expired",
}


def _identity(logical: Mapping[str, Any]) -> tuple:
    return logical["stream"], logical["row"]["subject"], logical["row"]["key"], logical["settlement_cohort"]


def _readable[T](attempt: ApplyExecutionAttempt, read: Callable[[], T]) -> T | None:
    """Read one stored part, or log its defect and return ``None``: it must stop nothing but this attempt."""
    try:
        return read()
    except StoredEvidenceError as exc:
        logger.error(
            "execution.stored_evidence_unreadable", attempt_id=attempt.id, job_id=attempt.job_id, defect=str(exc)
        )
        return None


def _attributed_refusals(
    payload: object, origins: OriginIndex, membership: Sequence[LogicalRow]
) -> tuple[AttributedRefusal, ...] | None:
    """Join recorded refusals to their rows, or return ``None`` when one names no attempted row."""
    attributed = resolve_refusals(refusals_from_payload(payload), origins)
    if isinstance(attributed, AttributionFailure):
        return None
    attempted = {content_digest(logical.public_record()): logical for logical in membership}
    for site in attributed:
        for logical in site.logical_rows:
            if attempted.get(content_digest(logical.public_record()), logical) != logical:
                raise StoredEvidenceError("origins: a row contradicts the logical membership")
    return attributed


def _disposition_evidence(
    attempt: ApplyExecutionAttempt, membership: Sequence[LogicalRow]
) -> tuple[str, dict[str, list[Refusal]], list[dict]]:
    """Resolve complete durable attribution without reading live intent rows."""
    checkpoints = checkpoints_from_record(attempt.response_classification)
    phase = "commit" if "commit" in checkpoints else "pre_commit_dry_run"
    if attempt.commit_acknowledged:
        phase = "post_commit_verification"
    kind = checkpoints[phase]["kind"] if phase in checkpoints else None
    if kind == "refused":
        origins = origins_from_records(attempt.safe_origins)
        attributed = _attributed_refusals(checkpoints[phase].get("refusals"), origins, membership)
        if attributed is None:
            return "attribution_failed", {}, []
        records = attributed_catalog_records(attributed, origins, phase)
        if attempt.commit_acknowledged:
            return "post_commit_unavailable", {}, records
        causes: dict[str, list[Refusal]] = {}
        for site in attributed:
            for logical in site.logical_rows:
                causes.setdefault(content_digest(logical.public_record()), []).append(site.refusal)
        return "refused", causes, records
    if attempt.commit_acknowledged:
        return "post_commit_unavailable", {}, []
    return "rejected" if kind == "rejected" else "unavailable", {}, []


class _StoredEvidence(NamedTuple):
    """The decoded evidence of one attempt. An unreadable part is empty and gives the error of the attempt."""

    kind: str
    causes: dict[str, list[Refusal]]
    refusals: list[dict]
    membership: tuple[LogicalRow, ...]
    snapshots: list[BookkeepingRecord]
    routes: list[StaticRouteIntent]
    error: dict | None


def _stored_evidence(attempt: ApplyExecutionAttempt, generations: Sequence[DeploymentGeneration]) -> _StoredEvidence:
    membership = _readable(attempt, lambda: _attempted_membership(attempt, generations))
    snapshots = _readable(attempt, lambda: bookkeeping_from_records(attempt.prior_bookkeeping))
    routes = _readable(attempt, lambda: _frozen_routes(generations[-1]))
    evidence = _readable(attempt, lambda: _disposition_evidence(attempt, membership or ()))
    message = None
    if membership is None or snapshots is None or routes is None or evidence is None:
        evidence = "attribution_failed", {}, []
        message = "The stored execution evidence is unreadable"
    elif evidence[0] == "attribution_failed":
        message = "Refusal attribution failed"
    if evidence[0] == "attribution_failed" and membership is not None:
        # A row outside a readable membership gets no outcome, so its snapshot is not restored.
        attempted = {_identity(logical.public_record()) for logical in membership}
        snapshots = [
            snapshot
            for snapshot in snapshots or []
            if all(_identity(logical) in attempted for logical in snapshot["contributors"])
        ]
    error = {"code": "attribution_failed", "message": message, "detail": {}} if message is not None else None
    return _StoredEvidence(*evidence, membership or (), snapshots or [], routes or [], error)


class UnsentOutcome(NamedTuple):
    """One logical outcome of a run that prepared no attempt, shaped like a staged :class:`RowOutcome`."""

    logical_identity: dict
    carrier_identity: dict
    disposition: str
    refusals: list
    source_identity: list


#: Both outcome sources the shared result projection reads.
Outcome = RowOutcome | UnsentOutcome


def _carrier_results(attempted_carriers: list[dict], outcomes: Sequence[Outcome]) -> tuple[list, dict]:
    carriers: list[dict] = []
    counts: dict[str, dict[str, int]] = {
        f"{key}_count_by_outcome": {"in_sync": 0, "apply_failed": 0, "not_applied": 0, "unavailable": 0}
        for section in section_registry().values()
        for key in section.result_keys
    }
    priority = {"in_sync": 0, "not_applied": 1, "unavailable": 2, "refused": 3}
    for carrier in attempted_carriers:
        public = {key: value for key, value in carrier.items() if key not in {"source_table", "content_identity"}}
        members = [outcome for outcome in outcomes if outcome.carrier_identity == public]
        if not members:
            raise ValueError("An attempted carrier requires logical outcomes")
        disposition = max((outcome.disposition for outcome in members), key=priority.__getitem__)
        carriers.append({**public, "disposition": disposition})
        key = stream_result_key(carrier["stream"])
        count = counts.setdefault(
            f"{key}_count_by_outcome", {"in_sync": 0, "apply_failed": 0, "not_applied": 0, "unavailable": 0}
        )
        count["apply_failed" if disposition == "refused" else disposition] += 1
    return carriers, counts


def _outcome_result(
    attempted_carriers: list[dict], outcomes: Sequence[Outcome], *, refusals: list, commit_acknowledged: bool
) -> dict:
    """Project logical outcomes onto the job result every settlement path writes."""
    carriers, counts = _carrier_results(attempted_carriers, outcomes)
    return {
        **counts,
        "row_outcomes": [
            {**outcome.logical_identity, "disposition": outcome.disposition, "refusals": outcome.refusals}
            for outcome in outcomes
        ],
        "refusals": refusals,
        "settlement_owners": carriers,
        "commit_acknowledged": commit_acknowledged,
    }


def unsent_execution_result(
    generation: DeploymentGeneration, membership: Sequence[LogicalRow], error: dict | None
) -> dict:
    """Return the ``not_applied`` result of *membership* for a run that reached no device."""
    outcomes = [
        UnsentOutcome(
            logical.public_record(),
            logical.carrier.public_record(),
            "not_applied",
            [],
            logical_record(logical)["sources"],
        )
        for logical in membership
    ]
    carriers = [carrier.public_record() for carrier in dict.fromkeys(logical.carrier for logical in membership)]
    result = _outcome_result(carriers, outcomes, refusals=[], commit_acknowledged=False)
    routes = route_outcome_results(_frozen_routes(generation), outcomes, error)
    if routes:
        result["static_route_results"] = routes
    return result


def _frozen_routes(generation: DeploymentGeneration) -> list[StaticRouteIntent]:
    """Read the static-route rows of a generation's document."""
    if not isinstance(generation.document, dict):
        raise StoredEvidenceError("document: not an object")
    if "static_route" not in generation.document:
        return []
    return hydrate_section(generation.document, "static_route").get(StaticRouteIntent, [])


def route_outcome_results(
    rows: Sequence[StaticRouteIntent], outcomes: Sequence[Outcome], error: dict | None = None
) -> list[dict]:
    """Project the outcomes of the highest generation's static-route rows into per-route results."""
    from nso_adapter.core.apply import static_route_fingerprint
    from nso_adapter.core.static_route_plan import triple_of

    by_id = {
        source["frozen_row_identity"][0]: outcome
        for outcome in outcomes
        for source in outcome.source_identity
        if source["source_table"] == StaticRouteIntent.__tablename__
    }
    return [
        {
            "route_id": row.route_id,
            "row_id": row.id,
            "key": list(triple_of(row)),
            "fingerprint": static_route_fingerprint(row),
            "generation": row.intent_generation,
            "outcome": "apply_failed" if by_id[row.id].disposition in {"refused", "not_applied"} else "unproven",
            "error": {
                "code": "refused",
                "message": "The device refused this route",
                "detail": {"refusals": by_id[row.id].refusals},
            }
            if by_id[row.id].disposition == "refused"
            else error
            if by_id[row.id].disposition == "not_applied"
            else None,
        }
        for row in rows
        if row.id in by_id
    ]


async def dispose_execution_attempt(
    db: AsyncSession,
    job_id: int,
    run_attempt: int,
    claim_token: str | None,
    exit_reason: ExitReason,
    *,
    terminal_error: dict | None = None,
) -> Literal["no_attempt", "terminal", "settled"]:
    """Stage one terminal transaction. Caller commits once, then disposes ownership.

    A null token requires an absent device claim and locks out acquisition. Expired-claim
    recovery calls this while it still holds the claim row, before deleting that row.
    Unknown commit acknowledgement requires durable recovery, never a second write.
    """
    if exit_reason not in _EXIT_MESSAGES:
        raise ValueError("Execution disposition requires a safe exit reason")
    attempt = await db.scalar(
        select(ApplyExecutionAttempt)
        .where(
            ApplyExecutionAttempt.job_correlation_id == job_id,
            ApplyExecutionAttempt.run_attempt == run_attempt,
        )
        .execution_options(populate_existing=True)
    )
    if attempt is None:
        return "no_attempt"
    if attempt.phase == "terminal":
        return "terminal"
    job, generations = await _lock_run(db, job_id, run_attempt, claim_token, attempt.generation_id)
    attempt = await db.scalar(
        select(ApplyExecutionAttempt)
        .where(ApplyExecutionAttempt.id == attempt.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if (
        attempt is None
        or attempt.job_id != job_id
        or (claim_token is not None and attempt.claim_token != claim_token)
        or attempt.document_digest != generations[-1].digest
        or attempt.generation_authorities != _generation_authorities(generations)
    ):
        raise AttemptOwnershipLost("Execution attempt no longer owns this settlement")
    if attempt.phase == "terminal":
        return "terminal"
    evidence = _stored_evidence(attempt, generations)
    kind = evidence.kind
    recorded = attempt.response_classification
    # An unreadable classification stays as it is stored: evidence is immutable.
    if kind in {"unavailable", "attribution_failed"} and isinstance(recorded, dict) and "delivery" not in recorded:
        delivery: CheckpointRecord = {"kind": "unavailable", "reason": exit_reason}
        attempt.response_classification = {**recorded, "delivery": delivery}
        attempt.phase = "response_recorded"
    outcomes = []
    for logical in evidence.membership:
        row_causes = evidence.causes.get(content_digest(logical.public_record()), [])
        disposition: Literal["in_sync", "refused", "not_applied", "unavailable"] = (
            "refused" if row_causes else "not_applied" if kind in {"refused", "rejected"} else "unavailable"
        )
        outcome = await _stage_outcome(db, attempt, logical, disposition, row_causes)
        outcomes.append(outcome)
    if kind == "attribution_failed":
        await restore_bookkeeping(db, attempt.device_id, evidence.snapshots)
    else:
        await _restore_attempt_bookkeeping(db, attempt)
    staged_causes = {_identity(outcome.logical_identity): outcome.refusals for outcome in outcomes if outcome.refusals}
    await stamp_refused_bookkeeping(db, attempt.device_id, evidence.snapshots, staged_causes)
    result = _outcome_result(
        attempt.attempted_carriers if evidence.membership else [],
        outcomes,
        refusals=evidence.refusals,
        commit_acknowledged=attempt.commit_acknowledged,
    )
    job_error = evidence.error or terminal_error or {"code": kind, "message": _EXIT_MESSAGES[exit_reason], "detail": {}}
    routes = route_outcome_results(evidence.routes, outcomes, job_error)
    if routes:
        result["static_route_results"] = routes
    from nso_adapter.core.claim import terminalize

    write = await terminalize(
        db,
        job_id,
        status=JobStatus.failed,
        expect=JobStatus.running,
        run_attempt=run_attempt,
        result=result,
        error=job_error,
        generation_outcome=GenerationStatus.failed
        if kind in {"refused", "rejected"}
        else GenerationStatus.outcome_unknown,
    )
    if write is None:
        raise AttemptOwnershipLost("Execution attempt terminal ownership was lost")
    attempt.phase = "terminal"
    await db.flush()
    return "settled"


async def complete_execution_result(
    db: AsyncSession, job_id: int, run_attempt: int, token: str, dispositions: dict, now
) -> dict:
    """Stage certified outcomes and carrier bookkeeping in the terminal transaction."""
    from nso_adapter.store.execution_bookkeeping import stamp_certified_bookkeeping

    attempt_id = await db.scalar(
        select(ApplyExecutionAttempt.id).where(
            ApplyExecutionAttempt.job_id == job_id, ApplyExecutionAttempt.run_attempt == run_attempt
        )
    )
    if attempt_id is None:
        raise ValueError("Terminal execution requires its prepared attempt")
    attempt = await _owned_attempt(db, attempt_id, job_id, run_attempt, token)
    outcomes = []
    for logical in membership_from_records(attempt.logical_membership):
        disposition = dispositions.get(_identity(logical.public_record()), "unavailable")
        if disposition not in {"in_sync", "not_applied", "unavailable"}:
            raise ValueError("Completion requires a certified logical disposition")
        outcomes.append(await _stage_outcome(db, attempt, logical, disposition, ()))
    await _restore_attempt_bookkeeping(db, attempt)
    await stamp_certified_bookkeeping(db, attempt.device_id, attempt.prior_bookkeeping, dispositions, now)
    result = _outcome_result(
        attempt.attempted_carriers, outcomes, refusals=[], commit_acknowledged=attempt.commit_acknowledged
    )
    attempt.phase = "terminal"
    await db.flush()
    return result
