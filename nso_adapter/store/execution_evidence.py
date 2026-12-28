# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Safe serialization for durable execution evidence."""

import json
from collections.abc import Iterable
from dataclasses import asdict
from datetime import datetime
from typing import Annotated, Any, Literal, NotRequired, TypedDict

from pydantic import AfterValidator, Field, TypeAdapter, ValidationError

from nso_adapter.nso.origins import (
    FailureReason,
    LogicalRow,
    OriginBinding,
    OriginIndex,
    OriginKey,
    RemovalAuthority,
    SettlementOwner,
    SourceRef,
    UnsupportedOrigin,
)
from nso_adapter.nso.refusal_protocol import (
    PREFIX,
    Refusal,
    RefusalProtocolError,
    RowRef,
    parse_refusals,
    render_refusals,
    stored_refusal,
)
from nso_adapter.store.json_codec import StoredEvidenceError


def _timestamp(value: str) -> str:
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None or parsed.isoformat() != value:
        raise ValueError("not the stored form of a timestamp")
    return value


Timestamp = Annotated[str, AfterValidator(_timestamp)]


class RowRecord(TypedDict):
    """One :class:`RowRef`."""

    subject: str
    key: str


class SourceRecord(TypedDict):
    """What :func:`source_record` stores."""

    source_table: str
    frozen_row_identity: Annotated[list[int], Field(min_length=1)]
    content_identity: str
    frozen_revision: int | None
    accepted_at: Timestamp | None
    live_stamp_join: Annotated[list[str | int], Field(min_length=2, max_length=2)] | None


class CarrierRecord(TypedDict):
    """What :meth:`SettlementOwner.public_record` stores."""

    stream: str
    row: RowRecord
    source_push_seq: int | None
    frozen_revision: int | None
    accepted_at: Timestamp | None
    generation_id: int | None
    settlement_cohort: int | None


class LogicalRecord(TypedDict):
    """What :func:`logical_record` stores."""

    stream: str
    row: RowRecord
    source_push_seq: int | None
    frozen_revision: int | None
    acceptance_identity: Timestamp | None
    generation_id: int | None
    settlement_cohort: int | None
    carrier: CarrierRecord
    sources: list[SourceRecord]
    carrier_content_identity: str
    carrier_source_table: str


class AuthorityRecord(TypedDict):
    """One :class:`RemovalAuthority`."""

    generation_id: int
    stream: str
    frozen_revision: int
    operation: Literal["removal", "clear"]
    row: RowRecord
    fields: list[str]


class BoundOriginRecord(TypedDict):
    """One :class:`OriginBinding` under its :class:`OriginKey`."""

    family: str
    row: RowRecord
    field: str | None
    stream: str
    construct: str
    provenance: Literal["current", "retained", "prior"]
    sources: list[SourceRecord]
    logical_rows: list[LogicalRecord]
    baseline_attempt_id: NotRequired[int | None]
    entry_fingerprint: NotRequired[str | None]
    authority: NotRequired[AuthorityRecord | None]


class UnsupportedOriginRecord(TypedDict):
    """One :class:`OriginKey` that no refusal can be attributed to."""

    family: str
    row: RowRecord
    field: str | None
    unsupported_reason: FailureReason
    logical_rows: list[LogicalRecord]


class UnsupportedSubjectRecord(TypedDict):
    """One subject that no refusal can be attributed to."""

    subject: str
    unsupported_reason: FailureReason
    logical_rows: list[LogicalRecord]


CheckpointKind = Literal["refused", "protocol_fault", "unavailable", "rejected", "verified", "acknowledged"]


class CheckpointRecord(TypedDict):
    """One recorded response of a sender phase; the codec reads ``refusals``."""

    kind: CheckpointKind
    refusals: NotRequired[Any]
    reason: NotRequired[str]


_CHECKPOINTS = TypeAdapter(dict[str, CheckpointRecord])
_LOGICALS = TypeAdapter(list[LogicalRecord])
_ORIGINS = TypeAdapter(list[BoundOriginRecord | UnsupportedOriginRecord | UnsupportedSubjectRecord])


def decode_stored[T](part: str, shape: TypeAdapter[T], stored: object) -> T:
    """Return *stored* when it has exactly *shape*; raise StoredEvidenceError with the place, never the value."""
    try:
        return shape.validate_python(stored, strict=True, extra="forbid")
    except ValidationError as exc:
        defect = exc.errors(include_url=False, include_context=False, include_input=False)[0]
    place = ".".join(str(step) for step in (part, *defect["loc"]))
    raise StoredEvidenceError(f"{place}: {defect['type']}")


def catalog_records(records: Iterable[Refusal]) -> list[dict]:
    """Validate each site through the codec, including multiple sites of one family."""
    result = []
    valid = True
    try:
        for record in records:
            message = render_refusals((record,))
            parse_refusals(message)
            result.extend(json.loads(message[len(PREFIX) :])["refusals"])
    except (ValueError, TypeError, AttributeError):
        valid = False
    if not valid:
        raise ValueError("Refusal evidence must use the codec catalog")
    return result


def refusals_from_payload(payload: object) -> tuple[Refusal, ...]:
    """Read recorded refusals with the text of the present catalog; raise StoredEvidenceError if one is unreadable."""
    if not isinstance(payload, list) or not payload:
        raise StoredEvidenceError("refusals: holds no records")
    try:
        return tuple(stored_refusal(record) for record in payload)
    except RefusalProtocolError as exc:
        defect = str(exc)
    raise StoredEvidenceError(f"refusals: {defect}")


def classification_from_record(stored: object) -> dict:
    """Return the stored classification; the store does not decode a document beyond the safe depth."""
    if not isinstance(stored, dict):
        raise StoredEvidenceError("response_classification: not a readable object")
    return stored


def checkpoints_from_record(classification: object) -> dict[str, CheckpointRecord]:
    """Read the recorded responses of an attempt, without its origin history."""
    stored = classification_from_record(classification)
    recorded = {phase: value for phase, value in stored.items() if phase != "origin_history"}
    return decode_stored("response_classification", _CHECKPOINTS, recorded)


def validate_catalog_payload(payload: list[dict]) -> None:
    """Refuse a new payload that is not the exact rendering of the present catalog."""
    try:
        valid = payload == [] or catalog_records(refusals_from_payload(payload)) == payload
    except StoredEvidenceError:
        valid = False
    if not valid:
        raise ValueError("Refusal evidence must use the codec catalog")


def source_record(source: SourceRef) -> dict:
    """Persist digest identity and joins, without any natural path or intent content."""
    record = asdict(source)
    record["frozen_row_identity"] = list(source.frozen_row_identity)
    record["live_stamp_join"] = list(source.live_stamp_join) if source.live_stamp_join is not None else None
    record["accepted_at"] = source.accepted_at.isoformat() if source.accepted_at is not None else None
    return record


def logical_record(logical: LogicalRow) -> dict:
    return {
        **logical.public_record(),
        "sources": [source_record(source) for source in logical.source_refs],
        "carrier_content_identity": logical.carrier.content_identity,
        "carrier_source_table": logical.carrier.source_table,
    }


def _source_from_record(record: Any) -> SourceRef:
    return SourceRef(
        record["source_table"],
        tuple(record["frozen_row_identity"]),
        record["content_identity"],
        record["frozen_revision"],
        datetime.fromisoformat(record["accepted_at"]) if record["accepted_at"] else None,
        tuple(record["live_stamp_join"]) if record["live_stamp_join"] else None,
    )


def membership_from_records(records: object) -> tuple[LogicalRow, ...]:
    """Read the frozen logical membership of an attempt."""
    return tuple(_logical_from_record(record) for record in decode_stored("logical_membership", _LOGICALS, records))


def _logical_from_record(record: LogicalRecord) -> LogicalRow:
    carrier = record["carrier"]
    sources = tuple(_source_from_record(source) for source in record["sources"])
    owner = SettlementOwner(
        carrier["stream"],
        record["carrier_source_table"],
        RowRef(**carrier["row"]),
        carrier["source_push_seq"],
        carrier["frozen_revision"],
        datetime.fromisoformat(carrier["accepted_at"]) if carrier["accepted_at"] else None,
        carrier["generation_id"],
        carrier["settlement_cohort"],
        record["carrier_content_identity"],
    )
    return LogicalRow(
        record["stream"],
        RowRef(**record["row"]),
        sources,
        record["source_push_seq"],
        record["frozen_revision"],
        record["acceptance_identity"],
        record["generation_id"],
        record["settlement_cohort"],
        owner,
    )


def origin_records(origins: OriginIndex) -> list[dict]:
    records = [
        {
            "family": key.family,
            "row": {"subject": key.row.subject, "key": key.row.key},
            "field": key.field,
            "stream": binding.stream,
            "construct": binding.construct,
            "provenance": binding.provenance,
            "sources": [source_record(source) for source in binding.sources],
            "logical_rows": [logical_record(logical) for logical in binding.logical_rows],
            "baseline_attempt_id": binding.baseline_attempt_id,
            "entry_fingerprint": binding.entry_fingerprint,
            "authority": None
            if binding.authority is None
            else {**asdict(binding.authority), "fields": list(binding.authority.fields)},
        }
        for key, binding in origins.bindings.items()
    ]
    records.extend(
        {
            "family": key.family,
            "row": {"subject": key.row.subject, "key": key.row.key},
            "field": key.field,
            "unsupported_reason": unsupported.reason,
            "logical_rows": [],
        }
        for key, unsupported in origins.unsupported.items()
    )
    records.extend(
        {"subject": subject, "unsupported_reason": unsupported.reason, "logical_rows": []}
        for subject, unsupported in origins.unsupported_subjects.items()
    )
    return records


def origins_from_records(records: object) -> OriginIndex:
    """Read the origins that :func:`origin_records` stored."""
    origins = OriginIndex()
    record: Any
    for record in decode_stored("origins", _ORIGINS, records):
        if "family" not in record:
            origins.unsupported_subjects[record["subject"]] = UnsupportedOrigin(record["unsupported_reason"])
            continue
        key = OriginKey(record["family"], RowRef(**record["row"]), record["field"])
        if "unsupported_reason" in record:
            origins.unsupported[key] = UnsupportedOrigin(record["unsupported_reason"])
            continue
        authority = record.get("authority")
        fence = (
            None
            if authority is None
            else RemovalAuthority(
                authority["generation_id"],
                authority["stream"],
                authority["frozen_revision"],
                authority["operation"],
                RowRef(**authority["row"]),
                tuple(authority["fields"]),
            )
        )
        origins.bindings[key] = OriginBinding(
            record["stream"],
            tuple(_source_from_record(source) for source in record["sources"]),
            record["construct"],
            record["provenance"],
            tuple(_logical_from_record(logical) for logical in record["logical_rows"]),
            record.get("baseline_attempt_id"),
            record.get("entry_fingerprint"),
            fence,
        )
    return origins


def attributed_catalog_records(attributed, origins: OriginIndex, sender_phase: str) -> list[dict]:
    """Publish exact document causes through the same catalog and identity projection."""
    return [
        {
            **catalog_records((site.refusal,))[0],
            "logical_rows": [logical.public_record() for logical in site.logical_rows],
            "provenance": origins.bindings[
                OriginKey(site.refusal.family, site.refusal.row, site.refusal.field)
            ].provenance,
            "sender_phase": sender_phase,
        }
        for site in attributed
    ]
