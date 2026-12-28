# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Private bookkeeping snapshots and live content fences for execution evidence."""

from functools import cache
from typing import Annotated, Any, NotRequired, TypedDict

from pydantic import AfterValidator, TypeAdapter
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nso_adapter.core.projection import (
    hydrate_interface_execution,
    hydrate_section,
    intent_state,
    section_context,
    section_registry,
    stream_section,
)
from nso_adapter.nso.origins import LogicalRow, OriginIndex, content_digest
from nso_adapter.store.execution_evidence import RowRecord, decode_stored
from nso_adapter.store.models import (
    DbInterface,
    DeploymentGeneration,
    DeviceProjectionStream,
    InterfaceAttrState,
    InterfaceIntent,
    SyncState,
)

_SPECS = {spec.model: spec for section in section_registry().values() for spec in section.tables}


def _models() -> dict[str, Any]:
    return {spec.model.__tablename__: spec.model for section in section_registry().values() for spec in section.tables}


def _known_table(name: str) -> str:
    if name not in _models():
        raise ValueError("not an intent table")
    return name


def _known_interface_column(name: str) -> str:
    if name not in DbInterface.__table__.columns:
        raise ValueError("not an interface column")
    return name


def _known_parent_column(group: Any) -> Any:
    if group["parent_column"] not in _models()[group["table"]].__table__.columns:
        raise ValueError("not a column of the child table")
    return group


IntentTable = Annotated[str, AfterValidator(_known_table)]


class InterfaceContextRecord(TypedDict):
    """The interface columns that an attribute fence compares."""

    id: int
    columns: list[Annotated[str, AfterValidator(_known_interface_column)]]
    content_identity: str


class ChildGroupRecord(TypedDict):
    """The rows of one child table under one parent row."""

    table: IntentTable
    parent_column: str
    rows: list["TreeRecord"]


class TreeRecord(TypedDict):
    """What :func:`_tree` stores."""

    table: IntentTable
    id: int
    content_identity: str
    children: list[Annotated[ChildGroupRecord, AfterValidator(_known_parent_column)]]
    interface_context: NotRequired[InterfaceContextRecord]


class AttributeRecord(TypedDict):
    """The attribute state that the preparation changed."""

    id: int
    prior_sync_state: Annotated[str, AfterValidator(lambda value: SyncState(value).value)]
    expected: dict[str, Any]


class ContributorRecord(TypedDict):
    """One logical row that decides whether the snapshot is restored."""

    stream: str
    row: RowRecord
    settlement_cohort: int | None


class BookkeepingRecord(TypedDict):
    """What :func:`snapshot_bookkeeping` stores for one target row."""

    stream: str
    frozen_revision: int
    writer_context_identity: str
    fence: TreeRecord
    prior: dict[str, Any]
    expected: dict[str, Any]
    attribute: AttributeRecord | None
    contributors: list[ContributorRecord]


def _attribute_of_an_interface_row(record: BookkeepingRecord) -> BookkeepingRecord:
    if record["attribute"] is not None and record["fence"]["table"] != InterfaceIntent.__tablename__:
        raise ValueError("only an interface row has attribute state")
    return record


_BOOKKEEPING = TypeAdapter(list[Annotated[BookkeepingRecord, AfterValidator(_attribute_of_an_interface_row)]])


def bookkeeping_from_records(records: object) -> list[BookkeepingRecord]:
    """Read the bookkeeping snapshots of an attempt."""
    return decode_stored("prior_bookkeeping", _BOOKKEEPING, records)


@cache
def _parent_column(spec) -> str:
    foreign_keys = [
        column
        for column in spec.model.__table__.columns
        if any(fk.column.table is spec.parent.__table__ for fk in column.foreign_keys)
    ]
    if len(foreign_keys) != 1:
        raise ValueError("Bookkeeping content fence requires one parent join")
    return foreign_keys[0].key


def _frozen_children(frozen: dict) -> dict:
    children: dict[tuple, list] = {}
    for row in frozen.values():
        spec = _SPECS[type(row)]
        if spec.parent is None:
            continue
        column = _parent_column(spec)
        children.setdefault((row.__tablename__, column, getattr(row, column)), []).append(row)
    for rows in children.values():
        rows.sort(key=lambda row: row.id)
    return children


def _tree(row, frozen_children: dict) -> dict:
    children = []
    for spec in _SPECS.values():
        if spec.parent is not type(row):
            continue
        column = _parent_column(spec)
        rows = frozen_children.get((spec.model.__tablename__, column, row.id), [])
        children.append(
            {
                "table": spec.model.__tablename__,
                "parent_column": column,
                "rows": [_tree(child, frozen_children) for child in rows],
            }
        )
    return {
        "table": row.__tablename__,
        "id": row.id,
        "content_identity": content_digest(intent_state(row)),
        "children": children,
    }


async def _lock_tree(db: AsyncSession, tree: dict):
    context = tree.get("interface_context")
    if context is not None:
        interface = await db.scalar(
            select(DbInterface)
            .where(DbInterface.id == context["id"])
            .with_for_update()
            .execution_options(populate_existing=True, autoflush=False)
        )
        if (
            interface is None
            or content_digest({column: getattr(interface, column) for column in context["columns"]})
            != context["content_identity"]
        ):
            return None
    model = _models()[tree["table"]]
    row = await db.scalar(
        select(model)
        .where(model.id == tree["id"])
        .with_for_update()
        .execution_options(populate_existing=True, autoflush=False)
    )
    if row is None or content_digest(intent_state(row)) != tree["content_identity"]:
        return None
    for group in tree["children"]:
        child_model = _models()[group["table"]]
        children = list(
            await db.scalars(
                select(child_model)
                .where(getattr(child_model, group["parent_column"]) == row.id)
                .order_by(child_model.id)
                .with_for_update()
                .execution_options(populate_existing=True, autoflush=False)
            )
        )
        if [child.id for child in children] != [child["id"] for child in group["rows"]]:
            return None
        for child_tree in group["rows"]:
            if await _lock_tree(db, child_tree) is None:
                return None
    return row


async def _authorized(
    db: AsyncSession, device_id: int, stream: str, revision: int, *, certified_snapshot: dict | None = None
) -> bool:
    current = await db.scalar(
        select(DeviceProjectionStream)
        .where(DeviceProjectionStream.device_id == device_id, DeviceProjectionStream.stream == stream)
        .with_for_update()
        .execution_options(populate_existing=True, autoflush=False)
    )
    if current is None:
        return False
    if current.authorized_revision == revision:
        return True
    if certified_snapshot is None or current.authorized_document is None:
        return False
    section = stream_section(stream)
    document = {section: current.authorized_document}
    if content_digest(section_context(document, section)) != certified_snapshot["writer_context_identity"]:
        return False
    frozen = {(row.__tablename__, row.id): row for rows in hydrate_section(document, section).values() for row in rows}
    tree = certified_snapshot["fence"]
    original = frozen.get((tree["table"], tree["id"]))
    return original is not None and _tree(original, _frozen_children(frozen)) == {
        key: value for key, value in tree.items() if key != "interface_context"
    }


async def _lock_attribute(db: AsyncSession, row) -> InterfaceAttrState | None:
    return await db.scalar(
        select(InterfaceAttrState)
        .where(InterfaceAttrState.interface_id == row.interface_id, InterfaceAttrState.attribute == row.attribute)
        .with_for_update()
        .execution_options(populate_existing=True, autoflush=False)
    )


def _attribute_observation(state: InterfaceAttrState) -> dict:
    return {
        "sync_state": state.sync_state.value,
        "last_checked_at": state.last_checked_at.isoformat() if state.last_checked_at else None,
        "nso_value_identity": content_digest(state.nso_value),
        "netbox_value_identity": content_digest(state.netbox_value),
    }


def _bookkeeping(row) -> dict:
    return {
        key: value.isoformat() if key == "last_apply_at" and value is not None else value
        for key in ("last_apply_at", "last_apply_error")
        if hasattr(row, key)
        for value in (getattr(row, key),)
    }


def _snapshot_indexes(
    origins: OriginIndex, logicals: tuple[LogicalRow, ...]
) -> tuple[set[tuple], dict[tuple, list[dict]]]:
    sources = {source for binding in origins.bindings.values() for source in binding.sources}
    carrier_joins: dict[tuple[str, str], set[tuple[str, int]]] = {}
    for source in sources:
        if source.live_stamp_join:
            carrier_joins.setdefault((source.source_table, source.content_identity), set()).add(source.live_stamp_join)
    targets = {
        (*source.live_stamp_join, logical.stream, logical.frozen_revision)
        for logical in logicals
        for source in logical.source_refs
        if source.live_stamp_join
    }
    for carrier in {logical.carrier for logical in logicals}:
        targets.update(
            (*join, carrier.stream, carrier.frozen_revision)
            for join in carrier_joins.get((carrier.source_table, carrier.content_identity), ())
        )
    contributors: dict[tuple, list[dict]] = {}
    for logical in logicals:
        joins = {source.live_stamp_join for source in logical.source_refs if source.live_stamp_join}
        joins.update(carrier_joins.get((logical.carrier.source_table, logical.carrier.content_identity), ()))
        record = {
            "stream": logical.stream,
            "row": logical.public_record()["row"],
            "settlement_cohort": logical.settlement_cohort,
        }
        for join in joins:
            contributors.setdefault((*join, logical.stream, logical.frozen_revision), []).append(record)
    return targets, contributors


async def snapshot_bookkeeping(
    db: AsyncSession, generation: DeploymentGeneration, origins: OriginIndex, logicals: tuple[LogicalRow, ...]
) -> list[dict]:
    """Read actual prior state under locks and change only eligible attribute state."""
    frozen = {
        (row.__tablename__, row.id): row
        for section in generation.document
        if section in section_registry()
        for rows in hydrate_section(generation.document, section).values()
        for row in rows
    }
    frozen_children = _frozen_children(frozen)
    targets, contributors = _snapshot_indexes(origins, logicals)
    result = []
    proof = None
    for table, identity, stream, revision in sorted(targets):
        if revision is None:
            raise ValueError("Bookkeeping target requires a frozen stream revision")
        original = frozen.get((table, identity))
        if original is None:
            raise ValueError("Bookkeeping target is absent from the frozen generation")
        if not await _authorized(db, generation.device_id, stream, revision):
            continue
        tree = _tree(original, frozen_children)
        if isinstance(original, InterfaceIntent):
            if proof is None:
                proof = hydrate_interface_execution(generation.document)
            if (original.interface_id, original.attribute) not in proof.eligible_attributes:
                continue
            interface = proof.interfaces[original.interface_id]
            columns = sorted(key for key in vars(interface) if key != "_sa_instance_state")
            tree["interface_context"] = {
                "id": interface.id,
                "columns": columns,
                "content_identity": content_digest({column: getattr(interface, column) for column in columns}),
            }
        row = await _lock_tree(db, tree)
        if row is None:
            continue
        attribute = None
        if isinstance(row, InterfaceIntent):
            state = await _lock_attribute(db, row)
            if state is not None:
                prior_state = state.sync_state.value
                state.sync_state = SyncState.deploying
                attribute = {"id": state.id, "prior_sync_state": prior_state, "expected": _attribute_observation(state)}
        prior = _bookkeeping(row)
        if prior or attribute is not None:
            result.append(
                {
                    "stream": stream,
                    "frozen_revision": revision,
                    "writer_context_identity": content_digest(
                        section_context(generation.document, stream_section(stream))
                    ),
                    "fence": tree,
                    "prior": prior,
                    "expected": prior,
                    "attribute": attribute,
                    "contributors": contributors.get((table, identity, stream, revision), []),
                }
            )
    return result


async def _bookkeeping_target(db: AsyncSession, device_id: int, snapshot: dict, *, certified: bool = False):
    if not await _authorized(
        db,
        device_id,
        snapshot["stream"],
        snapshot["frozen_revision"],
        certified_snapshot=snapshot if certified else None,
    ):
        return None, None
    row = await _lock_tree(db, snapshot["fence"])
    if row is None or _bookkeeping(row) != snapshot["expected"]:
        return None, None
    attribute = snapshot["attribute"]
    state = None
    if attribute is not None:
        state = await _lock_attribute(db, row)
        if state is None or state.id != attribute["id"] or _attribute_observation(state) != attribute["expected"]:
            return None, None
    return row, state


async def matching_bookkeeping_rows(db: AsyncSession, device_id: int, snapshots: list) -> dict:
    """Re-read owned targets under the same terminal fences before route bookkeeping."""
    targets = {}
    for snapshot in snapshots:
        row, _state = await _bookkeeping_target(db, device_id, snapshot)
        if row is not None:
            targets[(row.__tablename__, row.id)] = row
    return targets


async def restore_bookkeeping(db: AsyncSession, device_id: int, snapshots: list) -> set[tuple[str, int]]:
    """Restore only fields preparation changed, preserving all other bookkeeping."""
    restored = set()
    for snapshot in snapshots:
        row, state = await _bookkeeping_target(db, device_id, snapshot)
        if row is None:
            continue
        if state is not None:
            state.sync_state = SyncState(snapshot["attribute"]["prior_sync_state"])
        restored.add((row.__tablename__, row.id))
    await db.flush()
    return restored


async def stamp_refused_bookkeeping(db: AsyncSession, device_id: int, snapshots: list, causes: dict) -> None:
    """Stamp named carriers under the same content, authorization, and observation fences."""
    for snapshot in snapshots:
        records = [
            cause
            for contributor in snapshot["contributors"]
            for cause in causes.get(
                (
                    contributor["stream"],
                    contributor["row"]["subject"],
                    contributor["row"]["key"],
                    contributor["settlement_cohort"],
                ),
                [],
            )
        ]
        if not records:
            continue
        row, state = await _bookkeeping_target(db, device_id, snapshot)
        if row is None:
            continue
        if hasattr(row, "last_apply_error"):
            row.last_apply_error = {
                "code": "refused",
                "refusals": list({content_digest(cause): cause for cause in records}.values()),
            }
        if state is not None:
            state.sync_state = SyncState.apply_failed
    await db.flush()


async def stamp_certified_bookkeeping(
    db: AsyncSession, device_id: int, snapshots: list, dispositions: dict, now
) -> None:
    """Stamp a carrier only when every logical contributor has certified success."""
    for snapshot in snapshots:
        if not all(
            dispositions.get(
                (logical["stream"], logical["row"]["subject"], logical["row"]["key"], logical["settlement_cohort"])
            )
            == "in_sync"
            for logical in snapshot["contributors"]
        ):
            continue
        row, state = await _bookkeeping_target(db, device_id, snapshot, certified=True)
        if row is None:
            continue
        if hasattr(row, "last_apply_at"):
            row.last_apply_at = now
            row.last_apply_error = None
        if state is not None:
            state.sync_state = SyncState.in_sync
    await db.flush()
