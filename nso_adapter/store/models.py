# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""ORM models for nso-adapter.

Schema aligns with docs/nso-adapter.md §5:
  device, managed_scope, interfaces, interface_attr_state, jobs
"""

from __future__ import annotations

import enum
import uuid
from datetime import datetime

from sqlalchemy import (
    DDL,
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    Sequence,
    String,
    Text,
    UniqueConstraint,
    event,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from nso_adapter.core.request_flags import PENDING_CLEAR_PROVENANCES, REMOVAL_MARKINGS
from nso_adapter.store.ddl import (
    execution_evidence_immutability_ddl,
    generation_carrier_immutability_ddl,
    generation_immutability_ddl,
    job_coalescible_immutability_ddl,
    job_terminal_evidence_immutability_ddl,
    link_fence_table_ddl,
    observation_immutability_ddl,
)
from nso_adapter.store.execution_evidence import validate_catalog_payload


class Base(DeclarativeBase):
    pass


SETTLEMENT_COHORT_SEQUENCE = Sequence("deployment_generation_settlement_cohort_seq", metadata=Base.metadata)


class MappingStatus(str, enum.Enum):
    mapped = "mapped"
    unmatched_device = "unmatched_device"
    unmatched_interfaces = "unmatched_interfaces"


class LastSyncStatus(str, enum.Enum):
    succeeded = "succeeded"
    # Interface sync succeeded but one or more routing surfaces failed to read from NSO
    # (their last-known rows are kept, so they may be stale). See Device.degraded_surfaces.
    partial = "partial"
    failed = "failed"


class JobStatus(str, enum.Enum):
    queued = "queued"
    running = "running"
    succeeded = "succeeded"
    failed = "failed"


class JobType(str, enum.Enum):
    sync = "sync"
    # value MUST equal the name: Enum(JobType) persists the member NAME, so a divergent
    # value silently misses a raw-value filter/write or DataErrors (was "detect-drift").
    detect_drift = "detect_drift"
    connect = "connect"
    apply = "apply"  # Phase 2: push accepted intent to NSO
    removal = "removal"  # async PUT-replace to revert removed intent (see core/removal.py)
    provision = "provision"  # async device onboarding into NSO (see core/onboarding.provision_nso_device)
    # Operator-triggered Sync-Now: same body as sync but READSEM grain c - the mirror
    # fan-out reads ONE atomic device-state-read build instead of the record-served doc.
    # Declared LAST: its migration appends via ALTER TYPE ADD VALUE, so the deployed pg
    # enum has it last — member order must match or the schema-parity gate diffs.
    sync_now = "sync_now"
    # Operator "Sync from NSO" (S5a): comprehensive CDB-only mirror read — all surfaces,
    # atomic, NO device sync-from. Declared LAST (same ADD VALUE append-order rule).
    sync_from_nso = "sync_from_nso"


class SyncState(str, enum.Enum):
    # Phase 1 statuses (device-config-layer, no intent ownership)
    imported = "imported"  # NetBox value matches last import from NSO
    changed = "changed"  # NSO now reports a value differing from NetBox (out-of-band change)
    error = "error"  # could not be evaluated
    unknown = "unknown"  # not yet synced
    # Phase 2 statuses (intent ownership established via apply)
    accepted = "accepted"  # operator accepted value in plugin; not yet deployed to NSO
    deploying = "deploying"  # apply job is actively writing this attribute to NSO
    in_sync = "in_sync"  # device matches deployed intent
    apply_failed = "apply_failed"  # NSO commit failed; last intent value unchanged
    drifted = "drifted"  # device has changed since intent was deployed


class ActiveAddress(str, enum.Enum):
    """Which management address NSO is currently dialing for a device.

    Stored as a plain String column (the house style for incremental tables — only the
    baseline uses native PG enums), with these constants for code-level clarity.
    """

    primary = "primary"  # NSO is on the device's primary management IP
    oob = "oob"  # failed over to the out-of-band IP


class Device(Base):
    __tablename__ = "devices"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    nso_instance: Mapped[str] = mapped_column(String(128))
    nso_device_name: Mapped[str] = mapped_column(String(256), index=True)
    netbox_device_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)
    # Monotonic generation of the mapped NSO source. Rekey increments it so a read
    # fetched before an A→B→A mapping change cannot publish against the new source.
    source_epoch: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1, server_default="1")
    # The X-Link-Seq of the link that last changed this device's control state (#1930).
    control_link_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    ned_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    # Last platform version learned from a capability probe — lets the capability
    # cache resolve this device's (ned_id, sw_version) key WITHOUT a live probe.
    sw_version: Mapped[str | None] = mapped_column(String(128), nullable=True)
    mapping_status: Mapped[MappingStatus] = mapped_column(Enum(MappingStatus), default=MappingStatus.mapped)
    last_sync_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_sync_status: Mapped[LastSyncStatus | None] = mapped_column(Enum(LastSyncStatus), nullable=True)
    # When last_sync_status == partial: the routing surfaces that failed to read from NSO on the
    # last sync (e.g. ["bgp", "ospf"]). Their mirror rows may be stale. NULL when nothing degraded.
    degraded_surfaces: Mapped[list | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())

    # Both identities are enforced in the DATABASE: two concurrent writers (a provision mapping, a
    # link) can both find nothing and both insert, and only these constraints decide the race.
    # netbox_device_id is unique only where non-null (a device provisioned into NSO without a
    # NetBox link is a legitimate leftover, and several may exist).
    __table_args__ = (
        UniqueConstraint("nso_instance", "nso_device_name", name="uq_device_nso_identity"),
        Index(
            "uq_device_netbox_device_id",
            "netbox_device_id",
            unique=True,
            postgresql_where=text("netbox_device_id IS NOT NULL"),
        ),
    )

    managed_scope: Mapped[list[ManagedScope]] = relationship(
        "ManagedScope", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    interfaces: Mapped[list[DbInterface]] = relationship(
        "DbInterface", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    jobs: Mapped[list[Job]] = relationship("Job", back_populates="device", lazy="raise")
    settings: Mapped[DeviceSettings | None] = relationship(
        "DeviceSettings", back_populates="device", uselist=False, cascade="all, delete-orphan", lazy="raise"
    )
    failover: Mapped[DeviceFailover | None] = relationship(
        "DeviceFailover", back_populates="device", uselist=False, cascade="all, delete-orphan", lazy="raise"
    )
    lag_interfaces: Mapped[list[LagInterface]] = relationship(
        "LagInterface", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    ip_addresses: Mapped[list[InterfaceIpAddress]] = relationship(
        "InterfaceIpAddress", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    snmp_communities: Mapped[list[SnmpCommunity]] = relationship(
        "SnmpCommunity", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    snmp_v3_users: Mapped[list[SnmpV3User]] = relationship(
        "SnmpV3User", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    snmp_hosts: Mapped[list[SnmpHost]] = relationship(
        "SnmpHost", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    snmp_system_info: Mapped[SnmpSystemInfo | None] = relationship(
        "SnmpSystemInfo", back_populates="device", uselist=False, cascade="all, delete-orphan", lazy="raise"
    )
    logging_hosts: Mapped[list[DeviceLoggingHost]] = relationship(
        "DeviceLoggingHost", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    logging_levels: Mapped[DeviceLoggingLevels | None] = relationship(
        "DeviceLoggingLevels", back_populates="device", uselist=False, cascade="all, delete-orphan", lazy="raise"
    )
    snmp_community_intents: Mapped[list[SnmpCommunityIntent]] = relationship(
        "SnmpCommunityIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    snmp_v3_user_intents: Mapped[list[SnmpV3UserIntent]] = relationship(
        "SnmpV3UserIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    snmp_host_intents: Mapped[list[SnmpHostIntent]] = relationship(
        "SnmpHostIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    snmp_system_info_intent: Mapped[SnmpSystemInfoIntent | None] = relationship(
        "SnmpSystemInfoIntent", back_populates="device", uselist=False, cascade="all, delete-orphan", lazy="raise"
    )
    static_routes: Mapped[list[DeviceStaticRoute]] = relationship(
        "DeviceStaticRoute", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    l2_saps: Mapped[list[DeviceL2Sap]] = relationship(
        "DeviceL2Sap", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    l2_sap_intents: Mapped[list[L2SapIntent]] = relationship(
        "L2SapIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    vlan_database: Mapped[list[DeviceVlan]] = relationship(
        "DeviceVlan", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    vlan_intents: Mapped[list[VlanIntent]] = relationship(
        "VlanIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    switchports: Mapped[list[DeviceSwitchport]] = relationship(
        "DeviceSwitchport", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    lag_bundle_intents: Mapped[list[LagBundleIntent]] = relationship(
        "LagBundleIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    switchport_intents: Mapped[list[SwitchportIntent]] = relationship(
        "SwitchportIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    static_route_intents: Mapped[list[StaticRouteIntent]] = relationship(
        "StaticRouteIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    logging_host_intents: Mapped[list[LoggingHostIntent]] = relationship(
        "LoggingHostIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    logging_levels_intent: Mapped[LoggingLevelsIntent | None] = relationship(
        "LoggingLevelsIntent", back_populates="device", uselist=False, cascade="all, delete-orphan", lazy="raise"
    )
    isis_processes: Mapped[list[DeviceIsisProcess]] = relationship(
        "DeviceIsisProcess", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    isis_interfaces: Mapped[list[DeviceIsisInterface]] = relationship(
        "DeviceIsisInterface", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    bfd_interfaces: Mapped[list[DeviceBfdInterface]] = relationship(
        "DeviceBfdInterface", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    bfd_intents: Mapped[list[BfdIntent]] = relationship(
        "BfdIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    svis: Mapped[list[DeviceSvi]] = relationship(
        "DeviceSvi", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    svi_intents: Mapped[list[SviIntent]] = relationship(
        "SviIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    subinterfaces: Mapped[list[DeviceSubinterface]] = relationship(
        "DeviceSubinterface", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    subinterface_intents: Mapped[list[SubinterfaceIntent]] = relationship(
        "SubinterfaceIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    interface_mtus: Mapped[list[DeviceInterfaceMtu]] = relationship(
        "DeviceInterfaceMtu", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    interface_mtu_intents: Mapped[list[InterfaceMtuIntent]] = relationship(
        "InterfaceMtuIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    isis_interface_intents: Mapped[list[IsisInterfaceIntent]] = relationship(
        "IsisInterfaceIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    isis_process_intents: Mapped[list[IsisProcessIntent]] = relationship(
        "IsisProcessIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    isis_flex_algo_intents: Mapped[list[IsisFlexAlgoIntent]] = relationship(
        "IsisFlexAlgoIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    isis_level_intents: Mapped[list[IsisLevelIntent]] = relationship(
        "IsisLevelIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    bgp_routers: Mapped[list[DeviceBgpRouter]] = relationship(
        "DeviceBgpRouter", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    bgp_router_intents: Mapped[list[BgpRouterIntent]] = relationship(
        "BgpRouterIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    route_policy_object_intents: Mapped[list[RoutePolicyObjectIntent]] = relationship(
        "RoutePolicyObjectIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    ospf_instances: Mapped[list[DeviceOspfInstance]] = relationship(
        "DeviceOspfInstance", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    ospf_interfaces: Mapped[list[DeviceOspfInterface]] = relationship(
        "DeviceOspfInterface", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    ospf_instance_intents: Mapped[list[OspfInstanceIntent]] = relationship(
        "OspfInstanceIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    ospf_interface_intents: Mapped[list[OspfInterfaceIntent]] = relationship(
        "OspfInterfaceIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    redistributions: Mapped[list[DeviceRedistribution]] = relationship(
        "DeviceRedistribution", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )
    redistribution_intents: Mapped[list[RedistributionIntent]] = relationship(
        "RedistributionIntent", back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )


class ManagedScope(Base):
    """One row per managed attribute per device (e.g. device_id=1, attribute='description')."""

    __tablename__ = "managed_scope"
    __table_args__ = (UniqueConstraint("device_id", "attribute"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(Integer, ForeignKey("devices.id"), index=True)
    attribute: Mapped[str] = mapped_column(String(64))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())

    device: Mapped[Device] = relationship("Device", back_populates="managed_scope")


class DbInterface(Base):
    """Interface identity record — one row per (device, interface name)."""

    __tablename__ = "interfaces"
    __table_args__ = (UniqueConstraint("device_id", "name"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(Integer, ForeignKey("devices.id"), index=True)
    name: Mapped[str] = mapped_column(String(256))
    netbox_interface_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    nso_if_key: Mapped[str | None] = mapped_column(String(256), nullable=True)
    # M27R: first-class logical-interface modeling. Empty/NULL for physical ports
    # and for Cisco/Junos (which keep the flat interface=physical model).
    parent_binding: Mapped[str | None] = mapped_column(String(256), nullable=True)
    kind: Mapped[str | None] = mapped_column(String(16), nullable=True)
    encap_tag: Mapped[str | None] = mapped_column(String(64), nullable=True)
    vrf: Mapped[str | None] = mapped_column(String(256), nullable=True)
    service: Mapped[str | None] = mapped_column(String(256), nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="interfaces")
    attr_states: Mapped[list[InterfaceAttrState]] = relationship(
        "InterfaceAttrState", back_populates="interface_obj", cascade="all, delete-orphan"
    )
    intent: Mapped[list[InterfaceIntent]] = relationship(
        "InterfaceIntent", back_populates="interface_obj", cascade="all, delete-orphan"
    )


class InterfaceAttrState(Base):
    """Per-attribute sync_state state — one row per (interface, attribute)."""

    __tablename__ = "interface_attr_state"
    __table_args__ = (UniqueConstraint("interface_id", "attribute"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    interface_id: Mapped[int] = mapped_column(Integer, ForeignKey("interfaces.id"), index=True)
    attribute: Mapped[str] = mapped_column(String(64))
    nso_value: Mapped[str | None] = mapped_column(Text, nullable=True)
    netbox_value: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Deployed intent is the single source of truth in InterfaceIntent (read by the
    # importer to decide Phase 1 vs Phase 2). There is intentionally no intent_value
    # cache here — a second copy is what caused the Phase-2 split-brain.
    sync_state: Mapped[SyncState] = mapped_column(Enum(SyncState), default=SyncState.unknown)
    last_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    interface_obj: Mapped[DbInterface] = relationship("DbInterface", back_populates="attr_states")


class Job(Base):
    __tablename__ = "jobs"
    __table_args__ = (
        CheckConstraint(
            "job_type <> 'removal' OR NOT coalescible",
            name="ck_job_removal_not_coalescible",
        ),
        CheckConstraint(
            "job_type <> 'provision' OR NOT coalescible",
            name="ck_job_provision_not_coalescible",
        ),
        CheckConstraint(
            "job_type <> 'provision' OR status NOT IN ('queued', 'running') OR device_id IS NULL",
            name="ck_job_active_provision_without_device",
        ),
        CheckConstraint(
            "job_type = 'provision' OR device_id IS NOT NULL OR status IN ('succeeded', 'failed')",
            name="ck_job_detached_non_provision_terminal",
        ),
        # The plugin's provision attempt id is the idempotency key of one provision job.
        UniqueConstraint("provision_attempt_id", name="uq_job_provision_attempt_id"),
        CheckConstraint(
            "provision_attempt_id IS NULL OR job_type = 'provision'",
            name="ck_job_attempt_id_only_on_provision",
        ),
        # One queued coalescible job per device and type; core.jobs keeps its inference target together.
        Index(
            "uq_job_queued_per_device_type",
            "device_id",
            "job_type",
            unique=True,
            postgresql_where=text("status = 'queued' AND coalescible"),
        ),
        # At most one ACTIVE provision per (nso_instance, device_name) — the dedupe key for
        # rows the index above cannot reach, because a provision runs before the adapter
        # Device exists and so carries device_id NULL.
        #
        # Covers RUNNING as well as queued, unlike the per-device index: a provision has no
        # successor semantics. Re-admitting one mid-flight repeats the NSO node creation,
        # the host-key fetch and the sync-from against a device already being onboarded.
        Index(
            "uq_job_active_provision_pair",
            text("(context ->> 'nso_instance')"),
            text("(context ->> 'device_name')"),
            unique=True,
            postgresql_where=text("status IN ('queued', 'running') AND job_type = 'provision'"),
        ),
        # Appendix S §3.3: the settlement sequence is unique PER DEVICE, and only where it
        # was allocated. NULLs are distinct, so neither the unsequenced rows (queued and
        # running) nor the rows offboard DETACHED (device_id nulled, settle_seq kept as
        # history) collide with each other. This one index also IS the feed's access path —
        # one device's sequenced jobs, walked ascending from a cursor — so the non-unique
        # twin §3.3 also specified would be pure write cost.
        Index(
            "uq_job_settle_seq_per_device",
            "device_id",
            "settle_seq",
            unique=True,
            postgresql_where=text("settle_seq IS NOT NULL"),
        ),
        # Every job of one device, by id: the candidate probe's watermark reads under the projection lock.
        Index("ix_job_device_id", "device_id", "id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_type: Mapped[JobType] = mapped_column(Enum(JobType))
    status: Mapped[JobStatus] = mapped_column(Enum(JobStatus), default=JobStatus.queued)
    coalescible: Mapped[bool] = mapped_column(Boolean, nullable=False)
    device_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("devices.id"), nullable=True)
    result: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    error: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    # Phase 2: apply jobs snapshot interface_intent rows here at job start
    context: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())
    # Layer B (durable worker): set when a worker claims the job; heartbeat_at is
    # refreshed periodically while it runs so a crashed/hung job can be detected
    # and requeued (or failed) on the next startup.
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Appendix S §3.1: the per-execution token, bumped in the same UPDATE that moves the
    # row queued -> running and compared by every terminal write. A status-only predicate
    # cannot tell a successor's run from the abandoned one it replaced.
    run_attempt: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"), default=0)
    # Appendix S §3.3: the per-device settlement sequence, allocated in the terminal
    # transaction from :class:`DeviceSettleCounter` under a row lock held to COMMIT, which is
    # what makes allocation order equal COMMIT order per device. NULL until then — a queued or
    # running job is invisible to an ascending ``settle_seq > :cursor`` page for free.
    settle_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # Set on every provision the plugin admits; NULL only on provisions admitted before #1732.
    provision_attempt_id: Mapped[uuid.UUID | None] = mapped_column(PGUUID(as_uuid=True), nullable=True)

    device: Mapped[Device | None] = relationship("Device", back_populates="jobs")


class DeviceSettleCounter(Base):
    """The per-device allocator behind ``Job.settle_seq`` (Appendix S §3.3).

    One row per device, created WITH the device and cascaded away with it. Never created
    from a terminal transaction: the first insert's FK check takes ``FOR KEY SHARE`` on
    ``devices``, offboard holds ``devices FOR UPDATE`` and then reaches for ``jobs``, and a
    lazy insert would close that cycle into a deadlock. A missing row is a hard failure
    repaired by :func:`store.device_settle.ensure_settle_counters`, never a lazy create.

    Allocation is a plain ``UPDATE … SET last_seq = last_seq + 1 … RETURNING`` that changes
    no FK column and so takes no lock on ``devices`` at all. A rival on the same device blocks
    on this row until the allocating transaction commits or aborts.
    """

    __tablename__ = "device_settle_counter"

    device_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("devices.id", ondelete="CASCADE"), primary_key=True, autoincrement=False
    )
    last_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"), default=0)


class GenerationMode(str, enum.Enum):
    """How a deployment generation reaches NSO (#1522 §G1).

    ``networked`` commits to the device; ``detach`` commits ``no-networking`` and re-aligns
    CDB with a sync-from, dropping service governance without touching the device (#106).
    The mode is part of the generation's identity: two adjacent generations of different
    modes may never be coalesced into one device write.
    """

    networked = "networked"
    detach = "detach"


class GenerationStatus(str, enum.Enum):
    """A deployment generation's lifecycle (#1522 §G1 + §H2's success barrier).

    ``settled`` and ``abandoned`` are the only statuses a successor may cross. ``failed``
    (the executing job reported a failure) and ``outcome_unknown`` (nobody observed the
    outcome — a crashed or revoked run) both BLOCK every later generation of the device
    until the head is retried into ``settled`` or explicitly reconciled to ``abandoned``.
    """

    pending = "pending"
    running = "running"
    settled = "settled"
    failed = "failed"
    outcome_unknown = "outcome_unknown"
    abandoned = "abandoned"


class DeviceGenerationCounter(Base):
    """Per-device generation allocator AND the projection serialization point (#1522 §G1).

    Two jobs, one row, deliberately: the sequence must equal the order in which projection
    mutations COMMIT, so the row lock that orders the allocation is the same lock that keeps
    two device-projection writers from interleaving. Every accepted projection write takes
    it (``core.generation.lock_projection``) before it reads anything the document is built
    from, which is what gives generation creation the single consistent snapshot §G1 calls
    for without an isolation-level change (see the module docstring).

    Created lazily by an upsert, unlike :class:`DeviceSettleCounter`. The caller already
    holds ``devices FOR NO KEY UPDATE`` (``lock_projection``'s ``key_share=True`` lock,
    which still excludes rival writers but admits FK ``FOR KEY SHARE`` validation), so
    creation stays on the shared device-before-counter graph.
    """

    __tablename__ = "device_generation_counter"

    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), primary_key=True, autoincrement=False
    )
    last_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"), default=0)


class DeviceProjectionStream(Base):
    """One projection STREAM's revision triple for a device (#1522 §G2).

    The row is per endpoint stream, not per document section: sixteen streams compose
    fourteen families, and a stream owns an explicit set of intent tables
    (:mod:`core.projection`). Keying this at section grain let a normal ``ip`` push authorize
    the interface ATTRIBUTES an un-promoted store-only repair had left in the store, and the
    same for the two IS-IS lanes.

    * ``desired_revision`` — bumped by ANY accepted write, store-only and backfill included.
    * ``authorized_revision`` — the desired revision a NORMAL claim promoted into a
      generation. Store-only and backfill writes never advance it, which is what stops an
      un-authorized store repair from riding along on the next device write (#103).
    * ``applied_revision`` — settlement's compare-and-set target: the revision the EXECUTED
      generation carried, never the current one. Separate from ``authorized_revision``
      because promotion happens at generation creation (§H4) while the proof of application
      only exists at settlement; folding the two would stamp a newer raw row as applied.

    ``source_push_seq`` is the plugin's ``X-Push-Seq`` for the write that last bumped
    ``desired_revision`` — the provenance a replayed push is recognised by.
    """

    __tablename__ = "device_projection_stream"
    __table_args__ = (
        UniqueConstraint("device_id", "stream", name="uq_projection_stream"),
        CheckConstraint(
            "(prepared_revision IS NULL AND prepared_tables IS NULL AND prepared_deletions IS NULL AND "
            "prepared_source_revision IS NULL AND prepared_source_digest IS NULL) OR "
            "(prepared_revision IS NOT NULL AND prepared_tables IS NOT NULL AND prepared_deletions IS NOT NULL AND "
            "prepared_source_revision IS NOT NULL AND prepared_source_digest IS NOT NULL)",
            name="ck_projection_stream_prepared_slot",
        ),
        CheckConstraint(
            "prepared_revision IS NULL OR (prepared_revision > 0 AND prepared_revision <= desired_revision)",
            name="ck_projection_stream_prepared_revision",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    stream: Mapped[str] = mapped_column(String(32), nullable=False)
    desired_revision: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"), default=0)
    authorized_revision: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"), default=0)
    applied_revision: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"), default=0)
    source_push_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    #: The FRAGMENT this stream owns, as of its last PROMOTION: ``{table: [row, …]}`` for the
    #: tables the stream owns and no others. A generation's document composes each section
    #: from its streams' fragments, so the document is the complete outbound device document
    #: and never an omission that would read as "delete this family" (#1522 §G1).
    #: NULL means no current authorized fragment or document contribution; device configuration can still exist.
    authorized_document: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    #: The PREPARED SLOT of an out-of-protocol stream (#1612): the snapshot one Apply POST
    #: stored, the revision that selects it, the deletion provenance resolved against the
    #: authorized roots at that moment, and its source revision and digest (#1685). The five are
    #: null together or present together, and a present revision is one this device really
    #: reached, so a slot can never name a state no write stands behind. Tables ONLY, with no
    #: execution metadata: the fragment is frozen at authorization, inside the Apply that promotes it.
    prepared_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    prepared_tables: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    prepared_deletions: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    prepared_source_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    prepared_source_digest: Mapped[str | None] = mapped_column(String(64), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())


class StreamPendingClear(Base):
    """A stream whose unset intent is not yet known to have reached the device."""

    __tablename__ = "stream_pending_clear"
    __table_args__ = (
        UniqueConstraint("device_id", "stream", name="uq_stream_pending_clear"),
        CheckConstraint(
            f"provenance IN ({', '.join(repr(provenance) for provenance in PENDING_CLEAR_PROVENANCES)})",
            name="ck_stream_pending_clear_provenance",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False)
    stream: Mapped[str] = mapped_column(String(32), nullable=False)
    provenance: Mapped[str] = mapped_column(String(16), nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=func.now())


class IntentPushReceipt(Base):
    """The last admitted keyed push per (device, section) — the replay boundary (#1522 §G2).

    One row per device+section, REPLACED as the sequence advances. The generation chain
    already keeps per-push history (``DeploymentGeneration.source_push_seq``), so nothing
    needs a per-sequence receipt archive; admission only ever asks about the LATEST one:

    * same ``push_seq`` + same ``request_digest`` + same MODE → replay, return ``response``
      verbatim, apply nothing;
    * same ``push_seq`` + a different digest or a different mode → refuse
      (``sequence_reuse``);
    * a LOWER ``push_seq`` → refuse (``stale``);
    * a higher ``push_seq`` → admit, and this row becomes that push's receipt.

    ``request_digest`` is sha256 over the canonical JSON of the RAW wire body, so two
    deliveries of the same push digest alike whatever the store does with them. The digest
    does NOT cover the request MODE — the body says nothing about ``?store_only``,
    ``?delete_origin``, or ``?backfill_only``. The three flags are stored as columns and
    compared alongside it, because one body under two modes is two different operations.
    ``section`` holds the intent-ENDPOINT vocabulary (:mod:`core.intent_protocol`), one
    receipt per outbox STREAM, which is why ``ip`` and ``interface_config`` are separate rows
    even though they compose into one projection family. The code calls that vocabulary
    ``stream``; the column keeps the name the receipt table's shape is pinned on.

    The row is written in the SAME transaction as the mutation it admits: a receipt for an
    operation that rolled back would make the retry a silent no-op.
    """

    __tablename__ = "intent_push_receipt"
    __table_args__ = (UniqueConstraint("device_id", "section", name="uq_push_receipt_device_section"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    section: Mapped[str] = mapped_column(String(32), nullable=False)
    push_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    request_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    #: The admitted delivery's ``?store_only=true`` / ``?delete_origin=true`` /
    #: ``?backfill_only=true``, canonicalised to booleans by the same parser the middleware
    #: uses. Part of the admission identity: one body under two of these modes is two
    #: different operations, and a backfill-only pass in particular writes a completely
    #: different set of rows than the ordinary push it would otherwise replay as (#1503 §4.4).
    store_only: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    delete_origin: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    backfill_only: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    #: The response body this push returned, replayed byte for byte on a repeat delivery.
    response: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    status_code: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("200"), default=200)
    #: The generation this push authorized: the LAST one it enqueued — the apply generation
    #: when the push enqueued one, else the final removal generation. NULL when the push
    #: enqueued none: store-only authorizes no deployment, and a push that changed nothing
    #: has none to name.
    generation_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("deployment_generation.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())


class DeploymentApplyAttempt(Base):
    """One durable manual Apply admission and its complete replay body."""

    __tablename__ = "deployment_apply_attempt"
    __table_args__ = (
        UniqueConstraint("id", "device_id", name="uq_apply_attempt_id_device"),
        Index("ix_apply_attempt_device", "device_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    device_id: Mapped[int] = mapped_column(Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False)
    selected: Mapped[dict] = mapped_column(JSONB, nullable=False)
    admission_state: Mapped[str] = mapped_column(Text, nullable=False)
    http_status: Mapped[int] = mapped_column(Integer, nullable=False)
    response: Mapped[dict] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=func.now())


class DeploymentGeneration(Base):
    """One immutable, ordered unit of device deployment (#1522 §G1).

    The document is stored VERBATIM as JSON with the row — there is no second normalized
    schema for it, and nothing rewrites it after creation. A retry re-executes this exact
    document under this exact mode, which is what makes the success barrier (§H2) safe: the
    head is retried, never rebuilt from a store that has moved on.

    ``seq`` is allocated from :class:`DeviceGenerationCounter` under its row lock, so per
    device the sequence equals the commit order of the mutations that created the
    generations. Execution follows ``seq``, and generation N+1 may not start until N is
    ``settled`` (or explicitly ``abandoned``).

    ``job_id`` is the job that carries this generation to NSO. Several ADJACENT generations
    of the SAME mode may share one job (the queued-winner coalescing that already exists);
    a generation may never join a job carrying the other mode — a networked apply absorbing
    a detach would retract config the detach exists to leave alone (#106).
    """

    __tablename__ = "deployment_generation"
    __table_args__ = (
        UniqueConstraint("device_id", "seq", name="uq_generation_seq_per_device"),
        ForeignKeyConstraint(
            ["apply_attempt_id", "device_id"],
            ["deployment_apply_attempt.id", "deployment_apply_attempt.device_id"],
            name="fk_generation_apply_attempt",
            ondelete="NO ACTION",
            deferrable=True,
            initially="DEFERRED",
        ),
        Index("ix_generation_device_status", "device_id", "status"),
        Index("ix_generation_job", "job_id"),
        Index(
            "ix_generation_device_apply_attempt",
            "device_id",
            "apply_attempt_id",
            postgresql_where=text("apply_attempt_id IS NOT NULL"),
        ),
        Index(
            "ix_generation_settlement_cohort",
            "settlement_cohort",
            postgresql_where=text("settlement_cohort IS NOT NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    mode: Mapped[GenerationMode] = mapped_column(Enum(GenerationMode), nullable=False)
    status: Mapped[GenerationStatus] = mapped_column(
        Enum(GenerationStatus), nullable=False, default=GenerationStatus.pending
    )
    #: The exact full document this generation deploys. Immutable after INSERT.
    document: Mapped[dict] = mapped_column(JSON, nullable=False)
    #: sha256 over (mode, canonical document). Proves a retry re-sent the same bytes.
    digest: Mapped[str] = mapped_column(String(64), nullable=False)
    #: Per YANG list, the keys this generation's document is allowed to drop — what the
    #: collateral guard may watch disappear.
    allowed_removal_keys: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    #: stream -> the plugin ``X-Push-Seq`` that authorized it. Provenance for replay.
    source_push_seq: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    #: stream -> the desired revision this document was built from. Settlement CASes
    #: exactly these, never whatever the store holds when the job finishes.
    stream_revisions: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    #: Every generation one intent request promotes shares a non-null value: the
    #: marking-split removals and the companion auto-apply. NULL when the request promotes
    #: at most one generation, when it is store_only, and for reissue generations, so
    #: unrelated deployments of the same revision cannot block each other's settlement.
    settlement_cohort: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    #: For a generation a removal produced: the job context that executes it (scope, the
    #: allowed removal keys, ``detach``, ``force``, vault refs). It lives HERE and not only
    #: on the job because a retry of a blocked detach has to rebuild a job that commits the
    #: same operation, and the failed job's row is not a safe place to read it back from.
    #: NULL for a generation an apply produced — those need no context beyond the document.
    removal_context: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    apply_attempt_id: Mapped[uuid.UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        nullable=True,
    )
    job_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("jobs.id", ondelete="SET NULL"), nullable=True)
    #: Terminal carrier evidence survives the SET NULL relationship above and job pruning.
    carrier_job_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    carrier_job_status: Mapped[str | None] = mapped_column(Text, nullable=True)
    carrier_job_result: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True), nullable=True)
    carrier_job_error: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True), nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"), default=0)
    last_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())
    settled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


# create_all installs the same live triggers as the Alembic schema path.
for _statement in job_coalescible_immutability_ddl():
    event.listen(Job.__table__, "after_create", DDL(_statement))
for _statement in generation_immutability_ddl():
    event.listen(DeploymentGeneration.__table__, "after_create", DDL(_statement))
for _statement in generation_carrier_immutability_ddl():
    event.listen(DeploymentGeneration.__table__, "after_create", DDL(_statement))
for _statement in job_terminal_evidence_immutability_ddl():
    event.listen(Job.__table__, "after_create", DDL(_statement))


class ApplyExecutionAttempt(Base):
    """Frozen send membership and private restoration evidence for one worker run."""

    __tablename__ = "apply_execution_attempt"
    __table_args__ = (
        UniqueConstraint("job_id", "run_attempt", name="uq_execution_attempt_job_run"),
        UniqueConstraint("job_correlation_id", "run_attempt", name="uq_execution_attempt_correlation_run"),
        CheckConstraint("run_attempt > 0", name="ck_execution_attempt_run"),
        CheckConstraint("operation_kind IN ('apply', 'removal')", name="ck_execution_attempt_operation"),
        CheckConstraint("phase IN ('prepared', 'response_recorded', 'terminal')", name="ck_execution_attempt_phase"),
        CheckConstraint(
            "response_phase IS NULL OR response_phase IN ('pre_commit_dry_run', 'commit', 'post_commit_verification')",
            name="ck_execution_attempt_response_phase",
        ),
        CheckConstraint(
            "jsonb_typeof(response_classification) = 'object'", name="ck_execution_attempt_response_classification"
        ),
        Index("ix_execution_attempt_device_generation", "device_id", "generation_id"),
        Index("ix_execution_attempt_removal_authority", "removal_tombstone_ids", postgresql_using="gin"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(Integer, ForeignKey("devices.id", ondelete="CASCADE"))
    generation_id: Mapped[int] = mapped_column(Integer, ForeignKey("deployment_generation.id", ondelete="CASCADE"))
    job_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("jobs.id", ondelete="SET NULL"), nullable=True)
    job_correlation_id: Mapped[int] = mapped_column(Integer)
    run_attempt: Mapped[int] = mapped_column(Integer)
    operation_kind: Mapped[str] = mapped_column(String(16))
    document_digest: Mapped[str] = mapped_column(String(64))
    claim_token: Mapped[str] = mapped_column(String(64))
    stream_revisions: Mapped[dict] = mapped_column(JSONB)
    generation_authorities: Mapped[list] = mapped_column(JSONB)
    manual_attempt_id: Mapped[uuid.UUID | None] = mapped_column(PGUUID(as_uuid=True), nullable=True)
    removal_tombstone_ids: Mapped[list] = mapped_column(JSONB)
    logical_membership: Mapped[list] = mapped_column(JSONB)
    attempted_carriers: Mapped[list] = mapped_column(JSONB)
    safe_origins: Mapped[list] = mapped_column(JSONB)
    prior_bookkeeping: Mapped[list] = mapped_column(JSONB)
    phase: Mapped[str] = mapped_column(String(32), default="prepared", server_default=text("'prepared'"))
    response_phase: Mapped[str | None] = mapped_column(String(32), nullable=True)
    response_classification: Mapped[dict] = mapped_column(JSONB, default=dict, server_default=text("'{}'::jsonb"))
    commit_acknowledged: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now())


class RowOutcome(Base):
    """One logical disposition, with a separate frozen count and stamp carrier."""

    __tablename__ = "row_outcome"
    __table_args__ = (
        UniqueConstraint(
            "execution_attempt_id",
            "stream",
            "row_subject",
            "row_key",
            "settlement_cohort",
            name="uq_row_outcome_logical_identity",
            postgresql_nulls_not_distinct=True,
        ),
        CheckConstraint(
            "disposition IN ('in_sync', 'refused', 'not_applied', 'unavailable')",
            name="ck_row_outcome_disposition",
        ),
        CheckConstraint(
            "(disposition = 'refused' AND jsonb_array_length(refusals) > 0) OR "
            "(disposition <> 'refused' AND refusals = '[]'::jsonb)",
            name="ck_row_outcome_refusals",
        ),
        Index("ix_row_outcome_attempt", "execution_attempt_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    execution_attempt_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("apply_execution_attempt.id", ondelete="CASCADE"),
    )
    stream: Mapped[str] = mapped_column(String(64))
    row_subject: Mapped[str] = mapped_column(String(128))
    row_key: Mapped[str] = mapped_column(String(64))
    settlement_cohort: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    source_identity: Mapped[list] = mapped_column(JSONB)
    logical_identity: Mapped[dict] = mapped_column(JSONB)
    carrier_identity: Mapped[dict] = mapped_column(JSONB)
    disposition: Mapped[str] = mapped_column(String(16))
    refusals: Mapped[list] = mapped_column(JSONB)


for _statement in execution_evidence_immutability_ddl():
    event.listen(RowOutcome.__table__, "after_create", DDL(_statement))


@event.listens_for(RowOutcome, "before_insert")
def _validate_outcome_catalog(_mapper, _connection, outcome: RowOutcome) -> None:
    validate_catalog_payload(outcome.refusals)


class DeviceSettings(Base):
    """Per-device settings from the plugin's NSODeviceManagement model (Phase 2).

    Written only by the link (``PUT /api/v1/netbox-devices/{id}/link``, #1930). Kept separate
    from ``Device`` so all plugin-sourced settings are obviously plugin-sourced.
    """

    __tablename__ = "device_settings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(Integer, ForeignKey("devices.id"), unique=True, index=True)
    auto_apply: Mapped[bool] = mapped_column(Boolean, default=False)
    # Sync-from the device before each apply to clear NSO/device out-of-sync (a timed-out
    # or partial commit leaves the CDB inconsistent and the next apply is refused). Default
    # on; can be disabled per device for NEDs that already sync-on-connect.
    sync_before_apply: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())

    device: Mapped[Device] = relationship("Device", back_populates="settings")


class DeviceFailover(Base):
    """Management-IP failover state for a device — one row per device.

    The primary/OOB IPs are plugin-sourced (from NetBox) and the rest is failover oper
    state maintained by the scheduler probe loop. Kept separate from ``Device`` so the
    plugin-sourced inputs and the failover bookkeeping stay obviously failover-scoped.
    See the mgmt-IP-failover plan: NSO probes reachability, the adapter switches the
    device address between primary and OOB with hysteresis.
    """

    __tablename__ = "device_failover"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), unique=True, index=True
    )
    # Plugin-sourced management addresses (NetBox primary_ip / oob_ip, host only).
    primary_ip: Mapped[str | None] = mapped_column(String(64), nullable=True)
    oob_ip: Mapped[str | None] = mapped_column(String(64), nullable=True)
    # Which address NSO is currently dialing (ActiveAddress value).
    active_address: Mapped[str] = mapped_column(
        String(16), default=ActiveAddress.primary.value, server_default=text("'primary'")
    )
    # Hysteresis counters (reset to 0 on any real state transition).
    consecutive_failures: Mapped[int] = mapped_column(Integer, default=0, server_default=text("0"))
    consecutive_successes: Mapped[int] = mapped_column(Integer, default=0, server_default=text("0"))
    # Operator set the NSO address to something we don't manage → stop fighting them.
    manual_override: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    # Failback needs attention: NSO's current address could not be read, or a plugin report
    # conflicts with the OOB address the device is actively using.
    failback_blocked_reason: Mapped[str | None] = mapped_column(String(32), nullable=True)
    # Proactive fallback-health: is the OOB path known-good while we're on primary? (None=unknown)
    oob_healthy: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    oob_health_result: Mapped[str | None] = mapped_column(String(16), nullable=True)
    oob_health_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    oob_health_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_probe_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_probe_result: Mapped[str | None] = mapped_column(String(16), nullable=True)
    last_probe_target: Mapped[str | None] = mapped_column(String(16), nullable=True)
    last_probe_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_switch_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Staggering bookkeeping — per-address due times so the fleet isn't probed in lockstep.
    next_primary_probe_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    next_oob_probe_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())

    device: Mapped[Device] = relationship("Device", back_populates="failover")


class FailoverConfig(Base):
    """Global mgmt-IP failover tuning — a one-row singleton (id=1), operator-editable.

    The plugin's ``NSOFailoverSettings`` singleton pushes these here; the base-tick reads
    them **live** each run, so a change takes effect on the next tick without rescheduling
    APScheduler (the per-device ``next_*_probe_at`` due-times make "reschedule" a config read).
    When no row exists, the scheduler falls back to the static ``SchedulerConfig`` defaults.
    Defaults below are the prod values confirmed by the perf spike (see docs/failover-perf-spike.md):
    probe concurrently (the load lever, since an unreachable connect blocks ~probe_timeout).
    """

    __tablename__ = "failover_config"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    # Operator live on/off (distinct from the deployment-level ``enable_failover`` static flag
    # that registers the base-tick job at all). When False the tick is a no-op.
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"))
    primary_probe_interval: Mapped[int] = mapped_column(Integer, default=15, server_default=text("15"))  # minutes
    oob_probe_interval: Mapped[int] = mapped_column(Integer, default=360, server_default=text("360"))  # minutes (6h)
    failure_threshold: Mapped[int] = mapped_column(Integer, default=3, server_default=text("3"))
    success_threshold: Mapped[int] = mapped_column(Integer, default=5, server_default=text("5"))
    probe_timeout: Mapped[float] = mapped_column(Float, default=10.0, server_default=text("10.0"))  # seconds
    active_probe_timeout: Mapped[float] = mapped_column(Float, default=45.0, server_default=text("45.0"))
    # Spike-derived: probe due devices concurrently under this cap so simultaneously-down
    # devices cost ceil(n/concurrency)·timeout, not n·timeout.
    probe_concurrency: Mapped[int] = mapped_column(Integer, default=8, server_default=text("8"))
    # Safety belt: at most this many disruptive flips (set_address+disconnect+connect) per tick.
    max_flips_per_tick: Mapped[int] = mapped_column(Integer, default=8, server_default=text("8"))
    sync_from_after_switch: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())


class InterfaceIntent(Base):
    """Intent mirror — one row per (interface, attribute), set by PUT /devices/{id}/intent.

    The plugin owns intent; this table is the adapter's mirror.  Apply workers
    read only this mirror, never the live plugin state.
    """

    __tablename__ = "interface_intent"
    __table_args__ = (UniqueConstraint("interface_id", "attribute"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    interface_id: Mapped[int] = mapped_column(Integer, ForeignKey("interfaces.id"), index=True)
    attribute: Mapped[str] = mapped_column(String(64))
    intent_value: Mapped[str | None] = mapped_column(Text, nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    interface_obj: Mapped[DbInterface] = relationship("DbInterface", back_populates="intent")


class LagInterface(Base):
    __tablename__ = "lag_interface"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    lag_id: Mapped[int] = mapped_column(Integer, nullable=False)
    last_refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    refresh_source: Mapped[str] = mapped_column(String(64), nullable=False)
    __table_args__ = (UniqueConstraint("device_id", "name", name="uq_laginterface_device_name"),)

    device: Mapped[Device] = relationship("Device", back_populates="lag_interfaces")
    members: Mapped[list[LagMember]] = relationship(
        "LagMember", back_populates="lag_interface", cascade="all, delete-orphan"
    )


class LagMember(Base):
    __tablename__ = "lag_member"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    lag_interface_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("lag_interface.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(256), nullable=False)
    mode: Mapped[str] = mapped_column(String(32), nullable=False)
    __table_args__ = (UniqueConstraint("lag_interface_id", "interface_name", name="uq_lagmember_lag_iface"),)

    lag_interface: Mapped[LagInterface] = relationship("LagInterface", back_populates="members")


class LagBundleConfig(Base):
    """Read-mirror of LACP bundle configuration parameters from NSO."""

    __tablename__ = "lag_bundle_config"
    __table_args__ = (UniqueConstraint("device_id", "lag_id", name="uq_lag_bundle_config_device_lag"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    lag_id: Mapped[int] = mapped_column(Integer, nullable=False)
    min_links: Mapped[int | None] = mapped_column(Integer, nullable=True)
    system_priority: Mapped[int | None] = mapped_column(Integer, nullable=True)
    system_id: Mapped[str | None] = mapped_column(String(17), nullable=True)
    timer: Mapped[str | None] = mapped_column(String(8), nullable=True)
    admin_key: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # NX-P2 vPC preserve/REFUSE: True when the NX port-channel carries a per-bundle vPC
    # discriminator (vpc <id>/peer-link/orphan-port). The lag-reconciler refuses such a bundle
    # zero-write, so the plugin must NOT offer it for accept — this flag carries the reader's
    # signal to the plugin so it can gate/badge it (a vPC bundle never enters a writable intent).
    vpc_sensitive: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(64), nullable=False, default="never")

    members: Mapped[list[LagMemberConfig]] = relationship(
        "LagMemberConfig", back_populates="bundle", cascade="all, delete-orphan", lazy="raise"
    )


class LagMemberConfig(Base):
    """Read-mirror of LACP member port parameters from NSO."""

    __tablename__ = "lag_member_config"
    __table_args__ = (UniqueConstraint("lag_bundle_id", "interface_name", name="uq_lag_member_config_bundle_iface"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    lag_bundle_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("lag_bundle_config.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    mode: Mapped[str | None] = mapped_column(String(16), nullable=True)
    port_priority: Mapped[int | None] = mapped_column(Integer, nullable=True)

    bundle: Mapped[LagBundleConfig] = relationship("LagBundleConfig", back_populates="members")


class LagBundleIntent(Base):
    """Write-owned desired state for one LAG bundle."""

    __tablename__ = "lag_bundle_intent"
    __table_args__ = (
        UniqueConstraint("device_id", "name", name="uq_lag_bundle_intent_identity"),
        UniqueConstraint(
            "device_id", "lag_id", name="uq_lag_bundle_intent_device_lag", deferrable=True, initially="DEFERRED"
        ),
        CheckConstraint(
            "lag_id IS NULL OR lag_id BETWEEN 0 AND 4294967295",
            name="ck_lag_bundle_intent_lag_id_uint32",
        ),
        CheckConstraint(
            "min_links IS NULL OR min_links BETWEEN 0 AND 65535",
            name="ck_lag_bundle_intent_min_links_uint16",
        ),
        CheckConstraint(
            "system_priority IS NULL OR system_priority BETWEEN 0 AND 65535",
            name="ck_lag_bundle_intent_system_priority_uint16",
        ),
        CheckConstraint(
            "admin_key IS NULL OR admin_key BETWEEN 0 AND 65535",
            name="ck_lag_bundle_intent_admin_key_uint16",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    lag_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    min_links: Mapped[int | None] = mapped_column(Integer, nullable=True)
    system_priority: Mapped[int | None] = mapped_column(Integer, nullable=True)
    system_id: Mapped[str | None] = mapped_column(String(17), nullable=True)
    timer: Mapped[str | None] = mapped_column(String(8), nullable=True)
    admin_key: Mapped[int | None] = mapped_column(Integer, nullable=True)
    accepted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="lag_bundle_intents")
    members: Mapped[list[LagMemberIntent]] = relationship(
        "LagMemberIntent", back_populates="bundle", cascade="all, delete-orphan", lazy="raise"
    )


class LagMemberIntent(Base):
    """Write-owned desired state for one member of a LAG bundle."""

    __tablename__ = "lag_member_intent"
    __table_args__ = (
        UniqueConstraint("lag_bundle_id", "interface_name", name="uq_lag_member_intent_identity"),
        CheckConstraint(
            "port_priority IS NULL OR port_priority BETWEEN 0 AND 65535",
            name="ck_lag_member_intent_port_priority_uint16",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    lag_bundle_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("lag_bundle_intent.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    mode: Mapped[str | None] = mapped_column(String(16), nullable=True)
    port_priority: Mapped[int | None] = mapped_column(Integer, nullable=True)

    bundle: Mapped[LagBundleIntent] = relationship("LagBundleIntent", back_populates="members")


class DeviceVlan(Base):
    """Read mirror of a device's VLAN database. Full-replace per refresh."""

    __tablename__ = "device_vlan"
    __table_args__ = (UniqueConstraint("device_id", "vlan_id", name="uq_devicevlan_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    vlan_id: Mapped[int] = mapped_column(Integer, nullable=False)
    name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")
    device: Mapped[Device] = relationship("Device", back_populates="vlan_database")


class VlanIntent(Base):
    """Write-path intent for a VLAN-database entry (vid + name) accepted by the operator."""

    __tablename__ = "vlan_intent"
    __table_args__ = (UniqueConstraint("device_id", "vlan_id", name="uq_vlanintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    vlan_id: Mapped[int] = mapped_column(Integer, nullable=False)
    name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="vlan_intents")


class SwitchportIntent(Base):
    """Write-owned desired state for one L2 switchport."""

    __tablename__ = "switchport_intent"
    __table_args__ = (
        UniqueConstraint("device_id", "interface_name", name="uq_switchport_intent_identity"),
        CheckConstraint(
            "untagged_vlan IS NULL OR untagged_vlan BETWEEN 0 AND 65535",
            name="ck_switchport_intent_untagged_vlan_uint16",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    mode: Mapped[str | None] = mapped_column(String(16), nullable=True)
    untagged_vlan: Mapped[int | None] = mapped_column(Integer, nullable=True)
    accepted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="switchport_intents")
    tagged_vlans: Mapped[list[SwitchportTaggedVlanIntent]] = relationship(
        "SwitchportTaggedVlanIntent",
        back_populates="switchport",
        cascade="all, delete-orphan",
        lazy="raise",
    )


class SwitchportTaggedVlanIntent(Base):
    """One tagged VLAN leaf-list value owned by a switchport intent."""

    __tablename__ = "switchport_tagged_vlan_intent"
    __table_args__ = (
        UniqueConstraint("switchport_id", "vlan_id", name="uq_switchport_tagged_vlan_intent_identity"),
        CheckConstraint(
            "vlan_id BETWEEN 0 AND 65535",
            name="ck_switchport_tagged_vlan_intent_vlan_id_uint16",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    switchport_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("switchport_intent.id", ondelete="CASCADE"), nullable=False, index=True
    )
    vlan_id: Mapped[int] = mapped_column(Integer, nullable=False)

    switchport: Mapped[SwitchportIntent] = relationship("SwitchportIntent", back_populates="tagged_vlans")


class DeviceSwitchport(Base):
    """Read mirror of a device's per-interface L2 switchport state."""

    __tablename__ = "device_switchport"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_deviceswitchport_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    mode: Mapped[str | None] = mapped_column(String(16), nullable=True)
    untagged_vlan_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("device_vlan.id", ondelete="SET NULL"), nullable=True
    )
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="switchports")
    untagged_vlan: Mapped[DeviceVlan | None] = relationship("DeviceVlan", lazy="raise")
    tagged_vlans: Mapped[list[DeviceVlan]] = relationship(
        "DeviceVlan", secondary="device_switchport_tagged_vlan", lazy="raise"
    )


class DeviceSwitchportTaggedVlan(Base):
    """Join table: tagged VLANs on a trunk switchport."""

    __tablename__ = "device_switchport_tagged_vlan"
    __table_args__ = (UniqueConstraint("switchport_id", "vlan_id", name="uq_swtaggedvlan_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    switchport_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_switchport.id", ondelete="CASCADE"), nullable=False
    )
    vlan_id: Mapped[int] = mapped_column(Integer, ForeignKey("device_vlan.id", ondelete="CASCADE"), nullable=False)


class InterfaceIpAddress(Base):
    """Read mirror of per-interface IP addresses from NSO.

    Full-replace on every refresh: all rows for a device are deleted then re-inserted.
    Keyed (device_id, interface_name, address, vrf) — one row per address per interface.
    Empty-string vrf means the global/default routing table.
    """

    __tablename__ = "interface_ip_address"
    __table_args__ = (
        UniqueConstraint(
            "device_id",
            "interface_name",
            "address",
            "vrf",
            name="uq_ifipaddr_device_iface_addr_vrf",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(256), nullable=False)
    address: Mapped[str] = mapped_column(String(64), nullable=False)  # "ip/prefix-length"
    vrf: Mapped[str] = mapped_column(String(256), nullable=False, default="")  # "" = global
    family: Mapped[str] = mapped_column(String(8), nullable=False)  # "ipv4" | "ipv6"
    secondary: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    bound_port: Mapped[str | None] = mapped_column(String(256), nullable=True, default=None)
    last_refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    refresh_source: Mapped[str] = mapped_column(String(64), nullable=False)

    device: Mapped[Device] = relationship("Device", back_populates="ip_addresses")


class InterfaceIpIntent(Base):
    """Write-path intent mirror for IP address configuration pushed by the plugin.

    Structured, NOT string-valued — unlike InterfaceIntent which stores generic
    attribute string values.  Apply pass runs separately from the attribute
    apply pass but shares the same per-device execution lane (the device claim).
    Keyed (interface_id, address, vrf).
    """

    __tablename__ = "interface_ip_intent"
    __table_args__ = (
        UniqueConstraint(
            "interface_id",
            "address",
            "vrf",
            name="uq_ifipintent_iface_addr_vrf",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    interface_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("interfaces.id", ondelete="CASCADE"), nullable=False, index=True
    )
    address: Mapped[str] = mapped_column(String(64), nullable=False)  # "ip/prefix-length"
    vrf: Mapped[str] = mapped_column(String(256), nullable=False, default="")  # "" = global
    family: Mapped[str] = mapped_column(String(8), nullable=False)  # "ipv4" | "ipv6" (derived)
    secondary: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    interface_obj: Mapped[DbInterface] = relationship("DbInterface")


class SnmpCommunity(Base):
    """Read mirror of SNMP community entries from NSO oper-data.

    Full-replace on every refresh: all rows for a device are deleted then re-inserted.
    The community string is NEVER stored. ``community_hash`` holds the cross-repo secret
    fingerprint validated by :func:`nso_adapter.secrets.refs.require_secret_fingerprint`:
    the first 16 lowercase hexadecimal characters of the SHA-256 digest, not the full
    64-character digest.
    """

    __tablename__ = "snmp_community"
    __table_args__ = (UniqueConstraint("device_id", "community_hash", name="uq_snmpcommunity_device_hash"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    community_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    access: Mapped[str] = mapped_column(String(4), nullable=False)  # "RO" | "RW"
    acl: Mapped[str | None] = mapped_column(String(256), nullable=True)
    last_refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    refresh_source: Mapped[str] = mapped_column(String(64), nullable=False)

    device: Mapped[Device] = relationship("Device", back_populates="snmp_communities")


class SnmpV3User(Base):
    """Read mirror of SNMPv3 user entries from NSO oper-data.

    Username is not a secret.  Passwords are never stored; has_auth_secret /
    has_priv_secret are boolean flags indicating Vault presence is required.
    """

    __tablename__ = "snmp_v3_user"
    __table_args__ = (UniqueConstraint("device_id", "username", name="uq_snmpv3user_device_username"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    username: Mapped[str] = mapped_column(String(256), nullable=False)
    has_auth_secret: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    has_priv_secret: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    last_refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    refresh_source: Mapped[str] = mapped_column(String(64), nullable=False)

    device: Mapped[Device] = relationship("Device", back_populates="snmp_v3_users")


class SnmpHost(Base):
    """Read mirror of SNMP trap/inform receiver entries from NSO oper-data.

    Only non-secret fields: address, version, notify_type, port, and — on a v3 host — the
    security ``username``.

    A v3 host's user name is NOT a secret: it is the same identity the v3-user list already
    mirrors, and both host writers KEY the receiver on it (IOS: the community-string leaf;
    IOS-XR: the third key component). Without it a brownfield v3 trap host can be imported but
    never pushed back — there is nothing to put in the field (CR-P16).

    A v1/v2c host's corresponding NED field holds the COMMUNITY STRING, which IS a secret; the
    export never returns it, so it is never stored here either.
    """

    __tablename__ = "snmp_host"
    __table_args__ = (UniqueConstraint("device_id", "address", name="uq_snmphost_device_address"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    address: Mapped[str] = mapped_column(String(64), nullable=False)
    version: Mapped[str | None] = mapped_column(String(8), nullable=True)  # "1" | "2c" | "3"
    notify_type: Mapped[str | None] = mapped_column(String(16), nullable=True)  # "trap" | "inform"
    port: Mapped[int | None] = mapped_column(Integer, nullable=True)
    username: Mapped[str | None] = mapped_column(String(128), nullable=True)  # v3 hosts only; never a community
    last_refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    refresh_source: Mapped[str] = mapped_column(String(64), nullable=False)

    device: Mapped[Device] = relationship("Device", back_populates="snmp_hosts")


class DeviceLoggingHost(Base):
    """Read mirror of a remote syslog server (logging host) from device config.

    Non-secret fields only: address, port, severity, facility, transport, vrf, source.
    """

    __tablename__ = "device_logging_host"
    __table_args__ = (UniqueConstraint("device_id", "address", name="uq_logginghost_device_address"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    address: Mapped[str] = mapped_column(String(256), nullable=False)
    port: Mapped[int | None] = mapped_column(Integer, nullable=True)
    severity: Mapped[str | None] = mapped_column(String(32), nullable=True)
    facility: Mapped[str | None] = mapped_column(String(32), nullable=True)
    transport: Mapped[str | None] = mapped_column(String(16), nullable=True)
    vrf: Mapped[str | None] = mapped_column(String(128), nullable=True)
    source: Mapped[str | None] = mapped_column(String(256), nullable=True)
    last_refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    refresh_source: Mapped[str] = mapped_column(String(64), nullable=False)

    device: Mapped[Device] = relationship("Device", back_populates="logging_hosts")


class DeviceLoggingLevels(Base):
    """Read mirror of the per-device local logging severity levels (NX-P4a).

    One row per device (unique on device_id) mirroring the export's ``local-levels``
    container: console/monitor/module severity at the OC grain (EMERGENCY..DEBUG).
    A destination the device leaves unset is NULL; a device with no level set at
    all has NO row (observational presence, not ownership).
    """

    __tablename__ = "device_logging_levels"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, unique=True, index=True
    )
    console_severity: Mapped[str | None] = mapped_column(String(16), nullable=True)
    monitor_severity: Mapped[str | None] = mapped_column(String(16), nullable=True)
    module_severity: Mapped[str | None] = mapped_column(String(16), nullable=True)
    last_refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    refresh_source: Mapped[str] = mapped_column(String(64), nullable=False)

    device: Mapped[Device] = relationship("Device", back_populates="logging_levels")


class SnmpSystemInfo(Base):
    """Read mirror of SNMP sysLocation / sysContact per device.

    One row per device (unique on device_id).  Both fields are optional.
    """

    __tablename__ = "snmp_system_info"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, unique=True, index=True
    )
    location: Mapped[str | None] = mapped_column(String(256), nullable=True)
    contact: Mapped[str | None] = mapped_column(String(256), nullable=True)
    last_refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    refresh_source: Mapped[str] = mapped_column(String(64), nullable=False)

    device: Mapped[Device] = relationship("Device", back_populates="snmp_system_info")


# ---------------------------------------------------------------------------
# SNMP intent write-path models
# ---------------------------------------------------------------------------


class SnmpCommunityIntent(Base):
    """Write-path intent for an SNMP community entry accepted by the NetBox operator.

    The community string is NEVER stored; it is resolved from Vault at apply time
    using vault_ref (format: ``mount/path#key``).  The label is a human-readable
    identifier (NOT the community string) used as the SNMP service list key.
    """

    __tablename__ = "snmp_community_intent"
    __table_args__ = (UniqueConstraint("device_id", "label", name="uq_snmpcommintent_device_label"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    label: Mapped[str] = mapped_column(String(128), nullable=False)
    vault_ref: Mapped[str] = mapped_column(String(512), nullable=False)  # "mount/path#key"
    access: Mapped[str] = mapped_column(String(4), nullable=False)  # "RO" | "RW"
    acl: Mapped[str | None] = mapped_column(String(256), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="snmp_community_intents")


class SnmpV3UserIntent(Base):
    """Write-path intent for an SNMPv3 user accepted by the NetBox operator.

    Both auth and priv secrets are resolved from Vault at apply time.
    """

    __tablename__ = "snmp_v3_user_intent"
    __table_args__ = (UniqueConstraint("device_id", "username", name="uq_snmpv3userintent_device_user"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    username: Mapped[str] = mapped_column(String(128), nullable=False)
    group_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    # snmp-reconciler YANG enum spellings; an absent protocol disables that leg
    auth_protocol: Mapped[str | None] = mapped_column(String(16), nullable=True)  # md5|sha|sha-256|-384|-512
    priv_protocol: Mapped[str | None] = mapped_column(String(16), nullable=True)  # des|3des|aes-128|-192|-256
    auth_vault_ref: Mapped[str | None] = mapped_column(String(512), nullable=True)  # "mount/path#key"
    priv_vault_ref: Mapped[str | None] = mapped_column(String(512), nullable=True)  # "mount/path#key"
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="snmp_v3_user_intents")


class SnmpHostIntent(Base):
    """Write-path intent for an SNMP trap/inform host accepted by the NetBox operator."""

    __tablename__ = "snmp_host_intent"
    __table_args__ = (UniqueConstraint("device_id", "address", name="uq_snmphostintent_device_addr"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    address: Mapped[str] = mapped_column(String(64), nullable=False)
    version: Mapped[str] = mapped_column(String(4), nullable=False)  # "1" | "2c" | "3"
    notify_type: Mapped[str] = mapped_column(String(8), nullable=False)  # "trap" | "inform"
    community_or_user: Mapped[str] = mapped_column(String(128), nullable=False)
    port: Mapped[int | None] = mapped_column(Integer, nullable=True)  # absent = NED default 162
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="snmp_host_intents")


class SnmpSystemInfoIntent(Base):
    """Write-path intent for SNMP system location/contact accepted by the NetBox operator."""

    __tablename__ = "snmp_system_info_intent"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, unique=True, index=True
    )
    location: Mapped[str | None] = mapped_column(String(256), nullable=True)
    contact: Mapped[str | None] = mapped_column(String(256), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="snmp_system_info_intent")


class DeviceStaticRoute(Base):
    """Read mirror of a static route as exported by network-state-export."""

    __tablename__ = "device_static_route"
    __table_args__ = (UniqueConstraint("device_id", "vrf", "prefix", "next_hop", name="uq_devicestaticroute_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    vrf: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    prefix: Mapped[str] = mapped_column(String(64), nullable=False)
    next_hop: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    interface_next_hop: Mapped[str | None] = mapped_column(String(128), nullable=True)
    # Inter-VRF (leaked) next-hop VRF — a NED may emit it together with the IP
    # next-hop (the arcos leak-route form); dropping it on read would misrepresent
    # the route (#94).
    next_hop_vrf: Mapped[str | None] = mapped_column(String(128), nullable=True)
    metric: Mapped[int | None] = mapped_column(Integer, nullable=True)
    permanent: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    tag: Mapped[int | None] = mapped_column(Integer, nullable=True)
    name: Mapped[str | None] = mapped_column(String(256), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="static_routes")


class StaticRouteIntent(Base):
    """Write-path intent for a static route accepted by the NetBox operator."""

    __tablename__ = "static_route_intent"
    __table_args__ = (
        # DEFERRABLE: an identity edit updates the row IN PLACE, so a same-payload swap
        # (route 7 A->B while route 8 B->A) and a delete-then-reclaim both collide
        # transiently. Both reach a legal final state; validating at COMMIT is what lets
        # them through without an ordering trick that cannot fix the swap case anyway.
        UniqueConstraint(
            "device_id",
            "vrf",
            "prefix",
            "next_hop",
            name="uq_staticrouteintent_identity",
            deferrable=True,
            initially="DEFERRED",
        ),
        # One intent row per (device, NetBox route pk). Partial so the pre-rollout NULL
        # rows — the rollout fence's own signal — are not constrained.
        Index(
            "uq_sr_intent_device_route_id",
            "device_id",
            "route_id",
            unique=True,
            postgresql_where=text("route_id IS NOT NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    # The NetBox routing.StaticRoute pk. No FK — a cross-system id. Nullable: the
    # nullability IS the rollout fence (§3.8), and only the plugin (R3) can fill it.
    route_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # The pusher's intent generation for this route (#1396 R3 §4.5) — a plugin-global,
    # never-reused value the plugin allocates on every content change. Carried here so an
    # apply result can name the generation it proves, and settlement can discard a result
    # for intent that has since been superseded. Adopted only when the push carries one:
    # a pre-R3 push omits it and must not erase the correlation, exactly as for route_id.
    intent_generation: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # The triple last proven committed into the service, as ["<vrf>", "<prefix>",
    # "<next_hop>"]. JSONB because PostgreSQL's `json` has no equality operator and R2's
    # CAS is `IS NOT DISTINCT FROM`; none_as_null so a Python None is SQL NULL and not
    # 'null'::jsonb, which would silently stop matching `IS NULL`.
    deployed_key: Mapped[list | None] = mapped_column(JSONB(none_as_null=True), nullable=True)
    # R2 §4.11: store field names cleared by an intent PUT and not yet proven gone from the
    # device, split by whether the clearing push may authorize a device write —
    # ``{"authorized": [...], "store_only": [...]}``. NULL = nothing pending. A networked
    # removal delivers only the ``authorized`` half; either half blocks a proven ``in_sync``.
    pending_clear: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True), nullable=True)
    vrf: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    prefix: Mapped[str] = mapped_column(String(64), nullable=False)
    next_hop: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    interface_next_hop: Mapped[str | None] = mapped_column(String(128), nullable=True)
    # Leak VRF on the accepted intent too — apply.py already emits next-hop-vrf, so
    # an intent row that cannot carry it would strip the leak on a replace-apply.
    next_hop_vrf: Mapped[str | None] = mapped_column(String(128), nullable=True)
    metric: Mapped[int | None] = mapped_column(Integer, nullable=True)
    permanent: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    tag: Mapped[int | None] = mapped_column(Integer, nullable=True)
    name: Mapped[str | None] = mapped_column(String(256), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="static_route_intents")


class DeviceClaim(Base):
    """Exclusive per-device execution claim. One row = one live acquisition.

    ``device_id`` is the primary key, so ``INSERT … ON CONFLICT (device_id) DO NOTHING``
    is what decides mutual exclusion — at the database, across connections and
    processes. A lease timestamp alone would not: a holder inside a slow NSO call whose
    heartbeats are failing can be stolen from and still complete its own write, which is
    why writes validate a per-acquisition token under a row lock instead.

    No ``Device`` relationship: a claim is not device state, and teardown's intent-root
    enumeration derives from ``Device.__mapper__.relationships``.
    """

    __tablename__ = "device_claim"
    __table_args__ = (
        # Closed six-value set — every holder acquires the same claim. String + CHECK
        # rather than a PG enum, matching ck_srt_marking: a new enum type widens the
        # parity snapshot's type set and needs ALTER TYPE care forever.
        CheckConstraint(
            "purpose IN ('job', 'intent_put', 'teardown', 'sweep', 'failover', 'link')",
            name="ck_device_claim_purpose",
        ),
        UniqueConstraint("claim_token", name="uq_device_claim_token"),
    )

    device_id: Mapped[int] = mapped_column(Integer, ForeignKey("devices.id", ondelete="CASCADE"), primary_key=True)
    # A FRESH uuid4 per acquisition — never a process identity. Two acquisitions by the
    # same process must not share a token, or a revoked runner's writes validate against
    # its successor's claim (ABA).
    claim_token: Mapped[str] = mapped_column(String(64), nullable=False)
    purpose: Mapped[str] = mapped_column(String(16), nullable=False)
    # NULL at the worker's queued-head acquisition: this is a real FK, and PostgreSQL
    # validates an inserted FK by locking the referenced row FOR KEY SHARE, which
    # conflicts with the FOR UPDATE an endpoint holds on the queued winner — the worker
    # would block inside the FK check, before its SKIP LOCKED ever runs. It is set later,
    # in the guarded transaction that also sets Job.status='running'. PROVISION IS THE
    # EXCEPTION and sets it at acquisition: its job is already running, is its own, and
    # carries no winner lock, so the FK check contends with nothing — and without it a
    # revocation would have no job to re-disposition.
    job_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("jobs.id", ondelete="SET NULL"), nullable=True)
    acquired_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    heartbeat_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class LinkOperation(str, enum.Enum):
    """The plugin operation that last advanced a link fence (#1930)."""

    bind = "bind"
    retire = "retire"
    provision = "provision"


class _LinkFence:
    """The columns both fences share. ``link_seq = 0`` is a row no request has advanced yet."""

    link_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    last_op_kind: Mapped[str | None] = mapped_column(String(16), nullable=True)
    last_op_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    # The answer of the last admitted request, returned again on its replay.
    last_result: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    admitted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


def _fence_checks(table: str) -> tuple[CheckConstraint, ...]:
    return (
        CheckConstraint("link_seq >= 0", name=f"ck_{table}_seq"),
        CheckConstraint(
            "last_op_kind IS NULL OR last_op_kind IN ('bind', 'retire', 'provision')", name=f"ck_{table}_op_kind"
        ),
        CheckConstraint(
            "(link_seq = 0) = (last_op_kind IS NULL) AND (last_op_kind IS NULL) = (last_op_id IS NULL) "
            "AND (last_op_kind IS NULL) = (last_result IS NULL) AND (last_op_kind IS NULL) = (admitted_at IS NULL)",
            name=f"ck_{table}_admission",
        ),
    )


class LinkHead(_LinkFence, Base):
    """The link fence of one plugin management row (#1930)."""

    __tablename__ = "link_head"
    __table_args__ = _fence_checks("link_head")

    management_key: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)


class NetboxLink(_LinkFence, Base):
    """The link fence of one NetBox device, and the operation that holds its device (#1930).

    The key is the management row that last bound the device, or the provision attempt that
    mapped it; at most one of the two is set, and none once a retirement removed the device.
    """

    __tablename__ = "netbox_link"
    __table_args__ = (
        *_fence_checks("netbox_link"),
        CheckConstraint("key_management IS NULL OR key_provision_attempt IS NULL", name="ck_netbox_link_single_key"),
    )

    netbox_device_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    key_management: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    key_provision_attempt: Mapped[uuid.UUID | None] = mapped_column(PGUUID(as_uuid=True), nullable=True)


for _fence in (LinkHead, NetboxLink):
    for _statement in link_fence_table_ddl(_fence.__tablename__):
        event.listen(_fence.__table__, "after_create", DDL(_statement))


class StaticRouteTombstone(Base):
    """A deleted/detached static-route intent row whose removal is not yet proven.

    The only surviving carrier of a replacement once the intent row is gone
    (#1368 Option A). Deleted only on proof of consumption, by snapshotted id —
    hence no ``consumed_at``: a tombstone created while a job is mid-network-call
    survives that job by construction.

    No ``Device`` relationship on purpose: a tombstone is not an intent root, and
    teardown's root enumeration derives from ``Device.__mapper__.relationships``.
    ``ondelete="CASCADE"`` on ``device_id`` means offboard wipes tombstones with the
    device — right, because an offboarded device has no service to reconcile against,
    but note it diverges from ``Job``, which teardown preserves by nulling ``device_id``.
    """

    __tablename__ = "static_route_tombstone"
    __table_args__ = (
        # Derived from the one place the vocabulary is defined, so the column, the removal
        # jobs and the sweeper cannot drift apart.
        CheckConstraint(f"marking IN ({', '.join(repr(m) for m in REMOVAL_MARKINGS)})", name="ck_srt_marking"),
        # The sweeper's exact predicate, scanned per device and consumed in id order.
        # Non-unique: one push deleting three routes can orphan three at once.
        Index("ix_srt_unclaimed", "device_id", "id", postgresql_where=text("job_id IS NULL")),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    # NOT NULL: a tombstone is only ever written on a fence-open device (§3.8), and the
    # fence is open only when every pre-existing intent row of that device carries a
    # route_id. A NULL here would be an uncorrelatable deletion authority for R2's CAS.
    route_id: Mapped[int] = mapped_column(Integer, nullable=False)
    vrf: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    prefix: Mapped[str] = mapped_column(String(64), nullable=False)
    next_hop: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    deployed_key: Mapped[list | None] = mapped_column(JSONB(none_as_null=True), nullable=True)
    # String + CHECK rather than a PG enum: the closed value set comes from
    # REMOVAL_MARKINGS. A new enum type widens the parity snapshot and needs ALTER TYPE
    # care forever.
    marking: Mapped[str] = mapped_column(String(16), nullable=False)
    # The owning removal job. SET NULL, not CASCADE: a deleted job returns the tombstone
    # to the sweeper rather than destroying the deletion carrier.
    job_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("jobs.id", ondelete="SET NULL"), nullable=True, index=True
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DeviceSvi(Base):
    """Read mirror of one L3 VLAN interface (SVI / IRB) —, read-only.

    No IPs (those ride interface-ip). One row per (device, interface-name).
    """

    __tablename__ = "device_svi"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_devicesvi_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    vlan_id: Mapped[int] = mapped_column(Integer, nullable=False)
    svi_type: Mapped[str] = mapped_column(String(8), nullable=False, default="svi")  # svi | irb
    vrf: Mapped[str | None] = mapped_column(String(128), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="svis")


class SviIntent(Base):
    """Write-path intent for an L3 VLAN interface (SVI / IRB) accepted by the operator."""

    __tablename__ = "svi_intent"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_sviintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    vlan_id: Mapped[int] = mapped_column(Integer, nullable=False)
    svi_type: Mapped[str] = mapped_column(String(8), nullable=False, default="svi")  # svi | irb
    vrf: Mapped[str | None] = mapped_column(String(128), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="svi_intents")


class DeviceSubinterface(Base):
    """Read mirror of one dot1q L3 subinterface —, read-only.

    No IPs (those ride interface-ip). One row per (device, interface-name). The
    dot1q tag is interface-local encapsulation, deliberately NOT a foreign key.
    """

    __tablename__ = "device_subinterface"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_devicesubif_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    parent_interface: Mapped[str | None] = mapped_column(String(128), nullable=True)
    dot1q_vlan: Mapped[int] = mapped_column(Integer, nullable=False)  # interface-local 802.1q tag
    sub_type: Mapped[str] = mapped_column(String(16), nullable=False, default="subinterface")
    vrf: Mapped[str | None] = mapped_column(String(128), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="subinterfaces")


class DeviceInterfaceMtu(Base):
    """Read mirror of one interface's MTU set — Phase 2b, read-only.

    One row per (device, interface-name) for any interface carrying at least one
    explicit MTU value. ``mtu`` is the L2 MTU; ``ip_mtu``/``mpls_mtu`` ride the
    plugin's NSOInterfaceMtuState overlay. ``bound_port`` carries the Nokia
    port↔router-interface binding so the plugin can correlate the L2 MTU.
    """

    __tablename__ = "device_interface_mtu"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_deviceifmtu_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    mtu: Mapped[int | None] = mapped_column(Integer, nullable=True)
    ip_mtu: Mapped[int | None] = mapped_column(Integer, nullable=True)
    mpls_mtu: Mapped[int | None] = mapped_column(Integer, nullable=True)
    bound_port: Mapped[str | None] = mapped_column(String(128), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="interface_mtus")


class SubinterfaceIntent(Base):
    """Write-path intent for a dot1q L3 subinterface accepted by the operator."""

    __tablename__ = "subinterface_intent"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_subifintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    parent_interface: Mapped[str | None] = mapped_column(String(128), nullable=True)
    dot1q_vlan: Mapped[int] = mapped_column(Integer, nullable=False)
    sub_type: Mapped[str] = mapped_column(String(16), nullable=False, default="subinterface")
    vrf: Mapped[str | None] = mapped_column(String(128), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="subinterface_intents")


class LoggingHostIntent(Base):
    """Write-path intent for a remote syslog server accepted by the NetBox operator."""

    __tablename__ = "logging_host_intent"
    __table_args__ = (UniqueConstraint("device_id", "address", name="uq_logginghostintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    address: Mapped[str] = mapped_column(String(256), nullable=False)
    port: Mapped[int | None] = mapped_column(Integer, nullable=True)
    severity: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    facility: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    transport: Mapped[str] = mapped_column(String(16), nullable=False, default="")
    vrf: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    source: Mapped[str] = mapped_column(String(256), nullable=False, default="")
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="logging_host_intents")


class LoggingLevelsIntent(Base):
    """Write-path intent for the per-device local logging levels accepted by the operator (NX-P4a).

    One row per device (unique on device_id). Only the severities PRESENT here are
    owned/managed by the reconciler service; a NULL destination is unmanaged. Clearing
    a previously-set severity (or deleting the row) must PUT-replace the service so
    FASTMAP retracts the leaf — on NX that DISABLES the destination (default enabled@2),
    not a benign revert.
    """

    __tablename__ = "logging_levels_intent"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, unique=True, index=True
    )
    console_severity: Mapped[str | None] = mapped_column(String(16), nullable=True)
    monitor_severity: Mapped[str | None] = mapped_column(String(16), nullable=True)
    module_severity: Mapped[str | None] = mapped_column(String(16), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="logging_levels_intent")


class DeviceL2Sap(Base):
    """Read mirror of one Nokia L2 SAP (epipe/vpls service member) —, read-only.

    One flat row per SAP, carrying its parent service. The dot1q tag is per-SAP
    interface-local encap parsed from the sap-id ``port:tag[.inner]`` (not a device VLAN).
    """

    __tablename__ = "device_l2_sap"
    __table_args__ = (UniqueConstraint("device_id", "service_name", "sap_id", name="uq_devicel2sap_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    service_name: Mapped[str] = mapped_column(String(64), nullable=False)
    service_type: Mapped[str] = mapped_column(String(16), nullable=False)  # epipe | vpls
    service_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    sap_id: Mapped[str] = mapped_column(String(64), nullable=False)
    port: Mapped[str] = mapped_column(String(64), nullable=False)
    outer_tag: Mapped[int | None] = mapped_column(Integer, nullable=True)
    inner_tag: Mapped[int | None] = mapped_column(Integer, nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="l2_saps")


class L2SapIntent(Base):
    """Write-path intent for one Nokia L2 SAP accepted by the NetBox operator.

    Mirrors DeviceL2Sap's identity but carries the apply lifecycle. SAP-only:
    the apply path adds/adopts the SAP under an EXISTING epipe/vpls service.
    """

    __tablename__ = "l2_sap_intent"
    __table_args__ = (UniqueConstraint("device_id", "service_name", "sap_id", name="uq_l2sapintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    service_name: Mapped[str] = mapped_column(String(64), nullable=False)
    service_type: Mapped[str] = mapped_column(String(16), nullable=False)  # epipe | vpls
    sap_id: Mapped[str] = mapped_column(String(64), nullable=False)
    port: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    outer_tag: Mapped[int | None] = mapped_column(Integer, nullable=True)
    inner_tag: Mapped[int | None] = mapped_column(Integer, nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="l2_sap_intents")


class DeviceIsisProcess(Base):
    """Read mirror of an IS-IS process as exported by network-state-export."""

    __tablename__ = "device_isis_process"
    __table_args__ = (UniqueConstraint("device_id", "process_tag", name="uq_deviceisisprocess_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    process_tag: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    net: Mapped[str | None] = mapped_column(String(64), nullable=True)
    is_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    metric_style: Mapped[str | None] = mapped_column(String(32), nullable=True)
    overload_bit: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    area_auth_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    area_auth_present: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    # Routing-protocol auth keys read from the device (not config-access creds).
    area_auth_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    domain_auth_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    domain_auth_present: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    domain_auth_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    # cross-vendor instance scalars (read mirror of netbox_routing columns).
    spf_initial_wait: Mapped[int | None] = mapped_column(Integer, nullable=True)
    spf_max_wait: Mapped[int | None] = mapped_column(Integer, nullable=True)
    lsp_initial_wait: Mapped[int | None] = mapped_column(Integer, nullable=True)
    lsp_max_wait: Mapped[int | None] = mapped_column(Integer, nullable=True)
    lsp_lifetime: Mapped[int | None] = mapped_column(Integer, nullable=True)
    lsp_refresh_interval: Mapped[int | None] = mapped_column(Integer, nullable=True)
    lsp_mtu: Mapped[int | None] = mapped_column(Integer, nullable=True)
    overload_on_startup: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    overload_timeout: Mapped[int | None] = mapped_column(Integer, nullable=True)
    te_enabled: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    # ATT-bit knobs -> netbox_routing ISISInstance.suppress_attached_bit / ignore_attached_bit.
    # suppress = don't set ATT in our L1 LSP (IOS-XR send never-set / Nokia); ignore = ignore a
    # received ATT bit (IOS/IOS-XR/Junos/Nokia). Emitted True only when configured.
    suppress_attached_bit: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    ignore_attached_bit: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    # FRR (#83) -> netbox_routing ISISInstance.fast_reroute / microloop_avoidance.
    # fast_reroute: lfa | remote-lfa | ti-lfa (instance-level where the NED models it,
    # rolled up from interface flavors on XR/ArcOS); microloop_avoidance True-only.
    fast_reroute: Mapped[str | None] = mapped_column(String(16), nullable=True)
    microloop_avoidance: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    # NB: segment-routing state lives in the `segment_routing` JSON bag (the plugin
    # reconciles it into the ISISSegmentRouting child); the old top-level sr_enabled/
    # sr_node_msd scalars were stale read-surface and were dropped (s3-21).
    distance: Mapped[int | None] = mapped_column(Integer, nullable=True)
    maximum_paths: Mapped[int | None] = mapped_column(Integer, nullable=True)
    reference_bandwidth: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # EAV long-tail mirror: {key: value} for ISISSettingChoices keys.
    settings: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    # per-level child rows [{level, default-metric, wide-metrics-only,...}]
    # and the segment-routing object {enabled, prefix-sid-range, ...}.
    levels: Mapped[list | None] = mapped_column(JSON, nullable=True)
    segment_routing_reported: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    segment_routing_configured: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    segment_routing: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    # flex-algo child rows [{algo-id, metric-type, priority,...}].
    flex_algos: Mapped[list | None] = mapped_column(JSON, nullable=True)
    # SRv6 locator child rows [{name, prefix, algorithm, enabled,...}]
    # -> netbox_routing ISISSRv6Locator (per instance+name).
    srv6_locators: Mapped[list | None] = mapped_column(JSON, nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="isis_processes")


class DeviceIsisInterface(Base):
    """Read mirror of an IS-IS-enabled interface as exported by network-state-export."""

    __tablename__ = "device_isis_interface"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", "af", name="uq_deviceisisinterface_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    af: Mapped[str] = mapped_column(String(8), nullable=False)  # "ipv4" or "ipv6"
    process_tag: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    circuit_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    network_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    metric: Mapped[int | None] = mapped_column(Integer, nullable=True)
    passive: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # Physical/LAG port a Nokia SR OS logical router-interface binds to (e.g. "lag-99:10").
    # Lets the plugin correlate a Nokia IS-IS interface to its NetBox dcim.Interface
    # (named by port-id). Absent (None) for Cisco/Junos and Nokia loopbacks.
    bound_port: Mapped[str | None] = mapped_column(String(256), nullable=True, default=None)
    # Per-interface IIH (hello) authentication, secret-safe: type normalised to
    # md5/text + a present flag. The key itself is never mirrored.
    hello_auth_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    hello_auth_present: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    bfd_enabled: Mapped[bool | None] = mapped_column(Boolean, nullable=True)  # BFD enabled for IS-IS on this iface
    # FRR (#83) -> netbox_routing ISISInterface.frr_enabled / frr_protection.
    # frr_enabled tri-state: None unconfigured, False explicit disable/exclude;
    # frr_protection: link | node (Junos link-/node-link-protection only).
    frr_enabled: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    frr_protection: Mapped[str | None] = mapped_column(String(8), nullable=True)
    # per-interface scalars (read mirror of netbox_routing columns).
    csnp_interval: Mapped[int | None] = mapped_column(Integer, nullable=True)
    retransmit_interval: Mapped[int | None] = mapped_column(Integer, nullable=True)
    lsp_interval: Mapped[int | None] = mapped_column(Integer, nullable=True)
    mesh_group: Mapped[str | None] = mapped_column(String(32), nullable=True)
    # EAV long-tail mirror: {key: value} for ISISSettingChoices keys.
    settings: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    # per-level child rows [{level, metric, hello-interval,...}].
    levels: Mapped[list | None] = mapped_column(JSON, nullable=True)
    # per-loopback SR prefix-SID(s) [{algorithm, sid-index|sid-label, n-flag,...}]
    # -> netbox_routing ISISPrefixSID (per interface+algorithm).
    prefix_sids: Mapped[list | None] = mapped_column(JSON, nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="isis_interfaces")


class DeviceBfdInterface(Base):
    """Read mirror of a BFD-configured interface (timers + micro-BFD) from network-state-export."""

    __tablename__ = "device_bfd_interface"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_devicebfdinterface_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    bound_port: Mapped[str | None] = mapped_column(String(256), nullable=True)
    min_tx: Mapped[int | None] = mapped_column(Integer, nullable=True)
    min_rx: Mapped[int | None] = mapped_column(Integer, nullable=True)
    multiplier: Mapped[int | None] = mapped_column(Integer, nullable=True)
    micro_bfd: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="bfd_interfaces")


class BfdIntent(Base):
    """Write-path intent for per-interface BFD timers accepted by the operator."""

    __tablename__ = "bfd_intent"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_bfdintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    min_tx: Mapped[int | None] = mapped_column(Integer, nullable=True)
    min_rx: Mapped[int | None] = mapped_column(Integer, nullable=True)
    multiplier: Mapped[int | None] = mapped_column(Integer, nullable=True)
    micro_bfd: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="bfd_intents")


class InterfaceMtuIntent(Base):
    """Write-path intent for per-interface MTU accepted by the operator (Phase 2b)."""

    __tablename__ = "interface_mtu_intent"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_ifmtuintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    mtu: Mapped[int | None] = mapped_column(Integer, nullable=True)
    ip_mtu: Mapped[int | None] = mapped_column(Integer, nullable=True)
    mpls_mtu: Mapped[int | None] = mapped_column(Integer, nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="interface_mtu_intents")


class IsisInterfaceIntent(Base):
    """Write-path intent for an IS-IS interface enablement accepted by the NetBox operator."""

    __tablename__ = "isis_interface_intent"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", "af", name="uq_isisinterfaceintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    af: Mapped[str] = mapped_column(String(8), nullable=False)  # "ipv4" or "ipv6"
    process_tag: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    circuit_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    network_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    metric: Mapped[int | None] = mapped_column(Integer, nullable=True)
    passive: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # tri-state: None = no opinion (NED default, reconcile leaves brownfield BFD alone),
    # True = enable IS-IS BFD on the interface, False = explicitly disable.
    bfd_enabled: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    # FRR (#83), same tri-state contract; frr_protection: link | node (Junos).
    frr_enabled: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    frr_protection: Mapped[str | None] = mapped_column(String(8), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="isis_interface_intents")


class IsisProcessIntent(Base):
    """Write-path intent for an IS-IS process accepted by the NetBox operator."""

    __tablename__ = "isis_process_intent"
    __table_args__ = (UniqueConstraint("device_id", "process_tag", name="uq_isisprocessintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    process_tag: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    net: Mapped[str | None] = mapped_column(String(100), nullable=True)
    is_type: Mapped[str | None] = mapped_column(String(50), nullable=True)
    metric_style: Mapped[str | None] = mapped_column(String(20), nullable=True)
    overload_bit: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    area_auth_type: Mapped[str | None] = mapped_column(String(10), nullable=True)
    area_auth_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    domain_auth_type: Mapped[str | None] = mapped_column(String(10), nullable=True)
    domain_auth_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    # FRR (#83): fast_reroute lfa | remote-lfa | ti-lfa; microloop_avoidance tri-state.
    fast_reroute: Mapped[str | None] = mapped_column(String(16), nullable=True)
    microloop_avoidance: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="isis_process_intents")


class IsisLevelIntent(Base):
    """Write-path intent for one per-level (L1/L2) IS-IS process tuning row.

    Keyed by (device, process_tag, level) independently of IsisProcessIntent
    (the flex-algo pattern) so level tuning survives process-row filtering and
    the payload builder can synthesize a minimal process entry when needed.
    """

    __tablename__ = "isis_level_intent"
    __table_args__ = (UniqueConstraint("device_id", "process_tag", "level", name="uq_isislevelintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    process_tag: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    level: Mapped[int] = mapped_column(Integer, nullable=False)
    wide_metrics_only: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    labeled_preference: Mapped[int | None] = mapped_column(Integer, nullable=True)
    disabled: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="isis_level_intents")


class IsisFlexAlgoIntent(Base):
    """Write-path intent for an IS-IS Flex-Algorithm definition accepted by the operator.

    Keyed by (device, process_tag, algo_id) independently of IsisProcessIntent so a
    flex-algo can be accepted/applied even when no other process-level config exists
    (e.g. IOS-XR, where process_tag is the 'router isis <tag>' instance name).
    """

    __tablename__ = "isis_flex_algo_intent"
    __table_args__ = (UniqueConstraint("device_id", "process_tag", "algo_id", name="uq_isisflexalgointent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    process_tag: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    algo_id: Mapped[int] = mapped_column(Integer, nullable=False)
    metric_type: Mapped[str | None] = mapped_column(String(40), nullable=True)
    priority: Mapped[int | None] = mapped_column(Integer, nullable=True)
    admin_group_exclude: Mapped[str | None] = mapped_column(String(200), nullable=True)
    admin_group_include_any: Mapped[str | None] = mapped_column(String(200), nullable=True)
    admin_group_include_all: Mapped[str | None] = mapped_column(String(200), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="isis_flex_algo_intents")


class DeviceBgpRouter(Base):
    """Read mirror of a BGP router (ASN) as exported by network-state-export."""

    __tablename__ = "device_bgp_router"
    __table_args__ = (UniqueConstraint("device_id", "asn", name="uq_devicebgprouter_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    asn: Mapped[str] = mapped_column(String(32), nullable=False)
    # Global BGP router-id (dotted-quad) exported by network-state-export; None when unset.
    router_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="bgp_routers")
    scopes: Mapped[list[DeviceBgpScope]] = relationship(
        "DeviceBgpScope", back_populates="router", cascade="all, delete-orphan", lazy="raise"
    )


class DeviceBgpScope(Base):
    """Read mirror of a BGP VRF scope (per-router, per-VRF context)."""

    __tablename__ = "device_bgp_scope"
    __table_args__ = (UniqueConstraint("router_id", "vrf", name="uq_devicebgpscope_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    router_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_bgp_router.id", ondelete="CASCADE"), nullable=False, index=True
    )
    vrf: Mapped[str] = mapped_column(String(128), nullable=False, default="")

    router: Mapped[DeviceBgpRouter] = relationship("DeviceBgpRouter", back_populates="scopes")
    address_families: Mapped[list[DeviceBgpAddressFamily]] = relationship(
        "DeviceBgpAddressFamily", back_populates="scope", cascade="all, delete-orphan", lazy="raise"
    )
    peers: Mapped[list[DeviceBgpPeer]] = relationship(
        "DeviceBgpPeer", back_populates="scope", cascade="all, delete-orphan", lazy="raise"
    )
    peer_groups: Mapped[list[DeviceBgpPeerGroup]] = relationship(
        "DeviceBgpPeerGroup", back_populates="scope", cascade="all, delete-orphan", lazy="raise"
    )


class DeviceBgpAddressFamily(Base):
    """Read mirror of a BGP address-family activated under a scope."""

    __tablename__ = "device_bgp_address_family"
    __table_args__ = (UniqueConstraint("scope_id", "af", name="uq_devicebgpaf_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    scope_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_bgp_scope.id", ondelete="CASCADE"), nullable=False, index=True
    )
    af: Mapped[str] = mapped_column(String(32), nullable=False)  # e.g. "ipv4-unicast"

    scope: Mapped[DeviceBgpScope] = relationship("DeviceBgpScope", back_populates="address_families")


class DeviceBgpPeer(Base):
    """Read mirror of a BGP peer (neighbor) under a scope."""

    __tablename__ = "device_bgp_peer"
    __table_args__ = (UniqueConstraint("scope_id", "peer_address", name="uq_devicebgppeer_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    scope_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_bgp_scope.id", ondelete="CASCADE"), nullable=False, index=True
    )
    peer_address: Mapped[str] = mapped_column(String(64), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    peer_group: Mapped[str | None] = mapped_column(String(128), nullable=True)
    remote_as: Mapped[str | None] = mapped_column(String(32), nullable=True)
    local_as: Mapped[str | None] = mapped_column(String(32), nullable=True)
    ttl: Mapped[int | None] = mapped_column(Integer, nullable=True)
    password: Mapped[str | None] = mapped_column(String(256), nullable=True)  # plaintext by design
    source: Mapped[str | None] = mapped_column(String(256), nullable=True)  # update-source iface or local-address
    bfd_enabled: Mapped[bool | None] = mapped_column(Boolean, nullable=True)  # BFD fall-over on this peer

    scope: Mapped[DeviceBgpScope] = relationship("DeviceBgpScope", back_populates="peers")
    peer_address_families: Mapped[list[DeviceBgpPeerAddressFamily]] = relationship(
        "DeviceBgpPeerAddressFamily", back_populates="peer", cascade="all, delete-orphan", lazy="raise"
    )


class DeviceBgpPeerAddressFamily(Base):
    """Read mirror of a BGP peer address-family activation."""

    __tablename__ = "device_bgp_peer_af"
    __table_args__ = (UniqueConstraint("peer_id", "af", name="uq_devicebgppeeraf_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    peer_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_bgp_peer.id", ondelete="CASCADE"), nullable=False, index=True
    )
    af: Mapped[str] = mapped_column(String(32), nullable=False)  # e.g. "ipv4-unicast"
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    # read-path: per-neighbor-AF policy references from device config.
    routemap_in: Mapped[str | None] = mapped_column(String(255), nullable=True)
    routemap_out: Mapped[str | None] = mapped_column(String(255), nullable=True)
    prefixlist_in: Mapped[str | None] = mapped_column(String(255), nullable=True)
    prefixlist_out: Mapped[str | None] = mapped_column(String(255), nullable=True)

    peer: Mapped[DeviceBgpPeer] = relationship("DeviceBgpPeer", back_populates="peer_address_families")


class DeviceBgpPeerGroup(Base):
    """Read mirror of a BGP peer-group / template object (shared by member peers).

    IOS ``neighbor-tag``, Junos/Nokia ``group``. Members reference it by name via
    DeviceBgpPeer.peer_group; this row carries the group's OWN config + per-AF
    policies so it can be modelled as a shared BGPPeerTemplate in NetBox.
    """

    __tablename__ = "device_bgp_peer_group"
    __table_args__ = (UniqueConstraint("scope_id", "name", name="uq_devicebgppeergroup_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    scope_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_bgp_scope.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    remote_as: Mapped[str | None] = mapped_column(String(32), nullable=True)
    source: Mapped[str | None] = mapped_column(String(256), nullable=True)

    scope: Mapped[DeviceBgpScope] = relationship("DeviceBgpScope", back_populates="peer_groups")
    address_families: Mapped[list[DeviceBgpPeerGroupAddressFamily]] = relationship(
        "DeviceBgpPeerGroupAddressFamily",
        back_populates="peer_group",
        cascade="all, delete-orphan",
        lazy="raise",
    )


class DeviceBgpPeerGroupAddressFamily(Base):
    """Read mirror of a per-AF policy object configured on a BGP peer-group."""

    __tablename__ = "device_bgp_peer_group_af"
    __table_args__ = (UniqueConstraint("peer_group_id", "af", name="uq_devicebgppeergroupaf_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    peer_group_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_bgp_peer_group.id", ondelete="CASCADE"), nullable=False, index=True
    )
    af: Mapped[str] = mapped_column(String(32), nullable=False)  # e.g. "ipv4-unicast"
    routemap_in: Mapped[str | None] = mapped_column(String(255), nullable=True)
    routemap_out: Mapped[str | None] = mapped_column(String(255), nullable=True)
    prefixlist_in: Mapped[str | None] = mapped_column(String(255), nullable=True)
    prefixlist_out: Mapped[str | None] = mapped_column(String(255), nullable=True)

    peer_group: Mapped[DeviceBgpPeerGroup] = relationship("DeviceBgpPeerGroup", back_populates="address_families")


# ---------------------------------------------------------------------------
# BGP intent tables (write path)
# ---------------------------------------------------------------------------


class BgpRouterIntent(Base):
    """Write-path intent for a BGP router (ASN) accepted by the NetBox operator.

    Top-level unit: one row per (device, asn).  Status lifecycle tracked via
    accepted_at / last_apply_at / last_apply_error — same convention as
    IsisInterfaceIntent and StaticRouteIntent.
    """

    __tablename__ = "bgp_router_intent"
    __table_args__ = (UniqueConstraint("device_id", "asn", name="uq_bgprouterintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    asn: Mapped[str] = mapped_column(String(32), nullable=False)
    # Operator-accepted global BGP router-id (dotted-quad) to push; None = not owned.
    router_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="bgp_router_intents")
    scopes: Mapped[list[BgpScopeIntent]] = relationship(
        "BgpScopeIntent", back_populates="router", cascade="all, delete-orphan", lazy="raise"
    )


class BgpScopeIntent(Base):
    """Write-path intent for a BGP VRF scope."""

    __tablename__ = "bgp_scope_intent"
    __table_args__ = (UniqueConstraint("router_id", "vrf", name="uq_bgpscopeintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    router_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("bgp_router_intent.id", ondelete="CASCADE"), nullable=False, index=True
    )
    vrf: Mapped[str] = mapped_column(String(128), nullable=False, default="")

    router: Mapped[BgpRouterIntent] = relationship("BgpRouterIntent", back_populates="scopes")
    address_families: Mapped[list[BgpAfIntent]] = relationship(
        "BgpAfIntent", back_populates="scope", cascade="all, delete-orphan", lazy="raise"
    )
    peers: Mapped[list[BgpPeerIntent]] = relationship(
        "BgpPeerIntent", back_populates="scope", cascade="all, delete-orphan", lazy="raise"
    )


class BgpAfIntent(Base):
    """Write-path intent for a BGP address-family activation under a scope."""

    __tablename__ = "bgp_af_intent"
    __table_args__ = (UniqueConstraint("scope_id", "af", name="uq_bgpafintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    scope_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("bgp_scope_intent.id", ondelete="CASCADE"), nullable=False, index=True
    )
    af: Mapped[str] = mapped_column(String(32), nullable=False)

    scope: Mapped[BgpScopeIntent] = relationship("BgpScopeIntent", back_populates="address_families")


class BgpPeerIntent(Base):
    """Write-path intent for a BGP neighbor under a scope."""

    __tablename__ = "bgp_peer_intent"
    __table_args__ = (UniqueConstraint("scope_id", "peer_address", name="uq_bgppeerintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    scope_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("bgp_scope_intent.id", ondelete="CASCADE"), nullable=False, index=True
    )
    peer_address: Mapped[str] = mapped_column(String(64), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    peer_group: Mapped[str | None] = mapped_column(String(128), nullable=True)
    remote_as: Mapped[str | None] = mapped_column(String(32), nullable=True)
    local_as: Mapped[str | None] = mapped_column(String(32), nullable=True)
    ttl: Mapped[int | None] = mapped_column(Integer, nullable=True)
    password: Mapped[str | None] = mapped_column(String(256), nullable=True)  # plaintext by design
    # BGP session source: IOS/IOS-XR update-source interface, Junos/Nokia local-address IP.
    source: Mapped[str | None] = mapped_column(String(256), nullable=True)

    scope: Mapped[BgpScopeIntent] = relationship("BgpScopeIntent", back_populates="peers")
    peer_address_families: Mapped[list[BgpPeerAfIntent]] = relationship(
        "BgpPeerAfIntent", back_populates="peer", cascade="all, delete-orphan", lazy="raise"
    )


class BgpPeerAfIntent(Base):
    """Write-path intent for a BGP peer address-family activation."""

    __tablename__ = "bgp_peer_af_intent"
    __table_args__ = (UniqueConstraint("peer_id", "af", name="uq_bgppeerafintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    peer_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("bgp_peer_intent.id", ondelete="CASCADE"), nullable=False, index=True
    )
    af: Mapped[str] = mapped_column(String(32), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    routemap_in: Mapped[str | None] = mapped_column(String(255), nullable=True)
    routemap_out: Mapped[str | None] = mapped_column(String(255), nullable=True)
    prefixlist_in: Mapped[str | None] = mapped_column(String(255), nullable=True)
    prefixlist_out: Mapped[str | None] = mapped_column(String(255), nullable=True)

    peer: Mapped[BgpPeerIntent] = relationship("BgpPeerIntent", back_populates="peer_address_families")


# ── Route-policy read-mirror (A2) ─────────────────────────────────────────


class DeviceRoutePolicyPrefixList(Base):
    """Read-mirror: one row per (device, prefix-list name)."""

    __tablename__ = "device_route_policy_prefix_list"
    __table_args__ = (UniqueConstraint("device_id", "name", name="uq_drppl_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    family: Mapped[int] = mapped_column(Integer, nullable=False)  # 4 or 6
    content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="poll")

    device: Mapped[Device] = relationship("Device")
    entries: Mapped[list[DeviceRoutePolicyPrefixListEntry]] = relationship(
        "DeviceRoutePolicyPrefixListEntry", back_populates="prefix_list", cascade="all, delete-orphan", lazy="raise"
    )


class DeviceRoutePolicyPrefixListEntry(Base):
    """One sequence entry within a prefix-list."""

    __tablename__ = "device_route_policy_prefix_list_entry"
    __table_args__ = (UniqueConstraint("prefix_list_id", "sequence", name="uq_drpple_seq"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    prefix_list_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_route_policy_prefix_list.id", ondelete="CASCADE"), nullable=False, index=True
    )
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    action: Mapped[str] = mapped_column(String(16), nullable=False)
    prefix: Mapped[str] = mapped_column(String(64), nullable=False)
    ge: Mapped[int | None] = mapped_column(Integer, nullable=True)
    le: Mapped[int | None] = mapped_column(Integer, nullable=True)

    prefix_list: Mapped[DeviceRoutePolicyPrefixList] = relationship(
        "DeviceRoutePolicyPrefixList", back_populates="entries"
    )


class DeviceRoutePolicyCommunityList(Base):
    """Read-mirror: one row per (device, community-list name)."""

    __tablename__ = "device_route_policy_community_list"
    __table_args__ = (UniqueConstraint("device_id", "name", name="uq_drpcl_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    # Junos invert-match / Nokia "expression NOT (…)": the list matches routes
    # carrying NONE of its members. No native form on Cisco community-lists.
    invert_match: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="poll")

    device: Mapped[Device] = relationship("Device")
    entries: Mapped[list[DeviceRoutePolicyCommunityListEntry]] = relationship(
        "DeviceRoutePolicyCommunityListEntry",
        back_populates="community_list",
        cascade="all, delete-orphan",
        lazy="raise",
    )


class DeviceRoutePolicyCommunityListEntry(Base):
    """One entry within a community-list."""

    __tablename__ = "device_route_policy_community_list_entry"
    __table_args__ = (UniqueConstraint("community_list_id", "sequence", name="uq_drpcle_seq"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    community_list_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_route_policy_community_list.id", ondelete="CASCADE"), nullable=False, index=True
    )
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    action: Mapped[str] = mapped_column(String(16), nullable=False)
    community: Mapped[str] = mapped_column(String(128), nullable=False)

    community_list: Mapped[DeviceRoutePolicyCommunityList] = relationship(
        "DeviceRoutePolicyCommunityList", back_populates="entries"
    )


class DeviceRoutePolicyASPath(Base):
    """Read-mirror: one row per (device, AS-path access-list name)."""

    __tablename__ = "device_route_policy_as_path"
    __table_args__ = (UniqueConstraint("device_id", "name", name="uq_drpap_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="poll")

    device: Mapped[Device] = relationship("Device")
    entries: Mapped[list[DeviceRoutePolicyASPathEntry]] = relationship(
        "DeviceRoutePolicyASPathEntry", back_populates="as_path", cascade="all, delete-orphan", lazy="raise"
    )


class DeviceRoutePolicyASPathEntry(Base):
    """One entry within an AS-path access-list."""

    __tablename__ = "device_route_policy_as_path_entry"
    __table_args__ = (UniqueConstraint("as_path_id", "sequence", name="uq_drpape_seq"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    as_path_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_route_policy_as_path.id", ondelete="CASCADE"), nullable=False, index=True
    )
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    action: Mapped[str] = mapped_column(String(16), nullable=False)
    pattern: Mapped[str] = mapped_column(Text, nullable=False)

    as_path: Mapped[DeviceRoutePolicyASPath] = relationship("DeviceRoutePolicyASPath", back_populates="entries")


class DeviceRoutePolicyRouteMap(Base):
    """Read-mirror: one row per (device, route-map name)."""

    __tablename__ = "device_route_policy_route_map"
    __table_args__ = (UniqueConstraint("device_id", "name", name="uq_drprm_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="poll")

    device: Mapped[Device] = relationship("Device")
    entries: Mapped[list[DeviceRoutePolicyRouteMapEntry]] = relationship(
        "DeviceRoutePolicyRouteMapEntry", back_populates="route_map", cascade="all, delete-orphan", lazy="raise"
    )


class DeviceRoutePolicyRouteMapEntry(Base):
    """One sequence/clause within a route-map."""

    __tablename__ = "device_route_policy_route_map_entry"
    __table_args__ = (UniqueConstraint("route_map_id", "sequence", name="uq_drprme_seq"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    route_map_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("device_route_policy_route_map.id", ondelete="CASCADE"), nullable=False, index=True
    )
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    action: Mapped[str] = mapped_column(String(16), nullable=False)
    match_prefix_lists: Mapped[list | None] = mapped_column(JSON, nullable=True)  # list[str]
    match_community_lists: Mapped[list | None] = mapped_column(JSON, nullable=True)  # list[str]
    match_as_paths: Mapped[list | None] = mapped_column(JSON, nullable=True)  # list[str]
    match_json: Mapped[str | None] = mapped_column(Text, nullable=True)  # JSON blob
    set_json: Mapped[str | None] = mapped_column(Text, nullable=True)  # JSON blob

    route_map: Mapped[DeviceRoutePolicyRouteMap] = relationship("DeviceRoutePolicyRouteMap", back_populates="entries")


class RoutePolicyObjectIntent(Base):
    """Intent row per (device, family, object-name).

    Stores the desired state for one route-policy object on one device.
    ``entries`` is a JSON list shaped per the contract §3 (entries vary by
    family but are fully defined in docs/m17-route-policy-contract.md §2).
    """

    __tablename__ = "route_policy_object_intent"
    __table_args__ = (UniqueConstraint("device_id", "family", "name", name="uq_rpoi_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(Integer, ForeignKey("devices.id"), index=True)
    family: Mapped[str] = mapped_column(String(32))  # prefix_list / community_list / as_path / route_map
    name: Mapped[str] = mapped_column(String(255))
    entries: Mapped[dict | list] = mapped_column(JSON, nullable=False)
    # community_list only: Junos invert-match / Nokia "expression NOT (…)".
    invert_match: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="route_policy_object_intents")


# ──────────────────────────────────────────────────────────────────────────────
# OSPF models
# ──────────────────────────────────────────────────────────────────────────────


class DeviceOspfInstance(Base):
    """Read mirror of an OSPF process instance as exported by network-state-export."""

    __tablename__ = "device_ospf_instance"
    # vrf is part of the identity: the same process-id can run in multiple VRFs.
    __table_args__ = (UniqueConstraint("device_id", "process_id", "vrf", name="uq_deviceospfinstance_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    process_id: Mapped[str] = mapped_column(String(64), nullable=False)
    router_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    vrf: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    # areas stored as JSON: [{area_id, area_type}]
    areas: Mapped[list | None] = mapped_column(JSON, nullable=True)
    # OSPF process admin-state (Nokia SR OS 'admin-state enable'); None when the NED
    # has no explicit admin-state (process enabled by config presence).
    enabled: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="ospf_instances")


class DeviceOspfInterface(Base):
    """Read mirror of an OSPF-enabled interface as exported by network-state-export."""

    __tablename__ = "device_ospf_interface"
    # process_id is part of the identity: one interface can be enabled under multiple
    # OSPF processes, so the same (device, interface) legitimately appears more than once.
    __table_args__ = (
        UniqueConstraint("device_id", "interface_name", "process_id", name="uq_deviceospfinterface_identity"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    process_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    area_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    passive: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    priority: Mapped[int | None] = mapped_column(Integer, nullable=True)
    cost: Mapped[int | None] = mapped_column(Integer, nullable=True)
    network_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    auth_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    auth_present: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="ospf_interfaces")


class OspfInstanceIntent(Base):
    """Write-path intent for an OSPF process instance accepted by the NetBox operator."""

    __tablename__ = "ospf_instance_intent"
    __table_args__ = (UniqueConstraint("device_id", "process_id", name="uq_ospfinstanceintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    process_id: Mapped[str] = mapped_column(String(64), nullable=False)
    router_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    vrf: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    areas: Mapped[list | None] = mapped_column(JSON, nullable=True)
    # OSPF process admin-state intent (Nokia SR OS 'admin-state enable').
    enabled: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="ospf_instance_intents")


class OspfInterfaceIntent(Base):
    """Write-path intent for an OSPF interface accepted by the NetBox operator."""

    __tablename__ = "ospf_interface_intent"
    __table_args__ = (UniqueConstraint("device_id", "interface_name", name="uq_ospfinterfaceintent_identity"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    interface_name: Mapped[str] = mapped_column(String(128), nullable=False)
    process_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    area_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    passive: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    priority: Mapped[int | None] = mapped_column(Integer, nullable=True)
    cost: Mapped[int | None] = mapped_column(Integer, nullable=True)
    network_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    auth_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    auth_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="ospf_interface_intents")


# Redistribution ──────────────────────────────────────────────────────────


class DeviceRedistribution(Base):
    """Read mirror of one redistribute statement from network-state-export.

    Key: (device_id, dest_protocol, dest_ref, source_protocol, source_ref)
    dest_protocol: 'ospf' | 'isis' | 'bgp'
    dest_ref: process-id (str) for OSPF, area-tag for ISIS, '<asn>/<vrf>/<afi>' for BGP
    source_protocol: 'connected' | 'static' | 'ospf' | 'isis' | 'bgp' | 'eigrp'
    source_ref: '' for connected/static, instance id/asn/tag otherwise
    """

    __tablename__ = "device_redistribution"
    __table_args__ = (
        UniqueConstraint(
            "device_id",
            "dest_protocol",
            "dest_ref",
            "source_protocol",
            "source_ref",
            name="uq_deviceredistribution_identity",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    dest_protocol: Mapped[str] = mapped_column(String(16), nullable=False)
    dest_ref: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    source_protocol: Mapped[str] = mapped_column(String(16), nullable=False)
    source_ref: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    route_map: Mapped[str | None] = mapped_column(String(128), nullable=True)
    metric: Mapped[int | None] = mapped_column(Integer, nullable=True)
    metric_type: Mapped[str | None] = mapped_column(String(16), nullable=True)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="never")

    device: Mapped[Device] = relationship("Device", back_populates="redistributions")


class RedistributionIntent(Base):
    """Write-path intent for a redistribution statement accepted by the NetBox operator."""

    __tablename__ = "redistribution_intent"
    __table_args__ = (
        UniqueConstraint(
            "device_id",
            "dest_protocol",
            "dest_ref",
            "source_protocol",
            "source_ref",
            name="uq_redistributionintent_identity",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    dest_protocol: Mapped[str] = mapped_column(String(16), nullable=False)
    dest_ref: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    source_protocol: Mapped[str] = mapped_column(String(16), nullable=False)
    source_ref: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    route_map: Mapped[str | None] = mapped_column(String(128), nullable=True)
    metric: Mapped[int | None] = mapped_column(Integer, nullable=True)
    metric_type: Mapped[str | None] = mapped_column(String(16), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_apply_error: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="redistribution_intents")


class DeviceCapability(Base):
    """Route-policy capability matrix, keyed by ``(ned_id, sw_version)``.

    The compatibility cache that lets the plugin flag — at attach time — which parts of
    a route-map / community-list won't apply on a device, instead of the operator finding
    out only when it silently didn't land. Persisted so it survives an adapter restart.

    Three sources feed the per-element verdicts:
      - ``source='probe'`` — the REPRESENTABLE half, from the NSO ``capability-probe``
        action (what the reconciler can model/send for this NED).
      - ``source='apply'`` — the ACCEPTED half, from a real ``apply_failed`` device-parser
        rejection (what the box actually takes at commit). Apply wins over probe.
      - ``source='read'`` — the READABLE half, per-scope rows (``name='read'``) fed by an
        external read probe (the vendor-test harness) via ``/read-capability/report``.
        The only signal a brand-new NED emits before any apply has ever run.

    Keyed by ``(ned_id, sw_version)`` so 20 identical boxes share one verdict; a box on a
    different software version (or NED) falls into a different key and is re-checked.
    """

    __tablename__ = "device_capability"
    __table_args__ = (UniqueConstraint("ned_id", "sw_version", "scope", "name", name="uq_device_capability"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    ned_id: Mapped[str] = mapped_column(String(256), index=True)
    sw_version: Mapped[str] = mapped_column(String(128), index=True)
    scope: Mapped[str] = mapped_column(String(32))  # community | rm-set | rm-match | an apply scope (bgp, vlan, …)
    name: Mapped[str] = mapped_column(String(128))  # member-kind / construct / scope (coarse apply) / 'read'
    status: Mapped[str] = mapped_column(String(16))  # native | translated | skipped | unsupported | unknown (read)
    detail: Mapped[str] = mapped_column(String(256), default="")
    source: Mapped[str] = mapped_column(String(16))  # probe | apply | read
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())


class StoreMeta(Base):
    """The store incarnation singleton (READSEM S4 D3) — exactly one row, ``id == 1``.

    ``(incarnation, born)`` is minted once when this database is first initialised and
    never changes for the database's lifetime; a rebuilt database mints a new pair. The
    pair rides every ``read_state`` block on the wire — it is the plugin's only reliable
    signal that the outcome store was reset (attempt ids restart low after a rebuild, and
    a numeric device id can be reissued, so neither can carry reset semantics).
    """

    __tablename__ = "store_meta"
    __table_args__ = (CheckConstraint("id = 1", name="ck_store_meta_singleton"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    incarnation: Mapped[str] = mapped_column(String(36), nullable=False)
    born: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=func.now())


class RefreshOutcome(Base):
    """One read-mirror refresh attempt's outcome, recorded in two phases (READSEM §2.4).

    Phase 1 (read): the classified read outcome, written BEFORE the family materializer runs.
    Phase 2 (result): the materialization result + returned success flag, written AFTER — this
    terminalizes the attempt.

    The row's ``id`` is the immutable **attempt id** AND the start-order key (rows are inserted
    at phase 1, so id order == the order attempts entered the store). The two phases UPDATE the
    same row; they never insert a second. The per-(device, family) current pointer
    (:class:`RefreshOutcomePointer`) advances to the newest TERMINAL attempt by start order, so a
    newest failure stays visible and an older attempt finishing late never overwrites a newer
    terminal result.

    Recorded on the caller's session (see :mod:`nso_adapter.store.outcome_store` for why a second
    connection can't be used): phase 1 flushes to ride the family's transaction, phase 2 commits.
    """

    __tablename__ = "refresh_outcome"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    family: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    refresh_source: Mapped[str] = mapped_column(String(32), nullable=False, default="poll")
    source_epoch: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1, server_default="1")
    # Phase 1 — the classified read outcome.
    read_outcome: Mapped[str] = mapped_column(
        String(32), nullable=False
    )  # present | absent_authoritative | unavailable
    read_reason: Mapped[str | None] = mapped_column(
        String(32), nullable=True
    )  # export_down|read_error|not_authoritative
    freshness: Mapped[str | None] = mapped_column(String(16), nullable=True)  # fresh | aged
    read_failures: Mapped[list[dict[str, str | int | None]] | None] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=func.now())
    # Phase 2 — the terminal materialization result. NULL until phase 2 is recorded.
    result: Mapped[str | None] = mapped_column(
        String(16), nullable=True
    )  # replaced | cleared | kept | error | superseded
    succeeded: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class RefreshOutcomePointer(Base):
    """Per-(device, family) pointer to the current refresh outcome (READSEM §2.4).

    Points at the newest TERMINAL :class:`RefreshOutcome` by start order (its ``attempt_id``).
    Advanced only when a terminalizing attempt's id is greater than the pointed-to one, so an
    older attempt that finishes late cannot regress the pointer onto a stale result.
    """

    __tablename__ = "refresh_outcome_pointer"
    __table_args__ = (UniqueConstraint("device_id", "family", name="uq_refresh_outcome_pointer"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    family: Mapped[str] = mapped_column(String(32), nullable=False)
    # Indexed: every deleted refresh outcome checks this key, and offboard deletes a whole history.
    attempt_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("refresh_outcome.id", ondelete="CASCADE"), nullable=False, index=True
    )
    # Revision of the last authoritative mirror-body publication. Kept/error
    # attempts advance attempt_id but deliberately preserve this value.
    payload_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now(), onupdate=func.now())


class ReadObservation(Base):
    """Immutable device document for one successful family publication."""

    __tablename__ = "read_observation"
    __table_args__ = (UniqueConstraint("device_id", "family", "revision", name="uq_read_observation_revision"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    device_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("devices.id", ondelete="CASCADE"), nullable=False, index=True
    )
    family: Mapped[str] = mapped_column(String(32), nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_epoch: Mapped[int] = mapped_column(BigInteger, nullable=False)
    digest: Mapped[str] = mapped_column(String(64), nullable=False)
    coverage: Mapped[dict] = mapped_column(JSONB, nullable=False)
    document: Mapped[dict] = mapped_column(JSONB, nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


for _statement in observation_immutability_ddl():
    event.listen(ReadObservation.__table__, "after_create", DDL(_statement))
