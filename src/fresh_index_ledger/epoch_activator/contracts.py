"""Public contracts for atomic front-depot epoch switching, cross-generation inheritance, and snapshot pinning."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

#: Adjudication policy id for cross-generation unresolved cancellation inheritance at cutover.
INHERITANCE_POLICY_ID = "cross_gen_tombstone_inheritance_v1"
#: Ruling: the previous generation's unresolved revoked tombstone is carried into the new epoch.
DECISION_CARRY_UNRESOLVED = "CARRY_UNRESOLVED_CANCELLATION"
#: Ruling: the new batch snapshot carries newer replenishment evidence, so the cancellation is superseded.
DECISION_RELEASE_BATCH_REPLENISHED = "RELEASE_NEW_BATCH_REPLENISHMENT"
#: Ruling: the operator-configured cutover policy does not inherit old-generation tombstones.
DECISION_SKIP_POLICY_DISABLED = "SKIP_INHERITANCE_POLICY_DISABLED"

#: Basis codes carried on every per-SKU ruling so the inheritance口径 is fully auditable.
BASIS_NEWER_BATCH_REPLENISHMENT = "NEW_BATCH_REPLENISHMENT_NEWER_THAN_CANCELLATION"
BASIS_SKU_ABSENT_FROM_NEW_SEGMENT = "SKU_ABSENT_FROM_NEW_SEGMENT"
BASIS_SNAPSHOT_EVIDENCE_OLDER = "NEW_SNAPSHOT_EVIDENCE_OLDER_THAN_CANCELLATION_BUILD_LAG"
BASIS_NEW_BATCH_STOCK_AT_OR_BELOW_FLOOR = "NEW_BATCH_STOCK_NOT_ABOVE_SAFETY_FLOOR"
BASIS_REPLENISHMENT_RELEASE_DISABLED = "REPLENISHMENT_RELEASE_SWITCH_DISABLED"
BASIS_CARRY_POLICY_DISABLED = "CROSS_GENERATION_CARRY_POLICY_DISABLED"
BASIS_TARGET_HAS_NEWER_TOMBSTONE = "TARGET_EPOCH_ALREADY_HAS_NEWER_TOMBSTONE"


@dataclass(frozen=True)
class EpochCandidate:
    """Candidate epoch ready for atomic pointer promotion on a front depot."""

    depot_id: str
    epoch_id: str
    segment_id: str
    window_start_ts: str
    window_end_ts: str
    expected_version: int
    committed_ts: str
    #: Optional caller-supplied idempotency key; defaults to ``<depot_id>::<epoch_id>`` (the batch identity).
    idempotency_key: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "segment_id": self.segment_id,
            "window_start_ts": self.window_start_ts,
            "window_end_ts": self.window_end_ts,
            "expected_version": self.expected_version,
            "committed_ts": self.committed_ts,
            "idempotency_key": self.idempotency_key,
        }


@dataclass(frozen=True)
class WindowConflictDetail:
    """Describes an overlapping effective interval between candidate and existing epoch."""

    conflicting_epoch_id: str
    conflicting_status: str
    existing_start_ts: str
    existing_end_ts: str
    candidate_start_ts: str
    candidate_end_ts: str

    def to_dict(self) -> dict[str, str]:
        return {
            "conflicting_epoch_id": self.conflicting_epoch_id,
            "conflicting_status": self.conflicting_status,
            "existing_start_ts": self.existing_start_ts,
            "existing_end_ts": self.existing_end_ts,
            "candidate_start_ts": self.candidate_start_ts,
            "candidate_end_ts": self.candidate_end_ts,
        }


@dataclass(frozen=True)
class EpochPointerState:
    """Current live pointer snapshot for a front depot in SQLite WAL."""

    depot_id: str
    active_epoch_id: str
    active_segment_id: str
    version: int
    tombstone_version: int
    cache_generation: int
    fingerprint: str
    updated_ts: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "active_epoch_id": self.active_epoch_id,
            "active_segment_id": self.active_segment_id,
            "version": self.version,
            "tombstone_version": self.tombstone_version,
            "cache_generation": self.cache_generation,
            "fingerprint": self.fingerprint,
            "updated_ts": self.updated_ts,
        }


@dataclass(frozen=True)
class InheritanceDecision:
    """Per-SKU adjudication ruling for one unresolved cross-generation cancellation."""

    sku_id: str
    decision: str
    basis_code: str
    basis_detail: str
    #: Whether an active revoked tombstone must be materialized in the new epoch.
    inherited: bool
    previous_epoch_id: str = ""
    tombstone_reason: str = ""
    tombstone_sequence_no: int = 0
    tombstone_reported_ts: str = ""
    tombstone_remaining_qty: int = 0
    order_id: str = ""
    new_segment_cutoff_ts: str = ""
    new_doc_event_ts: str | None = None
    new_doc_stock_qty: int | None = None
    safety_stock_floor: int = 2
    #: Set by the executor after applying the ruling inside the cutover transaction.
    materialized: bool = False
    apply_skip_reason: str | None = None
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_id": self.sku_id,
            "decision": self.decision,
            # Aliases for callers that name the ruling action / basis differently.
            "action": self.decision,
            "basis_code": self.basis_code,
            "basis": self.basis_code,
            "basis_detail": self.basis_detail,
            "inherited": self.inherited,
            "materialized": self.materialized,
            "apply_skip_reason": self.apply_skip_reason,
            "previous_epoch_id": self.previous_epoch_id,
            "tombstone_reason": self.tombstone_reason,
            "tombstone_sequence_no": self.tombstone_sequence_no,
            "tombstone_reported_ts": self.tombstone_reported_ts,
            "tombstone_remaining_qty": self.tombstone_remaining_qty,
            "order_id": self.order_id,
            "new_segment_cutoff_ts": self.new_segment_cutoff_ts,
            "new_doc_event_ts": self.new_doc_event_ts,
            "new_doc_stock_qty": self.new_doc_stock_qty,
            "safety_stock_floor": self.safety_stock_floor,
            "evidence": dict(self.evidence),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "InheritanceDecision":
        return cls(
            sku_id=str(data["sku_id"]),
            decision=str(data["decision"]),
            basis_code=str(data["basis_code"]),
            basis_detail=str(data.get("basis_detail", "")),
            inherited=bool(data.get("inherited", False)),
            previous_epoch_id=str(data.get("previous_epoch_id", "")),
            tombstone_reason=str(data.get("tombstone_reason", "")),
            tombstone_sequence_no=int(data.get("tombstone_sequence_no", 0)),
            tombstone_reported_ts=str(data.get("tombstone_reported_ts", "")),
            tombstone_remaining_qty=int(data.get("tombstone_remaining_qty", 0)),
            order_id=str(data.get("order_id", "")),
            new_segment_cutoff_ts=str(data.get("new_segment_cutoff_ts", "")),
            new_doc_event_ts=data.get("new_doc_event_ts"),
            new_doc_stock_qty=data.get("new_doc_stock_qty"),
            safety_stock_floor=int(data.get("safety_stock_floor", 2)),
            materialized=bool(data.get("materialized", False)),
            apply_skip_reason=data.get("apply_skip_reason"),
            evidence=dict(data.get("evidence") or {}),
        )


@dataclass(frozen=True)
class CrossGenInheritanceReport:
    """System adjudicated cross-generation cancellation inheritance口径 with per-SKU basis."""

    policy_id: str
    depot_id: str
    previous_epoch_id: str | None
    candidate_epoch_id: str
    segment_id: str
    snapshot_cutoff_ts: str
    safety_stock_floor: int
    carry_unresolved_enabled: bool
    release_on_newer_replenishment_enabled: bool
    decisions: tuple[InheritanceDecision, ...]
    carried_sku_ids: tuple[str, ...]
    released_sku_ids: tuple[str, ...]
    inheritance_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_id": self.policy_id,
            "policy": self.policy_id,
            "depot_id": self.depot_id,
            "previous_epoch_id": self.previous_epoch_id,
            "candidate_epoch_id": self.candidate_epoch_id,
            "segment_id": self.segment_id,
            "snapshot_cutoff_ts": self.snapshot_cutoff_ts,
            "safety_stock_floor": self.safety_stock_floor,
            "carry_unresolved_enabled": self.carry_unresolved_enabled,
            "release_on_newer_replenishment_enabled": self.release_on_newer_replenishment_enabled,
            "decision_count": len(self.decisions),
            "carried_sku_ids": list(self.carried_sku_ids),
            "released_sku_ids": list(self.released_sku_ids),
            "inheritance_digest": self.inheritance_digest,
            "decisions": [decision.to_dict() for decision in self.decisions],
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CrossGenInheritanceReport":
        return cls(
            policy_id=str(data.get("policy_id", INHERITANCE_POLICY_ID)),
            depot_id=str(data["depot_id"]),
            previous_epoch_id=data.get("previous_epoch_id"),
            candidate_epoch_id=str(data["candidate_epoch_id"]),
            segment_id=str(data["segment_id"]),
            snapshot_cutoff_ts=str(data.get("snapshot_cutoff_ts", "")),
            safety_stock_floor=int(data.get("safety_stock_floor", 2)),
            carry_unresolved_enabled=bool(data.get("carry_unresolved_enabled", True)),
            release_on_newer_replenishment_enabled=bool(
                data.get("release_on_newer_replenishment_enabled", True)
            ),
            decisions=tuple(
                InheritanceDecision.from_dict(item) for item in data.get("decisions", ())
            ),
            carried_sku_ids=tuple(data.get("carried_sku_ids", ())),
            released_sku_ids=tuple(data.get("released_sku_ids", ())),
            inheritance_digest=str(data.get("inheritance_digest", "")),
        )


@dataclass(frozen=True)
class LockedEpochSnapshot:
    """One consistent WAL read snapshot bundling pointer, segment catalog row, and active tombstones."""

    depot_id: str
    epoch_id: str
    segment_id: str
    segment_path: str
    segment_sha256: str
    segment_cutoff_ts: str
    version: int
    tombstone_version: int
    cache_generation: int
    fingerprint: str
    updated_ts: str
    revoked_entries: tuple[dict[str, Any], ...]
    snapshot_id: str

    @property
    def revoked_sku_ids(self) -> frozenset[str]:
        return frozenset(str(entry["sku_id"]) for entry in self.revoked_entries)

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "segment_id": self.segment_id,
            "segment_sha256": self.segment_sha256,
            "segment_cutoff_ts": self.segment_cutoff_ts,
            "version": self.version,
            "tombstone_version": self.tombstone_version,
            "cache_generation": self.cache_generation,
            "fingerprint": self.fingerprint,
            "updated_ts": self.updated_ts,
            "snapshot_id": self.snapshot_id,
            "revoked_sku_ids": sorted(self.revoked_sku_ids),
            "revoked_entries": [dict(entry) for entry in self.revoked_entries],
        }


@dataclass(frozen=True)
class EpochActivationReceipt:
    """Atomic switch confirmation and cross-generation inheritance ruling returned after cutover."""

    depot_id: str
    epoch_id: str
    segment_id: str
    previous_epoch_id: str | None
    previous_version: int
    new_version: int
    cache_generation: int
    fingerprint: str
    window_start_ts: str
    window_end_ts: str
    committed_ts: str
    #: Durable receipt identity; stable across idempotent retries of the same batch activation.
    receipt_id: str = ""
    idempotency_key: str = ""
    #: True when this response replays the already-committed same-batch activation.
    idempotent_replay: bool = False
    #: Depot-global monotonic revocation version; cutover preserves it and never resets it to zero.
    tombstone_version_before: int = 0
    tombstone_version_after: int = 0
    #: Content snapshot id shared by the post-cutover search and reconciliation reads.
    snapshot_id: str = ""
    inheritance_policy: str = INHERITANCE_POLICY_ID
    inheritance_digest: str = ""
    receipt_signature: str = ""
    inheritance: CrossGenInheritanceReport | None = None
    #: Alias of ``tombstone_version_after``: the preserved monotonic revocation version at cutover.
    tombstone_version: int = 0

    @property
    def idempotent(self) -> bool:
        """Alias for :attr:`idempotent_replay`."""
        return self.idempotent_replay

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "segment_id": self.segment_id,
            "previous_epoch_id": self.previous_epoch_id,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "cache_generation": self.cache_generation,
            "fingerprint": self.fingerprint,
            "window_start_ts": self.window_start_ts,
            "window_end_ts": self.window_end_ts,
            "committed_ts": self.committed_ts,
            "receipt_id": self.receipt_id,
            "idempotency_key": self.idempotency_key,
            "idempotent_replay": self.idempotent_replay,
            "idempotent": self.idempotent_replay,
            "tombstone_version_before": self.tombstone_version_before,
            "tombstone_version_after": self.tombstone_version_after,
            "tombstone_version": self.tombstone_version or self.tombstone_version_after,
            "snapshot_id": self.snapshot_id,
            "inheritance_policy": self.inheritance_policy,
            "policy": self.inheritance_policy,
            "inheritance_digest": self.inheritance_digest,
            "receipt_signature": self.receipt_signature,
            "inheritance": self.inheritance.to_dict() if self.inheritance is not None else None,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "EpochActivationReceipt":
        inheritance_data = data.get("inheritance")
        after_version = int(data.get("tombstone_version_after", data.get("tombstone_version", 0)))
        return cls(
            depot_id=str(data["depot_id"]),
            epoch_id=str(data["epoch_id"]),
            segment_id=str(data["segment_id"]),
            previous_epoch_id=data.get("previous_epoch_id"),
            previous_version=int(data["previous_version"]),
            new_version=int(data["new_version"]),
            cache_generation=int(data["cache_generation"]),
            fingerprint=str(data["fingerprint"]),
            window_start_ts=str(data["window_start_ts"]),
            window_end_ts=str(data["window_end_ts"]),
            committed_ts=str(data["committed_ts"]),
            receipt_id=str(data.get("receipt_id", "")),
            idempotency_key=str(data.get("idempotency_key", "")),
            idempotent_replay=bool(data.get("idempotent_replay", data.get("idempotent", False))),
            tombstone_version_before=int(data.get("tombstone_version_before", 0)),
            tombstone_version_after=after_version,
            snapshot_id=str(data.get("snapshot_id", "")),
            inheritance_policy=str(data.get("inheritance_policy", INHERITANCE_POLICY_ID)),
            inheritance_digest=str(data.get("inheritance_digest", "")),
            receipt_signature=str(data.get("receipt_signature", "")),
            inheritance=(
                CrossGenInheritanceReport.from_dict(inheritance_data)
                if isinstance(inheritance_data, dict)
                else None
            ),
            tombstone_version=int(data.get("tombstone_version", after_version)),
        )
