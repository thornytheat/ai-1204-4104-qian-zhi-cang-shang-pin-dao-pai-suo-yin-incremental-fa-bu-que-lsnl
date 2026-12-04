"""Atomic depot epoch pointer switcher with interval conflict check, cross-generation inheritance adjudication, and snapshot pinning."""

from .contracts import (
    BASIS_NEWER_BATCH_REPLENISHMENT,
    BASIS_SKU_ABSENT_FROM_NEW_SEGMENT,
    BASIS_SNAPSHOT_EVIDENCE_OLDER,
    CrossGenInheritanceReport,
    DECISION_CARRY_UNRESOLVED,
    DECISION_RELEASE_BATCH_REPLENISHED,
    EpochActivationReceipt,
    EpochCandidate,
    EpochPointerState,
    INHERITANCE_POLICY_ID,
    InheritanceDecision,
    LockedEpochSnapshot,
    WindowConflictDetail,
)
from .inheritance import (
    adjudicate_cross_generation_inheritance,
    compute_epoch_snapshot_id,
    verify_activation_receipt_signature,
)
from .service import EpochActivatorService
from .snapshot import load_locked_epoch_snapshot, pinned_epoch_snapshot

__all__ = [
    "BASIS_NEWER_BATCH_REPLENISHMENT",
    "BASIS_SKU_ABSENT_FROM_NEW_SEGMENT",
    "BASIS_SNAPSHOT_EVIDENCE_OLDER",
    "CrossGenInheritanceReport",
    "DECISION_CARRY_UNRESOLVED",
    "DECISION_RELEASE_BATCH_REPLENISHED",
    "EpochActivationReceipt",
    "EpochActivatorService",
    "EpochCandidate",
    "EpochPointerState",
    "INHERITANCE_POLICY_ID",
    "InheritanceDecision",
    "LockedEpochSnapshot",
    "WindowConflictDetail",
    "adjudicate_cross_generation_inheritance",
    "compute_epoch_snapshot_id",
    "load_locked_epoch_snapshot",
    "pinned_epoch_snapshot",
    "verify_activation_receipt_signature",
]
