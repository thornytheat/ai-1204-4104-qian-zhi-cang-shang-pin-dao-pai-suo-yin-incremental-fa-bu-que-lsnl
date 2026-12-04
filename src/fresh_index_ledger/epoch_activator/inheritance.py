"""System adjudication of cross-generation cancellation inheritance at the activation entry.

The cutover tension this module resolves:

* Carrying every unresolved tombstone from the previous generation into the new
  batch epoch prevents just-delisted / already-cancelled SKUs from resurrecting
  and overselling, but it can wrongly suppress SKUs that the new batch has just
  replenished into the front depot.
* Trusting the new batch inventory blindly restores replenished SKUs in seconds,
  but when segment construction lagged the real-time cancellation the verified
  new snapshot still carries stale stock for an already-cancelled SKU and the
  cutover would release it -> oversell.

The adjudicated口径 (policy ``cross_gen_tombstone_inheritance_v1``) is
**default-deny release with batch-proven replenishment exception**:

1. Every unresolved ``revoked`` tombstone of the previous active epoch is a
   real-time risk signal that remains authoritative across the cutover unless
   the *verified new segment snapshot* itself contains newer replenishment
   evidence for the same SKU.
2. The exception requires BOTH:
   - the new snapshot document's ``event_ts`` is strictly later than the
     cancellation's ``reported_ts`` (the batch restock is ordered after the
     cancellation; equal timestamps are treated as ambiguous and stay hidden),
   - the document ``stock_qty`` is strictly above the configured
     ``revocation.safety_stock_floor`` (the batch actually brings sellable
     stock, not a zero/low-stock echo).
3. Everything else (SKU absent from the new segment, snapshot evidence older
   than the cancellation under build lag, stock at/below floor) is inherited as
   a revoked tombstone, each decision carrying a machine-readable basis code
   and the full evidence tuple.

The ruling is deterministic and digest-bound so the activation receipt can
deliver the basis for every cross-generation decision.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from fresh_index_ledger.core.epoch_db import canonical_sha256, parse_iso_utc

from .contracts import (
    BASIS_CARRY_POLICY_DISABLED,
    BASIS_NEWER_BATCH_REPLENISHMENT,
    BASIS_NEW_BATCH_STOCK_AT_OR_BELOW_FLOOR,
    BASIS_REPLENISHMENT_RELEASE_DISABLED,
    BASIS_SKU_ABSENT_FROM_NEW_SEGMENT,
    BASIS_SNAPSHOT_EVIDENCE_OLDER,
    CrossGenInheritanceReport,
    DECISION_CARRY_UNRESOLVED,
    DECISION_RELEASE_BATCH_REPLENISHED,
    DECISION_SKIP_POLICY_DISABLED,
    EpochActivationReceipt,
    INHERITANCE_POLICY_ID,
    InheritanceDecision,
)

#: Snapshot identity prefix; the remainder is a SHA-256-derived hex digest.
SNAPSHOT_ID_PREFIX = "snap-"
ACTIVATION_RECEIPT_PREFIX = "act-"


def _row_get(row: Mapping[str, Any], key: str, default: Any = None) -> Any:
    try:
        return row[key]
    except (KeyError, IndexError):
        return default


def _window_active_at(doc: Mapping[str, Any], instant: Any) -> bool:
    try:
        start = parse_iso_utc(str(doc.get("effective_start_ts")))
        end = parse_iso_utc(str(doc.get("effective_end_ts")))
    except (ValueError, TypeError):
        return False
    return start <= instant < end


def adjudicate_cross_generation_inheritance(
    *,
    depot_id: str,
    previous_epoch_id: str | None,
    candidate_epoch_id: str,
    segment_id: str,
    snapshot_cutoff_ts: str,
    source_tombstones: Sequence[Mapping[str, Any]],
    new_segment_payload: Mapping[str, Any],
    config: Mapping[str, Any] | None,
) -> CrossGenInheritanceReport:
    """Rule on each unresolved old-generation cancellation against the verified new snapshot."""
    cfg = config or {}
    cutover_cfg = cfg.get("epoch_cutover", {}) if isinstance(cfg.get("epoch_cutover", {}), Mapping) else {}
    rev_cfg = cfg.get("revocation", {}) if isinstance(cfg.get("revocation", {}), Mapping) else {}
    safety_floor = int(rev_cfg.get("safety_stock_floor", 2))
    carry_enabled = bool(cutover_cfg.get("carry_unresolved_revocations", True))
    release_enabled = bool(cutover_cfg.get("release_on_newer_batch_replenishment", True))

    cutoff_dt = parse_iso_utc(snapshot_cutoff_ts)
    documents = new_segment_payload.get("documents", {}) if isinstance(new_segment_payload, Mapping) else {}
    documents = documents if isinstance(documents, Mapping) else {}

    ordered_sources = sorted(
        source_tombstones,
        key=lambda row: (int(_row_get(row, "sequence_no", 0) or 0), str(_row_get(row, "sku_id", ""))),
    )

    decisions: list[InheritanceDecision] = []
    carried: list[str] = []
    released: list[str] = []

    for tomb in ordered_sources:
        sku_id = str(_row_get(tomb, "sku_id"))
        tomb_seq = int(_row_get(tomb, "sequence_no", 0) or 0)
        tomb_ts_raw = str(_row_get(tomb, "reported_ts", ""))
        tomb_reason = str(_row_get(tomb, "reason", ""))
        tomb_qty = int(_row_get(tomb, "remaining_qty", 0) or 0)
        order_id = str(_row_get(tomb, "order_id", "") or "")
        try:
            tomb_dt = parse_iso_utc(tomb_ts_raw)
        except ValueError:
            tomb_dt = None

        doc = documents.get(sku_id)
        doc_event_ts = None
        doc_stock = None
        doc_newer = False
        doc_above_floor = False
        window_active = False
        if isinstance(doc, Mapping):
            doc_event_ts_raw = str(doc.get("event_ts", ""))
            doc_stock = int(doc.get("stock_qty", 0) or 0)
            doc_event_ts = doc_event_ts_raw or None
            doc_above_floor = doc_stock > safety_floor
            window_active = _window_active_at(doc, cutoff_dt)
            if doc_event_ts_raw and tomb_dt is not None:
                try:
                    doc_newer = parse_iso_utc(doc_event_ts_raw) > tomb_dt
                except ValueError:
                    doc_newer = False

        evidence: dict[str, Any] = {
            "rule": INHERITANCE_POLICY_ID,
            "comparison": "new_segment_document.event_ts > tombstone.reported_ts AND document.stock_qty > safety_stock_floor",
            "tombstone_reported_ts": tomb_ts_raw,
            "new_doc_event_ts": doc_event_ts,
            "new_doc_stock_qty": doc_stock,
            "safety_stock_floor": safety_floor,
            "new_doc_present": isinstance(doc, Mapping),
            "new_doc_event_newer_than_cancellation": doc_newer,
            "new_doc_stock_above_floor": doc_above_floor,
            "new_doc_window_active_at_cutoff": window_active,
            "cutoff_ts": snapshot_cutoff_ts,
        }

        base = dict(
            sku_id=sku_id,
            previous_epoch_id=previous_epoch_id or "",
            tombstone_reason=tomb_reason,
            tombstone_sequence_no=tomb_seq,
            tombstone_reported_ts=tomb_ts_raw,
            tombstone_remaining_qty=tomb_qty,
            order_id=order_id,
            new_segment_cutoff_ts=snapshot_cutoff_ts,
            new_doc_event_ts=doc_event_ts,
            new_doc_stock_qty=doc_stock,
            safety_stock_floor=safety_floor,
            evidence=evidence,
        )

        if not carry_enabled:
            decision = InheritanceDecision(
                **base,
                decision=DECISION_SKIP_POLICY_DISABLED,
                basis_code=BASIS_CARRY_POLICY_DISABLED,
                basis_detail=(
                    f"epoch_cutover.carry_unresolved_revocations=false; old-generation cancellation "
                    f"for {sku_id} is not inherited by operator policy"
                ),
                inherited=False,
            )
        elif isinstance(doc, Mapping) and doc_newer and doc_above_floor and release_enabled:
            decision = InheritanceDecision(
                **base,
                decision=DECISION_RELEASE_BATCH_REPLENISHED,
                basis_code=BASIS_NEWER_BATCH_REPLENISHMENT,
                basis_detail=(
                    f"New batch segment {segment_id} contains replenishment for {sku_id} at "
                    f"event_ts={doc_event_ts} with stock_qty={doc_stock} (> floor={safety_floor}); "
                    f"this is strictly newer than the unresolved cancellation at {tomb_ts_raw} "
                    f"(sequence_no={tomb_seq}); cross-generation tombstone is superseded"
                ),
                inherited=False,
            )
            released.append(sku_id)
        elif isinstance(doc, Mapping) and doc_newer and doc_above_floor and not release_enabled:
            decision = InheritanceDecision(
                **base,
                decision=DECISION_CARRY_UNRESOLVED,
                basis_code=BASIS_REPLENISHMENT_RELEASE_DISABLED,
                basis_detail=(
                    f"New batch shows newer replenishment for {sku_id} but "
                    f"release_on_newer_batch_replenishment=false; cancellation stays inherited"
                ),
                inherited=True,
            )
            carried.append(sku_id)
        elif not isinstance(doc, Mapping):
            decision = InheritanceDecision(
                **base,
                decision=DECISION_CARRY_UNRESOLVED,
                basis_code=BASIS_SKU_ABSENT_FROM_NEW_SEGMENT,
                basis_detail=(
                    f"SKU {sku_id} has no document in verified new segment {segment_id}; the "
                    f"old-generation cancellation (reason={tomb_reason}, sequence_no={tomb_seq}) "
                    f"remains the authoritative risk signal and is inherited"
                ),
                inherited=True,
            )
            carried.append(sku_id)
        elif not doc_newer:
            decision = InheritanceDecision(
                **base,
                decision=DECISION_CARRY_UNRESOLVED,
                basis_code=BASIS_SNAPSHOT_EVIDENCE_OLDER,
                basis_detail=(
                    f"New segment evidence for {sku_id} event_ts={doc_event_ts} is not newer "
                    f"than the cancellation reported_ts={tomb_ts_raw} (build lag or stale batch "
                    f"snapshot); trusting it would release a cancelled SKU, so the tombstone is "
                    f"inherited (default-deny)"
                ),
                inherited=True,
            )
            carried.append(sku_id)
        else:
            decision = InheritanceDecision(
                **base,
                decision=DECISION_CARRY_UNRESOLVED,
                basis_code=BASIS_NEW_BATCH_STOCK_AT_OR_BELOW_FLOOR,
                basis_detail=(
                    f"New segment document for {sku_id} has stock_qty={doc_stock} which is not "
                    f"strictly above safety floor={safety_floor}; replenishment is not proven, "
                    f"so the unresolved cancellation is inherited"
                ),
                inherited=True,
            )
            carried.append(sku_id)
        decisions.append(decision)

    digest_body = [
        {
            "sku_id": d.sku_id,
            "decision": d.decision,
            "basis_code": d.basis_code,
            "inherited": d.inherited,
            "tombstone_sequence_no": d.tombstone_sequence_no,
            "tombstone_reported_ts": d.tombstone_reported_ts,
            "new_doc_event_ts": d.new_doc_event_ts,
            "new_doc_stock_qty": d.new_doc_stock_qty,
        }
        for d in decisions
    ]
    inheritance_digest = canonical_sha256(
        {
            "policy_id": INHERITANCE_POLICY_ID,
            "depot_id": depot_id,
            "previous_epoch_id": previous_epoch_id,
            "candidate_epoch_id": candidate_epoch_id,
            "segment_id": segment_id,
            "snapshot_cutoff_ts": snapshot_cutoff_ts,
            "decisions": digest_body,
        }
    )

    return CrossGenInheritanceReport(
        policy_id=INHERITANCE_POLICY_ID,
        depot_id=depot_id,
        previous_epoch_id=previous_epoch_id,
        candidate_epoch_id=candidate_epoch_id,
        segment_id=segment_id,
        snapshot_cutoff_ts=snapshot_cutoff_ts,
        safety_stock_floor=safety_floor,
        carry_unresolved_enabled=carry_enabled,
        release_on_newer_replenishment_enabled=release_enabled,
        decisions=tuple(decisions),
        carried_sku_ids=tuple(carried),
        released_sku_ids=tuple(released),
        inheritance_digest=inheritance_digest,
    )


def compute_epoch_snapshot_id(
    *,
    depot_id: str,
    epoch_id: str,
    segment_id: str,
    segment_sha256: str,
    tombstone_version: int,
    cache_generation: int,
    fingerprint: str,
    revoked_entries: Sequence[Mapping[str, Any]],
) -> str:
    """Content hash pinning one consistent epoch read snapshot (pointer + segment + revoked set)."""
    revoked_fingerprint = sorted(
        (
            str(entry.get("sku_id", "")),
            str(entry.get("status", "revoked")),
            int(entry.get("sequence_no", 0) or 0),
        )
        for entry in revoked_entries
    )
    digest = canonical_sha256(
        {
            "depot_id": depot_id,
            "epoch_id": epoch_id,
            "segment_id": segment_id,
            "segment_sha256": segment_sha256,
            "tombstone_version": int(tombstone_version),
            "cache_generation": int(cache_generation),
            "fingerprint": fingerprint,
            "revoked_entries": revoked_fingerprint,
        }
    )
    return f"{SNAPSHOT_ID_PREFIX}{digest[:16]}"


def build_activation_receipt_id(
    *, depot_id: str, epoch_id: str, segment_id: str, new_version: int, committed_ts: str
) -> str:
    """Deterministic durable receipt id stable across idempotent retries."""
    digest = canonical_sha256(
        {
            "kind": "epoch_activation_receipt",
            "depot_id": depot_id,
            "epoch_id": epoch_id,
            "segment_id": segment_id,
            "new_version": new_version,
            "committed_ts": committed_ts,
        }
    )
    return f"{ACTIVATION_RECEIPT_PREFIX}{digest[:16]}"


def sign_activation_receipt(receipt: EpochActivationReceipt) -> str:
    """SHA-256 sign the canonical receipt body.

    The signature binds the substantive switch voucher (receipt id, versions, fingerprint,
    adjudication report). The ``receipt_signature`` field itself and the per-delivery replay
    markers (``idempotent_replay`` / ``idempotent``) are excluded so the same stored voucher
    verifies both on first delivery and on an idempotent replay.
    """
    body = receipt.to_dict()
    body["receipt_signature"] = ""
    body["idempotent_replay"] = False
    body["idempotent"] = False
    return canonical_sha256(body)


def verify_activation_receipt_signature(receipt: EpochActivationReceipt) -> bool:
    """Recompute the activation receipt signature and compare it with the carried value."""
    if not receipt.receipt_signature:
        return False
    return sign_activation_receipt(receipt) == receipt.receipt_signature
