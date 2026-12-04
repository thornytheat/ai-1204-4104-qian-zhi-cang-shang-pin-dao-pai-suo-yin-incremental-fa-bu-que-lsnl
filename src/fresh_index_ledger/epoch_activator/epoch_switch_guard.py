"""SQLite WAL atomic epoch switcher with interval overlap (TRAP-25), CAS lock (TRAP-26),
cross-generation cancellation inheritance adjudication, and idempotent batch replay."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import replace
from pathlib import Path
from typing import Any

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    EpochWindowConflictError,
    SegmentIntegrityError,
    StaleEpochCommitError,
    WindowBoundaryError,
    canonical_sha256,
    format_iso_utc,
    parse_iso_utc,
    read_segment_verified,
)

from .contracts import (
    BASIS_TARGET_HAS_NEWER_TOMBSTONE,
    EpochActivationReceipt,
    EpochCandidate,
    WindowConflictDetail,
)
from .inheritance import (
    adjudicate_cross_generation_inheritance,
    build_activation_receipt_id,
    compute_epoch_snapshot_id,
    sign_activation_receipt,
)

CONFLICTING_STATUSES = ("active", "scheduled")


def half_open_intervals_overlap(
    start_a: str,
    end_a: str,
    start_b: str,
    end_b: str,
) -> bool:
    """Check whether two half-open intervals [a_s, a_e) and [b_s, b_e) have non-empty intersection (TRAP-25)."""
    a_s, a_e = parse_iso_utc(start_a), parse_iso_utc(end_a)
    b_s, b_e = parse_iso_utc(start_b), parse_iso_utc(end_b)
    return a_s < b_e and b_s < a_e


def validate_epoch_interval(start_ts: str, end_ts: str) -> tuple[str, str]:
    """Ensure candidate epoch window is a valid non-empty half-open interval."""
    start_dt = parse_iso_utc(start_ts)
    end_dt = parse_iso_utc(end_ts)
    if end_dt <= start_dt:
        raise WindowBoundaryError(
            f"Epoch effective window requires start < end; got [{start_ts}, {end_ts})"
        )
    return format_iso_utc(start_dt), format_iso_utc(end_dt)


def detect_window_conflicts(
    conn: sqlite3.Connection,
    depot_id: str,
    candidate_epoch_id: str,
    window_start_ts: str,
    window_end_ts: str,
) -> list[WindowConflictDetail]:
    """Scan active and scheduled epochs for overlapping half-open windows on the same depot (TRAP-25)."""
    rows = conn.execute(
        """
        SELECT epoch_id, status, window_start_ts, window_end_ts
        FROM epoch_history
        WHERE depot_id = ? AND status IN ('active', 'scheduled') AND epoch_id != ?
        ORDER BY window_start_ts ASC
        """,
        (depot_id, candidate_epoch_id),
    ).fetchall()
    conflicts: list[WindowConflictDetail] = []
    for row in rows:
        if half_open_intervals_overlap(
            window_start_ts,
            window_end_ts,
            row["window_start_ts"],
            row["window_end_ts"],
        ):
            conflicts.append(
                WindowConflictDetail(
                    conflicting_epoch_id=row["epoch_id"],
                    conflicting_status=row["status"],
                    existing_start_ts=row["window_start_ts"],
                    existing_end_ts=row["window_end_ts"],
                    candidate_start_ts=window_start_ts,
                    candidate_end_ts=window_end_ts,
                )
            )
    return conflicts


def _normalize_ts(raw_ts: str) -> str:
    return format_iso_utc(parse_iso_utc(str(raw_ts)))


def _upsert_inherited_revoked_tombstone(
    conn: sqlite3.Connection,
    depot_id: str,
    target_epoch_id: str,
    source_epoch_id: str,
    source_row: sqlite3.Row,
    basis_code: str,
) -> None:
    """Materialize a carried-forward revoked tombstone in the new epoch with provenance."""
    conn.execute(
        """
        INSERT INTO sku_tombstones (
            depot_id, epoch_id, sku_id, status, reason,
            remaining_qty, order_id, sequence_no, reported_ts,
            inherited_from_epoch_id, adjudication_basis
        ) VALUES (?, ?, ?, 'revoked', ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(depot_id, epoch_id, sku_id) DO UPDATE SET
            status = 'revoked',
            reason = excluded.reason,
            remaining_qty = excluded.remaining_qty,
            order_id = excluded.order_id,
            sequence_no = excluded.sequence_no,
            reported_ts = excluded.reported_ts,
            inherited_from_epoch_id = excluded.inherited_from_epoch_id,
            adjudication_basis = excluded.adjudication_basis
        """,
        (
            depot_id,
            target_epoch_id,
            str(source_row["sku_id"]),
            str(source_row["reason"]),
            int(source_row["remaining_qty"]),
            str(source_row["order_id"]),
            int(source_row["sequence_no"]),
            _normalize_ts(source_row["reported_ts"]),
            source_epoch_id,
            basis_code,
        ),
    )


def _upsert_adjudicated_restored_marker(
    conn: sqlite3.Connection,
    depot_id: str,
    target_epoch_id: str,
    decision: Any,
) -> None:
    """Record the adjudicated replenishment supersession as a restored tombstone marker."""
    reported_ts = decision.new_doc_event_ts or decision.tombstone_reported_ts
    conn.execute(
        """
        INSERT INTO sku_tombstones (
            depot_id, epoch_id, sku_id, status, reason,
            remaining_qty, order_id, sequence_no, reported_ts,
            inherited_from_epoch_id, adjudication_basis
        ) VALUES (?, ?, ?, 'restored', 'replenish', ?, ?, ?, ?, ?, ?)
        ON CONFLICT(depot_id, epoch_id, sku_id) DO UPDATE SET
            status = 'restored',
            reason = 'replenish',
            remaining_qty = excluded.remaining_qty,
            order_id = excluded.order_id,
            sequence_no = excluded.sequence_no,
            reported_ts = excluded.reported_ts,
            inherited_from_epoch_id = excluded.inherited_from_epoch_id,
            adjudication_basis = excluded.adjudication_basis
        """,
        (
            depot_id,
            target_epoch_id,
            decision.sku_id,
            int(decision.new_doc_stock_qty or 0),
            decision.order_id,
            int(decision.tombstone_sequence_no),
            _normalize_ts(reported_ts),
            decision.previous_epoch_id or None,
            decision.basis_code,
        ),
    )


def _apply_inheritance_decision(
    conn: sqlite3.Connection,
    depot_id: str,
    target_epoch_id: str,
    decision: Any,
    source_row: sqlite3.Row,
) -> Any:
    """Apply one adjudication ruling with monotonic sequence protection against pre-propagated rows."""
    existing = conn.execute(
        """
        SELECT status, sequence_no
        FROM sku_tombstones
        WHERE depot_id = ? AND epoch_id = ? AND sku_id = ?
        """,
        (depot_id, target_epoch_id, decision.sku_id),
    ).fetchone()
    source_seq = int(source_row["sequence_no"])

    if decision.decision == "CARRY_UNRESOLVED_CANCELLATION" and decision.inherited:
        if existing is not None:
            existing_seq = int(existing["sequence_no"])
            existing_status = str(existing["status"])
            # A newer target-epoch state (e.g. revocation/restore already propagated to a scheduled
            # epoch) wins over the old-generation row being carried.
            if existing_seq > source_seq or (
                existing_seq == source_seq and existing_status == "restored"
            ):
                return replace(
                    decision,
                    materialized=False,
                    apply_skip_reason=BASIS_TARGET_HAS_NEWER_TOMBSTONE,
                )
        _upsert_inherited_revoked_tombstone(
            conn=conn,
            depot_id=depot_id,
            target_epoch_id=target_epoch_id,
            source_epoch_id=decision.previous_epoch_id or "",
            source_row=source_row,
            basis_code=decision.basis_code,
        )
        return replace(decision, materialized=True, apply_skip_reason=None)

    if decision.decision == "RELEASE_NEW_BATCH_REPLENISHMENT":
        if existing is not None:
            existing_seq = int(existing["sequence_no"])
            existing_status = str(existing["status"])
            # Never let the batch-restock exception override a genuinely newer cancellation
            # that already reached the target epoch through scheduled propagation.
            if existing_seq > source_seq and existing_status == "revoked":
                return replace(
                    decision,
                    materialized=False,
                    apply_skip_reason=BASIS_TARGET_HAS_NEWER_TOMBSTONE,
                )
            if existing_status == "restored" and existing_seq >= source_seq:
                return replace(decision, materialized=True, apply_skip_reason=None)
        _upsert_adjudicated_restored_marker(
            conn=conn,
            depot_id=depot_id,
            target_epoch_id=target_epoch_id,
            decision=decision,
        )
        return replace(decision, materialized=True, apply_skip_reason=None)

    # Policy-disabled / non-materializing rulings only record the adjudication.
    return replace(decision, materialized=False, apply_skip_reason=None)


def execute_atomic_epoch_switch(
    store: EpochLedgerStore,
    candidate: EpochCandidate,
) -> EpochActivationReceipt:
    """Atomically promote a verified segment epoch with overlap (TRAP-25), CAS (TRAP-26),
    cross-generation tombstone inheritance adjudication, and idempotent same-batch replay."""
    norm_start, norm_end = validate_epoch_interval(candidate.window_start_ts, candidate.window_end_ts)
    norm_committed = format_iso_utc(parse_iso_utc(candidate.committed_ts))
    idempotency_key = candidate.idempotency_key or f"{candidate.depot_id}::{candidate.epoch_id}"
    request_fingerprint = canonical_sha256(candidate.to_dict())

    with store.write_transaction() as conn:
        # Same-batch retry: the activation receipt ledger is the idempotency record. A retry of
        # the identical batch (even with the original stale expected_version) replays the exact
        # signed receipt instead of advancing the pointer or re-applying inheritance.
        prior_receipt_row = conn.execute(
            """
            SELECT receipt_json FROM epoch_activation_receipts
            WHERE depot_id = ? AND epoch_id = ?
            """,
            (candidate.depot_id, candidate.epoch_id),
        ).fetchone()
        if prior_receipt_row is not None:
            stored_receipt = EpochActivationReceipt.from_dict(
                json.loads(prior_receipt_row["receipt_json"])
            )
            if (
                stored_receipt.segment_id != candidate.segment_id
                or stored_receipt.window_start_ts != norm_start
                or stored_receipt.window_end_ts != norm_end
            ):
                raise EpochWindowConflictError(
                    f"Epoch {candidate.epoch_id} was already activated with a different segment "
                    f"or effective window; refusing to reuse the batch identity"
                )
            return replace(stored_receipt, idempotent_replay=True)

        seg_row = conn.execute(
            """
            SELECT segment_id, depot_id, segment_path, sha256_digest, snapshot_cutoff_ts
            FROM segment_catalog
            WHERE segment_id = ?
            """,
            (candidate.segment_id,),
        ).fetchone()
        if seg_row is None:
            raise SegmentIntegrityError(f"Cannot activate unregistered segment: {candidate.segment_id}")
        if seg_row["depot_id"] != candidate.depot_id:
            raise SegmentIntegrityError(
                f"Segment {candidate.segment_id} belongs to depot {seg_row['depot_id']}, not {candidate.depot_id}"
            )
        # Verify the immutable snapshot and retain its payload as the batch inventory evidence
        # used by the cross-generation inheritance adjudication.
        segment_payload = read_segment_verified(
            Path(seg_row["segment_path"]), seg_row["sha256_digest"]
        )

        pointer_row = conn.execute(
            """
            SELECT active_epoch_id, version, tombstone_version, cache_generation
            FROM depot_epochs
            WHERE depot_id = ?
            """,
            (candidate.depot_id,),
        ).fetchone()
        current_version = int(pointer_row["version"]) if pointer_row is not None else 0
        previous_epoch_id = str(pointer_row["active_epoch_id"]) if pointer_row is not None else None
        prev_tombstone_version = (
            int(pointer_row["tombstone_version"]) if pointer_row is not None else 0
        )
        prev_cache_gen = int(pointer_row["cache_generation"]) if pointer_row is not None else 0

        if candidate.expected_version != current_version:
            raise StaleEpochCommitError(
                f"Stale epoch commit rejected for depot {candidate.depot_id}: "
                f"expected_version={candidate.expected_version} != current_version={current_version}"
            )

        existing_epoch = conn.execute(
            "SELECT status FROM epoch_history WHERE epoch_id = ?",
            (candidate.epoch_id,),
        ).fetchone()
        if existing_epoch is not None and existing_epoch["status"] != "scheduled":
            raise EpochWindowConflictError(
                f"Epoch {candidate.epoch_id} already exists with status={existing_epoch['status']}"
            )

        conflicts = detect_window_conflicts(
            conn=conn,
            depot_id=candidate.depot_id,
            candidate_epoch_id=candidate.epoch_id,
            window_start_ts=norm_start,
            window_end_ts=norm_end,
        )
        if conflicts:
            first = conflicts[0]
            raise EpochWindowConflictError(
                f"Effective interval [{norm_start}, {norm_end}) conflicts with "
                f"{first.conflicting_status} epoch {first.conflicting_epoch_id} "
                f"[{first.existing_start_ts}, {first.existing_end_ts})"
            )

        # Cross-generation inheritance ruling over the previous active epoch's unresolved
        # (status='revoked') real-time cancellations, adjudicated against the new verified batch.
        source_tombstones: list[sqlite3.Row] = []
        if previous_epoch_id is not None:
            source_tombstones = conn.execute(
                """
                SELECT depot_id, epoch_id, sku_id, status, reason, remaining_qty,
                       order_id, sequence_no, reported_ts
                FROM sku_tombstones
                WHERE depot_id = ? AND epoch_id = ? AND status = 'revoked'
                ORDER BY sequence_no ASC, sku_id ASC
                """,
                (candidate.depot_id, previous_epoch_id),
            ).fetchall()

        inheritance_report = adjudicate_cross_generation_inheritance(
            depot_id=candidate.depot_id,
            previous_epoch_id=previous_epoch_id,
            candidate_epoch_id=candidate.epoch_id,
            segment_id=candidate.segment_id,
            snapshot_cutoff_ts=str(seg_row["snapshot_cutoff_ts"]),
            source_tombstones=source_tombstones,
            new_segment_payload=segment_payload,
            config=store.config,
        )
        source_by_sku = {str(row["sku_id"]): row for row in source_tombstones}
        applied_decisions: list[Any] = []
        for decision in inheritance_report.decisions:
            source_row = source_by_sku.get(decision.sku_id)
            if source_row is None:
                applied_decisions.append(replace(decision, materialized=False))
                continue
            applied_decisions.append(
                _apply_inheritance_decision(
                    conn=conn,
                    depot_id=candidate.depot_id,
                    target_epoch_id=candidate.epoch_id,
                    decision=decision,
                    source_row=source_row,
                )
            )
        applied_report = replace(inheritance_report, decisions=tuple(applied_decisions))

        new_version = current_version + 1
        new_cache_gen = prev_cache_gen + 1
        # Invariant: the depot-global revocation version is monotonic across cutover. Activation
        # carries the unresolved cancellation lineage forward; it must never reset the counter to 0
        # (doing so would reuse tombstone/cache fingerprints and break concurrent snapshot checks).
        new_tombstone_version = prev_tombstone_version
        new_fingerprint = store.compute_depot_fingerprint(
            depot_id=candidate.depot_id,
            epoch_id=candidate.epoch_id,
            segment_sha256=seg_row["sha256_digest"],
            tombstone_version=new_tombstone_version,
            cache_generation=new_cache_gen,
        )

        if previous_epoch_id is not None:
            conn.execute(
                "UPDATE epoch_history SET status = 'superseded' WHERE epoch_id = ? AND status = 'active'",
                (previous_epoch_id,),
            )

        conn.execute(
            """
            INSERT OR REPLACE INTO epoch_history (
                epoch_id, depot_id, segment_id, window_start_ts, window_end_ts,
                status, version_applied, previous_epoch_id, committed_ts
            ) VALUES (?, ?, ?, ?, ?, 'active', ?, ?, ?)
            """,
            (
                candidate.epoch_id,
                candidate.depot_id,
                candidate.segment_id,
                norm_start,
                norm_end,
                new_version,
                previous_epoch_id,
                norm_committed,
            ),
        )

        conn.execute(
            """
            INSERT INTO depot_epochs (
                depot_id, active_epoch_id, active_segment_id, version,
                tombstone_version, cache_generation, fingerprint, updated_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(depot_id) DO UPDATE SET
                active_epoch_id = excluded.active_epoch_id,
                active_segment_id = excluded.active_segment_id,
                version = excluded.version,
                tombstone_version = excluded.tombstone_version,
                cache_generation = excluded.cache_generation,
                fingerprint = excluded.fingerprint,
                updated_ts = excluded.updated_ts
            """,
            (
                candidate.depot_id,
                candidate.epoch_id,
                candidate.segment_id,
                new_version,
                new_tombstone_version,
                new_cache_gen,
                new_fingerprint,
                norm_committed,
            ),
        )

        conn.execute(
            "DELETE FROM query_cache_registry WHERE depot_id = ? AND cache_generation < ?",
            (candidate.depot_id, new_cache_gen),
        )

        # Stamp the post-cutover content snapshot id that concurrent search/reconcile reads pin to.
        post_revoked_rows = [
            dict(row)
            for row in conn.execute(
                """
                SELECT sku_id, status, sequence_no
                FROM sku_tombstones
                WHERE depot_id = ? AND epoch_id = ? AND status = 'revoked'
                ORDER BY sequence_no ASC, sku_id ASC
                """,
                (candidate.depot_id, candidate.epoch_id),
            ).fetchall()
        ]
        snapshot_id = compute_epoch_snapshot_id(
            depot_id=candidate.depot_id,
            epoch_id=candidate.epoch_id,
            segment_id=candidate.segment_id,
            segment_sha256=str(seg_row["sha256_digest"]),
            tombstone_version=new_tombstone_version,
            cache_generation=new_cache_gen,
            fingerprint=new_fingerprint,
            revoked_entries=post_revoked_rows,
        )

        receipt_id = build_activation_receipt_id(
            depot_id=candidate.depot_id,
            epoch_id=candidate.epoch_id,
            segment_id=candidate.segment_id,
            new_version=new_version,
            committed_ts=norm_committed,
        )
        receipt = EpochActivationReceipt(
            depot_id=candidate.depot_id,
            epoch_id=candidate.epoch_id,
            segment_id=candidate.segment_id,
            previous_epoch_id=previous_epoch_id,
            previous_version=current_version,
            new_version=new_version,
            cache_generation=new_cache_gen,
            fingerprint=new_fingerprint,
            window_start_ts=norm_start,
            window_end_ts=norm_end,
            committed_ts=norm_committed,
            receipt_id=receipt_id,
            idempotency_key=idempotency_key,
            idempotent_replay=False,
            tombstone_version_before=prev_tombstone_version,
            tombstone_version_after=new_tombstone_version,
            snapshot_id=snapshot_id,
            inheritance_policy=applied_report.policy_id,
            inheritance_digest=applied_report.inheritance_digest,
            inheritance=applied_report,
            tombstone_version=new_tombstone_version,
        )
        receipt_signature = sign_activation_receipt(receipt)
        receipt = replace(receipt, receipt_signature=receipt_signature)

        conn.execute(
            """
            INSERT INTO epoch_activation_receipts (
                receipt_id, depot_id, epoch_id, segment_id, idempotency_key,
                request_fingerprint, snapshot_id, receipt_signature,
                receipt_json, first_activated_ts, created_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                receipt_id,
                candidate.depot_id,
                candidate.epoch_id,
                candidate.segment_id,
                idempotency_key,
                request_fingerprint,
                snapshot_id,
                receipt_signature,
                json.dumps(receipt.to_dict(), ensure_ascii=False, sort_keys=True),
                norm_committed,
                norm_committed,
            ),
        )

    return receipt
