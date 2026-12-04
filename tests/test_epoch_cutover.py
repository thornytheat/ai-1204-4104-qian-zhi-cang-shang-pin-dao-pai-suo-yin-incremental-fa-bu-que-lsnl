"""Tests for the epoch cutover contract (TRAP-57/58/59).

Covers the task's acceptance invariants at the activation entry:

* Cross-generation unresolved cancellations are adjudicated with per-SKU basis:
  old evidence / build lag / absent SKU -> inherited revoked tombstone;
  strictly newer above-floor batch replenishment -> adjudicated release.
* Activation never resets the monotonic ``tombstone_version`` to zero.
* Same-batch activation retry is idempotent: the signed receipt is replayed,
  the pointer version does not advance, and inheritance is applied once.
* Concurrent same-batch activations serialize to exactly one cutover.
* Concurrent search and reconciliation pin the same content snapshot id as the
  activation receipt (including a shared pinned snapshot context and threaded reads).
* The HTTP activation/snapshot entries and the CLI cutover demo deliver the receipt.
"""

from __future__ import annotations

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from fresh_index_ledger.api import LedgerApplication, invoke_endpoint
from fresh_index_ledger.cli import run_cutover_demo
from fresh_index_ledger.core.epoch_db import EpochLedgerStore, load_depot_config
from fresh_index_ledger.depot_delta_ingest.contracts import EffectiveWindow, SkuDeltaEvent
from fresh_index_ledger.epoch_activator.contracts import (
    DECISION_CARRY_UNRESOLVED,
    DECISION_RELEASE_BATCH_REPLENISHED,
    EpochCandidate,
)
from fresh_index_ledger.epoch_activator.inheritance import (
    adjudicate_cross_generation_inheritance,
    verify_activation_receipt_signature,
)
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.epoch_activator.snapshot import pinned_epoch_snapshot
from fresh_index_ledger.index_reconciler.service import IndexReconcilerService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.posting_query_engine.contracts import DepotSearchRequest
from fresh_index_ledger.posting_query_engine.service import PostingQueryService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = REPO_ROOT / "configs" / "depot_index.json"
DEPOT = "SH-PD-CUTOVER-TEST"


def make_delta(
    sku_id: str,
    title: str,
    event_ts: str,
    stock_qty: int,
    sequence_no: int,
    *,
    category: str = "时令水果",
    tags: tuple[str, ...] = ("鲜果", "冷链"),
    price_cents: int = 1990,
    shelf_life_minutes: int = 1440,
    start_ts: str = "2026-12-04T08:00:00Z",
    end_ts: str = "2026-12-04T22:00:00Z",
    op: str = "upsert",
) -> SkuDeltaEvent:
    return SkuDeltaEvent(
        event_id=f"evt-{sku_id}-{sequence_no}",
        depot_id=DEPOT,
        sku_id=sku_id,
        sku_code=sku_id,
        op=op,
        sequence_no=sequence_no,
        title=title,
        category=category,
        tags=tags,
        price_cents=price_cents,
        stock_qty=stock_qty,
        shelf_life_minutes=shelf_life_minutes,
        event_ts=event_ts,
        price_effective_ts=event_ts,
        window=EffectiveWindow(start_ts, end_ts),
    )


class TestEpochCutover(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.config = load_depot_config(CONFIG_PATH)
        self.store = EpochLedgerStore(root / "cutover.sqlite3", root / "segments", config=self.config)
        self.segmenter = InvertedSegmentService(self.store)
        self.activator = EpochActivatorService(self.store)
        self.revoker = StockoutRevokerService(self.store)
        self.engine = PostingQueryService(self.store)
        self.reconciler = IndexReconcilerService(self.store)
        self.app = LedgerApplication(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers

    def _build_segment(
        self,
        epoch_id: str,
        cutoff: str,
        events: tuple[SkuDeltaEvent, ...],
        parent_segment_id: str | None = None,
    ) -> str:
        result = self.segmenter.build_segment(
            SegmentBuildRequest(
                depot_id=DEPOT,
                epoch_id=epoch_id,
                snapshot_cutoff_ts=cutoff,
                delta_events=events,
                parent_segment_id=parent_segment_id,
            )
        )
        return result.manifest.segment_id

    def _activate(
        self,
        epoch_id: str,
        segment_id: str,
        expected_version: int,
        *,
        start: str = "2026-12-04T12:00:00Z",
        end: str = "2026-12-04T16:00:00Z",
        committed: str = "2026-12-04T12:00:00Z",
    ) -> object:
        return self.activator.activate_epoch(
            EpochCandidate(
                DEPOT, epoch_id, segment_id, start, end, expected_version, committed
            )
        )

    def _revoke(self, notices: list[dict]) -> object:
        return self.revoker.revoke_batch(DEPOT, notices)

    def _tombstone_row(self, epoch_id: str, sku_id: str):
        with self.store.read_session() as conn:
            return conn.execute(
                """
                SELECT sku_id, status, sequence_no, inherited_from_epoch_id, adjudication_basis
                FROM sku_tombstones
                WHERE depot_id = ? AND epoch_id = ? AND sku_id = ?
                """,
                (DEPOT, epoch_id, sku_id),
            ).fetchone()

    def _setup_mixed_cutover(self) -> tuple[str, str, EpochCandidate]:
        """Ep-old with FISH (unresolved, stale evidence) and BERRY (later replenished in ep-new)."""
        seg_old = self._build_segment(
            "ep-old",
            "2026-12-04T08:00:00Z",
            (
                make_delta(
                    "SKU-FISH-502",
                    "冰鲜挪威三文鱼切片 200g 刺身级",
                    "2026-12-04T07:56:00Z",
                    12,
                    104,
                    category="海鲜水产",
                    tags=("三文鱼", "冷链"),
                    price_cents=5990,
                    shelf_life_minutes=720,
                    end_ts="2026-12-04T16:00:00Z",
                ),
                make_delta(
                    "SKU-BERRY-204",
                    "丹东红颜草莓 300g 精选大果",
                    "2026-12-04T07:54:00Z",
                    18,
                    102,
                    price_cents=3190,
                    shelf_life_minutes=1680,
                    end_ts="2026-12-04T18:00:00Z",
                ),
            ),
        )
        self._activate(
            "ep-old",
            seg_old,
            0,
            start="2026-12-04T08:00:00Z",
            end="2026-12-04T12:00:00Z",
            committed="2026-12-04T08:00:00Z",
        )
        self._revoke(
            [
                {
                    "notice_id": "rev-fish",
                    "sku_id": "SKU-FISH-502",
                    "reason": "order_cancel_shortage",
                    "remaining_qty": 0,
                    "order_id": "ORD-FISH-1",
                    "sequence_no": 301,
                    "reported_ts": "2026-12-04T11:10:00Z",
                },
                {
                    "notice_id": "rev-berry",
                    "sku_id": "SKU-BERRY-204",
                    "reason": "stockout",
                    "remaining_qty": 1,
                    "order_id": "ORD-BERRY-1",
                    "sequence_no": 302,
                    "reported_ts": "2026-12-04T10:30:00Z",
                },
            ]
        )
        seg_new = self._build_segment(
            "ep-new",
            "2026-12-04T12:00:00Z",
            (
                make_delta(
                    "SKU-BERRY-204",
                    "丹东红颜草莓 300g 午间补货批",
                    "2026-12-04T11:53:00Z",
                    25,
                    202,
                    price_cents=3190,
                    shelf_life_minutes=1680,
                    start_ts="2026-12-04T12:00:00Z",
                    end_ts="2026-12-04T20:00:00Z",
                ),
            ),
            parent_segment_id=seg_old,
        )
        candidate = EpochCandidate(
            DEPOT,
            "ep-new",
            seg_new,
            "2026-12-04T12:00:00Z",
            "2026-12-04T16:00:00Z",
            1,
            "2026-12-04T12:00:00Z",
        )
        return seg_old, seg_new, candidate

    # ------------------------------------------------------------- adjudication

    def test_carry_unresolved_cancellation_with_basis_and_preserved_version(self) -> None:
        """Old-gen cancellation without newer batch evidence is inherited with a basis code."""
        seg_old = self._build_segment(
            "ep-old",
            "2026-12-04T08:00:00Z",
            (
                make_delta(
                    "SKU-FISH-502",
                    "冰鲜挪威三文鱼切片 200g 刺身级",
                    "2026-12-04T07:56:00Z",
                    12,
                    104,
                    category="海鲜水产",
                    tags=("三文鱼", "冷链"),
                    price_cents=5990,
                    shelf_life_minutes=720,
                ),
            ),
        )
        self._activate(
            "ep-old", seg_old, 0,
            start="2026-12-04T08:00:00Z", end="2026-12-04T12:00:00Z",
            committed="2026-12-04T08:00:00Z",
        )
        rev = self._revoke(
            [
                {
                    "notice_id": "rev-fish",
                    "sku_id": "SKU-FISH-502",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "ORD-1",
                    "sequence_no": 301,
                    "reported_ts": "2026-12-04T11:10:00Z",
                }
            ]
        )
        self.assertEqual(rev.tombstone_version, 1)

        seg_new = self._build_segment(
            "ep-new", "2026-12-04T12:00:00Z", (), parent_segment_id=seg_old
        )
        receipt = self._activate("ep-new", seg_new, 1)

        # The revocation version is carried forward, never reset to zero.
        pointer = self.activator.get_active_pointer(DEPOT)
        assert pointer is not None
        self.assertEqual(pointer.tombstone_version, 1)
        self.assertEqual(receipt.tombstone_version_before, 1)
        self.assertEqual(receipt.tombstone_version_after, 1)
        self.assertEqual(receipt.tombstone_version, 1)
        self.assertEqual(receipt.new_version, 2)
        self.assertEqual(receipt.previous_epoch_id, "ep-old")

        report = receipt.inheritance
        assert report is not None
        self.assertEqual(report.policy_id, "cross_gen_tombstone_inheritance_v1")
        self.assertEqual(report.carried_sku_ids, ("SKU-FISH-502",))
        self.assertEqual(report.released_sku_ids, ())
        decision = report.decisions[0]
        self.assertEqual(decision.sku_id, "SKU-FISH-502")
        self.assertEqual(decision.decision, DECISION_CARRY_UNRESOLVED)
        self.assertTrue(decision.inherited)
        self.assertTrue(decision.materialized)
        self.assertEqual(
            decision.basis_code,
            "NEW_SNAPSHOT_EVIDENCE_OLDER_THAN_CANCELLATION_BUILD_LAG",
        )
        self.assertLess(
            decision.new_doc_event_ts or "", decision.tombstone_reported_ts
        )
        self.assertTrue(report.inheritance_digest)
        self.assertTrue(verify_activation_receipt_signature(receipt))

        row = self._tombstone_row("ep-new", "SKU-FISH-502")
        assert row is not None
        self.assertEqual(row["status"], "revoked")
        self.assertEqual(row["inherited_from_epoch_id"], "ep-old")
        self.assertTrue(row["adjudication_basis"])

        tombs = self.revoker.get_active_tombstones(DEPOT, epoch_id="ep-new")
        self.assertIn("SKU-FISH-502", tombs.revoked_sku_ids)

        search = self.engine.search_depot(
            DepotSearchRequest(DEPOT, "挪威三文鱼", "2026-12-04T12:10:00Z", use_cache=False)
        )
        self.assertEqual([h.sku_id for h in search.hits], [])
        self.assertEqual(search.zero_relevant_reason, "ALL_MATCHES_REVOKED_OR_EXPIRED")
        self.assertGreaterEqual(search.suppressed_revoked_count, 1)

    def test_newer_batch_replenishment_releases_restocked_sku_with_basis(self) -> None:
        """A new-batch restock event strictly newer than the cancellation is adjudicated released."""
        seg_old = self._build_segment(
            "ep-old",
            "2026-12-04T08:00:00Z",
            (
                make_delta(
                    "SKU-BERRY-204",
                    "丹东红颜草莓 300g 精选大果",
                    "2026-12-04T07:54:00Z",
                    18,
                    102,
                    price_cents=3190,
                    shelf_life_minutes=1680,
                ),
            ),
        )
        self._activate(
            "ep-old", seg_old, 0,
            start="2026-12-04T08:00:00Z", end="2026-12-04T12:00:00Z",
            committed="2026-12-04T08:00:00Z",
        )
        self._revoke(
            [
                {
                    "notice_id": "rev-berry",
                    "sku_id": "SKU-BERRY-204",
                    "reason": "stockout",
                    "remaining_qty": 1,
                    "order_id": "ORD-BERRY",
                    "sequence_no": 250,
                    "reported_ts": "2026-12-04T10:30:00Z",
                }
            ]
        )
        seg_new = self._build_segment(
            "ep-new",
            "2026-12-04T12:00:00Z",
            (
                make_delta(
                    "SKU-BERRY-204",
                    "丹东红颜草莓 300g 午间补货批",
                    "2026-12-04T11:53:00Z",
                    25,
                    202,
                    price_cents=3190,
                    shelf_life_minutes=1680,
                    start_ts="2026-12-04T12:00:00Z",
                    end_ts="2026-12-04T20:00:00Z",
                ),
            ),
            parent_segment_id=seg_old,
        )
        receipt = self._activate("ep-new", seg_new, 1)

        report = receipt.inheritance
        assert report is not None
        self.assertEqual(report.released_sku_ids, ("SKU-BERRY-204",))
        decision = report.decisions[0]
        self.assertEqual(decision.decision, DECISION_RELEASE_BATCH_REPLENISHED)
        self.assertEqual(
            decision.basis_code, "NEW_BATCH_REPLENISHMENT_NEWER_THAN_CANCELLATION"
        )
        self.assertFalse(decision.inherited)
        self.assertTrue(decision.materialized)
        self.assertEqual(decision.new_doc_stock_qty, 25)
        self.assertEqual(decision.safety_stock_floor, 2)

        # No active revocation remains for the replenished SKU; an audit restored marker is kept.
        tombs = self.revoker.get_active_tombstones(DEPOT, epoch_id="ep-new")
        self.assertNotIn("SKU-BERRY-204", tombs.revoked_sku_ids)
        marker = self._tombstone_row("ep-new", "SKU-BERRY-204")
        assert marker is not None
        self.assertEqual(marker["status"], "restored")
        self.assertEqual(marker["adjudication_basis"], decision.basis_code)

        search = self.engine.search_depot(
            DepotSearchRequest(DEPOT, "红颜草莓", "2026-12-04T12:10:00Z", use_cache=False)
        )
        self.assertEqual([h.sku_id for h in search.hits], ["SKU-BERRY-204"])
        self.assertEqual(search.hits[0].stock_qty, 25)

        # The revocation version still advances monotonically across the cutover.
        pointer = self.activator.get_active_pointer(DEPOT)
        assert pointer is not None
        self.assertEqual(pointer.tombstone_version, 1)

    def test_build_lag_snapshot_older_than_cancellation_keeps_sku_suppressed(self) -> None:
        """When the new segment cutoff predates the cancellation, stale batch stock must not release it."""
        seg_old = self._build_segment(
            "ep-old",
            "2026-12-04T08:00:00Z",
            (
                make_delta(
                    "SKU-FISH-502",
                    "冰鲜挪威三文鱼切片 200g 刺身级",
                    "2026-12-04T07:56:00Z",
                    12,
                    104,
                    category="海鲜水产",
                    tags=("三文鱼", "冷链"),
                    price_cents=5990,
                    shelf_life_minutes=720,
                ),
            ),
        )
        self._activate(
            "ep-old", seg_old, 0,
            start="2026-12-04T08:00:00Z", end="2026-12-04T12:00:00Z",
            committed="2026-12-04T08:00:00Z",
        )
        # Cancellation lands at 11:50, after the new batch's 11:30 build cutoff (build lag).
        self._revoke(
            [
                {
                    "notice_id": "rev-lag",
                    "sku_id": "SKU-FISH-502",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "ORD-LAG",
                    "sequence_no": 301,
                    "reported_ts": "2026-12-04T11:50:00Z",
                }
            ]
        )
        seg_new = self._build_segment(
            "ep-new", "2026-12-04T11:30:00Z", (), parent_segment_id=seg_old
        )
        receipt = self._activate(
            "ep-new",
            seg_new,
            1,
            start="2026-12-04T12:00:00Z",
            end="2026-12-04T16:00:00Z",
            committed="2026-12-04T12:05:00Z",
        )
        decision = receipt.inheritance.decisions[0]
        self.assertEqual(decision.decision, DECISION_CARRY_UNRESOLVED)
        self.assertEqual(
            decision.basis_code,
            "NEW_SNAPSHOT_EVIDENCE_OLDER_THAN_CANCELLATION_BUILD_LAG",
        )
        search = self.engine.search_depot(
            DepotSearchRequest(DEPOT, "三文鱼", "2026-12-04T12:10:00Z", use_cache=False)
        )
        self.assertNotIn("SKU-FISH-502", [h.sku_id for h in search.hits])

    def test_equal_timestamp_evidence_is_ambiguous_and_carried(self) -> None:
        """Strictly-newer is required; equal event/cancellation timestamps default to safe inheritance."""
        report = adjudicate_cross_generation_inheritance(
            depot_id=DEPOT,
            previous_epoch_id="ep-old",
            candidate_epoch_id="ep-new",
            segment_id="seg-x",
            snapshot_cutoff_ts="2026-12-04T12:00:00Z",
            source_tombstones=[
                {
                    "sku_id": "SKU-EQ",
                    "status": "revoked",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "O",
                    "sequence_no": 1,
                    "reported_ts": "2026-12-04T11:00:00Z",
                }
            ],
            new_segment_payload={
                "documents": {
                    "SKU-EQ": {
                        "event_ts": "2026-12-04T11:00:00Z",
                        "stock_qty": 30,
                        "effective_start_ts": "2026-12-04T08:00:00Z",
                        "effective_end_ts": "2026-12-04T22:00:00Z",
                    }
                }
            },
            config=self.config,
        )
        self.assertEqual(report.decisions[0].decision, DECISION_CARRY_UNRESOLVED)
        self.assertEqual(
            report.decisions[0].basis_code,
            "NEW_SNAPSHOT_EVIDENCE_OLDER_THAN_CANCELLATION_BUILD_LAG",
        )

    def test_newer_but_low_stock_document_still_carries_cancellation(self) -> None:
        """A newer batch document at or below the safety floor is not proof of sellable replenishment."""
        report = adjudicate_cross_generation_inheritance(
            depot_id=DEPOT,
            previous_epoch_id="ep-old",
            candidate_epoch_id="ep-new",
            segment_id="seg-x",
            snapshot_cutoff_ts="2026-12-04T12:00:00Z",
            source_tombstones=[
                {
                    "sku_id": "SKU-LOW",
                    "status": "revoked",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "O",
                    "sequence_no": 1,
                    "reported_ts": "2026-12-04T10:00:00Z",
                }
            ],
            new_segment_payload={
                "documents": {
                    "SKU-LOW": {
                        "event_ts": "2026-12-04T11:40:00Z",
                        "stock_qty": 2,  # == safety floor (default config floor=2), not strictly above
                        "effective_start_ts": "2026-12-04T08:00:00Z",
                        "effective_end_ts": "2026-12-04T22:00:00Z",
                    }
                }
            },
            config=self.config,
        )
        decision = report.decisions[0]
        self.assertEqual(decision.decision, DECISION_CARRY_UNRESOLVED)
        self.assertEqual(
            decision.basis_code, "NEW_BATCH_STOCK_NOT_ABOVE_SAFETY_FLOOR"
        )
        self.assertTrue(decision.inherited)

    def test_sku_absent_from_new_segment_is_inherited(self) -> None:
        """A SKU dropped/absent from the new batch keeps the old cancellation as the risk record."""
        report = adjudicate_cross_generation_inheritance(
            depot_id=DEPOT,
            previous_epoch_id="ep-old",
            candidate_epoch_id="ep-new",
            segment_id="seg-x",
            snapshot_cutoff_ts="2026-12-04T12:00:00Z",
            source_tombstones=[
                {
                    "sku_id": "SKU-GONE",
                    "status": "revoked",
                    "reason": "quality_recall",
                    "remaining_qty": 0,
                    "order_id": "O",
                    "sequence_no": 9,
                    "reported_ts": "2026-12-04T09:00:00Z",
                }
            ],
            new_segment_payload={"documents": {}},
            config=self.config,
        )
        decision = report.decisions[0]
        self.assertEqual(decision.decision, DECISION_CARRY_UNRESOLVED)
        self.assertEqual(decision.basis_code, "SKU_ABSENT_FROM_NEW_SEGMENT")
        self.assertTrue(decision.inherited)

    # ------------------------------------------------------------- idempotency

    def test_same_batch_retry_replays_signed_receipt_without_advance(self) -> None:
        """Re-activating the identical batch (same body, stale expected_version) is idempotent."""
        _, _, candidate = self._setup_mixed_cutover()
        first = self.activator.activate_epoch(candidate)
        self.assertFalse(first.idempotent_replay)
        self.assertEqual(first.new_version, 2)

        # The retry resends the original candidate whose expected_version=1 although the pointer
        # has since advanced to 2; the idempotency record must win over the CAS rejection.
        second = self.activator.activate_epoch(candidate)
        self.assertTrue(second.idempotent_replay)
        self.assertTrue(second.idempotent)
        self.assertEqual(second.receipt_id, first.receipt_id)
        # The replay annotation is not part of the signed voucher: the replayed receipt still verifies.
        self.assertTrue(verify_activation_receipt_signature(second))
        self.assertEqual(second.new_version, first.new_version)
        self.assertEqual(second.fingerprint, first.fingerprint)
        self.assertEqual(second.inheritance_digest, first.inheritance_digest)
        self.assertEqual(
            [d.to_dict() for d in second.inheritance.decisions],
            [d.to_dict() for d in first.inheritance.decisions],
        )

        pointer = self.activator.get_active_pointer(DEPOT)
        assert pointer is not None
        self.assertEqual(pointer.version, 2)
        self.assertEqual(pointer.active_epoch_id, "ep-new")
        self.assertEqual(pointer.tombstone_version, 2)

        # Exactly one history row and one receipt row for the batch; inheritance applied once.
        with self.store.read_session() as conn:
            hist_count = conn.execute(
                "SELECT COUNT(*) AS c FROM epoch_history WHERE depot_id=? AND epoch_id='ep-new'",
                (DEPOT,),
            ).fetchone()["c"]
            receipt_count = conn.execute(
                "SELECT COUNT(*) AS c FROM epoch_activation_receipts WHERE depot_id=? AND epoch_id='ep-new'",
                (DEPOT,),
            ).fetchone()["c"]
            tomb_count = conn.execute(
                "SELECT COUNT(*) AS c FROM sku_tombstones WHERE depot_id=? AND epoch_id='ep-new'",
                (DEPOT,),
            ).fetchone()["c"]
        self.assertEqual(hist_count, 1)
        self.assertEqual(receipt_count, 1)
        self.assertEqual(tomb_count, 2)  # FISH revoked + BERRY restored marker

        persisted = self.activator.get_activation_receipt(DEPOT, "ep-new")
        assert persisted is not None
        self.assertEqual(persisted.receipt_id, first.receipt_id)
        self.assertTrue(verify_activation_receipt_signature(persisted))

    def test_concurrent_same_batch_activations_serialize_to_single_cutover(self) -> None:
        """Eight concurrent retries of one batch all receive the same receipt; exactly one cuts over."""
        seg_old = self._build_segment(
            "ep-old",
            "2026-12-04T08:00:00Z",
            (
                make_delta(
                    "SKU-FISH-502",
                    "冰鲜挪威三文鱼切片",
                    "2026-12-04T07:56:00Z",
                    12,
                    104,
                    category="海鲜水产",
                    tags=("三文鱼",),
                    price_cents=5990,
                    shelf_life_minutes=720,
                ),
            ),
        )
        self._activate(
            "ep-old", seg_old, 0,
            start="2026-12-04T08:00:00Z", end="2026-12-04T12:00:00Z",
            committed="2026-12-04T08:00:00Z",
        )
        self._revoke(
            [
                {
                    "notice_id": "rev-fish",
                    "sku_id": "SKU-FISH-502",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "ORD",
                    "sequence_no": 301,
                    "reported_ts": "2026-12-04T11:10:00Z",
                }
            ]
        )
        seg_new = self._build_segment(
            "ep-new", "2026-12-04T12:00:00Z", (), parent_segment_id=seg_old
        )
        candidate = EpochCandidate(
            DEPOT, "ep-new", seg_new,
            "2026-12-04T12:00:00Z", "2026-12-04T16:00:00Z", 1,
            "2026-12-04T12:00:00Z",
        )

        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(self.activator.activate_epoch, candidate) for _ in range(8)]
            receipts = [future.result(timeout=30) for future in futures]

        receipt_ids = {r.receipt_id for r in receipts}
        self.assertEqual(len(receipt_ids), 1)
        self.assertTrue(all(r.new_version == 2 for r in receipts))
        fresh_count = sum(1 for r in receipts if not r.idempotent_replay)
        self.assertEqual(fresh_count, 1)
        pointer = self.activator.get_active_pointer(DEPOT)
        assert pointer is not None
        self.assertEqual(pointer.version, 2)
        with self.store.read_session() as conn:
            receipt_count = conn.execute(
                "SELECT COUNT(*) AS c FROM epoch_activation_receipts WHERE epoch_id='ep-new'"
            ).fetchone()["c"]
        self.assertEqual(receipt_count, 1)

    # ------------------------------------------------------------- snapshot lock

    def test_search_and_reconcile_lock_same_snapshot_id_as_receipt(self) -> None:
        """Search result, reconciliation voucher, and activation receipt share one snapshot identity."""
        _, _, candidate = self._setup_mixed_cutover()
        receipt = self.activator.activate_epoch(candidate)

        wms = [
            {"sku_id": "SKU-BERRY-204", "sellable_qty": 25, "price_cents": 3190, "shelf_life_minutes": 1680},
            {"sku_id": "SKU-FISH-502", "sellable_qty": 0, "price_cents": 5990, "shelf_life_minutes": 720},
        ]
        search = self.engine.search_depot(
            DepotSearchRequest(DEPOT, "红颜草莓", "2026-12-04T12:10:00Z", use_cache=False)
        )
        recon = self.reconciler.reconcile_depot(DEPOT, wms, "2026-12-04T12:10:00Z")

        self.assertTrue(receipt.snapshot_id.startswith("snap-"))
        self.assertEqual(search.snapshot_id, receipt.snapshot_id)
        self.assertEqual(recon.snapshot_id, receipt.snapshot_id)
        self.assertEqual(recon.status, "RECONCILED_OK")
        self.assertEqual(recon.indexed_visible_count, 1)
        self.assertEqual(recon.physical_sellable_count, 1)
        self.assertTrue(self.reconciler.verify_receipt_signature(recon))

        # A caller can pin one read transaction across the paired search + reconcile.
        with pinned_epoch_snapshot(self.store, DEPOT) as snap:
            assert snap is not None
            paired_search = self.engine.search_depot(
                DepotSearchRequest(DEPOT, "红颜草莓", "2026-12-04T12:10:00Z", use_cache=False),
                snapshot=snap,
            )
            paired_recon = self.reconciler.reconcile_depot(
                DEPOT, wms, "2026-12-04T12:10:00Z", snapshot=snap
            )
            self.assertEqual(paired_search.snapshot_id, snap.snapshot_id)
            self.assertEqual(paired_recon.snapshot_id, snap.snapshot_id)

    def test_concurrent_search_and_reconcile_all_pin_committed_snapshot(self) -> None:
        """Threaded readers during stable post-cutover state never mix snapshots and all agree."""
        _, _, candidate = self._setup_mixed_cutover()
        receipt = self.activator.activate_epoch(candidate)
        wms = [
            {"sku_id": "SKU-BERRY-204", "sellable_qty": 25, "price_cents": 3190, "shelf_life_minutes": 1680},
            {"sku_id": "SKU-FISH-502", "sellable_qty": 0, "price_cents": 5990, "shelf_life_minutes": 720},
        ]
        query = DepotSearchRequest(DEPOT, "草莓", "2026-12-04T12:10:00Z", use_cache=False)

        def read_once(index: int) -> str:
            if index % 2 == 0:
                return self.engine.search_depot(query).snapshot_id
            return self.reconciler.reconcile_depot(DEPOT, wms, "2026-12-04T12:10:00Z").snapshot_id

        with ThreadPoolExecutor(max_workers=12) as pool:
            snapshot_ids = [pool.submit(read_once, i).result(timeout=30) for i in range(24)]
        self.assertEqual(set(snapshot_ids), {receipt.snapshot_id})

    # ------------------------------------------------------------- HTTP / CLI

    def test_http_activate_route_is_idempotent_and_snapshot_route_exposed(self) -> None:
        """POST /api/activate delivers the receipt and replays retries; GET /api/snapshot locks it."""
        http_depot = "SH-PD-HTTP-CUTOVER"
        seg_old = self._build_segment_for_depot(
            http_depot,
            "ep-http-old",
            "2026-12-04T08:00:00Z",
            (
                make_delta(
                    "SKU-FISH-502",
                    "冰鲜挪威三文鱼切片",
                    "2026-12-04T07:56:00Z",
                    12,
                    104,
                    category="海鲜水产",
                    tags=("三文鱼",),
                    price_cents=5990,
                    shelf_life_minutes=720,
                ),
            ),
        )
        self.activator.activate_epoch(
            EpochCandidate(
                http_depot, "ep-http-old", seg_old,
                "2026-12-04T08:00:00Z", "2026-12-04T12:00:00Z", 0,
                "2026-12-04T08:00:00Z",
            )
        )
        self.revoker.revoke_batch(
            http_depot,
            [
                {
                    "notice_id": "http-rev",
                    "sku_id": "SKU-FISH-502",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "O",
                    "sequence_no": 301,
                    "reported_ts": "2026-12-04T11:10:00Z",
                }
            ],
        )
        seg_new = self._build_segment_for_depot(
            http_depot, "ep-http-new", "2026-12-04T12:00:00Z", (), parent_segment_id=seg_old
        )
        body = {
            "depot_id": http_depot,
            "epoch_id": "ep-http-new",
            "segment_id": seg_new,
            "window_start_ts": "2026-12-04T12:00:00Z",
            "window_end_ts": "2026-12-04T16:00:00Z",
            "expected_version": 1,
            "committed_ts": "2026-12-04T12:00:00Z",
        }
        code, first = invoke_endpoint(self.app, "POST", "/api/activate", body)
        self.assertEqual(code, 200, first)
        self.assertFalse(first["idempotent_replay"])
        self.assertEqual(first["tombstone_version_after"], 1)
        self.assertEqual(first["inheritance"]["carried_sku_ids"], ["SKU-FISH-502"])

        code_retry, retry = invoke_endpoint(self.app, "POST", "/api/activate", body)
        self.assertEqual(code_retry, 200, retry)
        self.assertTrue(retry["idempotent_replay"])
        self.assertEqual(retry["receipt_id"], first["receipt_id"])

        code_snap, snap = invoke_endpoint(
            self.app, "GET", "/api/snapshot", query_params={"depot_id": http_depot}
        )
        self.assertEqual(code_snap, 200, snap)
        self.assertEqual(snap["snapshot_id"], first["snapshot_id"])
        self.assertIn("SKU-FISH-502", snap["revoked_sku_ids"])

        code_routes, routes = invoke_endpoint(self.app, "GET", "/routes")
        self.assertEqual(code_routes, 200)
        paths = {item["path"] for item in routes["routes"]}
        self.assertIn("/api/activate", paths)
        self.assertIn("/api/snapshot", paths)

    def _build_segment_for_depot(
        self,
        depot_id: str,
        epoch_id: str,
        cutoff: str,
        events: tuple[SkuDeltaEvent, ...],
        parent_segment_id: str | None = None,
    ) -> str:
        # make_delta is bound to DEPOT; rebuild events with the HTTP depot via dataclass replace.
        from dataclasses import replace as dc_replace

        scoped = tuple(dc_replace(event, depot_id=depot_id) for event in events)
        result = self.segmenter.build_segment(
            SegmentBuildRequest(
                depot_id=depot_id,
                epoch_id=epoch_id,
                snapshot_cutoff_ts=cutoff,
                delta_events=scoped,
                parent_segment_id=parent_segment_id,
            )
        )
        return result.manifest.segment_id

    def test_cli_cutover_demo_delivers_full_receipt_summary(self) -> None:
        """The CLI cutover-demo replays the narrative scenario and reports every invariant."""
        summary = run_cutover_demo()
        self.assertEqual(summary["mode"], "cutover-demo")
        self.assertTrue(summary["retry_returns_same_receipt"])
        self.assertTrue(summary["retry_idempotent_replay"])
        self.assertEqual(summary["first_receipt_id"], summary["retry_receipt_id"])
        self.assertEqual(summary["version_after_cutover"], 2)
        self.assertTrue(summary["tombstone_version_preserved"])
        self.assertEqual(summary["tombstone_version_before"], summary["tombstone_version_after"])
        self.assertGreater(summary["tombstone_version_after"], 0)
        self.assertTrue(summary["snapshot_locked_same"])
        self.assertEqual(summary["carried_sku_ids"], ["SKU-FISH-502"])
        self.assertEqual(summary["released_sku_ids"], ["SKU-BERRY-204"])
        self.assertEqual(summary["berry_search_hits"], ["SKU-BERRY-204"])
        self.assertEqual(summary["fish_search_hits"], [])
        self.assertGreaterEqual(summary["fish_suppressed_revoked_count"], 1)
        self.assertEqual(summary["reconcile_status"], "RECONCILED_OK")
        self.assertTrue(summary["reconcile_signature_verified"])
        self.assertTrue(summary["activation_receipt_signature_verified"])
        basis = {item["sku_id"]: item["basis_code"] for item in summary["decisions"]}
        self.assertEqual(
            basis["SKU-FISH-502"],
            "NEW_SNAPSHOT_EVIDENCE_OLDER_THAN_CANCELLATION_BUILD_LAG",
        )
        self.assertEqual(
            basis["SKU-BERRY-204"],
            "NEW_BATCH_REPLENISHMENT_NEWER_THAN_CANCELLATION",
        )


if __name__ == "__main__":
    unittest.main()
