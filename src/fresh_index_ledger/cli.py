"""Command-line interface for front-depot index publishing, revocation, rollback, search, and reconciliation."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

from fresh_index_ledger.api import LedgerApplication
from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    EpochWindowConflictError,
    StaleEpochCommitError,
    load_depot_config,
)
from fresh_index_ledger.depot_delta_ingest.contracts import (
    EffectiveWindow,
    IngestBatchRequest,
    SkuDeltaEvent,
)
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.inheritance import (
    verify_activation_receipt_signature,
)
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.posting_query_engine.contracts import DepotSearchRequest
from fresh_index_ledger.shard_rollback.contracts import RollbackDirective


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def run_demo_scenario(sample_dir: Path | None = None) -> dict[str, Any]:
    """Execute end-to-end clean publish, stockout revocation, search, reconcile, and rollback workflow."""
    samples = sample_dir or (_repo_root() / "sample_data")
    cfg = load_depot_config(_repo_root() / "configs" / "depot_index.json")

    with tempfile.TemporaryDirectory(prefix="fresh_ledger_demo_") as tmp:
        tmp_path = Path(tmp)
        store = EpochLedgerStore(tmp_path / "demo.sqlite3", tmp_path / "segments", config=cfg)
        app = LedgerApplication(store)

        v1_data = _load_json(samples / "depot_delta_batch_v1.json")
        v2_data = _load_json(samples / "depot_delta_batch_v2.json")
        rev_data = _load_json(samples / "stockout_revocations.json")
        wms_data = _load_json(samples / "wms_inventory_truth.json")

        pub_v1 = app.handle_publish(v1_data)
        pub_v2 = app.handle_publish(v2_data)

        pre_rev_search = app.handle_search(
            {
                "depot_id": v1_data["depot_id"],
                "query": "鲜牛奶",
                "query_ts": "2026-12-04T12:10:00Z",
                "top_k": 5,
            }
        )
        cached_search = app.handle_search(
            {
                "depot_id": v1_data["depot_id"],
                "query": "鲜牛奶",
                "query_ts": "2026-12-04T12:10:00Z",
                "top_k": 5,
            }
        )
        rev_receipt = app.handle_revoke(rev_data)
        post_rev_salmon = app.handle_search(
            {
                "depot_id": v1_data["depot_id"],
                "query": "挪威三文鱼",
                "query_ts": "2026-12-04T12:18:00Z",
                "top_k": 5,
            }
        )
        reconcile_out = app.handle_reconcile(wms_data)
        rollback_out = app.handle_rollback(
            {
                "depot_id": v1_data["depot_id"],
                "reason": "noon_batch_cold_chain_audit_revert",
                "executed_ts": "2026-12-04T12:25:00Z",
            }
        )
        post_rb_search = app.handle_search(
            {
                "depot_id": v1_data["depot_id"],
                "query": "鲜牛奶",
                "query_ts": "2026-12-04T12:10:00Z",
                "top_k": 5,
            }
        )

    return {
        "mode": "demo",
        "depot_id": v1_data["depot_id"],
        "publish_v1_epoch": pub_v1["activation"]["epoch_id"],
        "publish_v2_epoch": pub_v2["activation"]["epoch_id"],
        "pre_revocation_hits": [h["sku_id"] for h in pre_rev_search["hits"]],
        "cache_hit_before_revocation": cached_search["cache_hit"],
        "revocation": rev_receipt,
        "post_revocation_salmon_empty_hit": post_rev_salmon["empty_hit"],
        "post_revocation_salmon_reason": post_rev_salmon["zero_relevant_reason"],
        "reconciliation_status": reconcile_out["receipt"]["status"],
        "reconciliation_signature_verified": reconcile_out["signature_verified"],
        "rollback": rollback_out,
        "post_rollback_cache_hit": post_rb_search["cache_hit"],
        "post_rollback_epoch": post_rb_search["epoch_id"],
    }


def run_degraded_scenario(sample_dir: Path | None = None) -> dict[str, Any]:
    """Exercise dirty streams, future leakage, window conflict, stale commit, and zero-hit fallback."""
    samples = sample_dir or (_repo_root() / "sample_data")
    cfg = load_depot_config(_repo_root() / "configs" / "depot_index.json")

    with tempfile.TemporaryDirectory(prefix="fresh_ledger_degraded_") as tmp:
        tmp_path = Path(tmp)
        store = EpochLedgerStore(tmp_path / "degraded.sqlite3", tmp_path / "segments", config=cfg)
        app = LedgerApplication(store)

        v1_data = _load_json(samples / "depot_delta_batch_v1.json")
        dirty_data = _load_json(samples / "degraded_dirty_stream.json")
        depot_id = dirty_data["depot_id"]

        app.handle_publish(v1_data)

        ingest_report = app.ingest.ingest_batch(
            IngestBatchRequest(
                depot_id=depot_id,
                snapshot_cutoff_ts=dirty_data["snapshot_cutoff_ts"],
                raw_events=tuple(dirty_data["dirty_events"]),
            )
        )
        seg_res = app.segmenter.build_segment(
            SegmentBuildRequest(
                depot_id=depot_id,
                epoch_id="ep-20261204-degraded",
                snapshot_cutoff_ts=dirty_data["snapshot_cutoff_ts"],
                delta_events=ingest_report.accepted_events,
                parent_segment_id=app.activator.get_active_pointer(depot_id).active_segment_id,
            )
        )

        conflict_error = ""
        try:
            app.activator.activate_epoch(
                EpochCandidate(
                    depot_id=depot_id,
                    epoch_id=dirty_data["conflicting_epoch"]["epoch_id"],
                    segment_id=seg_res.manifest.segment_id,
                    window_start_ts=dirty_data["conflicting_epoch"]["start_ts"],
                    window_end_ts=dirty_data["conflicting_epoch"]["end_ts"],
                    expected_version=1,
                    committed_ts=dirty_data["snapshot_cutoff_ts"],
                )
            )
        except EpochWindowConflictError as exc:
            conflict_error = str(exc)

        stale_error = ""
        try:
            app.activator.activate_epoch(
                EpochCandidate(
                    depot_id=depot_id,
                    epoch_id=dirty_data["stale_commit_epoch"]["epoch_id"],
                    segment_id=seg_res.manifest.segment_id,
                    window_start_ts=dirty_data["stale_commit_epoch"]["start_ts"],
                    window_end_ts=dirty_data["stale_commit_epoch"]["end_ts"],
                    expected_version=dirty_data["stale_commit_epoch"]["expected_version"],
                    committed_ts=dirty_data["snapshot_cutoff_ts"],
                )
            )
        except StaleEpochCommitError as exc:
            stale_error = str(exc)

        clean_activation = app.activator.activate_epoch(
            EpochCandidate(
                depot_id=depot_id,
                epoch_id="ep-20261204-degraded",
                segment_id=seg_res.manifest.segment_id,
                window_start_ts="2026-12-04T12:00:00Z",
                window_end_ts="2026-12-04T14:00:00Z",
                expected_version=1,
                committed_ts=dirty_data["snapshot_cutoff_ts"],
            )
        )

        boundary_inside = app.query_engine.search_depot(
            DepotSearchRequest(depot_id=depot_id, query="内酯嫩豆腐", query_ts="2026-12-04T12:00:00Z")
        )
        boundary_at_end = app.query_engine.search_depot(
            DepotSearchRequest(depot_id=depot_id, query="内酯嫩豆腐", query_ts="2026-12-04T13:00:00Z")
        )
        zero_hit = app.query_engine.search_depot(
            DepotSearchRequest(
                depot_id=depot_id,
                query=dirty_data["zero_hit_query"]["query"],
                query_ts=dirty_data["zero_hit_query"]["query_ts"],
            )
        )
        rb_receipt = app.rollback.rollback_depot(
            RollbackDirective(
                depot_id=depot_id,
                reason="degraded_stream_rollback_check",
                executed_ts="2026-12-04T12:35:00Z",
            )
        )

    return {
        "mode": "degraded",
        "depot_id": depot_id,
        "quarantined_count": len(ingest_report.quarantined),
        "quarantine_reasons": [q.reason_code for q in ingest_report.quarantined],
        "accepted_clean_skus": [ev.sku_id for ev in ingest_report.accepted_events],
        "window_conflict_blocked": bool(conflict_error),
        "stale_commit_blocked": bool(stale_error),
        "activated_clean_epoch": clean_activation.epoch_id,
        "boundary_start_hit_count": len(boundary_inside.hits),
        "boundary_end_excluded": boundary_at_end.empty_hit,
        "zero_hit_reason": zero_hit.zero_relevant_reason,
        "zero_hit_fallback_count": len(zero_hit.fallback_skus),
        "rollback_invalidated_cache_entries": rb_receipt.cache_invalidation.invalidated_entries,
        "rollback_fingerprint_rotated": (
            rb_receipt.cache_invalidation.old_fingerprint != rb_receipt.cache_invalidation.new_fingerprint
        ),
    }


def _open_app(db_path: str, segment_dir: str, config_path: str | None) -> LedgerApplication:
    cfg = load_depot_config(config_path)
    store = EpochLedgerStore(db_path=db_path, segment_dir=segment_dir, config=cfg)
    return LedgerApplication(store)


def run_cutover_demo() -> dict[str, Any]:
    """Replay the cross-generation cutover scenario and deliver the adjudicated switch receipt.

    Old generation has two unresolved real-time cancellations at the instant the new batch goes
    live: SKU-FISH-502 has no newer batch evidence (build lag -> inherited, stays suppressed),
    while SKU-BERRY-204 is replenished by the new batch with an event strictly newer than its
    cancellation (adjudicated release -> searchable again). The same batch activation is retried
    to prove idempotent receipt replay, and search/reconcile are checked against one snapshot id.
    """
    cfg = load_depot_config(_repo_root() / "configs" / "depot_index.json")
    depot_id = "SH-PD-CUTOVER"

    with tempfile.TemporaryDirectory(prefix="fresh_cutover_") as tmp:
        tmp_path = Path(tmp)
        store = EpochLedgerStore(tmp_path / "cutover.sqlite3", tmp_path / "segments", config=cfg)
        app = LedgerApplication(store)

        def delta(
            sku_id: str,
            title: str,
            event_ts: str,
            stock_qty: int,
            sequence_no: int,
            category: str,
            price_cents: int,
        ) -> SkuDeltaEvent:
            return SkuDeltaEvent(
                event_id=f"evt-cut-{sku_id}-{sequence_no}",
                depot_id=depot_id,
                sku_id=sku_id,
                sku_code=sku_id,
                op="upsert",
                sequence_no=sequence_no,
                title=title,
                category=category,
                tags=("冷链", "鲜达"),
                price_cents=price_cents,
                stock_qty=stock_qty,
                shelf_life_minutes=1680 if "BERRY" in sku_id else 720,
                event_ts=event_ts,
                price_effective_ts=event_ts,
                window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T22:00:00Z"),
            )

        seg_old = app.segmenter.build_segment(
            SegmentBuildRequest(
                depot_id=depot_id,
                epoch_id="ep-cutover-old",
                snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                delta_events=(
                    delta("SKU-FISH-502", "冰鲜挪威三文鱼切片 200g 刺身级", "2026-12-04T07:56:00Z", 12, 104, "海鲜水产", 5990),
                    delta("SKU-BERRY-204", "丹东红颜草莓 300g 精选大果", "2026-12-04T07:54:00Z", 18, 102, "时令水果", 3190),
                ),
            )
        ).manifest
        old_receipt = app.activator.activate_epoch(
            EpochCandidate(
                depot_id,
                "ep-cutover-old",
                seg_old.segment_id,
                "2026-12-04T08:00:00Z",
                "2026-12-04T12:00:00Z",
                0,
                "2026-12-04T08:00:00Z",
            )
        )

        app.revoker.revoke_batch(
            depot_id,
            [
                {
                    "notice_id": "cut-rev-fish",
                    "sku_id": "SKU-FISH-502",
                    "reason": "order_cancel_shortage",
                    "remaining_qty": 0,
                    "order_id": "ORD-CUT-8821",
                    "sequence_no": 301,
                    "reported_ts": "2026-12-04T11:10:00Z",
                },
                {
                    "notice_id": "cut-rev-berry",
                    "sku_id": "SKU-BERRY-204",
                    "reason": "stockout",
                    "remaining_qty": 1,
                    "order_id": "ORD-CUT-8829",
                    "sequence_no": 302,
                    "reported_ts": "2026-12-04T10:30:00Z",
                },
            ],
        )

        seg_new = app.segmenter.build_segment(
            SegmentBuildRequest(
                depot_id=depot_id,
                epoch_id="ep-cutover-new",
                snapshot_cutoff_ts="2026-12-04T12:00:00Z",
                delta_events=(
                    delta(
                        "SKU-BERRY-204",
                        "丹东红颜草莓 300g 午间补货批",
                        "2026-12-04T11:53:00Z",
                        25,
                        202,
                        "时令水果",
                        3190,
                    ),
                ),
                parent_segment_id=seg_old.segment_id,
            )
        ).manifest
        candidate = EpochCandidate(
            depot_id,
            "ep-cutover-new",
            seg_new.segment_id,
            "2026-12-04T12:00:00Z",
            "2026-12-04T16:00:00Z",
            1,
            "2026-12-04T12:00:00Z",
        )
        receipt = app.activator.activate_epoch(candidate)
        retry_receipt = app.activator.activate_epoch(candidate)

        berry_search = app.query_engine.search_depot(
            DepotSearchRequest(depot_id, "红颜草莓", "2026-12-04T12:10:00Z", top_k=5, use_cache=False)
        )
        fish_search = app.query_engine.search_depot(
            DepotSearchRequest(depot_id, "挪威三文鱼", "2026-12-04T12:10:00Z", top_k=5, use_cache=False)
        )
        wms_truth = [
            {"sku_id": "SKU-BERRY-204", "sellable_qty": 25, "price_cents": 3190, "shelf_life_minutes": 1680},
            {"sku_id": "SKU-FISH-502", "sellable_qty": 0, "price_cents": 5990, "shelf_life_minutes": 720},
        ]
        reconcile_receipt = app.reconciler.reconcile_depot(depot_id, wms_truth, "2026-12-04T12:10:00Z")

    return {
        "mode": "cutover-demo",
        "depot_id": depot_id,
        "old_epoch": old_receipt.epoch_id,
        "new_epoch": receipt.epoch_id,
        "first_receipt_id": receipt.receipt_id,
        "retry_receipt_id": retry_receipt.receipt_id,
        "retry_idempotent_replay": retry_receipt.idempotent_replay,
        "retry_returns_same_receipt": retry_receipt.receipt_id == receipt.receipt_id,
        "version_after_cutover": receipt.new_version,
        "tombstone_version_before": receipt.tombstone_version_before,
        "tombstone_version_after": receipt.tombstone_version_after,
        "tombstone_version_preserved": receipt.tombstone_version_before
        == receipt.tombstone_version_after
        and receipt.tombstone_version_after > 0,
        "snapshot_id": receipt.snapshot_id,
        "search_snapshot_id": berry_search.snapshot_id,
        "reconcile_snapshot_id": reconcile_receipt.snapshot_id,
        "snapshot_locked_same": (
            receipt.snapshot_id == berry_search.snapshot_id == reconcile_receipt.snapshot_id
        ),
        "inheritance_policy": receipt.inheritance_policy,
        "inheritance_digest": receipt.inheritance_digest,
        "carried_sku_ids": list(receipt.inheritance.carried_sku_ids) if receipt.inheritance else [],
        "released_sku_ids": list(receipt.inheritance.released_sku_ids) if receipt.inheritance else [],
        "decisions": [decision.to_dict() for decision in receipt.inheritance.decisions]
        if receipt.inheritance
        else [],
        "berry_search_hits": [hit.sku_id for hit in berry_search.hits],
        "fish_search_hits": [hit.sku_id for hit in fish_search.hits],
        "fish_suppressed_revoked_count": fish_search.suppressed_revoked_count,
        "reconcile_status": reconcile_receipt.status,
        "reconcile_signature_verified": app.reconciler.verify_receipt_signature(reconcile_receipt),
        "activation_receipt_signature_verified": verify_activation_receipt_signature(receipt),
    }


def _open_app(db_path: str, segment_dir: str, config_path: str | None) -> LedgerApplication:
    cfg = load_depot_config(config_path)
    store = EpochLedgerStore(db_path=db_path, segment_dir=segment_dir, config=cfg)
    return LedgerApplication(store)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fresh_index_ledger",
        description="Front-depot SKU inverted index builder, epoch switcher, revoker, and reconciler CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run clean end-to-end demonstration pipeline")
    sub.add_parser("degraded", help="Run dirty-stream and guard verification scenario")
    sub.add_parser(
        "cutover-demo",
        help="Run cross-generation cancellation inheritance cutover with receipt replay and snapshot lock",
    )

    for name in ("publish", "activate", "revoke", "rollback", "reconcile"):
        cmd = sub.add_parser(name, help=f"Execute {name} operation from JSON payload file")
        cmd.add_argument("--db", required=True, help="Path to SQLite WAL ledger database")
        cmd.add_argument("--segments", required=True, help="Directory for immutable JSON segments")
        cmd.add_argument("--config", default=None, help="Optional config JSON path")
        cmd.add_argument("--input", required=True, help="Path to JSON payload file")

    search_cmd = sub.add_parser("search", help="Run BM25 + freshness rank-fusion query")
    search_cmd.add_argument("--db", required=True)
    search_cmd.add_argument("--segments", required=True)
    search_cmd.add_argument("--config", default=None)
    search_cmd.add_argument("--depot", required=True)
    search_cmd.add_argument("--query", required=True)
    search_cmd.add_argument("--query-ts", required=True)
    search_cmd.add_argument("--top-k", type=int, default=10)
    search_cmd.add_argument("--category", default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        result = run_demo_scenario()
    elif args.command == "degraded":
        result = run_degraded_scenario()
    elif args.command == "cutover-demo":
        result = run_cutover_demo()
    elif args.command == "search":
        app = _open_app(args.db, args.segments, args.config)
        result = app.handle_search(
            {
                "depot_id": args.depot,
                "query": args.query,
                "query_ts": args.query_ts,
                "top_k": args.top_k,
                "category_filter": args.category,
            }
        )
    else:
        app = _open_app(args.db, args.segments, args.config)
        payload = _load_json(Path(args.input))
        handler = getattr(app, f"handle_{args.command}")
        result = handler(payload)

    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
