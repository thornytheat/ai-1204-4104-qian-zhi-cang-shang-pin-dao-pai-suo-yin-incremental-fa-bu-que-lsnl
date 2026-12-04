"""Pinned WAL read snapshots for concurrent search and reconciliation.

A search or reconciliation must never observe a cutover half-way: the depot
pointer row, the registered segment catalog row (path + SHA-256), and the
active revoked tombstone set are read through ONE deferred SQLite read
transaction, so WAL gives the whole bundle a single consistent snapshot. The
returned :class:`LockedEpochSnapshot` carries a content-derived ``snapshot_id``
that is identical for every reader pinning the same committed state -- the
activation receipt stamps the same id, so concurrent search results and
reconciliation vouchers lock onto the same snapshot identity.

The immutable segment file is then loaded and SHA-256 verified against the
catalog row captured inside the pinned transaction; segment files are
content-addressed and atomically replaced, so the file read cannot drift from
the pinned catalog identity.
"""

from __future__ import annotations

import contextlib
from typing import Any, Iterator

from fresh_index_ledger.core.epoch_db import EpochLedgerStore, SegmentIntegrityError

from .contracts import LockedEpochSnapshot
from .inheritance import compute_epoch_snapshot_id

_POINTER_COLUMNS = (
    "depot_id, active_epoch_id, active_segment_id, version, tombstone_version, "
    "cache_generation, fingerprint, updated_ts"
)


def _read_locked_snapshot(conn: Any, depot_id: str) -> LockedEpochSnapshot | None:
    pointer = conn.execute(
        f"SELECT {_POINTER_COLUMNS} FROM depot_epochs WHERE depot_id = ?",
        (depot_id,),
    ).fetchone()
    if pointer is None:
        return None

    segment = conn.execute(
        """
        SELECT segment_id, segment_path, sha256_digest, snapshot_cutoff_ts
        FROM segment_catalog
        WHERE segment_id = ?
        """,
        (str(pointer["active_segment_id"]),),
    ).fetchone()
    if segment is None:
        raise SegmentIntegrityError(
            f"Active segment {pointer['active_segment_id']} is missing from catalog for depot {depot_id}"
        )

    tomb_rows = conn.execute(
        """
        SELECT sku_id, status, reason, remaining_qty, order_id, sequence_no, reported_ts
        FROM sku_tombstones
        WHERE depot_id = ? AND epoch_id = ? AND status = 'revoked'
        ORDER BY sequence_no ASC, sku_id ASC
        """,
        (depot_id, str(pointer["active_epoch_id"])),
    ).fetchall()
    revoked_entries = tuple(dict(row) for row in tomb_rows)

    snapshot_id = compute_epoch_snapshot_id(
        depot_id=depot_id,
        epoch_id=str(pointer["active_epoch_id"]),
        segment_id=str(segment["segment_id"]),
        segment_sha256=str(segment["sha256_digest"]),
        tombstone_version=int(pointer["tombstone_version"]),
        cache_generation=int(pointer["cache_generation"]),
        fingerprint=str(pointer["fingerprint"]),
        revoked_entries=revoked_entries,
    )
    return LockedEpochSnapshot(
        depot_id=depot_id,
        epoch_id=str(pointer["active_epoch_id"]),
        segment_id=str(segment["segment_id"]),
        segment_path=str(segment["segment_path"]),
        segment_sha256=str(segment["sha256_digest"]),
        segment_cutoff_ts=str(segment["snapshot_cutoff_ts"]),
        version=int(pointer["version"]),
        tombstone_version=int(pointer["tombstone_version"]),
        cache_generation=int(pointer["cache_generation"]),
        fingerprint=str(pointer["fingerprint"]),
        updated_ts=str(pointer["updated_ts"]),
        revoked_entries=revoked_entries,
        snapshot_id=snapshot_id,
    )


def load_locked_epoch_snapshot(
    store: EpochLedgerStore, depot_id: str
) -> LockedEpochSnapshot | None:
    """Read pointer + segment catalog + revoked tombstones from one consistent WAL snapshot."""
    conn = store.connect()
    try:
        conn.execute("BEGIN")
        try:
            snapshot = _read_locked_snapshot(conn, depot_id)
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        return snapshot
    finally:
        conn.close()


@contextlib.contextmanager
def pinned_epoch_snapshot(
    store: EpochLedgerStore, depot_id: str
) -> Iterator[LockedEpochSnapshot | None]:
    """Hold one read transaction open across a caller's search + reconciliation pair.

    The read mark stays held for the duration of the context, so both operations
    reuse the exact same pinned bundle (pass the yielded snapshot into their
    ``snapshot=`` parameter).
    """
    conn = store.connect()
    try:
        conn.execute("BEGIN")
        snapshot = _read_locked_snapshot(conn, depot_id)
        yield snapshot
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()
