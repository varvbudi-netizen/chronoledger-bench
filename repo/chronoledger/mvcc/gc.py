"""Version garbage collection for MVCC store."""
from __future__ import annotations

from .store import VersionedStore


def run_version_gc(
    store: VersionedStore,
    current_lsn: int,
    *,
    min_active_snapshot_lsn: int | None = None,
    min_pinned_lsn: int | None = None,
    retention_window: int = 0,
) -> int:
    """Reclaim superseded versions up to the computed horizon."""
    horizon = current_lsn if min_pinned_lsn is None else min(current_lsn, min_pinned_lsn)
    if horizon <= 0:
        return 0
    return store.trim_below(horizon)
