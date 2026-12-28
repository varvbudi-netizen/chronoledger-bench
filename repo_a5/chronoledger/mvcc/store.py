"""Multi-version key-value store tracking (lsn, value) chains per logical key."""

from __future__ import annotations

from bisect import bisect_right
from typing import Any

from ..types import SnapshotTooOldError, ValidationError


class VersionedStore:
    """Stores sorted (lsn, value) version lists per key."""

    def __init__(self) -> None:
        self._chains: dict[str, list[tuple[int, Any]]] = {}
        self.min_retained_lsn: int = 0

    def put(self, key: str, lsn: int, value: Any) -> None:
        chain = self._chains.setdefault(key, [])
        if lsn < self.min_retained_lsn or (chain and chain[-1][0] > lsn):
            raise ValidationError("Cannot write an older MVCC version")
        if chain and chain[-1][0] == lsn:
            chain[-1] = (lsn, value)
        else:
            chain.append((lsn, value))

    def get(self, key: str, snapshot_lsn: int, default: Any = None) -> Any:
        if snapshot_lsn < self.min_retained_lsn:
            raise SnapshotTooOldError(str(snapshot_lsn))
        chain = self._chains.get(key)
        if not chain:
            return default
        # Binary search for the latest version with ver_lsn <= snapshot_lsn.
        lo, hi = 0, len(chain)
        while lo < hi:
            mid = (lo + hi) // 2
            if chain[mid][0] <= snapshot_lsn:
                lo = mid + 1
            else:
                hi = mid
        if lo == 0:
            return default
        return chain[lo - 1][1]

    def latest(self, key: str, default: Any = None) -> Any:
        chain = self._chains.get(key)
        if not chain:
            return default
        return chain[-1][1]

    def latest_lsn(self, key: str) -> int:
        chain = self._chains.get(key)
        return chain[-1][0] if chain else 0

    def keys(self) -> list[str]:
        return sorted(self._chains.keys())

    def total_versions(self) -> int:
        return sum(len(v) for v in self._chains.values())

    def raw_chains(self) -> dict[str, list[tuple[int, Any]]]:
        return self._chains

    def load_snapshot(self, values: dict[str, Any], base_lsn: int) -> None:
        self._chains.clear()
        self.min_retained_lsn = base_lsn
        for k, v in values.items():
            self._chains[k] = [(base_lsn, v)]

    def dump_latest(self) -> dict[str, Any]:
        return {k: chain[-1][1] for k, chain in self._chains.items() if chain}

    def trim_below(self, horizon_lsn: int) -> int:
        """Prune superseded versions older than horizon_lsn, keeping at least one anchor <= horizon."""
        pruned = 0
        for key, chain in self._chains.items():
            if len(chain) <= 1:
                continue
            # Find rightmost version <= horizon_lsn so reads at horizon_lsn still resolve.
            idx = bisect_right(chain, horizon_lsn, key=lambda v: v[0]) - 1
            if idx > 0:
                pruned += idx
                del chain[:idx]
        if horizon_lsn > self.min_retained_lsn:
            self.min_retained_lsn = horizon_lsn
        return pruned
