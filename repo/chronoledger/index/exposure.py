"""Materialized group exposure projection (available group balance = posted - active holds)."""
from __future__ import annotations


class ExposureIndex:
    """In-memory exposure tracker for VaultGroup available balances."""

    def __init__(self) -> None:
        self._current: dict[str, int] = {}

    def set_group(self, group_id: str, value: int, lsn: int = 0) -> None:
        self._current[group_id] = int(value)

    def adjust_group(self, group_id: str, delta: int, lsn: int = 0) -> None:
        self._current[group_id] = self._current.get(group_id, 0) + int(delta)

    def exposure_at(self, group_id: str, lsn: int | None = None) -> int:
        return self._current.get(group_id, 0)

    def load_base(self, values: dict[str, int], base_lsn: int) -> None:
        self._current = {k: int(v) for k, v in values.items()}

    def clear(self) -> None:
        self._current.clear()
