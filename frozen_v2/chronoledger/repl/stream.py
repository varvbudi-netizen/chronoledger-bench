"""Replication stream receiver and out-of-order buffer."""

from __future__ import annotations

from ..types import WalRecord


class ReplicationStream:
    """Buffers incoming WAL records and yields contiguous records above applied_lsn."""

    def __init__(self) -> None:
        self.pending: dict[int, WalRecord] = {}

    def ingest(self, records: list[WalRecord], applied_lsn: int) -> list[WalRecord]:
        for rec in records:
            if rec.lsn <= applied_lsn:
                continue
            self.pending[rec.lsn] = rec
        ready: list[WalRecord] = []
        nxt = applied_lsn + 1
        while nxt in self.pending:
            ready.append(self.pending.pop(nxt))
            nxt += 1
        return ready

    def drop_up_to(self, lsn: int) -> None:
        for k in [k for k in self.pending if k <= lsn]:
            del self.pending[k]

    def clear(self) -> None:
        self.pending.clear()
