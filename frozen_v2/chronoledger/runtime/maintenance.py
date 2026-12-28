"""Partition-specific administration and consistent online backups."""

from __future__ import annotations

from concurrent.futures import as_completed
from dataclasses import dataclass
from typing import Any

from ..compat.archive import Archive
from ..routing import require_integer
from ..types import ValidationError, WalCorruptionError
from ..wal.inspection import LogInspector


@dataclass(frozen=True)
class MaintenanceResult:
    partition: str
    lsn: int
    value: Any


class Maintenance:
    def __init__(self, service):
        self.service = service

    def _select(self, partition_ids):
        if partition_ids is None:
            return self.service.routes.partitions
        keys = tuple(partition_ids)
        if len(set(keys)) != len(keys):
            raise ValidationError("Duplicate partition")
        return tuple(self.service.routes.partition(key) for key in keys)

    def _fanout(self, partition_ids, action):
        def run(node):
            value = action(node)
            return MaintenanceResult(node.partition_id, node.current_lsn, value)

        pending = [
            self.service.runtime.submit(key, run) for key in self._select(partition_ids)
        ]
        for future in as_completed(pending):
            yield future.result()

    def collect(self, partition_ids=None):
        """Return live resource use and retention boundaries in completion order."""

        def stats(node):
            books = {}
            for tenant, book in node.books.items():
                books[tenant] = {
                    "minimum_lsn": book.store.min_retained_lsn,
                    "oldest_snapshot": book.ssi.min_active_snapshot_lsn(),
                    "active_transactions": len(book.ssi.active),
                    "versions": book.store.total_versions(),
                    "accounts": len(book.registry.accounts),
                    "open_holds": sum(
                        h.status == "ACTIVE" for h in book.holds.holds.values()
                    ),
                    "journal_entries": len(book.journal.entries),
                }
            return {
                "replication": node.control.describe(),
                "queue": self.service.runtime.stats(node.partition_id),
                "books": books,
                "wal": LogInspector(node.vfs, node.root).inspect(),
            }

        return self._fanout(partition_ids, stats)

    def verify(self, partition_ids=None):
        """Compare durable log coverage to the live ledger and every secondary index."""

        def audit(node):
            physical = LogInspector(node.vfs, node.root).inspect()
            if physical["last_lsn"] != node.current_lsn or physical["torn_bytes"]:
                raise WalCorruptionError("Log does not cover live state")
            if physical["format_floor"] != node.format_floor:
                raise WalCorruptionError("Log format does not match live format")
            result = {}
            for tenant, book in node.books.items():
                result[tenant] = book.reports.audit()
            return result

        return self._fanout(partition_ids, audit)

    def checkpoint(self, partition_ids=None, *, threshold=1, pins=None):
        """Skip small tails and respect external reader pins."""
        require_integer(threshold, "threshold")
        pins = {} if pins is None else dict(pins)
        for key, lsn in pins.items():
            self.service.routes.partition(key)
            require_integer(lsn, "pin")

        def run(node):
            tail = node.current_lsn - node._last_snapshot_lsn
            if tail < threshold:
                return {"skipped": True, "tail": tail}
            pin = pins.get(node.partition_id)
            reclaimed = node.run_gc(pin)
            snapshot = node.compact(pin)
            return {"skipped": False, "snapshot": snapshot, "reclaimed": reclaimed}

        return self._fanout(partition_ids, run)

    def archive(self, partition_ids=None):
        def backup(node):
            return Archive.capture(node)

        return self._fanout(partition_ids, backup)
