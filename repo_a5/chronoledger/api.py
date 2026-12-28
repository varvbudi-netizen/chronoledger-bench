"""One partition log, multiple isolated ledger books, or a standalone legacy node."""

from __future__ import annotations

import threading
from copy import deepcopy

from .compat.formats import check_format
from .compat.records import validate_payload
from .compat.snapshots import decode_snapshot, encode_checkpoint, find_latest_snapshot
from .ledger.book import LedgerBook, _locked
from .repl.fencing import FencingGuard
from .repl.stream import ReplicationStream
from .types import (
    FencingError,
    UnknownTenantError,
    ValidationError,
    WalCorruptionError,
    WalRecord,
)
from .vfs import FaultyVFS
from .wal.compact import write_checkpoint_and_compact
from .wal.install import SnapshotInstall
from .wal.log import WalLog


class ChronoNode(LedgerBook):
    def __init__(
        self,
        vfs: FaultyVFS,
        root: str = "/",
        *,
        epoch: int = 1,
        retention_lsn_window: int = 1000,
        node_id: str = "node-1",
        tenants: tuple[str, ...] | None = None,
    ):
        self._lock = threading.RLock()
        self.vfs = vfs
        self.root = root.rstrip("/")
        self.node_id = node_id
        self.retention_lsn_window = retention_lsn_window
        self.wal_dir = f"{self.root}/wal"
        self.snap_dir = f"{self.root}/snapshots"
        vfs.mkdir(self.snap_dir)
        self.wal = WalLog(vfs, self.wal_dir)
        self.fencing = FencingGuard(epoch)
        self.repl_stream = ReplicationStream()
        self.tenants = tenants
        self._reset()

    def _reset(self):
        for book in getattr(self, "books", {}).values():
            book.ssi.reset()
            book.pins.clear()
        self.position = 0
        self.tail_epoch = 1
        self.format_floor = 2
        self._last_snapshot_lsn = 0
        self._last_snapshot_bytes = None
        self.repl_stream.clear()
        if self.tenants is None:
            super().__init__(self, None)
            self.books = {None: self}
        else:
            self.books = {tenant: LedgerBook(self, tenant) for tenant in self.tenants}

    @property
    def current_lsn(self):
        return self.position

    @_locked
    def set_epoch(self, new_epoch: int) -> int:
        return self.fencing.validate_and_advance(new_epoch)

    def book_for(self, tenant):
        if tenant is None and len(self.books) == 1:
            return next(iter(self.books.values()))
        if tenant not in self.books:
            raise UnknownTenantError(f"Tenant {tenant!r} is not in this partition")
        return self.books[tenant]

    def _snapshot(self):
        if self.tenants is None:
            return self.checkpoint(self.position)
        return {
            "schema_version": self.format_floor,
            "tail_epoch": self.tail_epoch,
            "base_lsn": self.position,
            "max_epoch": self.epoch,
            "books": {
                tenant: book.checkpoint(self.position)
                for tenant, book in self.books.items()
            },
        }

    def _image_books(self, data):
        if "books" in data:
            if set(self.books) != set(data["books"]):
                raise ValidationError("Snapshot tenant map mismatch")
            return data["books"]
        if len(self.books) != 1:
            raise ValidationError("Ambiguous legacy snapshot target")
        return {next(iter(self.books)): data}

    def _load_image(self, data, raw):
        images = self._image_books(data)
        self.format_floor = max(2, data["schema_version"])
        self.position = data["base_lsn"]
        self.tail_epoch = data.get("tail_epoch", data["max_epoch"])
        self.set_epoch(max(self.epoch, data["max_epoch"]))
        for tenant, image in images.items():
            book = self.books[tenant]
            book._load_snapshot_dict(image)
            book.reports.audit()
        self._last_snapshot_lsn = self.position
        self._last_snapshot_bytes = raw
        self.repl_stream.drop_up_to(self.position)

    @_locked
    def compact(self, min_pinned_lsn: int | None = None) -> int:
        if not self.position:
            return 0
        pins = [self.position]
        if min_pinned_lsn is not None:
            pins.append(min_pinned_lsn)
        for book in self.books.values():
            snapshot = book.pins.oldest(book.ssi.min_active_snapshot_lsn())
            if snapshot is not None:
                pins.append(snapshot)
        state = self._snapshot()
        write_checkpoint_and_compact(
            self.vfs,
            self.wal,
            self.snap_dir,
            state,
            self.position,
            drop_up_to_lsn=min(pins),
        )
        self._last_snapshot_bytes = encode_checkpoint(state)
        self._last_snapshot_lsn = self.position
        return self.position

    @_locked
    def run_gc(self, min_pinned_lsn: int | None = None) -> int:
        return sum(
            LedgerBook.run_gc(book, min_pinned_lsn) for book in self.books.values()
        )

    def _replay(self, record, *, persist):
        if record.lsn != self.position + 1:
            raise WalCorruptionError(
                f"Expected LSN {self.position + 1}, got {record.lsn}"
            )
        if max(2, record.version) != self.format_floor:
            raise WalCorruptionError("Unexpected WAL format change")
        if record.version <= 2:
            validate_payload(record.op, record.payload)
        book = self.book_for(record.tenant)
        if record.idem_key is not None and record.idem_key in book._idempotency:
            raise WalCorruptionError("Duplicate committed idempotency key")
        book._preflight(record)
        if persist:
            self.wal.append(record)
        book._apply_record(record)

    @_locked
    def recover(self):
        self._reset()
        SnapshotInstall(self).finish()
        latest = find_latest_snapshot(self.vfs, self.snap_dir)
        if latest:
            _, raw = latest
            self._load_image(decode_snapshot(raw), raw)
        for record in self.wal.recover():
            if record.lsn > self._last_snapshot_lsn:
                self._replay(record, persist=False)

    @_locked
    def export_wal_since(self, from_lsn: int) -> tuple[list[WalRecord], bytes | None]:
        lower = self.wal.min_lsn()
        snapshot = None
        if from_lsn < self._last_snapshot_lsn and (not lower or lower > from_lsn + 1):
            snapshot = self._last_snapshot_bytes
            from_lsn = self._last_snapshot_lsn
        return deepcopy(self.wal.records_since(from_lsn)), snapshot

    def _install(self, data, raw):
        self._image_books(data)
        if max(2, data["schema_version"]) < self.format_floor:
            raise WalCorruptionError("Snapshot would reduce format floor")
        lsn = data["base_lsn"]
        temp = f"{self.snap_dir}/snapshot-{lsn:08d}.tmp"
        target = f"{self.snap_dir}/snapshot-{lsn:08d}.json"
        self.vfs.write_bytes(temp, raw)
        self.vfs.fsync(temp)
        self.vfs.rename(temp, target)
        self.vfs.fsync_dir(self.snap_dir)
        self.wal.drop_segments_up_to(lsn)
        self._load_image(data, raw)

    @_locked
    def apply_replicated(
        self,
        records: list[WalRecord],
        *,
        snapshot_bytes: bytes | None = None,
        leader_epoch: int | None = None,
    ) -> int:
        """A current leader can relay a committed prefix from previous epochs."""
        if leader_epoch is not None and leader_epoch < self.epoch:
            raise FencingError("Stale replication stream")
        applied = 0
        if snapshot_bytes is not None:
            data = decode_snapshot(snapshot_bytes)
            if data["base_lsn"] > self.position:
                if leader_epoch is None and data["max_epoch"] < self.epoch:
                    raise FencingError("Stale snapshot")
                self._install(data, snapshot_bytes)
                applied += 1
        fresh = []
        for rec in records:
            check_format({"format_version": rec.version})
            if rec.lsn <= self.position:
                continue
            if leader_epoch is None and rec.epoch < self.epoch:
                raise FencingError("Stale record")
            fresh.append(rec)
        for rec in self.repl_stream.ingest(fresh, self.position):
            if leader_epoch is None and rec.epoch < self.epoch:
                raise FencingError("Stale buffered record")
            self._replay(rec, persist=True)
            applied += 1
        return applied
