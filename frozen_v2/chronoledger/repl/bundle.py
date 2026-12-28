"""Transport-independent, JSON-safe incremental replication."""

from base64 import b64decode, b64encode
from copy import deepcopy
from dataclasses import dataclass

from ..compat.formats import check_format, decode_record
from ..compat.snapshots import decode_snapshot
from ..routing import require_integer
from ..types import FencingError, ValidationError, WalCorruptionError, WalRecord
from .repair import reconcile_prefix


@dataclass(frozen=True)
class Bundle:
    floor: int
    epoch: int
    leader_lsn: int
    committed_lsn: int
    records: list[WalRecord]
    snapshot: bytes | None

    @classmethod
    def export(cls, control, from_lsn):
        require_integer(from_lsn, "from_lsn")
        node = control.node
        records, snapshot = node.export_wal_since(from_lsn)
        return cls(
            node.format_floor,
            node.epoch,
            node.current_lsn,
            control.committed,
            records,
            snapshot,
        )

    def encode(self):
        return {
            "format_version": self.floor,
            "format_floor": self.floor,
            "epoch": self.epoch,
            "leader_lsn": self.leader_lsn,
            "committed_lsn": self.committed_lsn,
            "records": [r.to_dict() for r in self.records],
            "snapshot_b64": b64encode(self.snapshot).decode("ascii")
            if self.snapshot
            else None,
        }

    @classmethod
    def decode(cls, data, node):
        _, floor = check_format(data)
        required = {
            "epoch",
            "leader_lsn",
            "committed_lsn",
            "records",
            "format_version",
            "format_floor",
            "snapshot_b64",
        }
        if not required <= data.keys():
            raise ValidationError("Incomplete replication bundle")
        epoch = require_integer(data["epoch"], "epoch", 1)
        if epoch < node.epoch:
            raise FencingError("Stale replication epoch")
        end = require_integer(data["leader_lsn"], "leader_lsn")
        committed = require_integer(data["committed_lsn"], "committed_lsn")
        if committed > end:
            raise ValidationError("Commit index exceeds leader log")
        if floor < node.format_floor:
            raise FencingError("Stale replication format")
        raw = None
        if data["snapshot_b64"] is not None:
            try:
                raw = b64decode(data["snapshot_b64"], validate=True)
            except (TypeError, ValueError) as exc:
                raise WalCorruptionError("Invalid snapshot encoding") from exc
            snap = decode_snapshot(raw)
            if snap["base_lsn"] > end or snap["schema_version"] > floor:
                raise ValidationError("Snapshot ahead of leader")
            if snap["max_epoch"] > epoch:
                raise FencingError("Snapshot from later epoch")
            node._image_books(snap)
        if not isinstance(data["records"], list):
            raise ValidationError("Expected list of records")
        records = {}
        for obj in data["records"]:
            rec = decode_record(deepcopy(obj))
            if rec.lsn > end or rec.version > floor:
                raise ValidationError("Record ahead of leader")
            if rec.epoch > epoch:
                raise FencingError("WAL from later epoch")
            node.book_for(rec.tenant)
            if rec.lsn in records and rec != records[rec.lsn]:
                raise WalCorruptionError("Conflicting records at same LSN")
            records[rec.lsn] = rec
        return cls(floor, epoch, end, committed, list(records.values()), raw)

    def apply(self, control):
        node = control.node
        repaired = reconcile_prefix(control, self)
        if repaired is not None:
            return repaired
        if self.epoch > node.epoch:
            node.repl_stream.clear()
        control.follow(self.epoch, self.committed_lsn)
        count = node.apply_replicated(
            self.records, snapshot_bytes=self.snapshot, leader_epoch=self.epoch
        )
        control.follow(self.epoch, self.committed_lsn)
        return {
            "applied": count,
            "lsn": node.current_lsn,
            "format_floor": node.format_floor,
            "epoch": node.epoch,
        }
