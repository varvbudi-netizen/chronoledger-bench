"""Read-only examination of durable WAL segments and checkpoint coverage."""

from collections import Counter
from dataclasses import asdict, dataclass
from hashlib import sha256

from ..compat.snapshots import decode_snapshot, find_latest_snapshot
from ..types import WalCorruptionError
from .format import decode_frames


@dataclass(frozen=True)
class Segment:
    path: str
    size: int
    valid_bytes: int
    first_lsn: int | None
    last_lsn: int | None
    records: int
    checksum: str

    @property
    def torn_bytes(self):
        return self.size - self.valid_bytes


class LogInspector:
    def __init__(self, vfs, root="/"):
        self.vfs = vfs
        self.root = root.rstrip("/")

    def segments(self):
        folder = f"{self.root}/wal"
        files = []
        for name in self.vfs.listdir(folder):
            if (
                name.startswith("seg-")
                and name.endswith(".wal")
                and name[4:-4].isdigit()
            ):
                files.append((int(name[4:-4]), f"{folder}/{name}"))
        return [path for _, path in sorted(files)]

    def _scan(self):
        paths = self.segments()
        for index, path in enumerate(paths):
            raw = self.vfs.read_bytes(path)
            last = index == len(paths) - 1
            if not raw and not last:
                raise WalCorruptionError(f"Empty sealed segment {path}")
            records, end = decode_frames(raw, allow_trailing_torn=last)
            segment = Segment(
                path,
                len(raw),
                end,
                records[0].lsn if records else None,
                records[-1].lsn if records else None,
                len(records),
                sha256(raw).hexdigest(),
            )
            yield segment, records

    def inspect(self):
        latest = find_latest_snapshot(self.vfs, f"{self.root}/snapshots")
        base = 0
        floor = 2
        snapshot_size = 0
        if latest:
            base, raw = latest
            snapshot_size = len(raw)
            floor = max(floor, decode_snapshot(raw)["schema_version"])
        segments = []
        operations = Counter()
        tenants = Counter()
        epochs = Counter()
        last_lsn = base
        previous = 0
        tail_bytes = 0
        reclaimable = []
        for segment, records in self._scan():
            for record in records:
                if record.lsn <= previous:
                    raise WalCorruptionError("WAL order violation")
                previous = record.lsn
                if record.lsn <= base:
                    continue
                if record.lsn != last_lsn + 1:
                    raise WalCorruptionError("WAL gap after checkpoint")
                if max(2, record.version) < floor:
                    raise WalCorruptionError("Regressing record format")
                floor = max(floor, record.version)
                last_lsn = record.lsn
                operations[record.op] += 1
                tenants[record.tenant] += 1
                epochs[record.epoch] += 1
            segments.append(asdict(segment))
            tail_bytes += segment.torn_bytes
            if segment.last_lsn is not None and segment.last_lsn <= base:
                reclaimable.append(segment.path)
        return {
            "checkpoint_lsn": base,
            "snapshot_bytes": snapshot_size,
            "last_lsn": last_lsn,
            "format_floor": floor,
            "torn_bytes": tail_bytes,
            "operations": dict(operations),
            "tenants": dict(tenants),
            "epochs": dict(epochs),
            "segments": segments,
            "reclaimable": reclaimable,
        }
