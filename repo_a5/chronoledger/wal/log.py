"""Segmented Write-Ahead Log built on top of FaultyVFS with strict durability barriers."""

from __future__ import annotations

from bisect import bisect_right

from ..types import WalCorruptionError, WalRecord
from ..vfs import FaultyVFS
from .format import decode_frames, encode_frame

SEGMENT_MAX_BYTES = 16 * 1024


class WalLog:
    def __init__(
        self,
        vfs: FaultyVFS,
        wal_dir: str = "/wal",
        segment_max_bytes: int = SEGMENT_MAX_BYTES,
    ) -> None:
        self.vfs = vfs
        self.wal_dir = wal_dir.rstrip("/") or "/wal"
        self.segment_max_bytes = segment_max_bytes
        self.vfs.mkdir(self.wal_dir)
        self._records: list[WalRecord] = []
        self._current_segment = self._latest_segment_index()
        self._current_size = 0
        seg_path = self._seg_path(self._current_segment)
        if self.vfs.is_file(seg_path):
            self._current_size = len(self.vfs.read_bytes(seg_path))

    def _seg_path(self, index: int) -> str:
        return f"{self.wal_dir}/seg-{index:06d}.wal"

    def _segment_indices(self) -> list[int]:
        out: list[int] = []
        for name in self.vfs.listdir(self.wal_dir):
            if name.startswith("seg-") and name.endswith(".wal"):
                try:
                    out.append(int(name[4:-4]))
                except ValueError:
                    continue
        return sorted(out)

    def _latest_segment_index(self) -> int:
        indices = self._segment_indices()
        return indices[-1] if indices else self._next_segment()

    def _next_segment(self):
        # A checkpoint survives removal of the last segment and power loss.
        parent = self.wal_dir.rsplit("/", 1)[0]
        bases = [
            int(name[9:-5])
            for name in self.vfs.listdir(parent + "/snapshots")
            if name.startswith("snapshot-")
            and name.endswith(".json")
            and name[9:-5].isdigit()
        ]
        return max(bases, default=0) + 1

    def append(self, record: WalRecord) -> None:
        frame = encode_frame(record)
        if (
            self._current_size + len(frame) > self.segment_max_bytes
            and self._current_size > 0
        ):
            self._current_segment += 1
            self._current_size = 0
        seg_path = self._seg_path(self._current_segment)
        is_new = not self.vfs.is_file(seg_path)
        self.vfs.append_bytes(seg_path, frame)
        self.vfs.fsync(seg_path)
        if is_new:
            self.vfs.fsync_dir(self.wal_dir)
        self._current_size += len(frame)
        self._records.append(record)

    def recover(self) -> list[WalRecord]:
        """Replay all segments; allow torn-tail truncation ONLY on the final segment."""
        indices = self._segment_indices()
        recovered: list[WalRecord] = []
        last_pos = len(indices) - 1
        for pos_idx, seg_idx in enumerate(indices):
            seg_path = self._seg_path(seg_idx)
            raw = self.vfs.read_bytes(seg_path)
            if not raw:
                if pos_idx != last_pos:
                    raise WalCorruptionError("Empty sealed WAL segment")
                continue
            is_last = pos_idx == last_pos
            recs, valid_end = decode_frames(raw, allow_trailing_torn=is_last)
            if valid_end < len(raw):
                self.vfs.truncate(seg_path, valid_end)
                self.vfs.fsync(seg_path)
            recovered.extend(recs)
        for previous, current in zip(recovered, recovered[1:]):
            if previous.lsn >= current.lsn:
                raise WalCorruptionError("WAL records out of order")
        self._records = recovered
        self._current_segment = indices[-1] if indices else self._next_segment()
        last_path = self._seg_path(self._current_segment)
        self._current_size = (
            len(self.vfs.read_bytes(last_path)) if self.vfs.is_file(last_path) else 0
        )
        return list(self._records)

    def records_since(self, from_lsn: int) -> list[WalRecord]:
        return self._records[
            bisect_right(self._records, from_lsn, key=lambda r: r.lsn) :
        ]

    def min_lsn(self) -> int:
        return self._records[0].lsn if self._records else 0

    def max_lsn(self) -> int:
        return self._records[-1].lsn if self._records else 0

    def all_records(self) -> list[WalRecord]:
        return list(self._records)

    def drop_segments_up_to(self, compact_lsn: int) -> int:
        """Delete segments whose records are all <= compact_lsn and fsync wal_dir."""
        removed = 0
        for seg_idx in self._segment_indices():
            seg_path = self._seg_path(seg_idx)
            raw = self.vfs.read_bytes(seg_path)
            if not raw:
                self.vfs.unlink(seg_path)
                removed += 1
                continue
            recs, _ = decode_frames(raw, allow_trailing_torn=True)
            if recs and all(r.lsn <= compact_lsn for r in recs):
                self.vfs.unlink(seg_path)
                removed += 1
        if removed:
            self.vfs.fsync_dir(self.wal_dir)
        self._records = [r for r in self._records if r.lsn > compact_lsn]
        indices = self._segment_indices()
        if indices:
            self._current_segment = indices[-1]
            last_path = self._seg_path(self._current_segment)
            self._current_size = (
                len(self.vfs.read_bytes(last_path))
                if self.vfs.is_file(last_path)
                else 0
            )
        else:
            self._current_segment += 1
            self._current_size = 0
        return removed
