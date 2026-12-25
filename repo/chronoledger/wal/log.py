"""Segmented Write-Ahead Log built on top of FaultyVFS."""
from __future__ import annotations

from ..types import WalRecord
from ..vfs import FaultyVFS
from .format import decode_frames, encode_frame

SEGMENT_MAX_BYTES = 16 * 1024


class WalLog:
    def __init__(self, vfs: FaultyVFS, wal_dir: str = "/wal", segment_max_bytes: int = SEGMENT_MAX_BYTES) -> None:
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
        return indices[-1] if indices else 1

    def append(self, record: WalRecord) -> None:
        frame = encode_frame(record)
        if self._current_size + len(frame) > self.segment_max_bytes and self._current_size > 0:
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
        """Replay all segments from disk, truncating a torn tail on the final segment."""
        indices = self._segment_indices()
        recovered: list[WalRecord] = []
        for pos_idx, seg_idx in enumerate(indices):
            seg_path = self._seg_path(seg_idx)
            raw = self.vfs.read_bytes(seg_path)
            if not raw:
                continue
            recs, valid_end = decode_frames(raw)
            if valid_end < len(raw):
                # Truncate torn tail on recovery.
                self.vfs.truncate(seg_path, valid_end)
                self.vfs.fsync(seg_path)
            recovered.extend(recs)
        recovered.sort(key=lambda r: r.lsn)
        self._records = recovered
        self._current_segment = indices[-1] if indices else 1
        last_path = self._seg_path(self._current_segment)
        self._current_size = len(self.vfs.read_bytes(last_path)) if self.vfs.is_file(last_path) else 0
        return list(self._records)

    def records_since(self, from_lsn: int) -> list[WalRecord]:
        return [r for r in self._records if r.lsn > from_lsn]

    def min_lsn(self) -> int:
        return self._records[0].lsn if self._records else 0

    def max_lsn(self) -> int:
        return self._records[-1].lsn if self._records else 0

    def all_records(self) -> list[WalRecord]:
        return list(self._records)

    def drop_segments_up_to(self, compact_lsn: int) -> int:
        """Delete segments whose records are all <= compact_lsn."""
        removed = 0
        for seg_idx in self._segment_indices():
            seg_path = self._seg_path(seg_idx)
            raw = self.vfs.read_bytes(seg_path)
            recs, _ = decode_frames(raw)
            if recs and all(r.lsn <= compact_lsn for r in recs):
                self.vfs.unlink(seg_path)
                removed += 1
        self._records = [r for r in self._records if r.lsn > compact_lsn]
        return removed
