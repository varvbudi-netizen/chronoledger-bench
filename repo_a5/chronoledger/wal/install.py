"""Power-loss-safe replacement of a follower's unconfirmed suffix.

The replacement may be shorter than the local WAL. A durable install intent
keeps recovery from combining the new snapshot with the discarded tail.
"""

from __future__ import annotations

from ..compat.snapshots import decode_snapshot


class SnapshotInstall:
    def __init__(self, node):
        self.vfs = node.vfs
        self.snap_dir = node.snap_dir
        self.wal_dir = node.wal_dir
        self.intent = f"{self.snap_dir}/install.pending"

    def begin(self, raw):
        temp = f"{self.snap_dir}/install.tmp"
        self.vfs.write_bytes(temp, raw)
        self.vfs.fsync(temp)
        self.vfs.rename(temp, self.intent)
        self.vfs.fsync_dir(self.snap_dir)

    def finish(self):
        if not self.vfs.exists(self.intent):
            return False
        raw = self.vfs.read_bytes(self.intent)
        lsn = decode_snapshot(raw)["base_lsn"]
        final = f"{self.snap_dir}/snapshot-{lsn:08d}.json"
        temp = f"{self.snap_dir}/replacement.tmp"
        self.vfs.write_bytes(temp, raw)
        self.vfs.fsync(temp)
        self.vfs.rename(temp, final)
        self.vfs.fsync_dir(self.snap_dir)
        for name in self.vfs.listdir(self.wal_dir):
            if name.startswith("seg-") and name.endswith(".wal"):
                self.vfs.unlink(f"{self.wal_dir}/{name}")
        self.vfs.fsync_dir(self.wal_dir)
        for name in self.vfs.listdir(self.snap_dir):
            if not name.startswith("snapshot-") or not name.endswith(".json"):
                continue
            path = f"{self.snap_dir}/{name}"
            if path != final:
                self.vfs.unlink(path)
        self.vfs.fsync_dir(self.snap_dir)
        self.vfs.unlink(self.intent)
        self.vfs.fsync_dir(self.snap_dir)
        return True
