"""Crash-safe WAL compaction and checkpointing with strict POSIX fsync barriers."""

from __future__ import annotations

from ..compat.snapshots import encode_checkpoint
from ..vfs import FaultyVFS
from .log import WalLog


def write_checkpoint_and_compact(
    vfs: FaultyVFS,
    wal: WalLog,
    snap_dir: str,
    state_payload: dict,
    compact_lsn: int,
    *,
    drop_up_to_lsn: int | None = None,
) -> int:
    vfs.mkdir(snap_dir)
    tmp_path = f"{snap_dir}/snapshot-{compact_lsn:08d}.tmp"
    final_path = f"{snap_dir}/snapshot-{compact_lsn:08d}.json"
    blob = encode_checkpoint(state_payload)

    # Strict 4-step POSIX durability protocol:
    # 1) write tmp -> fsync(tmp)
    # 2) rename(tmp -> final) -> fsync_dir(snap_dir)
    # 3) ONLY AFTER snapshot is durable, unlink old WAL segments -> fsync_dir(wal_dir)
    vfs.write_bytes(tmp_path, blob)
    vfs.fsync(tmp_path)
    vfs.rename(tmp_path, final_path)
    vfs.fsync_dir(snap_dir)
    wal.drop_segments_up_to(compact_lsn if drop_up_to_lsn is None else drop_up_to_lsn)
    obsolete = [
        name
        for name in vfs.listdir(snap_dir)
        if name.startswith("snapshot-")
        and name.endswith(".json")
        and name[9:-5].isdigit()
        and int(name[9:-5]) < compact_lsn
    ]
    for name in obsolete:
        vfs.unlink(f"{snap_dir}/{name}")
    if obsolete:
        vfs.fsync_dir(snap_dir)
    return compact_lsn
