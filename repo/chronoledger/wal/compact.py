"""WAL compaction and checkpointing."""
from __future__ import annotations

import json

from ..vfs import FaultyVFS
from .log import WalLog


def write_checkpoint_and_compact(
    vfs: FaultyVFS,
    wal: WalLog,
    snap_dir: str,
    state_payload: dict,
    compact_lsn: int,
) -> int:
    vfs.mkdir(snap_dir)
    tmp_path = f"{snap_dir}/snapshot-{compact_lsn:08d}.tmp"
    final_path = f"{snap_dir}/snapshot-{compact_lsn:08d}.json"
    blob = json.dumps(state_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")

    vfs.write_bytes(tmp_path, blob)
    vfs.rename(tmp_path, final_path)
    wal.drop_segments_up_to(compact_lsn)
    return compact_lsn
