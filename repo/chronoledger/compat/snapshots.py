"""Snapshot encoding, v1 decoding, and snapshot directory discovery."""
from __future__ import annotations

import json
from typing import Any

from ..vfs import FaultyVFS


def encode_snapshot_v1(
    *,
    base_lsn: int,
    registry: dict[str, Any],
    balances: dict[str, int],
) -> bytes:
    payload = {
        "schema_version": 1,
        "base_lsn": int(base_lsn),
        "registry": registry,
        "balances": {k: int(v) for k, v in sorted(balances.items())},
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")


def decode_snapshot(raw: bytes) -> dict[str, Any]:
    data = json.loads(raw.decode("utf-8"))
    ver = int(data.get("schema_version", 1))
    if ver == 1:
        return {
            "schema_version": 1,
            "base_lsn": int(data.get("base_lsn", 0)),
            "registry": dict(data.get("registry") or {}),
            "balances": {k: int(v) for k, v in (data.get("balances") or {}).items()},
            "holds_state": {"local_tick": 0, "holds": {}, "captures": {}, "refunds": {}},
            "idempotency": {},
            "max_epoch": 1,
            "tick": 0,
            "group_exposure": {},
        }
    return data


def find_latest_snapshot(vfs: FaultyVFS, snap_dir: str) -> tuple[int, bytes] | None:
    if not vfs.exists(snap_dir):
        return None
    candidates: list[tuple[int, str]] = []
    for name in vfs.listdir(snap_dir):
        if name.startswith("snapshot-") and name.endswith(".json"):
            try:
                lsn = int(name[len("snapshot-") : -len(".json")])
            except ValueError:
                continue
            candidates.append((lsn, f"{snap_dir.rstrip('/')}/{name}"))
    candidates.sort(reverse=True)
    for lsn, path in candidates:
        raw = vfs.read_bytes(path)
        if not raw:
            continue
        return lsn, raw
    return None
