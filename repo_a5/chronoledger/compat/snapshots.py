"""Snapshot v1/v2 encoding, backward-compatible decoding, and resilient discovery."""

from __future__ import annotations

import json
from typing import Any

from ..types import WalCorruptionError
from ..vfs import FaultyVFS
from .formats import check_format, natural, parse, seal, unseal
from .integrity import validate_integrity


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


def encode_snapshot_v2(
    *,
    base_lsn: int,
    registry: dict[str, Any],
    balances: dict[str, int],
    holds_state: dict[str, Any],
    idempotency: dict[str, Any],
    max_epoch: int,
    tick: int,
    group_exposure: dict[str, int],
) -> bytes:
    payload = {
        "schema_version": 2,
        "base_lsn": int(base_lsn),
        "registry": registry,
        "balances": {k: int(v) for k, v in sorted(balances.items())},
        "holds_state": holds_state,
        "idempotency": idempotency,
        "max_epoch": int(max_epoch),
        "tick": int(tick),
        "group_exposure": {k: int(v) for k, v in sorted(group_exposure.items())},
    }
    return encode_checkpoint(payload)


def encode_checkpoint(payload):
    version = payload["schema_version"]
    check_format(payload)
    return seal({**payload, "format_version": version, "format_floor": version})


def decode_snapshot(raw: bytes) -> dict[str, Any]:
    data = parse(raw)
    version, _ = check_format(data)
    if "checksum" in data or "format_version" in data:
        data = unseal(data)
    natural(data.get("base_lsn"), "base_lsn")
    natural(data.get("max_epoch", 1), "max_epoch", 1)
    if "books" in data:
        if not isinstance(data["books"], dict) or not data["books"]:
            raise WalCorruptionError("Empty partition checkpoint")
        for book in data["books"].values():
            if check_format(book)[0] != version:
                raise WalCorruptionError("Tenant and partition formats disagree")
            if book.get("base_lsn") != data["base_lsn"]:
                raise WalCorruptionError("Inconsistent tenant checkpoint")
            validate_book(book)
    else:
        validate_book(data)
    data.setdefault("schema_version", version)
    data.setdefault("max_epoch", 1)
    data.setdefault("tick", 0)
    data.setdefault("holds_state", {})
    data.setdefault("idempotency", {})
    data.setdefault("group_exposure", {})
    return data


def validate_book(data):
    natural(data.get("tick", 0), "tick")
    if natural(data.get("tenant_lsn", 0), "tenant_lsn") > data["base_lsn"]:
        raise WalCorruptionError("Tenant LSN ahead of partition")
    for key in ("registry", "balances"):
        if not isinstance(data.get(key), dict):
            raise WalCorruptionError(f"Missing {key}")
    for key in ("holds_state", "idempotency", "group_exposure", "history"):
        if not isinstance(data.get(key, {}), dict):
            raise WalCorruptionError(f"Malformed {key}")
    validate_integrity(data)
    accounts = data["registry"].get("accounts", {})
    groups = data["registry"].get("groups", {})
    if not isinstance(accounts, dict) or not isinstance(groups, dict):
        raise WalCorruptionError("Invalid registry")
    totals = {}
    for account, amount in data["balances"].items():
        if type(amount) is not int or account not in accounts:
            raise WalCorruptionError("Invalid account balance")
        currency = accounts[account]["currency"]
        totals[currency] = totals.get(currency, 0) + amount
    if any(totals.values()):
        raise WalCorruptionError("Unbalanced checkpoint")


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
    if not candidates:
        return None
    lsn, path = max(candidates)
    raw = vfs.read_bytes(path)
    if decode_snapshot(raw)["base_lsn"] != lsn:
        raise WalCorruptionError("Snapshot filename and base LSN disagree")
    return lsn, raw
