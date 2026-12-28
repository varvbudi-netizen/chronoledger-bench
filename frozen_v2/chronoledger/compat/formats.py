"""Common validation for persistent records, checkpoints and replication."""

import json
from hashlib import sha256
from typing import Any

from ..types import (
    IncompatibleFormatError,
    ValidationError,
    WalCorruptionError,
    WalRecord,
)

MAX_VERSION = 2


def canonical(obj: Any) -> bytes:
    try:
        return json.dumps(
            obj, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValidationError("Value cannot be represented in canonical JSON") from exc


def digest(obj: Any) -> str:
    return sha256(canonical(obj)).hexdigest()


def unique_object(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError(f"duplicate JSON field {key!r}")
        result[key] = value
    return result


def reject_constant(token):
    raise ValueError(f"non-finite number {token}")


def parse(raw: bytes) -> dict:
    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=unique_object,
            parse_constant=reject_constant,
        )
    except (ValueError, RecursionError) as exc:
        raise WalCorruptionError("Malformed JSON document") from exc
    if not isinstance(value, dict):
        raise WalCorruptionError("Expected an object")
    return value


def natural(value, name, minimum=0):
    if type(value) is not int or value < minimum:
        raise WalCorruptionError(f"Invalid {name}")
    return value


def check_format(data: dict, *, default: int = 1) -> tuple[int, int]:
    if not isinstance(data, dict):
        raise WalCorruptionError("Missing versioned object")
    versions = []
    for field in ("format_version", "schema_version", "v", "format_floor"):
        if field in data:
            value = natural(data[field], field, 1)
            if value > MAX_VERSION:
                raise IncompatibleFormatError(
                    f"{field} {value} exceeds supported version {MAX_VERSION}"
                )
            if field != "format_floor":
                versions.append(value)
    version = versions[0] if versions else default
    floor = data.get("format_floor", version)
    if any(v != version for v in versions) or floor != version:
        raise WalCorruptionError("Inconsistent version metadata")
    return version, floor


def decode_record(data: dict) -> WalRecord:
    version, _ = check_format(data)
    for field in ("tenant", "idem_key", "fingerprint", "op"):
        value = data.get(field)
        if value is None and field != "op":
            continue
        if not isinstance(value, str) or not value:
            raise WalCorruptionError(f"Invalid record {field}")
    if not isinstance(data.get("payload"), dict):
        raise WalCorruptionError("Missing WAL payload")
    return WalRecord(
        version=version,
        lsn=natural(data.get("lsn"), "LSN", 1),
        op=data["op"],
        payload=data["payload"],
        epoch=natural(data.get("epoch", 1), "epoch", 1),
        tick=natural(data.get("tick", 0), "tick"),
        idem_key=data.get("idem_key"),
        tenant=data.get("tenant"),
        fingerprint=data.get("fingerprint"),
    )


def seal(data: dict) -> bytes:
    return canonical({**data, "checksum": digest(data)})


def unseal(data: dict) -> dict:
    content = data.copy()
    checksum = content.pop("checksum", None)
    if checksum != digest(content):
        raise WalCorruptionError("Invalid metadata checksum")
    return content
