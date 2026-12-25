"""WAL frame encoding/decoding with magic header and CRC32 integrity check."""
from __future__ import annotations

import json
import struct
import zlib

from ..types import WalCorruptionError, WalRecord

FRAME_MAGIC = b"CLW1"
FRAME_HEADER = struct.Struct(">4sII")  # magic (4B), payload_len (4B), crc32 (4B)


def encode_frame(record: WalRecord) -> bytes:
    body = json.dumps(record.to_dict(), sort_keys=True, separators=(",", ":")).encode("utf-8")
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return FRAME_HEADER.pack(FRAME_MAGIC, len(body), crc) + body


def decode_frames(raw: bytes) -> tuple[list[WalRecord], int]:
    """Decode WAL frames from raw bytes and return (records, valid_end_offset)."""
    records: list[WalRecord] = []
    pos = 0
    total = len(raw)
    while pos < total:
        if pos + FRAME_HEADER.size > total:
            break
        magic, length, expected_crc = FRAME_HEADER.unpack_from(raw, pos)
        if magic != FRAME_MAGIC:
            break
        body_start = pos + FRAME_HEADER.size
        body_end = body_start + length
        if body_end > total:
            break
        body = raw[body_start:body_end]
        actual_crc = zlib.crc32(body) & 0xFFFFFFFF
        if actual_crc != expected_crc:
            break
        try:
            obj = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise WalCorruptionError(f"Malformed JSON in WAL frame at offset {pos}") from exc
        records.append(WalRecord.from_dict(obj))
        pos = body_end
    return records, pos
