"""WAL frame encoding/decoding with strict torn-tail vs mid-segment corruption checks."""

from __future__ import annotations

import struct
import zlib

from ..compat.formats import canonical, parse
from ..types import WalCorruptionError, WalRecord

FRAME_MAGIC = b"CLW1"
FRAME_HEADER = struct.Struct(">4sII")  # magic (4B), payload_len (4B), crc32 (4B)


def encode_frame(record: WalRecord) -> bytes:
    body = canonical(record.to_dict())
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return FRAME_HEADER.pack(FRAME_MAGIC, len(body), crc) + body


def decode_frames(
    raw: bytes, *, allow_trailing_torn: bool = True
) -> tuple[list[WalRecord], int]:
    """Decode WAL frames from raw bytes and return (records, valid_end_offset).

    When allow_trailing_torn=True (final segment only), a truncated final header/body is
    treated as a torn write and stops cleanly at valid_end_offset. Any corruption inside a
    complete frame or in a non-final segment raises WalCorruptionError.
    """
    records: list[WalRecord] = []
    pos = 0
    total = len(raw)
    while pos < total:
        if pos + FRAME_HEADER.size > total:
            if (
                allow_trailing_torn
                and raw[pos : pos + 4] == FRAME_MAGIC[: min(4, total - pos)]
            ):
                break
            raise WalCorruptionError(
                f"Truncated WAL header in sealed segment at offset {pos}"
            )
        magic, length, expected_crc = FRAME_HEADER.unpack_from(raw, pos)
        if magic != FRAME_MAGIC:
            # A torn write at the very end could leave a partial magic prefix only if <4B,
            # already caught above. Any full 4B bad magic is corruption.
            raise WalCorruptionError(f"Invalid WAL magic {magic!r} at offset {pos}")
        body_start = pos + FRAME_HEADER.size
        body_end = body_start + length
        if body_end > total:
            if allow_trailing_torn and not _later_frame(raw, body_start):
                break
            raise WalCorruptionError(
                f"Truncated WAL body in sealed segment at offset {pos}"
            )
        body = raw[body_start:body_end]
        actual_crc = zlib.crc32(body) & 0xFFFFFFFF
        if actual_crc != expected_crc:
            # Complete frame bytes are present on disk, yet CRC failed -> corruption (never silently drop).
            raise WalCorruptionError(
                f"CRC mismatch at offset {pos}: expected {expected_crc:#x}, got {actual_crc:#x}"
            )
        records.append(WalRecord.from_dict(parse(body)))
        pos = body_end
    return records, pos


def _later_frame(raw: bytes, start: int) -> bool:
    """A later intact frame proves an oversized length is not a torn append."""
    offset = raw.find(FRAME_MAGIC, start)
    while offset >= 0 and offset + FRAME_HEADER.size <= len(raw):
        _, size, crc = FRAME_HEADER.unpack_from(raw, offset)
        begin = offset + FRAME_HEADER.size
        if begin + size <= len(raw) and zlib.crc32(raw[begin : begin + size]) == crc:
            return True
        offset = raw.find(FRAME_MAGIC, offset + 1)
    return False
