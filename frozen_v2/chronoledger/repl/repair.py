"""Reconcile divergent, unconfirmed tails after a leadership change."""

from __future__ import annotations

from ..compat.formats import canonical
from ..compat.snapshots import decode_snapshot, encode_checkpoint
from ..types import FencingError, WalCorruptionError
from ..vfs import FaultyVFS
from ..wal.install import SnapshotInstall


def _overlap(node, records):
    """Compare overlapping WAL entries while they are retained locally."""
    if not records:
        return None
    local_start = node.wal.min_lsn()
    first = min(record.lsn for record in records)
    if not local_start or first > node.current_lsn:
        return None
    local = {rec.lsn: rec for rec in node.wal.records_since(first - 1)}
    for record in sorted(records, key=lambda item: item.lsn):
        previous = local.get(record.lsn)
        if previous is not None and canonical(previous.to_dict()) != canonical(
            record.to_dict()
        ):
            return record.lsn
    return None


def _complete_prefix(bundle):
    start = 0
    if bundle.snapshot is not None:
        start = decode_snapshot(bundle.snapshot)["base_lsn"]
    positions = sorted(rec.lsn for rec in bundle.records if rec.lsn > start)
    return len(positions) == bundle.leader_lsn - start and all(
        lsn == start + offset for offset, lsn in enumerate(positions, 1)
    )


def _candidate(node, bundle):
    """Validate a replacement against detached state before touching the volume."""
    from ..api import ChronoNode

    scratch = ChronoNode(
        FaultyVFS(),
        node_id=node.node_id,
        epoch=bundle.epoch,
        tenants=node.tenants,
        retention_lsn_window=node.retention_lsn_window,
    )
    if bundle.snapshot is not None:
        data = decode_snapshot(bundle.snapshot)
        scratch._load_image(data, bundle.snapshot)
    for record in sorted(bundle.records, key=lambda r: r.lsn):
        if record.lsn > scratch.current_lsn:
            scratch._replay(record, persist=False)
    if scratch.current_lsn != bundle.leader_lsn or scratch.format_floor != bundle.floor:
        raise WalCorruptionError("Leader image incomplete")
    for book in scratch.books.values():
        book.reports.audit()
    return scratch


def validate_snapshot(node, raw):
    from ..api import ChronoNode

    scratch = ChronoNode(
        FaultyVFS(),
        node_id=node.node_id,
        tenants=node.tenants,
        epoch=node.epoch,
    )
    scratch._load_image(decode_snapshot(raw), raw)


def reconcile_prefix(control, bundle):
    """Return a result for a replacement, or None for ordinary incremental replay."""
    node = control.node
    mismatch = _overlap(node, bundle.records)
    if mismatch is not None and mismatch <= control.committed:
        raise FencingError("Replacement conflicts with confirmed WAL")
    has_tail = node.current_lsn > control.committed
    previous_term = has_tail and node.tail_epoch < bundle.epoch
    if mismatch is not None and not previous_term:
        raise FencingError("Conflicting records from the same epoch")
    if not previous_term:
        if bundle.snapshot is not None:
            validate_snapshot(node, bundle.snapshot)
        return None
    if bundle.leader_lsn < control.committed:
        raise FencingError("Leader lacks the confirmed prefix")
    if not _complete_prefix(bundle):
        if mismatch is not None or bundle.leader_lsn < node.current_lsn:
            raise FencingError("A full leader image is required to repair this tail")
        if bundle.snapshot is not None:
            validate_snapshot(node, bundle.snapshot)
        return None

    candidate = _candidate(node, bundle)
    if candidate.current_lsn == node.current_lsn and all(
        candidate.books[key].state_digest() == book.state_digest()
        for key, book in node.books.items()
    ):
        return None
    if candidate.format_floor < node.format_floor:
        raise FencingError("Cannot replace a newer storage format")
    state = candidate._snapshot()
    state["tail_epoch"] = bundle.epoch
    raw = encode_checkpoint(state)
    control.follow(bundle.epoch, control.committed)
    installer = SnapshotInstall(node)
    installer.begin(raw)
    installer.finish()
    node._reset()
    node._load_image(decode_snapshot(raw), raw)
    node.wal.recover()
    control.follow(bundle.epoch, bundle.committed_lsn)
    return {
        "applied": 1,
        "lsn": node.current_lsn,
        "format_floor": node.format_floor,
        "epoch": node.epoch,
    }
