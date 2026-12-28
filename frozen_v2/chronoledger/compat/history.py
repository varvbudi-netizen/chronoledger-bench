"""Checkpoint codec for retained MVCC chains and derived indexes."""

from ..types import WalCorruptionError
from .formats import natural


def dump_history(book):
    return {
        "horizon": book.store.min_retained_lsn,
        "versions": book.store.raw_chains(),
        "exposures": book.exposure.histories(),
    }


def _chains(data, base, horizon):
    if not isinstance(data, dict):
        raise WalCorruptionError("Missing MVCC chains")
    for name, changes in data.items():
        last = -1
        if not isinstance(changes, list) or not changes:
            raise WalCorruptionError(f"Missing history for {name}")
        for i, pair in enumerate(changes):
            if not isinstance(pair, list) or len(pair) != 2:
                raise WalCorruptionError(f"Invalid version for {name}")
            lsn, value = pair
            natural(lsn, "version LSN")
            if lsn > base or lsn <= last or (i and lsn <= horizon):
                raise WalCorruptionError("Invalid MVCC version order")
            if type(value) is not int:
                raise WalCorruptionError("Invalid version value")
            last = lsn
            yield name, lsn, value


def restore_history(book, data, base):
    horizon = natural(data.get("horizon"), "history horizon")
    if horizon > base:
        raise WalCorruptionError("History ahead of checkpoint")
    expected = book.store.dump_latest()
    exposures = {g: book.exposure.exposure_at(g) for g in book.registry.groups}
    # Load GC anchors at their original LSN before enforcing the read horizon.
    book.store.load_snapshot({}, 0)
    book.timetravel.load_base({}, horizon)
    book.exposure.load_base({}, horizon)
    for key, lsn, value in _chains(data.get("versions"), base, horizon):
        kind, _, account = key.partition(":")
        if kind not in ("bal", "held") or account not in book.registry.accounts:
            raise WalCorruptionError(f"Unknown versioned key {key}")
        if kind == "bal":
            book.timetravel.record(account, lsn, value)
        elif value < 0:
            raise WalCorruptionError("Negative held amount")
        book.store.put(key, lsn, value)
    for key, lsn, value in _chains(data.get("exposures"), base, horizon):
        if key not in exposures:
            raise WalCorruptionError(f"Unknown group {key}")
        book.exposure.set_group(key, value, lsn)
    book.store.min_retained_lsn = horizon
    for key in expected.keys() | set(book.store.keys()):
        if book.store.latest(key, 0) != expected.get(key, 0):
            raise WalCorruptionError(f"History disagrees with balance for {key}")
    for gid, value in exposures.items():
        if book.exposure.exposure_at(gid) != value:
            raise WalCorruptionError("History disagrees with group exposure")
