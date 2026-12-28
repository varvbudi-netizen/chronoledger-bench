"""Explicit, independently releasable retention pins for historical readers."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from threading import Lock

from ..routing import require_integer
from ..types import SnapshotTooOldError, ValidationError


@dataclass(frozen=True)
class Pin:
    sequence: int
    lsn: int


class Pins:
    def __init__(self):
        self._sequence = 0
        self._pins = {}
        self._lock = Lock()

    def acquire(self, lsn, minimum, current):
        require_integer(lsn, "pinned LSN")
        if lsn < minimum:
            raise SnapshotTooOldError("Reader requested discarded history")
        if lsn > current:
            raise ValidationError("Reader requested future history")
        with self._lock:
            self._sequence += 1
            pin = Pin(self._sequence, lsn)
            self._pins[self._sequence] = pin
            return pin

    def check(self, pin):
        with self._lock:
            if self._pins.get(pin.sequence) is not pin:
                raise SnapshotTooOldError("Snapshot handle closed or invalidated")

    def release(self, pin):
        with self._lock:
            if self._pins.get(pin.sequence) is pin:
                del self._pins[pin.sequence]

    def oldest(self, external=None):
        with self._lock:
            internal = min((pin.lsn for pin in self._pins.values()), default=None)
        if internal is None:
            return external
        if external is None:
            return internal
        return min(internal, external)

    def clear(self):
        with self._lock:
            self._pins.clear()


class HistoricalRead:
    """Retained historical view supporting multiple independent report operations."""

    def __init__(self, book, pin):
        self.book = book
        self.pin = pin

    def _read(self, query):
        with self.book._lock:
            self.book.pins.check(self.pin)
            return query(self.pin.lsn)

    def balance(self, account):
        return self._read(lambda lsn: self.book.balance_at(account, lsn))

    def available(self, account):
        return self._read(lambda lsn: self.book.ledger.available_balance(account, lsn))

    def group(self, group):
        return self._read(lambda lsn: self.book.group_exposure(group, lsn))

    def active_holds(self, account=None):
        return self._read(
            lambda lsn: self.book.reservations.active(lsn, self.book.holds, account)
        )

    def trial_balance(self):
        return self._read(self.book.reports.trial_balance)

    def activity(self, account, after):
        return self._read(lambda lsn: self.book.reports.activity(account, after, lsn))


@contextmanager
def historical_read(book, lsn=None):
    with book._lock:
        position = book.current_lsn if lsn is None else lsn
        pins = book.pins
        pin = pins.acquire(position, book.store.min_retained_lsn, book.current_lsn)
    try:
        yield HistoricalRead(book, pin)
    finally:
        pins.release(pin)
