"""Event-driven observation of durable and quorum-confirmed partition progress."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass
from threading import Lock

from ..routing import require_integer
from ..types import FencingError, ValidationError


@dataclass(frozen=True)
class Position:
    epoch: int
    durable: int
    committed: int

    @classmethod
    def read(cls, node):
        control = getattr(node, "control", None)
        confirmed = control.committed if control else node.current_lsn
        return cls(node.epoch, node.current_lsn, confirmed)


@dataclass(frozen=True)
class Target:
    lsn: int
    committed: bool
    epoch: int | None

    def status(self, position):
        if self.epoch is not None and position.epoch > self.epoch:
            return FencingError("Requested replication epoch has ended")
        if self.epoch is not None and position.epoch < self.epoch:
            return None
        observed = position.committed if self.committed else position.durable
        return position if observed >= self.lsn else None


class ProgressWatch:
    """Wait for a specific partition position without occupying the FIFO worker."""

    def __init__(self):
        self._lock = Lock()
        self._targets = {}
        self._closed = False
        self._last = None

    def _discard(self, future):
        with self._lock:
            self._targets.pop(future, None)

    def wait(self, lsn, *, committed=True, epoch=None):
        require_integer(lsn, "target LSN")
        if epoch is not None:
            require_integer(epoch, "target epoch", 1)
        if type(committed) is not bool:
            raise ValidationError("Expected a boolean commitment selector")
        target = Target(lsn, committed, epoch)
        future = Future()
        future.add_done_callback(self._discard)
        with self._lock:
            if self._closed:
                raise RuntimeError("Progress stream closed")
            value = target.status(self._last) if self._last else None
            if value is None:
                self._targets[future] = target
        if value is not None:
            self._complete(future, value)
        return future

    @staticmethod
    def _complete(future, value):
        if not future.set_running_or_notify_cancel():
            return
        if isinstance(value, Exception):
            future.set_exception(value)
        else:
            future.set_result(value)

    def publish(self, position):
        ready = []
        with self._lock:
            if self._closed:
                return
            self._last = position
            for future, target in self._targets.items():
                value = target.status(position)
                if value is not None:
                    ready.append((future, value))
            for future, _ in ready:
                del self._targets[future]
        for future, value in ready:
            self._complete(future, value)

    def fail(self, future, error):
        with self._lock:
            if self._targets.pop(future, None) is None:
                return
        self._complete(future, error)

    def close(self):
        with self._lock:
            self._closed = True
            waiting = list(self._targets)
            self._targets.clear()
        for future in waiting:
            self._complete(
                future, RuntimeError("Worker stopped before target position")
            )
