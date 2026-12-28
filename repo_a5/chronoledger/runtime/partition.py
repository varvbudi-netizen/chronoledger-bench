"""Partition-owned queues. No storage or client calls run under the registry lock."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass
from queue import SimpleQueue
from threading import Lock, Thread, current_thread
from typing import Any, Callable

from ..api import ChronoNode
from ..routing import identifier
from ..vfs import PartitionedVFS
from .progress import Position, ProgressWatch


@dataclass
class Work:
    sequence: int
    request: Callable[[ChronoNode], Any]
    future: Future


class Worker:
    def __init__(self, node_id, partition_id, vfs, factory, recover):
        self.node_id = node_id
        self.partition_id = partition_id
        self.vfs = vfs
        self.factory = factory
        self.recover = recover
        self.node = None
        self.progress = ProgressWatch()
        self.queue = SimpleQueue()
        self.lock = Lock()
        self.stopped = False
        self.submitted = 0
        self.started = 0
        self.completed = 0
        self.cancelled = 0
        self.failures = 0
        self.thread = Thread(
            target=self._serve, daemon=True, name=f"ledger-{node_id}-{partition_id}"
        )
        self.thread.start()

    def _open(self):
        volume = self.vfs.open(self.node_id, self.partition_id)
        if self.factory is not None:
            node = self.factory(self.partition_id, volume)
        else:
            node = ChronoNode(volume, node_id=self.node_id)
        if self.recover:
            node.recover()
        return node

    def _execute(self, item):
        if not item.future.set_running_or_notify_cancel():
            with self.lock:
                self.cancelled += 1
                self.completed = item.sequence
            return
        with self.lock:
            self.started = item.sequence
        try:
            if self.node is None:
                self.node = self._open()
            try:
                result = item.request(self.node)
            finally:
                self.progress.publish(Position.read(self.node))
        except BaseException as exc:
            # State from a partially decoded volume must never serve the next request.
            if getattr(self.node, "recovery_failed", False):
                self.node = None
            with self.lock:
                self.failures += 1
                self.completed = item.sequence
            item.future.set_exception(exc)
        else:
            with self.lock:
                self.completed = item.sequence
            item.future.set_result(result)

    def _serve(self):
        while True:
            item = self.queue.get()
            if item is None:
                self.progress.close()
                return
            self._execute(item)

    def submit(self, request):
        if current_thread() is self.thread:
            raise RuntimeError("Reentrant call would deadlock this partition")
        with self.lock:
            if self.stopped:
                raise RuntimeError("Partition shut down")
            self.submitted += 1
            item = Work(self.submitted, request, Future())
            self.queue.put(item)
            return item.future

    def stop(self):
        with self.lock:
            if not self.stopped:
                self.stopped = True
                self.queue.put(None)

    def join(self):
        if current_thread() is not self.thread:
            self.thread.join()

    def stats(self):
        with self.lock:
            return {
                "submitted": self.submitted,
                "completed": self.completed,
                "cancelled": self.cancelled,
                "failures": self.failures,
                "pending": self.submitted - self.completed,
                "running": self.started > self.completed,
                "stopped": self.stopped,
            }


class PartitionRuntime:
    """Lazy FIFO workers. Shutdown drains accepted requests in submission order."""

    def __init__(
        self,
        vfs: PartitionedVFS | None = None,
        node_id: str = "node-1",
        *,
        recover=True,
        factory=None,
    ):
        self.vfs = PartitionedVFS() if vfs is None else vfs
        self.node_id = identifier(node_id, "node_id")
        self.recover = recover
        self.factory = factory
        self._lock = Lock()
        self._workers = {}
        self._stopped = set()
        self._closed = False

    def submit(self, partition_id: str, request) -> Future:
        identifier(partition_id, "partition_id")
        if not callable(request):
            raise TypeError("Partition request must be callable")
        with self._lock:
            if self._closed or partition_id in self._stopped:
                raise RuntimeError("Partition shut down")
            worker = self._workers.get(partition_id)
            if worker is None:
                worker = Worker(
                    self.node_id, partition_id, self.vfs, self.factory, self.recover
                )
                self._workers[partition_id] = worker
            return worker.submit(request)

    def wait_for_lsn(self, partition_id, lsn, *, committed=True, epoch=None):
        """Return a Future. Registration does not hold a worker while waiting."""
        with self._lock:
            worker = self._workers.get(partition_id)
        if worker is None:
            opened = self.submit(partition_id, lambda node: node.current_lsn)
            with self._lock:
                worker = self._workers[partition_id]
            future = worker.progress.wait(lsn, committed=committed, epoch=epoch)

            def on_open(done):
                if done.exception() is not None:
                    worker.progress.fail(future, done.exception())

            opened.add_done_callback(on_open)
            return future
        return worker.progress.wait(lsn, committed=committed, epoch=epoch)

    def stats(self, partition_id):
        with self._lock:
            worker = self._workers.get(partition_id)
        return worker.stats() if worker else None

    def shutdown(self, partition_id: str | None = None) -> None:
        with self._lock:
            if partition_id is None:
                self._closed = True
                workers = list(self._workers.values())
            else:
                self._stopped.add(partition_id)
                workers = (
                    [self._workers[partition_id]]
                    if partition_id in self._workers
                    else []
                )
        for worker in workers:
            worker.stop()
        for worker in workers:
            worker.join()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.shutdown()
