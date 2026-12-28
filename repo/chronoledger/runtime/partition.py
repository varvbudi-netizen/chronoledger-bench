"""FIFO execution per partition, including node creation and recovery."""
from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from threading import Lock

from ..api import ChronoNode
from ..vfs import PartitionedVFS


class _Partition:
    def __init__(self, node_id, volume, recover):
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ledger")
        self.node_id = node_id
        self.volume = volume
        self.recover = recover
        self.node = None

    def run(self, request):
        if self.node is None:
            node = ChronoNode(self.volume, node_id=self.node_id)
            if self.recover:
                node.recover()
            self.node = node
        return request(self.node)


class PartitionRuntime:
    """Each callable runs on the partition's worker and receives its ChronoNode."""

    def __init__(self, vfs: PartitionedVFS | None = None, node_id: str = "node-1",
                 *, recover: bool = True):
        self.vfs = vfs if vfs is not None else PartitionedVFS()
        self.node_id = node_id
        self.recover = recover
        self._lock = Lock()
        self._workers: dict[str, _Partition] = {}
        self._stopped: set[str] = set()
        self._closed = False

    def submit(self, partition_id: str, fn_or_request) -> Future:
        with self._lock:
            if self._closed or partition_id in self._stopped:
                raise RuntimeError("partition shut down")
            if partition_id not in self._workers:
                volume = self.vfs.open(self.node_id, partition_id)
                self._workers[partition_id] = _Partition(self.node_id, volume, self.recover)
            worker = self._workers[partition_id]
            return worker.pool.submit(worker.run, fn_or_request)

    def shutdown(self, partition_id: str | None = None) -> None:
        with self._lock:
            if partition_id is None:
                self._closed = True
                workers = list(self._workers.values())
            else:
                self._stopped.add(partition_id)
                workers = [self._workers[partition_id]] if partition_id in self._workers else []
        for worker in workers:
            worker.pool.shutdown()
