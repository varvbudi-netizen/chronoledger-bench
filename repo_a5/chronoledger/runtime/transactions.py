"""Worker-affine transaction handles with explicit lifetime and epoch checks."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from threading import Lock
from uuid import uuid4

from ..mvcc.session import SnapshotReader
from ..routing import require_integer
from ..types import (
    CrossPartitionError,
    FencingError,
    SerializationError,
    ValidationError,
)


@dataclass(frozen=True)
class Handle:
    tenant: str
    partition: str
    epoch: int
    snapshot_lsn: int
    token: str


class Transactions:
    """Transactions can span requests. All access to their contents stays on the owning worker."""

    def __init__(self, service, *, capacity=256):
        self.service = service
        self.capacity = require_integer(capacity, "capacity", 1)
        self._active = {}
        self._lock = Lock()
        self._closed = False

    def begin(self, tenant):
        partition = self.service.partition_for(tenant)

        def create(node):
            book = node.book_for(tenant)
            with self._lock:
                if self._closed:
                    raise RuntimeError("Transaction manager closed")
                if len(self._active) >= self.capacity:
                    raise ValidationError("Too many open transactions")
                tx = book.begin_tx()
                handle = Handle(
                    tenant, partition, tx.epoch, tx.snapshot_lsn, uuid4().hex
                )
                self._active[handle] = tx
            return handle

        return self.service.runtime.submit(partition, create).result()

    def _forget(self, handle):
        with self._lock:
            self._active.pop(handle, None)

    def _run(self, handle, fn, *, write=False):
        if not isinstance(handle, Handle):
            raise ValidationError("Invalid transaction handle")
        if self.service.partition_for(handle.tenant) != handle.partition:
            raise CrossPartitionError("Wrong transaction partition")

        def execute(node):
            with self._lock:
                tx = self._active.get(handle)
            if tx is None:
                raise SerializationError("Transaction no longer open")
            book = node.book_for(handle.tenant)
            try:
                book.ssi.require_active(tx)
                if node.epoch != handle.epoch:
                    book.abort_tx(tx)
                    raise FencingError("Transaction predates leadership change")
                if write:
                    node.control.require_leader()
                return fn(book, tx)
            finally:
                if tx.status != "ACTIVE":
                    self._forget(handle)

        return self.service.runtime.submit(handle.partition, execute).result()

    def accounts(self, handle, accounts):
        keys = tuple(accounts)
        return self._run(handle, lambda _, tx: SnapshotReader(tx).accounts(keys))

    def group(self, handle, group_id):
        return self._run(handle, lambda _, tx: SnapshotReader(tx).group(group_id))

    def hold(self, handle, hold_id):
        return self._run(handle, lambda _, tx: SnapshotReader(tx).hold(hold_id))

    def transfer(self, handle, src, dst, currency, amount, *, dst_tenant=None):
        self.service.routes.check_destination(handle.tenant, dst_tenant)
        return self._run(
            handle,
            lambda _, tx: tx.post_transfer(src, dst, currency, amount),
            write=True,
        )

    def reserve(self, handle, hold_id, account, currency, amount, ttl_ticks):
        return self._run(
            handle,
            lambda _, tx: tx.place_hold(hold_id, account, currency, amount, ttl_ticks),
            write=True,
        )

    def commit(self, handle, *, idem_key=None):
        def finish(book, tx):
            if tx.operations:
                book.node.control.require_leader()
            return asdict(book.commit_tx(tx, idem_key=idem_key))

        return self._run(handle, finish)

    def abort(self, handle):
        return self._run(handle, lambda book, tx: book.abort_tx(tx))

    def list_open(self, partition_id=None):
        with self._lock:
            return [
                item
                for item in self._active
                if partition_id is None or item.partition == partition_id
            ]

    def close(self):
        with self._lock:
            self._closed = True
        for handle in self.list_open():
            try:
                self.abort(handle)
            except (SerializationError, FencingError):
                self._forget(handle)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
