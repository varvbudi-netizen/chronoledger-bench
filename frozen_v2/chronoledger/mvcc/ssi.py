"""Serializable snapshots with retained read sets and serialization graph validation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..types import SerializationError
from .dependencies import ConflictGraph


@dataclass
class Transaction:
    tx_id: int
    snapshot_lsn: int
    epoch: int
    read_accounts: set[str] = field(default_factory=set)
    read_groups: set[str] = field(default_factory=set)
    write_accounts: set[str] = field(default_factory=set)
    write_groups: set[str] = field(default_factory=set)
    operations: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    staged_posted_delta: dict[str, int] = field(default_factory=dict)
    staged_hold_delta: dict[str, int] = field(default_factory=dict)
    status: str = "ACTIVE"  # ACTIVE | COMMITTED | ABORTED
    commit_lsn: int | None = None
    _node: Any = field(default=None, repr=False)

    def require_active(self):
        self._node.ssi.require_active(self)

    def read_keys(self) -> set[tuple[str, str]]:
        keys = {("acc", a) for a in self.read_accounts}
        keys.update(("grp", g) for g in self.read_groups)
        return keys

    def write_keys(self) -> set[tuple[str, str]]:
        keys = {("acc", a) for a in self.write_accounts}
        keys.update(("grp", g) for g in self.write_groups)
        return keys

    def get_balance(self, account_id: str) -> int:
        self.require_active()
        self.read_accounts.add(account_id)
        return self._node._tx_read_balance(self, account_id)

    def get_available(self, account_id: str) -> int:
        self.require_active()
        self.read_accounts.add(account_id)
        return self._node._tx_read_available(self, account_id)

    def get_group_available(self, group_id: str) -> int:
        self.require_active()
        self.read_groups.add(group_id)
        return self._node._tx_read_group_available(self, group_id)

    def post_transfer(self, src: str, dst: str, currency: str, amount: int) -> None:
        self.require_active()
        self._node._tx_stage_transfer(self, src, dst, currency, amount)

    def place_hold(
        self, hold_id: str, account_id: str, currency: str, amount: int, ttl_ticks: int
    ) -> None:
        self.require_active()
        self._node._tx_stage_hold(
            self, hold_id, account_id, currency, amount, ttl_ticks
        )


class SsiManager:
    """Keep the overlap graph until the last open snapshot leaves."""

    def __init__(self) -> None:
        self._next_tx_id = 1
        self.active: dict[int, Transaction] = {}
        self.graph = ConflictGraph()

    def require_active(self, tx):
        if tx.status != "ACTIVE" or self.active.get(tx.tx_id) is not tx:
            raise SerializationError("Transaction is closed or belongs to another node")

    def begin(self, snapshot_lsn: int, epoch: int, node: Any) -> Transaction:
        tx = Transaction(
            tx_id=self._next_tx_id, snapshot_lsn=snapshot_lsn, epoch=epoch, _node=node
        )
        self._next_tx_id += 1
        self.active[tx.tx_id] = tx
        return tx

    def validate_commit(self, tx):
        self.require_active(tx)
        self.graph.validate(tx)

    def observe(self, rec, book):
        """Retain implicit single-statement writers concurrent with open transactions."""
        p = rec.payload
        tx = Transaction(self._next_tx_id, rec.lsn - 1, rec.epoch)
        self._next_tx_id += 1
        for aid, delta in p.get("postings", ()):
            tx.write_accounts.add(aid)
            if delta < 0:
                tx.read_accounts.add(aid)
        if rec.op == "PLACE_HOLD":
            tx.write_accounts.add(p["account_id"])
            tx.read_accounts.add(p["account_id"])
        if rec.op in ("CAPTURE_HOLD", "RELEASE_HOLD"):
            tx.write_accounts.add(book.holds.holds[p["hold_id"]].account_id)
        for hid in p.get("expired_holds", ()):
            tx.write_accounts.add(book.holds.holds[hid].account_id)
        if not tx.write_accounts:
            return
        for aid in tx.write_accounts:
            group = book.registry.get_account(aid).group_id
            if group:
                tx.write_groups.add(group)
                if aid in tx.read_accounts:
                    tx.read_groups.add(group)
        self.graph.publish(tx, rec.lsn)

    def mark_committed(self, tx, commit_lsn):
        self.require_active(tx)
        del self.active[tx.tx_id]
        if self.active:
            self.graph.publish(tx, commit_lsn)
        tx.status = "COMMITTED"
        tx.commit_lsn = commit_lsn
        self._retire()

    def mark_aborted(self, tx):
        self.require_active(tx)
        tx.status = "ABORTED"
        del self.active[tx.tx_id]
        self._retire()

    def _retire(self):
        if not self.active:
            self.graph.clear()

    def min_active_snapshot_lsn(self):
        return min((tx.snapshot_lsn for tx in self.active.values()), default=None)

    def reset(self):
        for tx in self.active.values():
            tx.status = "ABORTED"
        self.active.clear()
        self._retire()
