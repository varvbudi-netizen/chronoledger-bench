"""Transaction isolation manager (basic Snapshot Isolation — first-committer-wins on write sets)."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..types import SerializationError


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
    # Local buffered deltas for read-your-own-writes inside the transaction.
    staged_posted_delta: dict[str, int] = field(default_factory=dict)
    staged_hold_delta: dict[str, int] = field(default_factory=dict)
    status: str = "ACTIVE"  # ACTIVE | COMMITTED | ABORTED
    commit_lsn: int | None = None
    # Attached node reference (set by ChronoNode.begin_tx)
    _node: Any = field(default=None, repr=False)

    def get_balance(self, account_id: str) -> int:
        if self.status != "ACTIVE":
            raise SerializationError("Transaction is no longer active")
        self.read_accounts.add(account_id)
        return self._node._tx_read_balance(self, account_id)

    def get_available(self, account_id: str) -> int:
        if self.status != "ACTIVE":
            raise SerializationError("Transaction is no longer active")
        self.read_accounts.add(account_id)
        return self._node._tx_read_available(self, account_id)

    def get_group_available(self, group_id: str) -> int:
        if self.status != "ACTIVE":
            raise SerializationError("Transaction is no longer active")
        self.read_groups.add(group_id)
        return self._node._tx_read_group_available(self, group_id)

    def post_transfer(self, src: str, dst: str, currency: str, amount: int) -> None:
        if self.status != "ACTIVE":
            raise SerializationError("Transaction is no longer active")
        self._node._tx_stage_transfer(self, src, dst, currency, amount)

    def place_hold(self, hold_id: str, account_id: str, currency: str, amount: int, ttl_ticks: int) -> None:
        if self.status != "ACTIVE":
            raise SerializationError("Transaction is no longer active")
        self._node._tx_stage_hold(self, hold_id, account_id, currency, amount, ttl_ticks)


class SsiManager:
    """Manages active transactions and commit-time write-write conflict checks."""

    def __init__(self) -> None:
        self._next_tx_id = 1
        self.active: dict[int, Transaction] = {}
        self._committed_writes: list[tuple[int, set[str]]] = []

    def begin(self, snapshot_lsn: int, epoch: int, node: Any) -> Transaction:
        tx = Transaction(tx_id=self._next_tx_id, snapshot_lsn=snapshot_lsn, epoch=epoch, _node=node)
        self._next_tx_id += 1
        self.active[tx.tx_id] = tx
        return tx

    def validate_commit(self, tx: Transaction) -> None:
        """Basic first-committer-wins check on write_accounts only."""
        if tx.status != "ACTIVE":
            raise SerializationError("Transaction is not active")
        for commit_lsn, written in self._committed_writes:
            if commit_lsn > tx.snapshot_lsn and (written & tx.write_accounts):
                raise SerializationError(f"Write-write conflict on {sorted(written & tx.write_accounts)}")

    def mark_committed(self, tx: Transaction, commit_lsn: int) -> None:
        tx.status = "COMMITTED"
        tx.commit_lsn = commit_lsn
        self.active.pop(tx.tx_id, None)
        if tx.write_accounts:
            self._committed_writes.append((commit_lsn, set(tx.write_accounts)))

    def mark_aborted(self, tx: Transaction) -> None:
        tx.status = "ABORTED"
        self.active.pop(tx.tx_id, None)

    def min_active_snapshot_lsn(self) -> int | None:
        if not self.active:
            return None
        return min(tx.snapshot_lsn for tx in self.active.values())

    def reset(self) -> None:
        self.active.clear()
        self._committed_writes.clear()
