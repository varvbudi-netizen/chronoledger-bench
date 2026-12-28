"""Double-entry ledger posting and conservation verification."""

from __future__ import annotations

from ..mvcc.store import VersionedStore
from ..types import InsufficientFundsError, ValidationError
from .accounts import AccountRegistry
from .holds import HoldManager


def bal_key(account_id: str) -> str:
    return f"bal:{account_id}"


class LedgerEngine:
    def __init__(
        self, store: VersionedStore, registry: AccountRegistry, holds: HoldManager
    ) -> None:
        self.store = store
        self.registry = registry
        self.holds = holds

    def posted_balance(self, account_id: str, snapshot_lsn: int | None = None) -> int:
        self.registry.get_account(account_id)
        if snapshot_lsn is None:
            return int(self.store.latest(bal_key(account_id), 0))
        return int(self.store.get(bal_key(account_id), snapshot_lsn, 0))

    def adjust_held(self, account_id: str, lsn: int, delta: int) -> None:
        key = f"held:{account_id}"
        self.store.put(key, lsn, self.store.latest(key, 0) + delta)

    def available_balance(
        self, account_id: str, snapshot_lsn: int | None = None
    ) -> int:
        posted = self.posted_balance(account_id, snapshot_lsn)
        if snapshot_lsn is not None:
            return posted - self.store.get(f"held:{account_id}", snapshot_lsn, 0)
        return posted - self.store.latest(f"held:{account_id}", 0)

    def group_available_balance(
        self, group_id: str, snapshot_lsn: int | None = None
    ) -> int:
        self.registry.get_group(group_id)
        members = self.registry.group_members.get(group_id, set())
        if snapshot_lsn is not None:
            return sum(self.available_balance(aid, snapshot_lsn) for aid in members)
        posted_sum = sum(self.posted_balance(aid, snapshot_lsn) for aid in members)
        held_sum = self.holds.active_held_for_accounts(members)
        return posted_sum - held_sum

    def check_debit_allowed(
        self,
        account_id: str,
        debit_amount: int,
        *,
        snapshot_lsn: int | None = None,
        extra_account_delta: int = 0,
        extra_group_delta: int = 0,
    ) -> None:
        acc = self.registry.get_account(account_id)
        if type(debit_amount) is not int or debit_amount <= 0:
            raise ValidationError("Amount must be a positive integer")
        avail = self.available_balance(account_id, snapshot_lsn) + extra_account_delta
        if avail - debit_amount < -acc.credit_limit:
            raise InsufficientFundsError(
                f"Insufficient available funds on {account_id}"
            )
        if acc.group_id is not None:
            grp = self.registry.get_group(acc.group_id)
            grp_avail = (
                self.group_available_balance(acc.group_id, snapshot_lsn)
                + extra_group_delta
            )
            if grp_avail - debit_amount < -grp.credit_limit:
                raise InsufficientFundsError(
                    f"Insufficient vault group funds on {acc.group_id}"
                )

    def validate_postings(self, postings: list[tuple[str, int]]) -> dict[str, int]:
        """Validate and aggregate postings (account_id, signed_delta) grouped by currency."""
        by_currency: dict[str, int] = {}
        aggregated: dict[str, int] = {}
        for aid, delta in postings:
            if type(delta) is not int:
                raise ValidationError("Posting delta must be an integer")
            acc = self.registry.get_account(aid)
            by_currency[acc.currency] = by_currency.get(acc.currency, 0) + delta
            aggregated[aid] = aggregated.get(aid, 0) + delta
        for cur, net in by_currency.items():
            if net != 0:
                raise ValidationError(
                    f"Unbalanced postings for currency {cur}: net={net}"
                )
        return aggregated

    def apply_postings(
        self, lsn: int, postings: list[tuple[str, int]]
    ) -> dict[str, int]:
        aggregated = self.validate_postings(postings)
        new_balances: dict[str, int] = {}
        for aid, delta in sorted(aggregated.items()):
            cur_bal = int(self.store.latest(bal_key(aid), 0))
            nxt = cur_bal + delta
            self.store.put(bal_key(aid), lsn, nxt)
            new_balances[aid] = nxt
        return new_balances

    def verify_conservation(self, snapshot_lsn: int | None = None) -> dict[str, int]:
        """Return sum of posted balances per currency (must be 0 for every currency)."""
        totals: dict[str, int] = {}
        for aid, acc in self.registry.accounts.items():
            bal = self.posted_balance(aid, snapshot_lsn)
            totals[acc.currency] = totals.get(acc.currency, 0) + bal
        return totals
