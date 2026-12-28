"""Independent reconciliation of posted, held and journal amounts by currency."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import asdict, dataclass

from ..routing import require_integer
from ..types import ValidationError, WalCorruptionError


@dataclass
class Movement:
    opening: int
    closing: int
    credits: int = 0
    debits: int = 0

    def add(self, value):
        if value < 0:
            self.debits -= value
        else:
            self.credits += value

    def reconcile(self):
        if self.opening + self.credits - self.debits != self.closing:
            raise WalCorruptionError("Journal movement disagrees with posted balances")
        return asdict(self)


class Reconciliation:
    def __init__(self, book):
        self.book = book

    def movements(self, after, through=None, *, currency=None):
        end = self.book.reports._boundary(through)
        require_integer(after, "opening LSN")
        if after > end:
            raise ValidationError("Reversed journal range")
        result = {}
        for aid, account in self.book.registry.accounts.items():
            if currency is not None and account.currency != currency:
                continue
            result[aid] = Movement(
                self.book.balance_at(aid, after), self.book.balance_at(aid, end)
            )
        totals = defaultdict(int)
        for entry in self.book.journal.between(after, end):
            for leg in entry["postings"]:
                if currency is not None and leg["currency"] != currency:
                    continue
                totals[leg["currency"]] += leg["delta"]
                result[leg["account"]].add(leg["delta"])
        if any(totals.values()):
            raise WalCorruptionError("Journal totals do not balance")
        return {aid: movement.reconcile() for aid, movement in sorted(result.items())}

    def exposure(self, at=None):
        at = self.book.reports._boundary(at)
        trial = self.book.reports.trial_balance(at)
        result = {}
        for gid, group in self.book.registry.groups.items():
            exposure = self.book.group_exposure(gid, at)
            members = self.book.registry.group_members[gid]
            rows = [trial["accounts"][aid] for aid in members]
            posted = sum(row["posted"] for row in rows)
            held = sum(row["reserved"] for row in rows)
            if exposure != posted - held:
                raise WalCorruptionError("Vault exposure does not reconcile")
            result[gid] = {
                "posted": posted,
                "reserved": held,
                "exposure": exposure,
                "headroom": exposure + group.credit_limit,
                "currency": group.currency,
            }
        return result

    def reservations(self, at=None):
        at = self.book.reports._boundary(at)
        active = self.book.reservations.active(at, self.book.holds)
        by_account = defaultdict(int)
        for hold in active.values():
            by_account[hold["account_id"]] += hold["remaining_amount"]
        for account in self.book.registry.accounts:
            posted = self.book.balance_at(account, at)
            available = self.book.ledger.available_balance(account, at)
            if by_account[account] != posted - available:
                raise WalCorruptionError("Reservation ledger does not reconcile")
        return dict(by_account)

    def captures(self):
        refunded = defaultdict(int)
        for refund in self.book.holds.refunds.values():
            refunded[refund["capture_id"]] += refund["source_amount"]
        result = {}
        for cid, cap in self.book.holds.captures.items():
            if refunded[cid] != cap.refunded_source_amount:
                raise WalCorruptionError("Refund source mismatch")
            remaining = cap.source_amount - refunded[cid]
            outstanding = {}
            for component in ("merchant_net", "fee_amount", "dust_amount"):
                amount = getattr(cap, component)
                reversed_amount = getattr(cap, "refunded_" + component)
                if reversed_amount != amount * refunded[cid] // cap.source_amount:
                    raise WalCorruptionError("Refund allocation mismatch")
                outstanding[component] = amount - reversed_amount
            if (
                sum(outstanding.values())
                != cap.target_gross - cap.refunded_target_gross
            ):
                raise WalCorruptionError("Outstanding FX allocation mismatch")
            result[cid] = {
                "source_currency": cap.source_currency,
                "target_currency": cap.target_currency,
                "remaining": remaining,
                "refunded": refunded[cid],
                "outstanding": outstanding,
            }
        return result

    def verify(self):
        start = self.book.store.min_retained_lsn
        return {
            "lsn": self.book.current_lsn,
            "after": start,
            "movements": self.movements(start),
            "reservations": self.reservations(),
            "exposure": self.exposure(),
            "captures": self.captures(),
        }
