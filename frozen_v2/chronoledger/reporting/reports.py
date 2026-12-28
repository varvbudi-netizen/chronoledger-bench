"""Consistent read projections. Call inside the partition worker."""

from collections import defaultdict

from ..compat.formats import digest
from ..routing import require_integer
from ..types import ValidationError, WalCorruptionError
from .integrity import validate_projections


class Reports:
    def __init__(self, book):
        self.book = book

    def _boundary(self, lsn):
        if lsn is None:
            return self.book.current_lsn
        require_integer(lsn, "lsn")
        if lsn > self.book.current_lsn:
            raise ValidationError("Future report boundary")
        return lsn

    def trial_balance(self, lsn=None):
        at = self._boundary(lsn)
        ledger = self.book.ledger
        rows = {}
        totals = defaultdict(int)
        for aid, account in sorted(self.book.registry.accounts.items()):
            posted = self.book.balance_at(aid, at)
            available = ledger.available_balance(aid, at)
            totals[account.currency] += posted
            rows[aid] = {
                "currency": account.currency,
                "group": account.group_id,
                "posted": posted,
                "available": available,
                "reserved": posted - available,
                "credit_limit": account.credit_limit,
            }
        return {"lsn": at, "accounts": rows, "totals": dict(totals)}

    def activity(self, account, after=0, through=None):
        registry = self.book.registry
        currency = registry.get_account(account).currency
        through = self._boundary(through)
        entries = self.book.journal.between(after, through, account=account)
        opening = self.book.balance_at(account, after)
        closing = self.book.balance_at(account, through)
        debits = credits = 0
        for entry in entries:
            for leg in entry["postings"]:
                if leg["account"] != account:
                    continue
                if leg["delta"] < 0:
                    debits -= leg["delta"]
                else:
                    credits += leg["delta"]
        if opening + credits - debits != closing:
            raise WalCorruptionError("Account journal does not reconcile")
        return {
            "account": account,
            "currency": currency,
            "opening": opening,
            "closing": closing,
            "debits": debits,
            "credits": credits,
            "entries": entries,
        }

    def audit(self):
        validate_projections(self.book)
        trial = self.trial_balance()
        if any(trial["totals"].values()):
            raise WalCorruptionError("Unbalanced trial balance")
        group_totals = defaultdict(int)
        for aid, row in trial["accounts"].items():
            if row["available"] < -row["credit_limit"]:
                raise WalCorruptionError(f"Exceeded credit on {aid}")
            if row["posted"] != self.book.posted_balance(aid):
                raise WalCorruptionError(f"Index mismatch on {aid}")
            if row["group"]:
                group_totals[row["group"]] += row["available"]
        for gid, group in self.book.registry.groups.items():
            value = group_totals[gid]
            if value != self.book.group_exposure(gid) or value < -group.credit_limit:
                raise WalCorruptionError(f"Invalid exposure for {gid}")
        return {
            "tenant": self.book.tenant,
            "lsn": trial["lsn"],
            "totals": trial["totals"],
            "groups": dict(group_totals),
            "digest": digest(trial),
        }
