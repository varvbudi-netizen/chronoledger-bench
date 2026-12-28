"""Validate transaction-local writes against the read view at commit time."""

from __future__ import annotations

from collections import defaultdict

from ..payments.orders import PaymentOrder, customer_account
from ..types import SerializationError, ValidationError


class WriteSet:
    """Reconstruct write and predicate sets from staged operations.

    Commit validates these sets before entering the serialization graph. This
    also prevents an accidentally mutated batch from bypassing dependency checks.
    """

    def __init__(self, book, tx):
        self.book = book
        self.tx = tx
        self.accounts = set()
        self.groups = set()
        self.debit_accounts = set()
        self.predicates = set()
        self.posted = defaultdict(int)
        self.reserved = defaultdict(int)

    def _touch(self, aid, *, debit):
        account = self.book.registry.get_account(aid)
        if self.book.account_created.get(aid, 0) > self.tx.snapshot_lsn:
            raise SerializationError("Account not visible at transaction start")
        self.accounts.add(aid)
        if account.group_id:
            self.groups.add(account.group_id)
        if debit:
            self.debit_accounts.add(aid)
            if account.group_id:
                self.predicates.add(account.group_id)

    def _transfer(self, payload):
        postings = payload.get("postings")
        if not isinstance(postings, list) or len(postings) != 2:
            raise ValidationError("Invalid transfer legs")
        (src, debit), (dst, credit) = postings
        if type(debit) is not int or type(credit) is not int or debit != -credit:
            raise ValidationError("Mismatched transfer amounts")
        currency = self.book.registry.get_account(src).currency
        PaymentOrder(src, dst, credit, currency).validate(self.book.registry)
        self._touch(src, debit=True)
        self._touch(dst, debit=False)
        self.posted[src] += debit
        self.posted[dst] += credit

    def _hold(self, payload):
        account = customer_account(payload["account_id"])
        self._touch(account, debit=True)
        self.reserved[account] += payload["amount"]

    def verify(self):
        tx = self.tx
        for operation, payload in tx.operations:
            if operation == "POSTINGS":
                self._transfer(payload)
            elif operation == "PLACE_HOLD":
                self._hold(payload)
            else:
                raise ValidationError(f"Unknown transaction command {operation}")
        if (
            self.posted != tx.staged_posted_delta
            or self.reserved != tx.staged_hold_delta
        ):
            raise SerializationError("Staged deltas disagree with transaction")
        if self.accounts != tx.write_accounts or self.groups != tx.write_groups:
            raise SerializationError("Transaction write set changed")
        if (
            not self.debit_accounts <= tx.read_accounts
            or not self.predicates <= tx.read_groups
        ):
            raise SerializationError("Missing debit predicate reads")
