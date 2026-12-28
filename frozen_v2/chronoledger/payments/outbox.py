"""Tenant-local feed of committed payment receipts for pull-based consumers."""

from bisect import bisect_right
from dataclasses import asdict, dataclass

from ..routing import identifier, require_integer
from ..types import ValidationError, WalCorruptionError
from .orders import PaymentOrder


@dataclass(frozen=True)
class Receipt:
    lsn: int
    transaction_id: str
    source: str | None
    destination: str
    currency: str
    amount: int

    @classmethod
    def issue(cls, lsn, transaction_id, order):
        return cls(
            lsn,
            transaction_id,
            order.source,
            order.destination,
            order.currency,
            order.amount,
        )


class ReceiptOutbox:
    """Append-only receipts with independent, caller-owned LSN cursors."""

    def __init__(self):
        self._receipts = []
        self._by_account = {}
        self._by_id = {}

    def append(self, receipt: Receipt):
        if self._receipts and self._receipts[-1].lsn >= receipt.lsn:
            raise WalCorruptionError("Out-of-order payment receipt")
        if receipt.transaction_id in self._by_id:
            raise WalCorruptionError("Duplicate payment receipt")
        self._receipts.append(receipt)
        self._by_id[receipt.transaction_id] = receipt
        for account in (receipt.source, receipt.destination):
            if account is not None:
                self._by_account.setdefault(account, []).append(receipt)

    def publish(self, record, tx_id, registry):
        if record.op != "POSTINGS" or "kind" not in record.payload:
            return
        order = PaymentOrder.from_instruction(record.payload, registry)
        self.append(Receipt.issue(record.lsn, tx_id, order))

    def get(self, transaction_id):
        identifier(transaction_id, "transaction_id")
        if transaction_id not in self._by_id:
            raise ValidationError("Unknown receipt")
        return asdict(self._by_id[transaction_id])

    def page(self, after=0, *, account=None, limit=100, through=None):
        require_integer(after, "cursor")
        require_integer(limit, "limit", 1)
        if account is None:
            records = self._receipts
        else:
            identifier(account, "account")
            records = self._by_account.get(account, [])
        start = bisect_right(records, after, key=lambda item: item.lsn)
        end = len(records)
        if through is not None:
            require_integer(through, "through")
            end = bisect_right(records, through, key=lambda item: item.lsn)
        items = records[start : min(start + limit, end)]
        return {
            "items": [asdict(item) for item in items],
            "cursor": items[-1].lsn if items else after,
            "has_more": start + len(items) < end,
        }

    def dump(self):
        return [asdict(item) for item in self._receipts]

    @classmethod
    def restore(cls, data, base_lsn, registry):
        outbox = cls()
        for row in data:
            receipt = Receipt(**row)
            require_integer(receipt.lsn, "receipt LSN", 1)
            if receipt.lsn > base_lsn:
                raise WalCorruptionError("Receipt ahead of checkpoint")
            order = PaymentOrder(
                receipt.source, receipt.destination, receipt.amount, receipt.currency
            )
            order.validate(registry)
            outbox.append(receipt)
        return outbox
