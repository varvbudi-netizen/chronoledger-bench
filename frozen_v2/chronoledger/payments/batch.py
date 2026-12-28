"""Tenant-local transfer batches for payroll and internal disbursements."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass

from ..compat.formats import digest
from ..routing import identifier
from ..types import IdempotencyConflictError, ValidationError
from .orders import PaymentOrder


@dataclass(frozen=True)
class Instruction:
    reference: str
    order: PaymentOrder

    def __post_init__(self):
        identifier(self.reference, "payment reference")
        if self.order.source is None:
            raise ValidationError("A batch requires a funding account")

    def as_dict(self):
        return {
            "reference": self.reference,
            "source": self.order.source,
            "destination": self.order.destination,
            "currency": self.order.currency,
            "amount": self.order.amount,
        }


class TransferBatch:
    def __init__(self, tenant, instructions):
        self.tenant = identifier(tenant, "tenant")
        self.instructions = tuple(instructions)
        if not self.instructions:
            raise ValidationError("Empty transfer batch")
        references = set()
        for instruction in self.instructions:
            if instruction.reference in references:
                raise ValidationError("Duplicate instruction reference")
            references.add(instruction.reference)

    @classmethod
    def parse(cls, tenant, items):
        instructions = []
        for item in items:
            if not isinstance(item, dict) or set(item) != {
                "reference",
                "source",
                "destination",
                "currency",
                "amount",
            }:
                raise ValidationError("Invalid payment instruction")
            order = PaymentOrder(
                item["source"], item["destination"], item["amount"], item["currency"]
            )
            instructions.append(Instruction(item["reference"], order))
        return cls(tenant, instructions)

    def summary(self):
        totals = defaultdict(int)
        movements = defaultdict(int)
        for instruction in self.instructions:
            order = instruction.order
            totals[order.currency] += order.amount
            movements[order.source] -= order.amount
            movements[order.destination] += order.amount
        return {
            "count": len(self.instructions),
            "totals": dict(totals),
            "movements": dict(movements),
            "digest": digest(
                [self.tenant, [item.as_dict() for item in self.instructions]]
            ),
        }

    def _stage(self, book):
        tx = book.begin_tx()
        try:
            for instruction in self.instructions:
                order = instruction.order
                tx.post_transfer(
                    order.source, order.destination, order.currency, order.amount
                )
                tx.operations[-1][1]["reference"] = instruction.reference
            return tx
        except BaseException:
            book.abort_tx(tx)
            raise

    def preview(self, service):
        def read(book):
            tx = self._stage(book)
            try:
                result = self.summary()
                result["snapshot_lsn"] = tx.snapshot_lsn
                result["available"] = {
                    key: tx.get_available(key) for key in result["movements"]
                }
                return result
            finally:
                book.abort_tx(tx)

        return service._read(self.tenant, read)

    def post(self, service, idem_key):
        identifier(idem_key, "idem_key")

        def apply(node):
            node.control.require_leader()
            book = node.book_for(self.tenant)
            result = self.summary()
            cached = book._idempotency.get(idem_key)
            if cached:
                tx_id = cached["details"].get("transaction_id")
                entry = book.journal.by_id.get(tx_id, {})
                if entry.get("instructions") != [
                    item.as_dict() for item in self.instructions
                ]:
                    raise IdempotencyConflictError("Batch reference conflict")
                return {
                    **result,
                    "transaction_id": tx_id,
                    "lsn": cached["lsn"],
                    "status": "IDEMPOTENT_REPLAY",
                }
            tx = self._stage(book)
            commit = book.commit_tx(tx, idem_key=idem_key)
            return {
                **result,
                "transaction_id": commit.details["transaction_id"],
                "lsn": commit.lsn,
                "status": commit.status,
            }

        return service._call(service.partition_for(self.tenant), apply)
