"""Validated payment instructions shared by local posting and client adapters."""

from dataclasses import dataclass
from typing import Any, Protocol

from ..routing import identifier, require_integer
from ..types import ValidationError, treasury_account_id


class BankRailClient(Protocol):
    def submit(
        self, bank_key: str, payload: dict[str, Any], *, epoch: int
    ) -> dict[str, Any]: ...
    def lookup(self, bank_key: str) -> dict[str, Any]: ...


@dataclass(frozen=True)
class BankReply:
    status: str
    bank_ref: str | None

    @classmethod
    def parse(cls, response, *, lookup=False):
        if not isinstance(response, dict):
            raise ValidationError("Expected bank response object")
        statuses = {"SETTLED", "REJECTED"}
        if lookup:
            statuses.add("NOT_FOUND")
        else:
            statuses.update(("TIMEOUT", "CONFLICT", "STALE_EPOCH"))
        status = response.get("status")
        if not isinstance(status, str) or status not in statuses:
            raise ValidationError("Unexpected bank status")
        reference = response.get("bank_ref")
        if reference is not None:
            identifier(reference, "bank_ref")
        return cls(status, reference)


def customer_account(account):
    identifier(account, "account")
    if account.startswith(("__TREASURY__:", "__FX_CLEARING__:")):
        raise ValidationError("Internal account is not a customer payment endpoint")
    return account


@dataclass(frozen=True)
class PaymentOrder:
    """A same-currency payment. A missing source denotes treasury funding."""

    source: str | None
    destination: str
    amount: int
    currency: str

    def __post_init__(self):
        require_integer(self.amount, "amount", 1)
        identifier(self.currency, "currency")
        customer_account(self.destination)
        if self.source is not None:
            customer_account(self.source)
            if self.destination == self.source:
                raise ValidationError("Source and destination accounts must differ")

    def validate(self, registry):
        for account in (self.source, self.destination):
            if account is None:
                continue
            if registry.get_account(account).currency != self.currency:
                raise ValidationError(f"Currency mismatch for {account}")

    def postings(self, registry):
        self.validate(registry)
        source = self.source or treasury_account_id(self.currency)
        return [(source, -self.amount), (self.destination, self.amount)]

    def instruction(self, registry):
        postings = self.postings(registry)
        return {
            "kind": "DEPOSIT" if self.source is None else "TRANSFER",
            "currency": self.currency,
            "postings": postings,
        }

    @classmethod
    def from_instruction(cls, payload, registry):
        lines = payload.get("postings")
        if not isinstance(lines, (list, tuple)) or len(lines) != 2:
            raise ValidationError("Expected one debit and one credit")
        (source, debit), (destination, credit) = lines
        if type(debit) is not int or type(credit) is not int or debit != -credit:
            raise ValidationError("Payment legs must balance")
        currency = payload["currency"]
        if payload["kind"] == "DEPOSIT":
            if source != treasury_account_id(currency):
                raise ValidationError("Deposit not funded by treasury")
            source = None
        elif payload["kind"] != "TRANSFER":
            raise ValidationError("Unknown instruction type")
        order = cls(source, destination, credit, currency)
        order.validate(registry)
        return order
