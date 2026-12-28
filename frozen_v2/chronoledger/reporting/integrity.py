"""Check journal projections against independent ledger and payment state."""

from collections import defaultdict

from ..types import WalCorruptionError
from .journal import transaction_id


def validate_ledger_entries(book):
    journal = book.journal
    accounts = book.registry.accounts
    movements = defaultdict(int)
    payments = {}
    last_period = None
    last_lsn = 0
    for entry in journal.entries:
        position = entry["lsn"]
        if type(position) is not int or not last_lsn < position <= book.current_lsn:
            raise WalCorruptionError("Invalid journal LSN")
        last_lsn = position
        if entry["transaction_id"] != transaction_id(book.tenant, position):
            raise WalCorruptionError("Incorrect transaction identity")
        period = entry["period"]
        if not isinstance(period, str) or period > journal.period:
            raise WalCorruptionError("Journal entry outside book period")
        if last_period is not None and period < last_period:
            raise WalCorruptionError("Backdated journal entry")
        last_period = period
        by_currency = defaultdict(int)
        for leg in entry["postings"]:
            account = leg["account"]
            if account not in accounts:
                raise WalCorruptionError("Unknown journal account")
            currency = accounts[account].currency
            if leg["currency"] != currency or type(leg["delta"]) is not int:
                raise WalCorruptionError("Invalid journal denomination")
            by_currency[currency] += leg["delta"]
            if period == journal.period:
                movements[account] += leg["delta"]
        if any(by_currency.values()):
            raise WalCorruptionError("Unbalanced journal transaction")
        if entry["type"] in ("DEPOSIT", "TRANSFER"):
            payments[entry["transaction_id"]] = entry

    for account, opening in journal.opening.items():
        if account not in accounts or type(opening) is not int:
            raise WalCorruptionError("Invalid opening balance")
    for account in accounts:
        expected = journal.opening.get(account, 0) + movements[account]
        if expected != book.posted_balance(account):
            raise WalCorruptionError(f"Unreconciled account {account}")

    for receipt in book.receipts.dump():
        entry = payments.pop(receipt["transaction_id"], None)
        if entry is None or entry["lsn"] != receipt["lsn"]:
            raise WalCorruptionError("Receipt does not reference a payment")
        if len(entry["postings"]) != 2:
            raise WalCorruptionError("Malformed payment entry")
        debit, credit = entry["postings"]
        if (
            credit["account"] != receipt["destination"]
            or credit["delta"] != receipt["amount"]
        ):
            raise WalCorruptionError("Receipt credit mismatch")
        if credit["currency"] != receipt["currency"]:
            raise WalCorruptionError("Receipt denomination mismatch")
        if entry["type"] == "TRANSFER" and debit["account"] != receipt["source"]:
            raise WalCorruptionError("Receipt funding mismatch")
    if payments:
        raise WalCorruptionError("Missing payment receipt")


def validate_reservations(book):
    open_holds = book.reservations.active(book.current_lsn, book.holds)
    expected = defaultdict(int)
    for hid, hold in book.holds.holds.items():
        if hold.status == "ACTIVE":
            if hid not in open_holds:
                raise WalCorruptionError("Missing active reservation")
            expected[hold.account_id] += hold.remaining_amount
        elif hid in open_holds:
            raise WalCorruptionError("Reservation index includes a closed hold")
    for account in book.registry.accounts:
        if expected[account] != book.store.latest(f"held:{account}", 0):
            raise WalCorruptionError("Reserved amount differs from active holds")


def validate_receipt_keys(book):
    for key, value in book._idempotency.items():
        if not isinstance(key, str) or not key:
            raise WalCorruptionError("Invalid idempotency key")
        if value["lsn"] > book.current_lsn:
            raise WalCorruptionError("Idempotency key ahead of journal")
        details = value.get("details", {})
        if "transaction_id" in details:
            expected = transaction_id(book.tenant, value["lsn"])
            if details["transaction_id"] != expected:
                raise WalCorruptionError("Idempotency receipt transaction mismatch")
        fingerprint = value.get("fingerprint")
        if fingerprint is not None:
            if not isinstance(fingerprint, str) or len(fingerprint) != 64:
                raise WalCorruptionError("Invalid idempotency fingerprint")
            if any(ch not in "0123456789abcdef" for ch in fingerprint):
                raise WalCorruptionError("Malformed idempotency fingerprint")


def validate_projections(book):
    try:
        validate_ledger_entries(book)
        validate_reservations(book)
        validate_receipt_keys(book)
    except (TypeError, KeyError, AttributeError, ValueError) as exc:
        raise WalCorruptionError("Malformed ledger projection") from exc
