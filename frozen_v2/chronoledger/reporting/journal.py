"""Durable journal of financial events, indexed independently of MVCC retention."""

from bisect import bisect_right
from copy import deepcopy

from ..compat.formats import digest
from ..routing import identifier, require_integer
from ..types import ValidationError, WalCorruptionError


def transaction_id(tenant, lsn):
    return "tx_" + digest([tenant, lsn])


def event_lines(record):
    if record.op == "TX_BUNDLE":
        for op, payload in record.payload["ops"]:
            if op == "POSTINGS":
                yield from payload["postings"]
    else:
        yield from record.payload.get("postings", ())


class Journal:
    def __init__(self, tenant):
        self.tenant = tenant
        self.period = "2026-01"
        self.opening = {}
        self.entries = []
        self.by_id = {}
        self.by_account = {}

    def record(self, rec, registry):
        tx_id = transaction_id(self.tenant, rec.lsn)
        if rec.op in ("CREATE_ACCOUNT", "CREATE_GROUP"):
            return tx_id
        p = rec.payload
        entry = {
            "transaction_id": tx_id,
            "lsn": rec.lsn,
            "period": self.period,
            "type": p.get("kind", rec.op),
            "postings": [
                {
                    "account": aid,
                    "currency": registry.get_account(aid).currency,
                    "delta": amount,
                }
                for aid, amount in event_lines(rec)
            ],
        }
        for name in (
            "hold_id",
            "refund_id",
            "capture_id",
            "original_id",
            "expired_holds",
        ):
            if name in p:
                entry[name] = deepcopy(p[name])
        if rec.op == "CAPTURE_HOLD":
            entry["capture_id"] = p["capture"]["capture_id"]
        if rec.op == "PARTIAL_REFUND":
            entry["original_id"] = p["capture_id"]
        if rec.op == "PLACE_HOLD":
            entry.update(
                account=p["account_id"], amount=p["amount"], currency=p["currency"]
            )
        if rec.op == "TX_BUNDLE":
            instructions = []
            for kind, item in p["ops"]:
                if kind == "POSTINGS" and "reference" in item:
                    (src, _), (dst, amount) = item["postings"]
                    instructions.append(
                        {
                            "reference": item["reference"],
                            "source": src,
                            "destination": dst,
                            "amount": amount,
                            "currency": registry.get_account(src).currency,
                        }
                    )
            if instructions:
                entry["instructions"] = instructions
        self.append(entry)
        return tx_id

    def append(self, entry):
        tx_id = entry["transaction_id"]
        if self.entries and self.entries[-1]["lsn"] >= entry["lsn"]:
            raise WalCorruptionError("Out-of-order journal entry")
        if tx_id in self.by_id:
            raise WalCorruptionError("Duplicate transaction ID")
        self.by_id[tx_id] = entry
        self.entries.append(entry)
        accounts = {line["account"] for line in entry["postings"]}
        if "account" in entry:
            accounts.add(entry["account"])
        for account in accounts:
            self.by_account.setdefault(account, []).append(entry)

    def find(self, transaction_id):
        identifier(transaction_id, "transaction_id")
        if transaction_id not in self.by_id:
            raise ValidationError("Unknown transaction")
        return deepcopy(self.by_id[transaction_id])

    def between(self, after, through, *, account=None):
        require_integer(after, "after")
        require_integer(through, "through", after)
        if account is None:
            entries = self.entries
        else:
            identifier(account, "account")
            entries = self.by_account.get(account, [])
        left = bisect_right(entries, after, key=lambda e: e["lsn"])
        right = bisect_right(entries, through, key=lambda e: e["lsn"])
        return deepcopy(entries[left:right])

    def dump(self):
        return {
            "period": self.period,
            "entries": self.entries,
            "opening": self.opening,
        }

    @classmethod
    def restore(cls, tenant, data, base_lsn):
        journal = cls(tenant)
        journal.period = data["period"]
        journal.opening = data["opening"]
        for entry in data["entries"]:
            lsn = entry["lsn"]
            if lsn > base_lsn or entry["transaction_id"] != transaction_id(tenant, lsn):
                raise WalCorruptionError("Journal identity mismatch")
            journal.append(entry)
        return journal
