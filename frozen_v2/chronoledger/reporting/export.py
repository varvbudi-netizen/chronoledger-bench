"""Stable, bounded reads of the tenant journal across multiple client requests."""

from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from copy import deepcopy
from dataclasses import asdict, dataclass

from ..compat.formats import digest
from ..routing import identifier, require_integer
from ..types import ValidationError, WalCorruptionError


@dataclass(frozen=True)
class JournalCursor:
    tenant: str
    after: int
    through: int
    account: str | None = None
    currency: str | None = None

    def __post_init__(self):
        identifier(self.tenant, "tenant")
        require_integer(self.after, "after")
        require_integer(self.through, "through", self.after)
        if self.account is not None:
            identifier(self.account, "account")
        if self.currency is not None:
            identifier(self.currency, "currency")

    def encode(self):
        fields = asdict(self)
        return {**fields, "checksum": digest(fields)}

    @classmethod
    def decode(cls, value):
        if not isinstance(value, dict):
            raise ValidationError("Expected journal cursor")
        fields = dict(value)
        checksum = fields.pop("checksum", None)
        if checksum != digest(fields):
            raise ValidationError("Cursor checksum mismatch")
        try:
            return cls(**fields)
        except TypeError as exc:
            raise ValidationError("Invalid cursor fields") from exc


class JournalExport:
    def __init__(self, service, tenant):
        self.service = service
        self.tenant = tenant
        self.partition = service.partition_for(tenant)

    def start(self, *, account=None, currency=None, after=0, committed_only=True):
        def open_cursor(node):
            end = node.control.committed if committed_only else node.current_lsn
            book = node.book_for(self.tenant)
            if account is not None:
                acc = book.registry.get_account(account)
                if currency is not None and acc.currency != currency:
                    raise ValidationError("Account currency mismatch")
            return JournalCursor(self.tenant, after, end, account, currency).encode()

        return self.service._call(self.partition, open_cursor)

    def page(self, token, *, limit=100):
        cursor = JournalCursor.decode(token)
        if cursor.tenant != self.tenant:
            raise ValidationError("Cursor belongs to a different tenant")
        require_integer(limit, "limit", 1)

        def read(book):
            if cursor.through > book.current_lsn:
                raise ValidationError("Replica behind read boundary")
            entries = book.journal.entries
            if cursor.account is not None:
                entries = book.journal.by_account.get(cursor.account, ())
            start = bisect_right(entries, cursor.after, key=lambda entry: entry["lsn"])
            end = bisect_right(entries, cursor.through, key=lambda entry: entry["lsn"])
            items = []
            position = start
            while position < end and len(items) < limit:
                entry = entries[position]
                position += 1
                if cursor.currency is not None:
                    currencies = {leg["currency"] for leg in entry["postings"]}
                    if (
                        entry.get("currency") != cursor.currency
                        and cursor.currency not in currencies
                    ):
                        continue
                items.append(deepcopy(entry))
            next_page = None
            if position < end:
                next_page = JournalCursor(
                    self.tenant,
                    items[-1]["lsn"],
                    cursor.through,
                    cursor.account,
                    cursor.currency,
                ).encode()
            return {
                "through": cursor.through,
                "entries": items,
                "next": next_page,
                "digest": digest(items),
            }

        return self.service._read(self.tenant, read)

    def iter_entries(self, token, *, page_size=100):
        while token is not None:
            page = self.page(token, limit=page_size)
            yield from page["entries"]
            token = page["next"]

    def totals(self, token):
        totals = defaultdict(int)
        counts = defaultdict(int)
        for entry in self.iter_entries(token):
            counts[entry["type"]] += 1
            by_currency = defaultdict(int)
            for leg in entry["postings"]:
                by_currency[leg["currency"]] += leg["delta"]
                totals[leg["account"]] += leg["delta"]
            if any(by_currency.values()):
                raise WalCorruptionError("Unbalanced journal transaction")
        return {"counts": dict(counts), "movements": dict(totals)}
