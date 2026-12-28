"""Historical hold state. Each transition publishes a detached immutable version."""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import asdict, dataclass

from ..routing import identifier, require_integer
from ..types import SnapshotTooOldError, ValidationError, WalCorruptionError


@dataclass(frozen=True)
class HoldVersion:
    lsn: int
    status: str
    remaining_amount: int

    @classmethod
    def read(cls, lsn, hold):
        return cls(lsn, hold.status, hold.remaining_amount)


class ReservationHistory:
    def __init__(self):
        self._versions = {}
        self._accounts = {}
        self.horizon = 0

    def record(self, lsn, hold):
        chain = self._versions.get(hold.hold_id)
        if chain is None:
            chain = []
            self._versions[hold.hold_id] = chain
            self._accounts.setdefault(hold.account_id, set()).add(hold.hold_id)
        value = HoldVersion.read(lsn, hold)
        if chain and chain[-1].lsn >= lsn:
            raise WalCorruptionError("Hold versions out of order")
        chain.append(value)

    def publish(self, record, holds):
        payload = record.payload
        changed = set()
        if record.op in ("PLACE_HOLD", "RELEASE_HOLD", "CAPTURE_HOLD"):
            changed.add(payload["hold_id"])
        elif record.op == "HOLD_EXPIRE":
            changed.update(payload["expired_holds"])
        elif record.op == "TX_BUNDLE":
            for op, sub in payload["ops"]:
                if op == "PLACE_HOLD":
                    changed.add(sub["hold_id"])
        for hid in changed:
            self.record(record.lsn, holds.holds[hid])

    def check_lsn(self, lsn):
        require_integer(lsn, "snapshot LSN")
        if lsn < self.horizon:
            raise SnapshotTooOldError(f"Reservations retained from {self.horizon}")

    def version(self, hold_id, lsn):
        identifier(hold_id, "hold_id")
        self.check_lsn(lsn)
        chain = self._versions.get(hold_id, ())
        index = bisect_right(chain, lsn, key=lambda v: v.lsn)
        return chain[index - 1] if index else None

    def read(self, hold_id, lsn, holds):
        version = self.version(hold_id, lsn)
        if version is None:
            raise ValidationError(f"Unknown hold {hold_id} at {lsn}")
        fields = asdict(holds.holds[hold_id])
        fields.update(status=version.status, remaining_amount=version.remaining_amount)
        return fields

    def active(self, lsn, holds, account=None):
        self.check_lsn(lsn)
        if account is not None:
            keys = self._accounts.get(account, ())
        else:
            keys = self._versions.keys()
        result = {}
        for hid in sorted(keys):
            version = self.version(hid, lsn)
            if version and version.status == "ACTIVE":
                result[hid] = self.read(hid, lsn, holds)
        return result

    def trim_below(self, horizon):
        if horizon <= self.horizon:
            return 0
        self.horizon = horizon
        removed = 0
        for chain in self._versions.values():
            anchor = bisect_right(chain, horizon, key=lambda v: v.lsn) - 1
            if anchor > 0:
                del chain[:anchor]
                removed += anchor
        return removed

    def dump(self):
        return {
            hid: [asdict(value) for value in chain]
            for hid, chain in self._versions.items()
        }

    @classmethod
    def restore(cls, data, holds, base_lsn, horizon):
        result = cls()
        result.horizon = horizon
        if data is None:
            for hold in holds.holds.values():
                result.record(base_lsn, hold)
            return result
        if set(data) != set(holds.holds):
            raise WalCorruptionError("Checkpoint hold index mismatch")
        for hid, rows in data.items():
            hold = holds.holds[hid]
            result._accounts.setdefault(hold.account_id, set()).add(hid)
            versions = []
            for row in rows:
                current = HoldVersion(**row)
                if versions and versions[-1].lsn >= current.lsn:
                    raise WalCorruptionError("Non-monotone reservation history")
                if current.lsn > base_lsn or current.remaining_amount < 0:
                    raise WalCorruptionError("Invalid reservation version")
                if (
                    versions
                    and current.remaining_amount > versions[-1].remaining_amount
                ):
                    raise WalCorruptionError("Reservation amount increased")
                versions.append(current)
            if not versions or versions[-1] != HoldVersion.read(versions[-1].lsn, hold):
                raise WalCorruptionError(
                    "Latest reservation version disagrees with ledger"
                )
            result._versions[hid] = versions
        return result
