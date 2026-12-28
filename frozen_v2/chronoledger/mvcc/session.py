"""Scoped transactions and consistent multi-key reads on a pinned snapshot."""

from contextlib import contextmanager

from ..types import ValidationError
from .ssi import Transaction


@contextmanager
def transaction(node, *, epoch=None, idem_key=None):
    tx = node.begin_tx(epoch=epoch)
    try:
        yield tx
    except BaseException:
        if tx.status == "ACTIVE":
            node.abort_tx(tx)
        raise
    else:
        if tx.status == "ACTIVE":
            node.commit_tx(tx, idem_key=idem_key)


class SnapshotReader:
    def __init__(self, tx: Transaction):
        self.tx = tx

    def accounts(self, account_ids):
        tx = self.tx
        tx.require_active()
        result = {}
        for account in account_ids:
            if account in result:
                raise ValidationError("Duplicate account in snapshot read")
            posted = tx.get_balance(account)
            available = tx.get_available(account)
            result[account] = {
                "posted": posted,
                "available": available,
                "held": posted - available,
            }
        return result

    def group(self, group_id):
        tx = self.tx
        node = tx._node
        with node._lock:
            available = tx.get_group_available(group_id)
            members = sorted(node.registry.group_members[group_id])
            visible = [
                aid
                for aid in members
                if node.account_created.get(aid, 0) <= tx.snapshot_lsn
            ]
            return {
                "available": available,
                "members": self.accounts(visible),
                "snapshot_lsn": tx.snapshot_lsn,
            }

    def hold(self, hold_id):
        tx = self.tx
        node = tx._node
        with node._lock:
            tx.require_active()
            for op, p in tx.operations:
                if op == "PLACE_HOLD" and p["hold_id"] == hold_id:
                    return {
                        "hold_id": hold_id,
                        "account_id": p["account_id"],
                        "currency": p["currency"],
                        "original_amount": p["amount"],
                        "remaining_amount": p["amount"],
                        "status": "ACTIVE",
                        "created_tick": p["created_tick"],
                        "expires_tick": p["created_tick"] + p["ttl_ticks"],
                    }
            value = node.reservations.read(hold_id, tx.snapshot_lsn, node.holds)
            tx.read_accounts.add(value["account_id"])
            return value
