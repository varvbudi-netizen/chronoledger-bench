"""Synchronous tenant facade over independent FIFO partition workers."""

from __future__ import annotations

from dataclasses import asdict
from typing import Any

from .repl.bundle import Bundle
from .repl.control import check_role
from .routing import RoutingTable, identifier, require_integer
from .runtime import PartitionRuntime
from .runtime.replica import Replica
from .types import CommitResult, FeatureNotActiveError, FxRate, ValidationError
from .vfs import PartitionedVFS


class ChronoService:
    SOFTWARE_VERSION = 2

    def __init__(
        self,
        node_id: str,
        vfs: PartitionedVFS,
        *,
        partitions: dict[str, str],
        bank_rail: Any | None = None,
        retention_lsn_window: int = 1000,
        epoch: int = 1,
        role: str = "LEADER",
        quorum_size: int = 1,
    ) -> None:
        self.node_id = identifier(node_id, "node_id")
        self.vfs = vfs
        self.routes = RoutingTable(partitions)
        self.bank_rail = bank_rail
        self.quorum_size = require_integer(quorum_size, "quorum_size", 1)
        self._role = check_role(role)
        self._epoch = require_integer(epoch, "epoch", 1)
        self.retention_lsn_window = require_integer(retention_lsn_window, "retention")
        self.runtime = PartitionRuntime(vfs, node_id, factory=self._create_replica)

    def _create_replica(self, partition_id, volume):
        return Replica(
            volume,
            partition_id=partition_id,
            node_id=self.node_id,
            tenants=self.routes.tenants[partition_id],
            role=self._role,
            epoch=self._epoch,
            quorum_size=self.quorum_size,
            retention_lsn_window=self.retention_lsn_window,
        )

    @property
    def software_version(self) -> int:
        return self.SOFTWARE_VERSION

    def partition_for(self, tenant: str) -> str:
        return self.routes.partition_for(tenant)

    def _call(self, partition_id, request):
        self.routes.partition(partition_id)
        return self.runtime.submit(partition_id, request).result()

    def _read(self, tenant, query):
        return self._call(
            self.partition_for(tenant), lambda n: query(n.book_for(tenant))
        )

    def _write(self, tenant, method, *args, **kwargs):
        def execute(node):
            node.control.require_leader()
            book = node.book_for(tenant)
            result = getattr(book, method)(*args, **kwargs)
            if isinstance(result, CommitResult):
                response = asdict(result)
                if "transaction_id" in result.details:
                    response["transaction_id"] = result.details["transaction_id"]
                return response
            return result

        return self._call(self.partition_for(tenant), execute)

    def format_floor(self, partition_id: str) -> int:
        return self._call(partition_id, lambda n: n.format_floor)

    def current_lsn(self, partition_id: str) -> int:
        return self._call(partition_id, lambda n: n.current_lsn)

    def committed_lsn(self, partition_id: str) -> int:
        return self._call(partition_id, lambda n: n.control.committed)

    def epoch(self, partition_id: str) -> int:
        return self._call(partition_id, lambda n: n.epoch)

    def role(self, partition_id: str) -> str:
        return self._call(partition_id, lambda n: n.control.role)

    def set_role(
        self, partition_id: str, role: str, *, epoch: int | None = None
    ) -> dict:
        return self._call(partition_id, lambda n: n.control.set_role(role, epoch))

    def promote_leader(
        self, partition_id: str, new_epoch: int, *, required_committed_lsn: int = 0
    ) -> dict:
        return self._call(
            partition_id, lambda n: n.control.promote(new_epoch, required_committed_lsn)
        )

    def export_replication(self, partition_id: str, from_lsn: int) -> dict:
        return self._call(
            partition_id, lambda n: Bundle.export(n.control, from_lsn).encode()
        )

    def apply_replication(self, partition_id: str, bundle: dict) -> dict:
        return self._call(
            partition_id, lambda n: Bundle.decode(bundle, n).apply(n.control)
        )

    def ack_quorum(self, partition_id: str, replica_lsns: dict[str, int]) -> int:
        return self._call(partition_id, lambda n: n.control.acknowledge(replica_lsns))

    def activate_v3(
        self,
        *,
        peer_versions: dict[str, int],
        peer_lsns: dict[str, dict[str, int]] | None = None,
        partition_id: str | None = None,
    ) -> dict:
        raise FeatureNotActiveError("Format activation is unavailable")

    def recover(self, partition_id: str | None = None) -> dict:
        futures = {
            p: self.runtime.submit(p, lambda node: node.recover())
            for p in self.routes.select(partition_id)
        }
        return {p: f.result() for p, f in futures.items()}

    def compact(self, tenant_or_partition: str) -> int:
        return self._call(
            self.routes.resolve(tenant_or_partition), lambda n: n.compact()
        )

    def run_gc(self, tenant_or_partition: str) -> int:
        return self._call(
            self.routes.resolve(tenant_or_partition), lambda n: n.run_gc()
        )

    def shutdown(self, partition_id: str | None = None) -> None:
        if partition_id is not None:
            self.routes.partition(partition_id)
        self.runtime.shutdown(partition_id)

    def create_group(self, tenant, group_id, currency, credit_limit=0) -> dict:
        return self._write(tenant, "create_group", group_id, currency, credit_limit)

    def create_account(
        self, tenant, account_id, currency, *, group_id=None, credit_limit=0
    ) -> dict:
        return self._write(
            tenant,
            "create_account",
            account_id,
            currency,
            group_id=group_id,
            credit_limit=credit_limit,
        )

    def deposit(self, tenant, account_id, currency, amount, *, idem_key=None) -> dict:
        return self._write(
            tenant, "deposit", account_id, currency, amount, idem_key=idem_key
        )

    def transfer(
        self, tenant, src, dst, currency, amount, *, dst_tenant=None, idem_key=None
    ) -> dict:
        self.routes.check_destination(tenant, dst_tenant)
        return self._write(
            tenant, "transfer", src, dst, currency, amount, idem_key=idem_key
        )

    def place_hold(
        self, tenant, hold_id, account_id, currency, amount, ttl_ticks, *, idem_key=None
    ) -> dict:
        return self._write(
            tenant,
            "place_hold",
            hold_id,
            account_id,
            currency,
            amount,
            ttl_ticks,
            idem_key=idem_key,
        )

    def capture_hold(
        self,
        tenant,
        hold_id,
        capture_id,
        merchant_account,
        amount,
        *,
        fx_rate=None,
        target_currency=None,
        fee_bps=0,
        fee_account=None,
        dust_account=None,
        idem_key=None,
    ) -> dict:
        if isinstance(fx_rate, dict):
            if set(fx_rate) != {"num", "den"}:
                raise ValidationError("Expected FX numerator and denominator")
            fx_rate = FxRate(**fx_rate)
        elif isinstance(fx_rate, (list, tuple)) and len(fx_rate) == 2:
            fx_rate = FxRate(*fx_rate)
        return self._write(
            tenant,
            "capture_hold",
            hold_id,
            capture_id,
            merchant_account,
            amount,
            fx_rate=fx_rate,
            target_currency=target_currency,
            fee_bps=fee_bps,
            fee_account=fee_account,
            dust_account=dust_account,
            idem_key=idem_key,
        )

    def partial_refund(
        self, tenant, capture_id, refund_id, amount, *, idem_key=None
    ) -> dict:
        return self._write(
            tenant, "partial_refund", capture_id, refund_id, amount, idem_key=idem_key
        )

    def release_hold(self, tenant, hold_id, *, idem_key=None) -> dict:
        return self._write(tenant, "release_hold", hold_id, idem_key=idem_key)

    def advance_tick(self, tenant, delta=1) -> list[str]:
        return self._write(tenant, "advance_tick", delta)

    def posted_balance(self, tenant, account_id) -> int:
        return self._read(tenant, lambda b: b.posted_balance(account_id))

    def available_balance(self, tenant, account_id) -> int:
        return self._read(tenant, lambda b: b.available_balance(account_id))

    def balance_at(self, tenant, account_id, lsn) -> int:
        return self._read(tenant, lambda b: b.balance_at(account_id, lsn))

    def group_exposure(self, tenant, group_id, lsn=None) -> int:
        return self._read(tenant, lambda b: b.group_exposure(group_id, lsn))

    def verify_conservation(self, tenant, lsn=None) -> dict[str, int]:
        return self._read(tenant, lambda b: b.verify_conservation(lsn))

    def state_digest(self, tenant) -> str:
        return self._read(tenant, lambda b: b.state_digest())

    def open_period(self, tenant) -> str:
        return self._read(tenant, lambda b: b.journal.period)

    def request_payout(
        self, tenant: str, account: str, amount: int, currency: str, idem_key: str
    ) -> dict:
        raise FeatureNotActiveError("Payouts unavailable")

    def get_payout(self, tenant: str, payout_id: str) -> dict:
        raise FeatureNotActiveError("Payouts unavailable")

    def dispatch_pending(self, tenant: str) -> list[dict]:
        raise FeatureNotActiveError("Payouts unavailable")

    def reconcile(self, tenant: str) -> list[dict]:
        raise FeatureNotActiveError("Payouts unavailable")

    def close_period(self, tenant: str, period: str) -> str:
        raise FeatureNotActiveError("Period close unavailable")

    def statement(self, tenant: str, token: str) -> dict:
        raise FeatureNotActiveError("Period close unavailable")

    def post_adjustment(
        self, tenant: str, original_id: str, delta: int, reason: str, idem_key: str
    ) -> dict:
        raise FeatureNotActiveError("Period close unavailable")
