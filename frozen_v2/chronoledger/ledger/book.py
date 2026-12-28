"""Tenant-local transaction processing, preflight and deterministic replay."""

from __future__ import annotations

from copy import deepcopy
from functools import wraps
from inspect import signature
from typing import Any

from ..compat.formats import digest
from ..compat.history import dump_history, restore_history
from ..index.exposure import ExposureIndex
from ..index.timetravel import TimeTravelIndex
from ..mvcc.gc import run_version_gc
from ..mvcc.pins import Pins
from ..mvcc.reservations import ReservationHistory
from ..mvcc.ssi import SsiManager, Transaction
from ..mvcc.store import VersionedStore
from ..mvcc.workspace import WriteSet
from ..payments import PaymentOrder, ReceiptOutbox, customer_account
from ..payments.settlement import validate_capture, validate_refund
from ..reporting import Journal, Reports
from ..routing import identifier
from ..types import (
    CaptureRecord,
    ChronoError,
    CommitResult,
    FencingError,
    FxRate,
    HoldStateError,
    IdempotencyConflictError,
    InsufficientFundsError,
    ValidationError,
    WalRecord,
    fx_clearing_account_id,
)
from .accounts import AccountRegistry
from .engine import LedgerEngine, bal_key
from .fx import compute_fx_refund, compute_fx_settlement
from .holds import HoldManager


def _locked(method):
    """Serialize a single operation. Normalize default arguments for durable deduplication."""
    spec = signature(method)

    @wraps(method)
    def call(self, *args, **kwargs):
        with self._lock:
            if kwargs.get("idem_key") is None:
                return method(self, *args, **kwargs)
            identifier(kwargs["idem_key"], "idem_key")
            bound = spec.bind(self, *args, **kwargs)
            bound.apply_defaults()
            fields = dict(bound.arguments)
            for name in ("self", "epoch", "idem_key"):
                fields.pop(name, None)
            if "tx" in fields:
                fields["tx"] = fields["tx"].operations
            if isinstance(fields.get("fx_rate"), FxRate):
                fields["fx_rate"] = vars(fields["fx_rate"])
            old = self._fingerprint
            self._fingerprint = digest([method.__name__, fields])
            try:
                return method(self, *args, **kwargs)
            finally:
                self._fingerprint = old

    return call


class LedgerBook:
    def __init__(self, node, tenant):
        self.node = node
        self.tenant = tenant
        self._lock = node._lock
        self.fencing = node.fencing
        self.retention_lsn_window = node.retention_lsn_window
        self.store = VersionedStore()
        self.registry = AccountRegistry()
        self.holds = HoldManager()
        self.ledger = LedgerEngine(self.store, self.registry, self.holds)
        self.ssi = SsiManager()
        self.pins = Pins()
        self.timetravel = TimeTravelIndex()
        self.exposure = ExposureIndex()
        self.tick = 0
        self.tenant_lsn = 0
        self._idempotency = {}
        self._fingerprint = None
        self.journal = Journal(tenant)
        self.account_created = {}
        self.group_created = {}
        self.reservations = ReservationHistory()
        self.reports = Reports(self)
        self.receipts = ReceiptOutbox()

    @property
    def current_lsn(self):
        return self.node.position

    @property
    def epoch(self):
        return self.fencing.max_seen_epoch

    def _check_epoch(self, epoch: int | None) -> int:
        eff = self.epoch if epoch is None else epoch
        if type(eff) is not int or eff < self.epoch:
            raise FencingError("Stale epoch")
        return eff

    def _check_idem(self, idem_key: str | None) -> CommitResult | None:
        if not idem_key:
            return None
        cached = self._idempotency.get(idem_key)
        if cached is None:
            return None
        if cached.get("fingerprint") and cached["fingerprint"] != self._fingerprint:
            raise IdempotencyConflictError(
                "Idempotency key already used for a different request"
            )
        return CommitResult(
            lsn=int(cached["lsn"]),
            epoch=int(cached["epoch"]),
            tick=int(cached["tick"]),
            status="IDEMPOTENT_REPLAY",
            details=deepcopy(cached.get("details") or {}),
        )

    def _save_idem(
        self, idem_key: str | None, res: CommitResult, fingerprint: str | None
    ) -> None:
        if not idem_key:
            return
        self._idempotency[idem_key] = {
            "lsn": res.lsn,
            "epoch": res.epoch,
            "tick": res.tick,
            "details": deepcopy(res.details),
            "fingerprint": fingerprint,
        }

    def _adjust_group_exposures(self, group_deltas: dict[str, int], lsn: int) -> None:
        """O(1) per touched group incremental exposure update at commit LSN."""
        for gid, delta in group_deltas.items():
            cur = self.exposure.exposure_at(gid, None)
            self.exposure.set_group(gid, cur + delta, lsn)

    def _group_deltas_from_postings(
        self, postings: list[tuple[str, int]]
    ) -> dict[str, int]:
        deltas: dict[str, int] = {}
        for aid, delta in postings:
            acc = self.registry.accounts.get(aid)
            if acc and acc.group_id:
                deltas[acc.group_id] = deltas.get(acc.group_id, 0) + delta
        return deltas

    def _apply_record(self, rec: WalRecord) -> dict[str, Any]:
        op = rec.op
        p = rec.payload
        lsn = rec.lsn
        details: dict[str, Any] = {}

        if rec.epoch > self.fencing.max_seen_epoch:
            self.fencing.max_seen_epoch = rec.epoch
        if rec.tick > self.tick:
            self.tick = rec.tick
            self.holds.local_tick = max(self.holds.local_tick, rec.tick)

        if op == "CREATE_GROUP":
            self.registry.create_group(
                p["group_id"], p["currency"], int(p.get("credit_limit", 0))
            )
            self._adjust_group_exposures({p["group_id"]: 0}, lsn)
        elif op == "CREATE_ACCOUNT":
            self.registry.create_account(
                p["account_id"],
                p["currency"],
                group_id=p.get("group_id"),
                credit_limit=int(p.get("credit_limit", 0)),
            )
            cur_bal = self.ledger.posted_balance(p["account_id"])
            self.store.put(bal_key(p["account_id"]), lsn, cur_bal)
            self.timetravel.record(p["account_id"], lsn, cur_bal)
            if p.get("group_id"):
                gid = p["group_id"]
                self.exposure.set_group(gid, self.exposure.exposure_at(gid, None), lsn)
        elif op == "POSTINGS":
            postings = [(str(a), int(d)) for a, d in p["postings"]]
            new_bals = self.ledger.apply_postings(lsn, postings)
            for aid, bal in new_bals.items():
                self.timetravel.record(aid, lsn, bal)
            self._adjust_group_exposures(
                self._group_deltas_from_postings(postings), lsn
            )
            details["balances"] = new_bals
        elif op == "PLACE_HOLD":
            hold = self.holds.place_hold(
                p["hold_id"],
                p["account_id"],
                p["currency"],
                int(p["amount"]),
                int(p.get("created_tick", self.tick)),
                int(p["ttl_ticks"]),
            )
            self.ledger.adjust_held(hold.account_id, lsn, hold.original_amount)
            acc = self.registry.accounts.get(hold.account_id)
            if acc and acc.group_id:
                self._adjust_group_exposures({acc.group_id: -hold.original_amount}, lsn)
            details["hold_id"] = hold.hold_id
        elif op == "CAPTURE_HOLD":
            cap_amt = int(p["amount"])
            hold = self.holds.capture(p["hold_id"], cap_amt)
            self.ledger.adjust_held(hold.account_id, lsn, -cap_amt)
            postings = [(str(a), int(d)) for a, d in p["postings"]]
            new_bals = self.ledger.apply_postings(lsn, postings)
            for aid, bal in new_bals.items():
                self.timetravel.record(aid, lsn, bal)
            cap = CaptureRecord(**p["capture"])
            self.holds.captures[cap.capture_id] = cap
            # Exposure delta: postings debit buyer (-cap_amt), while hold remaining drops by cap_amt (+cap_amt),
            # net effect on buyer's group is 0, while merchant/fee/dust groups gain their posted deltas!
            g_deltas = self._group_deltas_from_postings(postings)
            acc_buyer = self.registry.accounts.get(hold.account_id)
            if acc_buyer and acc_buyer.group_id:
                g_deltas[acc_buyer.group_id] = (
                    g_deltas.get(acc_buyer.group_id, 0) + cap_amt
                )
            self._adjust_group_exposures(g_deltas, lsn)
            details["capture_id"] = cap.capture_id
        elif op == "PARTIAL_REFUND":
            cap_id = str(p["capture_id"])
            ref_id = str(p["refund_id"])
            cap = self.holds.captures.get(cap_id)
            if cap is None:
                raise HoldStateError(f"Unknown capture: {cap_id}")
            if ref_id in self.holds.refunds:
                raise HoldStateError(f"Duplicate refund_id: {ref_id}")
            postings = [(str(a), int(d)) for a, d in p["postings"]]
            new_bals = self.ledger.apply_postings(lsn, postings)
            for aid, bal in new_bals.items():
                self.timetravel.record(aid, lsn, bal)
            cap.refunded_source_amount += int(p["source_amount"])
            cap.refunded_target_gross += int(p["target_gross"])
            cap.refunded_merchant_net += int(p["merchant_net"])
            cap.refunded_fee_amount += int(p["fee_amount"])
            cap.refunded_dust_amount += int(p["dust_amount"])
            self.holds.refunds[ref_id] = {
                "capture_id": cap_id,
                "source_amount": int(p["source_amount"]),
                "target_gross": int(p["target_gross"]),
                "merchant_net": int(p["merchant_net"]),
                "fee_amount": int(p["fee_amount"]),
                "dust_amount": int(p["dust_amount"]),
            }
            self._adjust_group_exposures(
                self._group_deltas_from_postings(postings), lsn
            )
            details["refund_id"] = ref_id
        elif op == "RELEASE_HOLD":
            hold_before = self.holds.holds.get(p["hold_id"])
            released_amt = hold_before.remaining_amount if hold_before else 0
            hold = self.holds.release(p["hold_id"])
            self.ledger.adjust_held(hold.account_id, lsn, -released_amt)
            acc = self.registry.accounts.get(hold.account_id)
            if acc and acc.group_id and released_amt:
                self._adjust_group_exposures({acc.group_id: released_amt}, lsn)
            details["hold_id"] = hold.hold_id
        elif op == "HOLD_EXPIRE":
            new_tick = int(p["new_tick"])
            exp_ids = [str(x) for x in (p.get("expired_holds") or [])]
            g_deltas: dict[str, int] = {}
            for hid in exp_ids:
                h = self.holds.holds.get(hid)
                if h and h.status == "ACTIVE":
                    acc = self.registry.accounts.get(h.account_id)
                    if acc and acc.group_id:
                        g_deltas[acc.group_id] = (
                            g_deltas.get(acc.group_id, 0) + h.remaining_amount
                        )
                    self.ledger.adjust_held(h.account_id, lsn, -h.remaining_amount)
            actually = self.holds.apply_expiry(new_tick, exp_ids)
            self.tick = max(self.tick, new_tick)
            self._adjust_group_exposures(g_deltas, lsn)
            details["expired_holds"] = actually
        elif op == "TX_BUNDLE":
            g_deltas: dict[str, int] = {}
            for sub_op, sub_p in p["ops"]:
                if sub_op == "POSTINGS":
                    postings = [(str(a), int(d)) for a, d in sub_p["postings"]]
                    new_bals = self.ledger.apply_postings(lsn, postings)
                    for aid, bal in new_bals.items():
                        self.timetravel.record(aid, lsn, bal)
                    for gid, d in self._group_deltas_from_postings(postings).items():
                        g_deltas[gid] = g_deltas.get(gid, 0) + d
                elif sub_op == "PLACE_HOLD":
                    hold = self.holds.place_hold(
                        sub_p["hold_id"],
                        sub_p["account_id"],
                        sub_p["currency"],
                        int(sub_p["amount"]),
                        int(sub_p.get("created_tick", self.tick)),
                        int(sub_p["ttl_ticks"]),
                    )
                    self.ledger.adjust_held(hold.account_id, lsn, hold.original_amount)
                    acc = self.registry.accounts.get(hold.account_id)
                    if acc and acc.group_id:
                        g_deltas[acc.group_id] = (
                            g_deltas.get(acc.group_id, 0) - hold.original_amount
                        )
            self._adjust_group_exposures(g_deltas, lsn)
        else:
            raise ValidationError(f"Unknown WAL op: {op}")

        if op == "CREATE_ACCOUNT":
            self.account_created.setdefault(p["account_id"], lsn)
        if op == "CREATE_GROUP":
            self.group_created.setdefault(p["group_id"], lsn)
        self.reservations.publish(rec, self.holds)
        self.tenant_lsn = lsn
        self.node.position = lsn
        self.node.tail_epoch = rec.epoch
        tx_id = self.journal.record(rec, self.registry)
        self.receipts.publish(rec, tx_id, self.registry)
        details["transaction_id"] = tx_id
        if rec.idem_key:
            self._save_idem(
                rec.idem_key,
                CommitResult(
                    lsn=lsn,
                    epoch=rec.epoch,
                    tick=self.tick,
                    status="OK",
                    details=details,
                ),
                rec.fingerprint,
            )
        return details

    def _validate_changes(self, ops: list[tuple[str, dict[str, Any]]]) -> None:
        # Validate a whole batch before any part becomes durable. Recheck live
        # limits at commit because a debit may have raced the transaction snapshot.
        deltas: dict[str, int] = {}
        new_holds: set[str] = set()
        for op, p in ops:
            if op == "PLACE_HOLD":
                hid, aid = p["hold_id"], customer_account(p["account_id"])
                self.holds.validate_hold(hid, p["amount"], p["ttl_ticks"])
                if type(p.get("created_tick", self.tick)) is not int:
                    raise ValidationError("Invalid hold creation tick")
                if p.get("created_tick", self.tick) + p["ttl_ticks"] <= self.tick:
                    raise HoldStateError("Staged reservation already expired")
                if hid in new_holds:
                    raise HoldStateError(f"Duplicate hold: {hid}")
                new_holds.add(hid)
                if self.registry.get_account(aid).currency != p["currency"]:
                    raise ValidationError("Currency mismatch in hold")
                deltas[aid] = deltas.get(aid, 0) - p["amount"]
            elif op == "POSTINGS":
                for aid, delta in self.ledger.validate_postings(p["postings"]).items():
                    deltas[aid] = deltas.get(aid, 0) + delta
            else:
                raise ValidationError(f"Invalid transaction operation: {op}")
        self._validate_limits(deltas)

    def _validate_limits(self, deltas):
        for aid, delta in deltas.items():
            if (
                delta < 0
                and self.available_balance(aid) + delta
                < -self.registry.get_account(aid).credit_limit
            ):
                raise InsufficientFundsError(f"Insufficient available funds on {aid}")
        for gid, delta in self._group_deltas_from_postings(
            list(deltas.items())
        ).items():
            if (
                delta < 0
                and self.group_exposure(gid) + delta
                < -self.registry.get_group(gid).credit_limit
            ):
                raise InsufficientFundsError(f"Insufficient vault group funds on {gid}")

    def _preflight(self, rec: WalRecord) -> None:
        """Preflight both locally generated and replicated records under the node lock."""
        op, p = rec.op, rec.payload
        if op == "CREATE_ACCOUNT":
            customer_account(p["account_id"])
            self.registry.validate_account(**p)
        elif op == "CREATE_GROUP":
            self.registry.validate_group(**p)
        elif op == "TX_BUNDLE":
            self._validate_changes(p["ops"])
        elif op in ("PLACE_HOLD", "POSTINGS"):
            if op == "POSTINGS" and "kind" in p:
                PaymentOrder.from_instruction(p, self.registry)
            self._validate_changes([(op, p)])
        elif op == "CAPTURE_HOLD":
            validate_capture(self, p)
        elif op == "PARTIAL_REFUND":
            cap = self.holds.captures.get(p["capture_id"])
            rid = p["refund_id"]
            if (
                cap is None
                or not isinstance(rid, str)
                or not rid
                or rid in self.holds.refunds
            ):
                raise HoldStateError("Invalid capture or refund ID")
            expected = compute_fx_refund(cap, p["source_amount"])
            if (
                p["target_gross"],
                p["merchant_net"],
                p["fee_amount"],
                p["dust_amount"],
            ) != expected:
                raise HoldStateError("Invalid refund amounts")
            validate_refund(self, cap, p)
        elif op == "RELEASE_HOLD":
            hold = self.holds.holds.get(p["hold_id"])
            if hold is None or hold.status != "ACTIVE":
                raise HoldStateError("Hold is not active")
        elif op == "HOLD_EXPIRE":
            if type(p["new_tick"]) is not int or p["new_tick"] < self.tick:
                raise ValidationError("Invalid expiry tick")
            if p["expired_holds"] != self.holds.due_for_expiry(p["new_tick"]):
                raise HoldStateError("Invalid expired holds")
        else:
            raise ValidationError(f"Unknown WAL op: {op}")

    def _commit_record(
        self,
        op: str,
        payload: dict[str, Any],
        *,
        idem_key: str | None = None,
        epoch: int | None = None,
    ) -> CommitResult:
        eff_epoch = self._check_epoch(epoch)
        cached = self._check_idem(idem_key)
        if cached is not None:
            return cached
        lsn = self.current_lsn + 1
        rec = WalRecord(
            lsn=lsn,
            op=op,
            payload=deepcopy(payload),
            epoch=eff_epoch,
            tick=self.tick,
            idem_key=idem_key,
            version=self.node.format_floor,
            tenant=self.tenant,
            fingerprint=self._fingerprint,
        )
        self._preflight(rec)
        self.node.wal.append(rec)
        if self.ssi.active and op != "TX_BUNDLE":
            self.ssi.observe(rec, self)
        details = self._apply_record(rec)
        res = CommitResult(
            lsn=lsn, epoch=eff_epoch, tick=self.tick, status="OK", details=details
        )
        return res

    # ---- Schema & simple operations ----

    @_locked
    def create_group(
        self,
        group_id: str,
        currency: str,
        credit_limit: int = 0,
        *,
        epoch: int | None = None,
    ) -> CommitResult:
        return self._commit_record(
            "CREATE_GROUP",
            {"group_id": group_id, "currency": currency, "credit_limit": credit_limit},
            epoch=epoch,
        )

    @_locked
    def create_account(
        self,
        account_id: str,
        currency: str,
        *,
        group_id: str | None = None,
        credit_limit: int = 0,
        epoch: int | None = None,
    ) -> CommitResult:
        return self._commit_record(
            "CREATE_ACCOUNT",
            {
                "account_id": account_id,
                "currency": currency,
                "group_id": group_id,
                "credit_limit": credit_limit,
            },
            epoch=epoch,
        )

    @_locked
    def deposit(
        self,
        account_id: str,
        currency: str,
        amount: int,
        *,
        idem_key: str | None = None,
        epoch: int | None = None,
    ) -> CommitResult:
        self._check_epoch(epoch)
        cached = self._check_idem(idem_key)
        if cached is not None:
            return cached
        order = PaymentOrder(None, account_id, amount, currency)
        return self._commit_record(
            "POSTINGS", order.instruction(self.registry), idem_key=idem_key, epoch=epoch
        )

    @_locked
    def transfer(
        self,
        src: str,
        dst: str,
        currency: str,
        amount: int,
        *,
        idem_key: str | None = None,
        epoch: int | None = None,
    ) -> CommitResult:
        self._check_epoch(epoch)
        cached = self._check_idem(idem_key)
        if cached is not None:
            return cached
        order = PaymentOrder(src, dst, amount, currency)
        return self._commit_record(
            "POSTINGS", order.instruction(self.registry), idem_key=idem_key, epoch=epoch
        )

    # ---- Transactions (MVCC / SSI) ----

    @_locked
    def begin_tx(self, *, epoch: int | None = None) -> Transaction:
        eff_epoch = self._check_epoch(epoch)
        return self.ssi.begin(self.current_lsn, eff_epoch, self)

    def _visible(self, tx, *accounts):
        self.ssi.require_active(tx)
        for aid in accounts:
            if self.account_created.get(aid, 0) > tx.snapshot_lsn:
                raise ValidationError("Account created after transaction began")

    @_locked
    def _tx_read_balance(self, tx: Transaction, account_id: str) -> int:
        self._visible(tx, account_id)
        base = self.ledger.posted_balance(account_id, tx.snapshot_lsn)
        return base + tx.staged_posted_delta.get(account_id, 0)

    @_locked
    def _tx_read_available(self, tx: Transaction, account_id: str) -> int:
        self._visible(tx, account_id)
        base = self.ledger.available_balance(account_id, tx.snapshot_lsn)
        return (
            base
            + tx.staged_posted_delta.get(account_id, 0)
            - tx.staged_hold_delta.get(account_id, 0)
        )

    @_locked
    def _tx_read_group_available(self, tx: Transaction, group_id: str) -> int:
        self.registry.get_group(group_id)
        self.ssi.require_active(tx)
        if self.group_created.get(group_id, 0) > tx.snapshot_lsn:
            raise ValidationError("Group created after transaction began")
        base = self.exposure.exposure_at(group_id, tx.snapshot_lsn)
        members = self.registry.group_members.get(group_id, set())
        delta = sum(
            tx.staged_posted_delta.get(m, 0) - tx.staged_hold_delta.get(m, 0)
            for m in members
        )
        return base + delta

    @_locked
    def _tx_stage_transfer(
        self, tx: Transaction, src: str, dst: str, currency: str, amount: int
    ) -> None:
        self._visible(tx, src, dst)
        PaymentOrder(src, dst, amount, currency).validate(self.registry)
        acc_s = self.registry.get_account(src)
        acc_d = self.registry.get_account(dst)
        tx.read_accounts.add(src)
        if acc_s.group_id:
            tx.read_groups.add(acc_s.group_id)
        extra_acc = tx.staged_posted_delta.get(src, 0) - tx.staged_hold_delta.get(
            src, 0
        )
        extra_grp = 0
        if acc_s.group_id:
            members = self.registry.group_members.get(acc_s.group_id, set())
            extra_grp = sum(
                tx.staged_posted_delta.get(m, 0) - tx.staged_hold_delta.get(m, 0)
                for m in members
            )
        self.ledger.check_debit_allowed(
            src,
            amount,
            snapshot_lsn=tx.snapshot_lsn,
            extra_account_delta=extra_acc,
            extra_group_delta=extra_grp
            + (amount if acc_s.group_id == acc_d.group_id else 0),
        )
        tx.write_accounts.update({src, dst})
        if acc_s.group_id:
            tx.write_groups.add(acc_s.group_id)
        if acc_d.group_id:
            tx.write_groups.add(acc_d.group_id)
        # Never mutate global ExposureIndex until commit!
        tx.staged_posted_delta[src] = tx.staged_posted_delta.get(src, 0) - amount
        tx.staged_posted_delta[dst] = tx.staged_posted_delta.get(dst, 0) + amount
        tx.operations.append(
            ("POSTINGS", {"postings": [(src, -amount), (dst, amount)]})
        )

    @_locked
    def _tx_stage_hold(
        self,
        tx: Transaction,
        hold_id: str,
        account_id: str,
        currency: str,
        amount: int,
        ttl_ticks: int,
    ) -> None:
        self._visible(tx, account_id)
        customer_account(account_id)
        self.holds.validate_hold(hold_id, amount, ttl_ticks)
        acc = self.registry.get_account(account_id)
        if acc.currency != currency:
            raise ValidationError("Currency mismatch in tx hold")
        tx.read_accounts.add(account_id)
        if acc.group_id:
            tx.read_groups.add(acc.group_id)
        extra_acc = tx.staged_posted_delta.get(
            account_id, 0
        ) - tx.staged_hold_delta.get(account_id, 0)
        extra_grp = 0
        if acc.group_id:
            members = self.registry.group_members.get(acc.group_id, set())
            extra_grp = sum(
                tx.staged_posted_delta.get(m, 0) - tx.staged_hold_delta.get(m, 0)
                for m in members
            )
        self.ledger.check_debit_allowed(
            account_id,
            amount,
            snapshot_lsn=tx.snapshot_lsn,
            extra_account_delta=extra_acc,
            extra_group_delta=extra_grp,
        )
        tx.write_accounts.add(account_id)
        if acc.group_id:
            tx.write_groups.add(acc.group_id)
        tx.staged_hold_delta[account_id] = (
            tx.staged_hold_delta.get(account_id, 0) + amount
        )
        tx.operations.append(
            (
                "PLACE_HOLD",
                {
                    "hold_id": hold_id,
                    "account_id": account_id,
                    "currency": currency,
                    "amount": amount,
                    "created_tick": self.tick,
                    "ttl_ticks": ttl_ticks,
                },
            )
        )

    @_locked
    def commit_tx(
        self, tx: Transaction, *, idem_key: str | None = None
    ) -> CommitResult:
        self.ssi.require_active(tx)
        try:
            eff_epoch = self._check_epoch(tx.epoch)
            cached = self._check_idem(idem_key)
            if cached is not None:
                self.ssi.mark_aborted(tx)
                return cached
            WriteSet(self, tx).verify()
            self.ssi.validate_commit(tx)
            if not tx.operations:
                self.ssi.mark_committed(tx, self.current_lsn)
                return CommitResult(
                    lsn=self.current_lsn, epoch=eff_epoch, tick=self.tick, status="OK"
                )
            res = self._commit_record(
                "TX_BUNDLE", {"ops": tx.operations}, idem_key=idem_key, epoch=eff_epoch
            )
        except ChronoError:
            self.ssi.mark_aborted(tx)
            raise
        self.ssi.mark_committed(tx, res.lsn)
        return res

    @_locked
    def abort_tx(self, tx: Transaction) -> None:
        self.ssi.require_active(tx)
        self.ssi.mark_aborted(tx)

    # ---- Holds, multi-capture, partial refunds, ticks ----

    @_locked
    def place_hold(
        self,
        hold_id: str,
        account_id: str,
        currency: str,
        amount: int,
        ttl_ticks: int,
        *,
        idem_key: str | None = None,
        epoch: int | None = None,
    ) -> CommitResult:
        self._check_epoch(epoch)
        cached = self._check_idem(idem_key)
        if cached is not None:
            return cached
        return self._commit_record(
            "PLACE_HOLD",
            {
                "hold_id": hold_id,
                "account_id": account_id,
                "currency": currency,
                "amount": amount,
                "created_tick": self.tick,
                "ttl_ticks": ttl_ticks,
            },
            idem_key=idem_key,
            epoch=epoch,
        )

    @_locked
    def capture_hold(
        self,
        hold_id: str,
        capture_id: str,
        merchant_account: str,
        amount: int,
        *,
        fx_rate: FxRate | None = None,
        target_currency: str | None = None,
        fee_bps: int = 0,
        fee_account: str | None = None,
        dust_account: str | None = None,
        idem_key: str | None = None,
        epoch: int | None = None,
    ) -> CommitResult:
        self._check_epoch(epoch)
        cached = self._check_idem(idem_key)
        if cached is not None:
            return cached
        hold = self.holds.validate_capture(hold_id, amount)
        for account in (merchant_account, fee_account, dust_account):
            if account is not None:
                customer_account(account)
        if fx_rate is not None and not isinstance(fx_rate, FxRate):
            raise ValidationError("Invalid FX rate")
        merch = self.registry.get_account(merchant_account)
        t_cur = target_currency or merch.currency
        if merch.currency != t_cur:
            raise ValidationError("Merchant account currency mismatch")
        rate = fx_rate or FxRate(1, 1)
        if t_cur == hold.currency and rate != FxRate(1, 1):
            raise ValidationError("Same-currency capture must use 1:1 FxRate")
        if dust_account is not None:
            d_acc = self.registry.get_account(dust_account)
            if d_acc.currency != t_cur:
                raise ValidationError("dust_account currency mismatch")
        if fee_account is not None:
            f_acc = self.registry.get_account(fee_account)
            if f_acc.currency != t_cur:
                raise ValidationError("fee_account currency mismatch")

        target_gross, merchant_net, fee_amount, dust_amount = compute_fx_settlement(
            amount, rate, fee_bps, has_dust_account=(dust_account is not None)
        )
        postings: list[tuple[str, int]] = []
        if t_cur == hold.currency:
            postings.append((hold.account_id, -amount))
            postings.append((merchant_account, merchant_net))
            if fee_amount > 0:
                if not fee_account:
                    raise ValidationError("fee_account required when fee_bps > 0")
                postings.append((fee_account, fee_amount))
            if dust_amount > 0:
                postings.append((dust_account, dust_amount))
        else:
            self.registry.ensure_system_accounts(hold.currency)
            self.registry.ensure_system_accounts(t_cur)
            postings.append((hold.account_id, -amount))
            postings.append((fx_clearing_account_id(hold.currency), amount))
            if target_gross > 0:
                postings.append((fx_clearing_account_id(t_cur), -target_gross))
            if merchant_net > 0:
                postings.append((merchant_account, merchant_net))
            if fee_amount > 0:
                if not fee_account:
                    raise ValidationError("fee_account required when fee_bps > 0")
                postings.append((fee_account, fee_amount))
            if dust_amount > 0:
                postings.append((dust_account, dust_amount))
        cap = CaptureRecord(
            capture_id=capture_id,
            hold_id=hold_id,
            source_account=hold.account_id,
            merchant_account=merchant_account,
            source_currency=hold.currency,
            target_currency=t_cur,
            source_amount=amount,
            target_gross=target_gross,
            merchant_net=merchant_net,
            fee_amount=fee_amount,
            dust_amount=dust_amount,
            fee_account=fee_account,
            dust_account=dust_account,
            fx_num=rate.num,
            fx_den=rate.den,
            fee_bps=fee_bps,
        )
        return self._commit_record(
            "CAPTURE_HOLD",
            {
                "hold_id": hold_id,
                "amount": amount,
                "postings": postings,
                "capture": dict(cap.__dict__),
            },
            idem_key=idem_key,
            epoch=epoch,
        )

    @_locked
    def partial_refund(
        self,
        capture_id: str,
        refund_id: str,
        amount: int,
        *,
        idem_key: str | None = None,
        epoch: int | None = None,
    ) -> CommitResult:
        self._check_epoch(epoch)
        cached = self._check_idem(idem_key)
        if cached is not None:
            return cached
        identifier(capture_id, "capture_id")
        cap = self.holds.captures.get(capture_id)
        if cap is None:
            raise HoldStateError(f"Unknown capture: {capture_id}")
        delta_gross, delta_merchant, delta_fee, delta_dust = compute_fx_refund(
            cap, amount
        )

        postings: list[tuple[str, int]] = []
        # Component floors can differ from the source tranche even at 1:1.
        # The clearing legs net to zero on a full same-currency refund.
        postings.append((cap.source_account, amount))
        if cap.target_currency == cap.source_currency:
            if delta_gross != amount:
                postings.append(
                    (fx_clearing_account_id(cap.source_currency), delta_gross - amount)
                )
        else:
            postings.append((fx_clearing_account_id(cap.source_currency), -amount))
            if delta_gross:
                postings.append(
                    (fx_clearing_account_id(cap.target_currency), delta_gross)
                )
        if delta_merchant:
            postings.append((cap.merchant_account, -delta_merchant))
        if delta_fee and cap.fee_account:
            postings.append((cap.fee_account, -delta_fee))
        if delta_dust and cap.dust_account:
            postings.append((cap.dust_account, -delta_dust))

        return self._commit_record(
            "PARTIAL_REFUND",
            {
                "capture_id": capture_id,
                "refund_id": refund_id,
                "source_amount": amount,
                "target_gross": delta_gross,
                "merchant_net": delta_merchant,
                "fee_amount": delta_fee,
                "dust_amount": delta_dust,
                "postings": postings,
            },
            idem_key=idem_key,
            epoch=epoch,
        )

    @_locked
    def release_hold(
        self,
        hold_id: str,
        *,
        idem_key: str | None = None,
        epoch: int | None = None,
    ) -> CommitResult:
        self._check_epoch(epoch)
        cached = self._check_idem(idem_key)
        if cached is not None:
            return cached
        identifier(hold_id, "hold_id")
        return self._commit_record(
            "RELEASE_HOLD", {"hold_id": hold_id}, idem_key=idem_key, epoch=epoch
        )

    @_locked
    def advance_tick(self, delta: int = 1, *, epoch: int | None = None) -> list[str]:
        self._check_epoch(epoch)
        if type(delta) is not int or delta < 0:
            raise ValidationError("delta must be a non-negative integer")
        if delta == 0:
            return []
        new_tick = self.tick + delta
        expired = self.holds.due_for_expiry(new_tick)
        res = self._commit_record(
            "HOLD_EXPIRE",
            {"new_tick": new_tick, "expired_holds": expired},
            epoch=epoch,
        )
        return list(res.details.get("expired_holds") or [])

    # ---- Compaction, GC, recovery, queries ----

    def checkpoint(self, base_lsn: int) -> dict[str, Any]:
        return {
            "schema_version": self.node.format_floor,
            "history": dump_history(self),
            "account_created": self.account_created,
            "group_created": self.group_created,
            "reservations": self.reservations.dump(),
            "journal": self.journal.dump(),
            "receipts": self.receipts.dump(),
            "base_lsn": int(base_lsn),
            "tenant_lsn": self.tenant_lsn,
            "registry": self.registry.to_dict(),
            "balances": {
                aid: self.ledger.posted_balance(aid)
                for aid in sorted(self.registry.accounts)
            },
            "holds_state": self.holds.to_dict(),
            "idempotency": dict(sorted(self._idempotency.items())),
            "max_epoch": self.epoch,
            "tick": self.tick,
            "group_exposure": {
                gid: self.exposure.exposure_at(gid, None)
                for gid in sorted(self.registry.groups)
            },
        }

    @_locked
    def run_gc(self, min_pinned_lsn: int | None = None) -> int:
        pruned = run_version_gc(
            self.store,
            self.current_lsn,
            min_active_snapshot_lsn=self.ssi.min_active_snapshot_lsn(),
            min_pinned_lsn=self.pins.oldest(min_pinned_lsn),
            retention_window=self.retention_lsn_window,
        )
        self.timetravel.trim_below(self.store.min_retained_lsn)
        self.exposure.trim_below(self.store.min_retained_lsn)
        return pruned + self.reservations.trim_below(self.store.min_retained_lsn)

    def _load_snapshot_dict(
        self, data: dict[str, Any], raw_bytes: bytes | None = None
    ) -> int:
        base_lsn = int(data["base_lsn"])
        self.tenant_lsn = data.get("tenant_lsn", base_lsn)
        self.store = VersionedStore()
        self.registry = AccountRegistry()
        self.holds = HoldManager()
        self.ledger = LedgerEngine(self.store, self.registry, self.holds)
        self.ssi.reset()
        self.pins.clear()
        self.timetravel = TimeTravelIndex()
        self.exposure = ExposureIndex()

        self.registry.load_dict(data["registry"])
        bals = {k: int(v) for k, v in (data.get("balances") or {}).items()}
        self.store.load_snapshot({bal_key(k): v for k, v in bals.items()}, base_lsn)
        self.timetravel.load_base(bals, base_lsn)
        self.holds.load_dict(data.get("holds_state") or {})
        for hold in self.holds.holds.values():
            if hold.status == "ACTIVE":
                self.ledger.adjust_held(
                    hold.account_id, base_lsn, hold.remaining_amount
                )
        self.tick = int(data.get("tick", self.holds.local_tick))
        self.holds.local_tick = self.tick
        self._idempotency = dict(data.get("idempotency") or {})
        snap_epoch = int(data.get("max_epoch", 1))
        self.fencing.max_seen_epoch = max(self.fencing.max_seen_epoch, snap_epoch)

        exp_map = data.get("group_exposure") or {}
        if not exp_map and self.registry.groups:
            exp_map = {
                gid: self.ledger.group_available_balance(gid)
                for gid in self.registry.groups
            }
        self.exposure.load_base({k: int(v) for k, v in exp_map.items()}, base_lsn)

        if "history" in data:
            restore_history(self, data["history"], base_lsn)
        self.receipts = ReceiptOutbox.restore(
            data.get("receipts", []), base_lsn, self.registry
        )
        self.account_created = data.get("account_created", {})
        self.group_created = data.get("group_created", {})
        self.reservations = ReservationHistory.restore(
            data.get("reservations"), self.holds, base_lsn, self.store.min_retained_lsn
        )
        if "journal" in data:
            self.journal = Journal.restore(self.tenant, data["journal"], base_lsn)
        else:
            self.journal = Journal(self.tenant)
            self.journal.opening = bals
        return base_lsn

    @_locked
    def balance_at(self, account_id: str, lsn: int) -> int:
        self.registry.get_account(account_id)
        if type(lsn) is not int:
            raise ValidationError("Invalid balance LSN")
        return self.timetravel.balance_at(account_id, lsn)

    @_locked
    def group_exposure(self, group_id: str, lsn: int | None = None) -> int:
        self.registry.get_group(group_id)
        if lsn is not None and type(lsn) is not int:
            raise ValidationError("Invalid exposure LSN")
        return self.exposure.exposure_at(group_id, lsn)

    @_locked
    def posted_balance(self, account_id: str) -> int:
        return self.ledger.posted_balance(account_id)

    @_locked
    def available_balance(self, account_id: str) -> int:
        return self.ledger.available_balance(account_id)

    @_locked
    def verify_conservation(self, lsn: int | None = None) -> dict[str, int]:
        if lsn is not None and type(lsn) is not int:
            raise ValidationError("Invalid conservation LSN")
        return self.ledger.verify_conservation(lsn)

    @_locked
    def state_digest(self) -> str:
        state = self.checkpoint(self.current_lsn)
        state.pop("base_lsn")
        state.pop("history")
        state.pop("reservations")
        return digest(state)
