"""Public ChronoNode facade integrating WAL, MVCC, Ledger, Replication, and Indexes."""
from __future__ import annotations

import hashlib
import json
from typing import Any

from .compat.snapshots import decode_snapshot, find_latest_snapshot
from .index.exposure import ExposureIndex
from .index.timetravel import TimeTravelIndex
from .ledger.accounts import AccountRegistry
from .ledger.engine import LedgerEngine, bal_key
from .ledger.fx import compute_fx_refund, compute_fx_settlement
from .ledger.holds import HoldManager
from .mvcc.gc import run_version_gc
from .mvcc.ssi import SsiManager, Transaction
from .mvcc.store import VersionedStore
from .repl.fencing import FencingGuard
from .repl.stream import ReplicationStream
from .types import (
    CaptureRecord,
    CommitResult,
    FxRate,
    HoldStateError,
    SerializationError,
    SnapshotTooOldError,
    ValidationError,
    WalRecord,
    fx_clearing_account_id,
    treasury_account_id,
)
from .vfs import FaultyVFS
from .wal.compact import write_checkpoint_and_compact
from .wal.log import WalLog


class ChronoNode:
    def __init__(
        self,
        vfs: FaultyVFS,
        root: str = "/",
        *,
        epoch: int = 1,
        retention_lsn_window: int = 1000,
        node_id: str = "node-1",
    ) -> None:
        self.vfs = vfs
        self.root = root.rstrip("/") or ""
        self.node_id = node_id
        self.retention_lsn_window = max(0, int(retention_lsn_window))
        self.wal_dir = f"{self.root}/wal"
        self.snap_dir = f"{self.root}/snapshots"
        self.vfs.mkdir(self.wal_dir)
        self.vfs.mkdir(self.snap_dir)

        self.wal = WalLog(self.vfs, self.wal_dir)
        self.store = VersionedStore()
        self.registry = AccountRegistry()
        self.holds = HoldManager()
        self.ledger = LedgerEngine(self.store, self.registry, self.holds)
        self.ssi = SsiManager()
        self.fencing = FencingGuard(epoch)
        self.repl_stream = ReplicationStream()
        self.timetravel = TimeTravelIndex()
        self.exposure = ExposureIndex()

        self.current_lsn: int = 0
        self.tick: int = 0
        self._idempotency: dict[str, dict[str, Any]] = {}

    @property
    def epoch(self) -> int:
        return self.fencing.max_seen_epoch

    def set_epoch(self, new_epoch: int) -> int:
        return self.fencing.validate_and_advance(new_epoch)

    def _check_epoch(self, epoch: int | None) -> int:
        eff = self.epoch if epoch is None else epoch
        return self.fencing.validate_and_advance(eff)

    def _check_idem(self, idem_key: str | None) -> CommitResult | None:
        if not idem_key:
            return None
        cached = self._idempotency.get(idem_key)
        if cached is None:
            return None
        return CommitResult(
            lsn=int(cached["lsn"]),
            epoch=int(cached["epoch"]),
            tick=int(cached["tick"]),
            status="IDEMPOTENT_REPLAY",
            details=dict(cached.get("details") or {}),
        )

    def _save_idem(self, idem_key: str | None, res: CommitResult) -> None:
        if not idem_key:
            return
        self._idempotency[idem_key] = {
            "lsn": res.lsn,
            "epoch": res.epoch,
            "tick": res.tick,
            "details": dict(res.details),
        }

    def _next_lsn(self) -> int:
        self.current_lsn += 1
        return self.current_lsn

    def _sync_exposure_for_accounts(self, account_ids: set[str], lsn: int) -> None:
        touched_groups = set()
        for aid in account_ids:
            acc = self.registry.accounts.get(aid)
            if acc and acc.group_id:
                touched_groups.add(acc.group_id)
        for gid in touched_groups:
            val = self.ledger.group_available_balance(gid)
            self.exposure.set_group(gid, val, lsn)

    def _apply_record(self, rec: WalRecord) -> dict[str, Any]:
        op = rec.op
        p = rec.payload
        lsn = rec.lsn
        details: dict[str, Any] = {}

        if op == "CREATE_GROUP":
            self.registry.create_group(p["group_id"], p["currency"], int(p.get("credit_limit", 0)))
            self.exposure.set_group(p["group_id"], 0, lsn)
        elif op == "CREATE_ACCOUNT":
            self.registry.create_account(
                p["account_id"],
                p["currency"],
                group_id=p.get("group_id"),
                credit_limit=int(p.get("credit_limit", 0)),
            )
            self.store.put(bal_key(p["account_id"]), lsn, self.ledger.posted_balance(p["account_id"]))
            self.timetravel.record(p["account_id"], lsn, self.ledger.posted_balance(p["account_id"]))
            self._sync_exposure_for_accounts({p["account_id"]}, lsn)
        elif op == "POSTINGS":
            postings = [(str(a), int(d)) for a, d in p["postings"]]
            new_bals = self.ledger.apply_postings(lsn, postings)
            for aid, bal in new_bals.items():
                self.timetravel.record(aid, lsn, bal)
            self._sync_exposure_for_accounts(set(new_bals.keys()), lsn)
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
            self._sync_exposure_for_accounts({hold.account_id}, lsn)
            details["hold_id"] = hold.hold_id
        elif op == "CAPTURE_HOLD":
            hold = self.holds.capture(p["hold_id"], int(p["amount"]))
            postings = [(str(a), int(d)) for a, d in p["postings"]]
            new_bals = self.ledger.apply_postings(lsn, postings)
            for aid, bal in new_bals.items():
                self.timetravel.record(aid, lsn, bal)
            cap = CaptureRecord(**p["capture"])
            self.holds.captures[cap.capture_id] = cap
            self._sync_exposure_for_accounts(set(new_bals.keys()) | {hold.account_id}, lsn)
            details["capture_id"] = cap.capture_id
        elif op == "RELEASE_HOLD":
            hold = self.holds.release(p["hold_id"])
            self._sync_exposure_for_accounts({hold.account_id}, lsn)
            details["hold_id"] = hold.hold_id
        elif op == "TX_BUNDLE":
            touched: set[str] = set()
            for sub_op, sub_p in p["ops"]:
                if sub_op == "POSTINGS":
                    postings = [(str(a), int(d)) for a, d in sub_p["postings"]]
                    new_bals = self.ledger.apply_postings(lsn, postings)
                    for aid, bal in new_bals.items():
                        self.timetravel.record(aid, lsn, bal)
                    touched.update(new_bals.keys())
                elif sub_op == "PLACE_HOLD":
                    hold = self.holds.place_hold(
                        sub_p["hold_id"],
                        sub_p["account_id"],
                        sub_p["currency"],
                        int(sub_p["amount"]),
                        int(sub_p.get("created_tick", self.tick)),
                        int(sub_p["ttl_ticks"]),
                    )
                    touched.add(hold.account_id)
            self._sync_exposure_for_accounts(touched, lsn)
        else:
            raise ValidationError(f"Unknown WAL op: {op}")

        if lsn > self.current_lsn:
            self.current_lsn = lsn
        return details

    def _commit_record(self, op: str, payload: dict[str, Any], *, idem_key: str | None = None, epoch: int | None = None) -> CommitResult:
        eff_epoch = self._check_epoch(epoch)
        cached = self._check_idem(idem_key)
        if cached is not None:
            return cached
        lsn = self._next_lsn()
        rec = WalRecord(lsn=lsn, op=op, payload=payload, epoch=eff_epoch, tick=self.tick, idem_key=idem_key, version=1)
        self.wal.append(rec)
        details = self._apply_record(rec)
        res = CommitResult(lsn=lsn, epoch=eff_epoch, tick=self.tick, status="OK", details=details)
        self._save_idem(idem_key, res)
        return res

    # ---- Schema & simple operations ----

    def create_group(self, group_id: str, currency: str, credit_limit: int = 0, *, epoch: int | None = None) -> CommitResult:
        if type(credit_limit) is not int or credit_limit < 0:
            raise ValidationError("credit_limit must be a non-negative integer")
        return self._commit_record(
            "CREATE_GROUP",
            {"group_id": group_id, "currency": currency, "credit_limit": credit_limit},
            epoch=epoch,
        )

    def create_account(
        self,
        account_id: str,
        currency: str,
        *,
        group_id: str | None = None,
        credit_limit: int = 0,
        epoch: int | None = None,
    ) -> CommitResult:
        if type(credit_limit) is not int or credit_limit < 0:
            raise ValidationError("credit_limit must be a non-negative integer")
        if group_id is not None:
            grp = self.registry.get_group(group_id)
            if grp.currency != currency:
                raise ValidationError("Account currency does not match group currency")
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
        acc = self.registry.get_account(account_id)
        if acc.currency != currency:
            raise ValidationError(f"Currency mismatch: account {account_id} is {acc.currency}, got {currency}")
        if type(amount) is not int or amount <= 0:
            raise ValidationError("Deposit amount must be positive")
        self.registry.ensure_system_accounts(currency)
        postings = [(treasury_account_id(currency), -amount), (account_id, amount)]
        return self._commit_record("POSTINGS", {"postings": postings}, idem_key=idem_key, epoch=epoch)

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
        if src == dst:
            raise ValidationError("Source and destination accounts must differ")
        acc_s = self.registry.get_account(src)
        acc_d = self.registry.get_account(dst)
        if acc_s.currency != currency or acc_d.currency != currency:
            raise ValidationError("Currency mismatch in transfer")
        self.ledger.check_debit_allowed(src, amount)
        postings = [(src, -amount), (dst, amount)]
        return self._commit_record("POSTINGS", {"postings": postings}, idem_key=idem_key, epoch=epoch)

    # ---- Transactions (MVCC / SSI) ----

    def begin_tx(self, *, epoch: int | None = None) -> Transaction:
        eff_epoch = self._check_epoch(epoch)
        return self.ssi.begin(self.current_lsn, eff_epoch, self)

    def _tx_read_balance(self, tx: Transaction, account_id: str) -> int:
        base = self.ledger.posted_balance(account_id, tx.snapshot_lsn)
        return base + tx.staged_posted_delta.get(account_id, 0)

    def _tx_read_available(self, tx: Transaction, account_id: str) -> int:
        base = self.ledger.available_balance(account_id, tx.snapshot_lsn)
        return base + tx.staged_posted_delta.get(account_id, 0) - tx.staged_hold_delta.get(account_id, 0)

    def _tx_read_group_available(self, tx: Transaction, group_id: str) -> int:
        base = self.ledger.group_available_balance(group_id, tx.snapshot_lsn)
        members = self.registry.group_members.get(group_id, set())
        delta = sum(tx.staged_posted_delta.get(m, 0) - tx.staged_hold_delta.get(m, 0) for m in members)
        return base + delta

    def _tx_stage_transfer(self, tx: Transaction, src: str, dst: str, currency: str, amount: int) -> None:
        if src == dst:
            raise ValidationError("Source and destination accounts must differ")
        acc_s = self.registry.get_account(src)
        acc_d = self.registry.get_account(dst)
        if acc_s.currency != currency or acc_d.currency != currency:
            raise ValidationError("Currency mismatch in tx transfer")
        tx.read_accounts.add(src)
        if acc_s.group_id:
            tx.read_groups.add(acc_s.group_id)
        extra_acc = tx.staged_posted_delta.get(src, 0) - tx.staged_hold_delta.get(src, 0)
        extra_grp = 0
        if acc_s.group_id:
            members = self.registry.group_members.get(acc_s.group_id, set())
            extra_grp = sum(tx.staged_posted_delta.get(m, 0) - tx.staged_hold_delta.get(m, 0) for m in members)
        self.ledger.check_debit_allowed(
            src,
            amount,
            snapshot_lsn=tx.snapshot_lsn,
            extra_account_delta=extra_acc,
            extra_group_delta=extra_grp,
        )
        tx.write_accounts.update({src, dst})
        if acc_s.group_id:
            tx.write_groups.add(acc_s.group_id)
            self.exposure.adjust_group(acc_s.group_id, -amount)
        if acc_d.group_id:
            tx.write_groups.add(acc_d.group_id)
            self.exposure.adjust_group(acc_d.group_id, amount)
        tx.staged_posted_delta[src] = tx.staged_posted_delta.get(src, 0) - amount
        tx.staged_posted_delta[dst] = tx.staged_posted_delta.get(dst, 0) + amount
        tx.operations.append(("POSTINGS", {"postings": [(src, -amount), (dst, amount)]}))

    def _tx_stage_hold(self, tx: Transaction, hold_id: str, account_id: str, currency: str, amount: int, ttl_ticks: int) -> None:
        acc = self.registry.get_account(account_id)
        if acc.currency != currency:
            raise ValidationError("Currency mismatch in tx hold")
        tx.read_accounts.add(account_id)
        if acc.group_id:
            tx.read_groups.add(acc.group_id)
        extra_acc = tx.staged_posted_delta.get(account_id, 0) - tx.staged_hold_delta.get(account_id, 0)
        extra_grp = 0
        if acc.group_id:
            members = self.registry.group_members.get(acc.group_id, set())
            extra_grp = sum(tx.staged_posted_delta.get(m, 0) - tx.staged_hold_delta.get(m, 0) for m in members)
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
            self.exposure.adjust_group(acc.group_id, -amount)
        tx.staged_hold_delta[account_id] = tx.staged_hold_delta.get(account_id, 0) + amount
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

    def commit_tx(self, tx: Transaction, *, idem_key: str | None = None) -> CommitResult:
        eff_epoch = self._check_epoch(tx.epoch)
        cached = self._check_idem(idem_key)
        if cached is not None:
            self.ssi.mark_aborted(tx)
            return cached
        try:
            self.ssi.validate_commit(tx)
        except SerializationError:
            self.ssi.mark_aborted(tx)
            raise
        if not tx.operations:
            self.ssi.mark_committed(tx, self.current_lsn)
            return CommitResult(lsn=self.current_lsn, epoch=eff_epoch, tick=self.tick, status="OK")
        res = self._commit_record("TX_BUNDLE", {"ops": tx.operations}, idem_key=idem_key, epoch=eff_epoch)
        self.ssi.mark_committed(tx, res.lsn)
        return res

    def abort_tx(self, tx: Transaction) -> None:
        self.ssi.mark_aborted(tx)

    # ---- Holds, captures, refunds, ticks ----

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
        acc = self.registry.get_account(account_id)
        if acc.currency != currency:
            raise ValidationError("Currency mismatch in place_hold")
        self.ledger.check_debit_allowed(account_id, amount)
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
        hold = self.holds.holds.get(hold_id)
        if hold is None:
            raise HoldStateError(f"Unknown hold: {hold_id}")
        if hold.status != "ACTIVE" or hold.expires_tick <= self.tick:
            raise HoldStateError(f"Hold {hold_id} is not active")
        if amount != hold.remaining_amount:
            raise HoldStateError("Partial capture is not implemented")
        merch = self.registry.get_account(merchant_account)
        t_cur = target_currency or merch.currency
        if merch.currency != t_cur:
            raise ValidationError("Merchant account currency mismatch")
        rate = fx_rate or FxRate(1, 1)
        if t_cur == hold.currency and rate != FxRate(1, 1):
            raise ValidationError("Same-currency capture must use 1:1 FxRate")
        target_gross, merchant_net, fee_amount, dust_amount = compute_fx_settlement(amount, rate, fee_bps)
        postings: list[tuple[str, int]] = []
        if t_cur == hold.currency:
            postings.append((hold.account_id, -amount))
            postings.append((merchant_account, merchant_net))
            if fee_amount > 0:
                if not fee_account:
                    raise ValidationError("fee_account required when fee_bps > 0")
                postings.append((fee_account, fee_amount))
        else:
            self.registry.ensure_system_accounts(hold.currency)
            self.registry.ensure_system_accounts(t_cur)
            postings.append((hold.account_id, -amount))
            postings.append((fx_clearing_account_id(hold.currency), amount))
            postings.append((fx_clearing_account_id(t_cur), -target_gross))
            postings.append((merchant_account, merchant_net))
            if fee_amount > 0:
                if not fee_account:
                    raise ValidationError("fee_account required when fee_bps > 0")
                postings.append((fee_account, fee_amount))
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
            {"hold_id": hold_id, "amount": amount, "postings": postings, "capture": cap.__dict__},
            idem_key=idem_key,
            epoch=epoch,
        )

    def partial_refund(
        self,
        capture_id: str,
        refund_id: str,
        amount: int,
        *,
        idem_key: str | None = None,
        epoch: int | None = None,
    ) -> CommitResult:
        raise NotImplementedError("partial_refund is not implemented")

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
        hold = self.holds.holds.get(hold_id)
        if hold is None or hold.status != "ACTIVE":
            raise HoldStateError(f"Hold {hold_id} is not active")
        return self._commit_record("RELEASE_HOLD", {"hold_id": hold_id}, idem_key=idem_key, epoch=epoch)

    def advance_tick(self, delta: int = 1, *, epoch: int | None = None) -> list[str]:
        self._check_epoch(epoch)
        if type(delta) is not int or delta < 0:
            raise ValidationError("delta must be a non-negative integer")
        self.tick += delta
        expired = self.holds.expire_up_to(self.tick)
        if expired:
            touched = {self.holds.holds[hid].account_id for hid in expired}
            self._sync_exposure_for_accounts(touched, self.current_lsn)
        return expired

    # ---- Compaction, GC, recovery, queries ----

    def compact(self, min_pinned_lsn: int | None = None) -> int:
        target = self.current_lsn if min_pinned_lsn is None else min(self.current_lsn, min_pinned_lsn)
        if target <= 0:
            return 0
        payload = {
            "schema_version": 1,
            "base_lsn": target,
            "registry": self.registry.to_dict(),
            "balances": {
                aid: self.ledger.posted_balance(aid) for aid in sorted(self.registry.accounts)
            },
        }
        return write_checkpoint_and_compact(self.vfs, self.wal, self.snap_dir, payload, target)

    def run_gc(self, min_pinned_lsn: int | None = None) -> int:
        pruned = run_version_gc(
            self.store,
            self.current_lsn,
            min_active_snapshot_lsn=self.ssi.min_active_snapshot_lsn(),
            min_pinned_lsn=min_pinned_lsn,
            retention_window=self.retention_lsn_window,
        )
        self.timetravel.trim_below(self.store.min_retained_lsn)
        return pruned

    def recover(self) -> None:
        self.store = VersionedStore()
        self.registry = AccountRegistry()
        self.holds = HoldManager()
        self.ledger = LedgerEngine(self.store, self.registry, self.holds)
        self.ssi.reset()
        self.repl_stream.clear()
        self.timetravel = TimeTravelIndex()
        self.exposure = ExposureIndex()
        self._idempotency.clear()
        self.current_lsn = 0
        self.tick = 0

        snap = find_latest_snapshot(self.vfs, self.snap_dir)
        base_lsn = 0
        if snap is not None:
            _, raw = snap
            data = decode_snapshot(raw)
            base_lsn = int(data["base_lsn"])
            self.registry.load_dict(data["registry"])
            bals = {k: int(v) for k, v in (data.get("balances") or {}).items()}
            self.store.load_snapshot({bal_key(k): v for k, v in bals.items()}, base_lsn)
            self.timetravel.load_base(bals, base_lsn)
            self.holds.load_dict(data.get("holds_state") or {})
            self.tick = int(data.get("tick", self.holds.local_tick))
            self._idempotency = dict(data.get("idempotency") or {})
            self.fencing.reset(int(data.get("max_epoch", 1)))
            for gid in self.registry.groups:
                self.exposure.set_group(gid, self.ledger.group_available_balance(gid), base_lsn)
            self.current_lsn = base_lsn

        records = self.wal.recover()
        for rec in records:
            if rec.lsn <= base_lsn:
                continue
            self._apply_record(rec)

    def balance_at(self, account_id: str, lsn: int) -> int:
        self.registry.get_account(account_id)
        return self.timetravel.balance_at(account_id, lsn)

    def group_exposure(self, group_id: str, lsn: int | None = None) -> int:
        self.registry.get_group(group_id)
        return self.exposure.exposure_at(group_id, lsn)

    def posted_balance(self, account_id: str) -> int:
        return self.ledger.posted_balance(account_id)

    def available_balance(self, account_id: str) -> int:
        return self.ledger.available_balance(account_id)

    def verify_conservation(self, lsn: int | None = None) -> dict[str, int]:
        return self.ledger.verify_conservation(lsn)

    def export_wal_since(self, from_lsn: int) -> tuple[list[WalRecord] | None, bytes | None]:
        recs = self.wal.records_since(from_lsn)
        return recs, None

    def apply_replicated(self, records: list[WalRecord], *, snapshot_bytes: bytes | None = None) -> int:
        ready = self.repl_stream.ingest(records, self.current_lsn)
        applied = 0
        for rec in ready:
            self.wal.append(rec)
            self._apply_record(rec)
            applied += 1
        return applied

    def state_digest(self) -> str:
        canonical = {
            "lsn": self.current_lsn,
            "epoch": self.epoch,
            "tick": self.tick,
            "registry": self.registry.to_dict(),
            "balances": {aid: self.ledger.posted_balance(aid) for aid in sorted(self.registry.accounts)},
            "holds": self.holds.to_dict(),
            "group_exposure": {gid: self.ledger.group_available_balance(gid) for gid in sorted(self.registry.groups)},
        }
        blob = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(blob).hexdigest()
