"""Validate ledger relationships before installing an untrusted checkpoint."""

from collections import defaultdict

from ..ledger.fx import compute_fx_settlement
from ..types import CaptureRecord, ChronoError, FxRate, WalCorruptionError
from .formats import natural


def _check_account(accounts, account, currency):
    if account not in accounts or accounts[account]["currency"] != currency:
        raise WalCorruptionError(f"Invalid payment endpoint {account}")


def _check_hold(hold, accounts, tick):
    _check_account(accounts, hold["account_id"], hold["currency"])
    original = natural(hold["original_amount"], "original_amount", 1)
    remaining = natural(hold["remaining_amount"], "remaining_amount")
    created = natural(hold["created_tick"], "creation tick")
    expires = natural(hold["expires_tick"], "expiry tick")
    if created > tick or expires <= created or remaining > original:
        raise WalCorruptionError("Invalid hold bounds")
    if hold["status"] == "ACTIVE":
        if remaining == 0 or expires <= tick:
            raise WalCorruptionError("Expired or empty active hold")
    elif hold["status"] in ("RELEASED", "EXPIRED", "CAPTURED"):
        if remaining or (hold["status"] == "EXPIRED" and expires > tick):
            raise WalCorruptionError("Invalid terminal hold")
    else:
        raise WalCorruptionError("Unknown hold state")


def _check_capture(cid, row, accounts, holds):
    cap = CaptureRecord(**row)
    if cap.capture_id != cid or cap.hold_id not in holds:
        raise WalCorruptionError("Invalid capture linkage")
    owner = holds[cap.hold_id]
    if (
        cap.source_account != owner["account_id"]
        or cap.source_currency != owner["currency"]
    ):
        raise WalCorruptionError("Capture source does not match hold")
    _check_account(accounts, cap.merchant_account, cap.target_currency)
    for endpoint, value in (
        (cap.fee_account, cap.fee_amount),
        (cap.dust_account, cap.dust_amount),
    ):
        if endpoint is not None or value:
            _check_account(accounts, endpoint, cap.target_currency)
    rate = FxRate(cap.fx_num, cap.fx_den)
    expected = compute_fx_settlement(
        cap.source_amount,
        rate,
        cap.fee_bps,
        has_dust_account=cap.dust_account is not None,
    )
    if expected != (
        cap.target_gross,
        cap.merchant_net,
        cap.fee_amount,
        cap.dust_amount,
    ):
        raise WalCorruptionError("Capture allocation does not reconcile")
    return cap


def _check_refunds(captures, refunds):
    fields = (
        "source_amount",
        "target_gross",
        "merchant_net",
        "fee_amount",
        "dust_amount",
    )
    totals = defaultdict(lambda: defaultdict(int))
    for refund in refunds.values():
        cid = refund["capture_id"]
        if cid not in captures:
            raise WalCorruptionError("Refund without capture")
        for name in fields:
            totals[cid][name] += natural(refund[name], name)
    for cid, cap in captures.items():
        for name in fields:
            if totals[cid][name] != getattr(cap, "refunded_" + name):
                raise WalCorruptionError("Refund totals disagree")
            if totals[cid][name] > getattr(cap, name):
                raise WalCorruptionError("Excessive refund")


def _check_registry(data):
    registry = data["registry"]
    accounts = registry.get("accounts", {})
    groups = registry.get("groups", {})
    for group in groups.values():
        natural(group.get("credit_limit", 0), "group credit")
    for account in accounts.values():
        natural(account.get("credit_limit", 0), "account credit")
        gid = account.get("group_id")
        if gid is not None and (
            gid not in groups or groups[gid]["currency"] != account["currency"]
        ):
            raise WalCorruptionError("Invalid group membership")
    return accounts


def validate_integrity(data):
    try:
        accounts = _check_registry(data)
        tick = data.get("tick", 0)
        state = data.get("holds_state", {})
        holds = state.get("holds", {})
        for hold in holds.values():
            _check_hold(hold, accounts, tick)
        captures = {}
        captured = defaultdict(int)
        for cid, row in state.get("captures", {}).items():
            cap = _check_capture(cid, row, accounts, holds)
            captures[cid] = cap
            captured[cap.hold_id] += cap.source_amount
        for hid, hold in holds.items():
            allocated = captured[hid] + hold["remaining_amount"]
            if allocated > hold["original_amount"]:
                raise WalCorruptionError("Overcaptured hold")
            if (
                hold["status"] in ("ACTIVE", "CAPTURED")
                and allocated != hold["original_amount"]
            ):
                raise WalCorruptionError("Missing capture")
        _check_refunds(captures, state.get("refunds", {}))
        for key, receipt in data.get("idempotency", {}).items():
            if not key or natural(receipt["lsn"], "receipt LSN", 1) > data["base_lsn"]:
                raise WalCorruptionError("Invalid idempotency receipt")
            if natural(receipt["epoch"], "receipt epoch", 1) > data.get("max_epoch", 1):
                raise WalCorruptionError("Idempotency receipt from later epoch")
    except WalCorruptionError:
        raise
    except (KeyError, AttributeError, TypeError, ValueError, ChronoError) as exc:
        raise WalCorruptionError("Invalid ledger snapshot") from exc
