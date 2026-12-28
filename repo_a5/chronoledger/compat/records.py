"""Check wire payloads before dispatch to stateful ledger validators."""

from __future__ import annotations

from ..types import WalCorruptionError
from .formats import natural


def _text(payload, name):
    value = payload.get(name)
    if not isinstance(value, str) or not value:
        raise WalCorruptionError(f"Missing or invalid {name}")
    return value


def _object(value, name):
    if not isinstance(value, dict):
        raise WalCorruptionError(f"Expected object for {name}")
    return value


def _array(value, name):
    if not isinstance(value, (tuple, list)):
        raise WalCorruptionError(f"Expected array for {name}")
    return value


def _postings(payload):
    legs = _array(payload.get("postings"), "postings")
    if len(legs) < 2:
        raise WalCorruptionError("Incomplete posting")
    for leg in legs:
        if len(_array(leg, "posting leg")) != 2:
            raise WalCorruptionError("Invalid posting arity")
        account, amount = leg
        if not isinstance(account, str) or not account or type(amount) is not int:
            raise WalCorruptionError("Invalid posting leg")
    if "kind" in payload:
        _text(payload, "currency")
        if payload["kind"] not in ("DEPOSIT", "TRANSFER"):
            raise WalCorruptionError("Invalid payment instruction")


def _hold(payload):
    _text(payload, "hold_id")
    _text(payload, "account_id")
    _text(payload, "currency")
    natural(payload.get("amount"), "amount", 1)
    natural(payload.get("ttl_ticks"), "ttl_ticks", 1)
    natural(payload.get("created_tick", 0), "created_tick")


def _batch(payload):
    items = _array(payload.get("ops"), "ops")
    if not items:
        raise WalCorruptionError("Empty transaction")
    references = set()
    for item in items:
        if len(_array(item, "operation")) != 2:
            raise WalCorruptionError("Malformed transaction item")
        kind, body = item
        _object(body, "operation")
        if kind == "POSTINGS":
            _postings(body)
            if "reference" in body:
                ref = _text(body, "reference")
                if ref in references:
                    raise WalCorruptionError("Duplicate instruction reference")
                references.add(ref)
        elif kind == "PLACE_HOLD":
            _hold(body)
        else:
            raise WalCorruptionError("Unknown transaction operation")


def _allocation(payload):
    natural(payload.get("source_amount"), "source_amount", 1)
    for name in ("target_gross", "merchant_net", "fee_amount", "dust_amount"):
        natural(payload.get(name), name)
    if payload["target_gross"] != sum(
        payload[key] for key in ("merchant_net", "fee_amount", "dust_amount")
    ):
        raise WalCorruptionError("Settlement totals disagree")


def _capture(payload):
    _text(payload, "hold_id")
    natural(payload.get("amount"), "amount", 1)
    row = _object(payload.get("capture"), "capture")
    for name in (
        "capture_id",
        "hold_id",
        "source_account",
        "merchant_account",
        "source_currency",
        "target_currency",
    ):
        _text(row, name)
    for name in ("fee_account", "dust_account"):
        if name not in row:
            raise WalCorruptionError(f"Missing {name}")
        if row[name] is not None:
            _text(row, name)
    natural(row.get("fx_num"), "fx_num", 1)
    natural(row.get("fx_den"), "fx_den", 1)
    natural(row.get("fee_bps"), "fee_bps")
    _allocation(row)
    _postings(payload)


def validate_payload(op, payload):
    _object(payload, "payload")
    if op in ("CREATE_ACCOUNT", "CREATE_GROUP"):
        _text(payload, "currency")
        natural(payload.get("credit_limit", 0), "credit_limit")
        if op == "CREATE_ACCOUNT":
            _text(payload, "account_id")
            if payload.get("group_id") is not None:
                _text(payload, "group_id")
        else:
            _text(payload, "group_id")
    elif op == "POSTINGS":
        _postings(payload)
    elif op == "TX_BUNDLE":
        _batch(payload)
    elif op == "PLACE_HOLD":
        _hold(payload)
    elif op == "RELEASE_HOLD":
        _text(payload, "hold_id")
    elif op == "HOLD_EXPIRE":
        natural(payload.get("new_tick"), "new_tick")
        expired = _array(payload.get("expired_holds"), "expired_holds")
        if any(not isinstance(hid, str) or not hid for hid in expired):
            raise WalCorruptionError("Invalid hold expiry list")
    elif op == "CAPTURE_HOLD":
        _capture(payload)
    elif op == "PARTIAL_REFUND":
        _text(payload, "capture_id")
        _text(payload, "refund_id")
        _allocation(payload)
        _postings(payload)
    else:
        raise WalCorruptionError(f"Unknown log command {op}")
