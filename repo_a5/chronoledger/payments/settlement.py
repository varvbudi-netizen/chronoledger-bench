"""Validate both economic allocation and ledger legs on payment replay."""

from __future__ import annotations

from collections import defaultdict

from ..ledger.fx import compute_fx_settlement
from ..types import (
    CaptureRecord,
    FxRate,
    HoldStateError,
    ValidationError,
    fx_clearing_account_id,
)
from .orders import customer_account


def _credit(legs, account, amount):
    if amount:
        if account is None:
            raise ValidationError("Missing settlement account")
        legs[account] += amount


def _compare(actual, expected):
    nonzero = {key: value for key, value in actual.items() if value}
    required = {key: value for key, value in expected.items() if value}
    if nonzero != required:
        raise ValidationError("Payment postings do not match settlement")


def validate_capture(book, payload):
    hold = book.holds.validate_capture(payload["hold_id"], payload["amount"])
    cap = CaptureRecord(**payload["capture"])
    if (
        not isinstance(cap.capture_id, str)
        or not cap.capture_id
        or cap.capture_id in book.holds.captures
    ):
        raise HoldStateError("Invalid or duplicate capture ID")
    if cap.hold_id != hold.hold_id or cap.source_account != hold.account_id:
        raise HoldStateError("Capture against a different hold")
    if cap.source_currency != hold.currency or cap.source_amount != payload["amount"]:
        raise HoldStateError("Capture denomination mismatch")
    if any(
        (
            cap.refunded_source_amount,
            cap.refunded_merchant_net,
            cap.refunded_target_gross,
            cap.refunded_dust_amount,
            cap.refunded_fee_amount,
        )
    ):
        raise HoldStateError("New capture contains refund state")
    for endpoint in (cap.merchant_account, cap.fee_account, cap.dust_account):
        if endpoint is not None:
            customer_account(endpoint)
            if book.registry.get_account(endpoint).currency != cap.target_currency:
                raise ValidationError("Settlement destination currency mismatch")
    rate = FxRate(cap.fx_num, cap.fx_den)
    if cap.source_currency == cap.target_currency and rate.num != rate.den:
        raise ValidationError("Invalid domestic rate")
    gross, net, fee, dust = compute_fx_settlement(
        cap.source_amount,
        rate,
        cap.fee_bps,
        has_dust_account=cap.dust_account is not None,
    )
    if (gross, net, fee, dust) != (
        cap.target_gross,
        cap.merchant_net,
        cap.fee_amount,
        cap.dust_amount,
    ):
        raise ValidationError("Invalid allocation")
    expected = defaultdict(int)
    expected[hold.account_id] -= cap.source_amount
    if cap.source_currency != cap.target_currency:
        expected[fx_clearing_account_id(cap.source_currency)] += cap.source_amount
        expected[fx_clearing_account_id(cap.target_currency)] -= gross
    _credit(expected, cap.merchant_account, net)
    _credit(expected, cap.fee_account, fee)
    _credit(expected, cap.dust_account, dust)
    actual = book.ledger.validate_postings(payload["postings"])
    _compare(actual, expected)
    actual[hold.account_id] += cap.source_amount
    book._validate_limits(actual)


def validate_refund(book, cap, payload):
    expected = defaultdict(int)
    expected[cap.source_account] += payload["source_amount"]
    expected[fx_clearing_account_id(cap.source_currency)] -= payload["source_amount"]
    expected[fx_clearing_account_id(cap.target_currency)] += payload["target_gross"]
    _credit(expected, cap.merchant_account, -payload["merchant_net"])
    _credit(expected, cap.fee_account, -payload["fee_amount"])
    _credit(expected, cap.dust_account, -payload["dust_amount"])
    actual = book.ledger.validate_postings(payload["postings"])
    _compare(actual, expected)
    book._validate_limits(actual)
