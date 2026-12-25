"""Hold lifecycle state machine."""
from __future__ import annotations

from ..types import CaptureRecord, Hold, HoldStateError, ValidationError


class HoldManager:
    def __init__(self) -> None:
        self.holds: dict[str, Hold] = {}
        self.captures: dict[str, CaptureRecord] = {}
        self.refunds: dict[str, dict] = {}
        self.local_tick: int = 0

    def place_hold(
        self,
        hold_id: str,
        account_id: str,
        currency: str,
        amount: int,
        created_tick: int,
        ttl_ticks: int,
    ) -> Hold:
        if not hold_id:
            raise ValidationError("hold_id is required")
        if type(amount) is not int or amount <= 0:
            raise ValidationError("hold amount must be positive")
        if type(ttl_ticks) is not int or ttl_ticks <= 0:
            raise ValidationError("ttl_ticks must be positive")
        if hold_id in self.holds:
            raise HoldStateError(f"Hold {hold_id} already exists")
        hold = Hold(
            hold_id=hold_id,
            account_id=account_id,
            currency=currency,
            original_amount=amount,
            remaining_amount=amount,
            created_tick=created_tick,
            expires_tick=created_tick + ttl_ticks,
            status="ACTIVE",
        )
        self.holds[hold_id] = hold
        return hold

    def active_held_amount(self, account_id: str) -> int:
        total = 0
        for h in self.holds.values():
            if h.account_id == account_id and h.status == "ACTIVE" and h.expires_tick > self.local_tick:
                total += h.remaining_amount
        return total

    def active_held_for_accounts(self, account_ids: set[str]) -> int:
        total = 0
        for h in self.holds.values():
            if h.account_id in account_ids and h.status == "ACTIVE" and h.expires_tick > self.local_tick:
                total += h.remaining_amount
        return total

    def capture(self, hold_id: str, amount: int) -> Hold:
        hold = self.holds.get(hold_id)
        if hold is None:
            raise HoldStateError(f"Unknown hold: {hold_id}")
        if hold.status != "ACTIVE" or hold.expires_tick <= self.local_tick:
            raise HoldStateError(f"Hold {hold_id} is not active")
        if amount != hold.remaining_amount:
            raise HoldStateError("Only full single capture is supported")
        hold.remaining_amount = 0
        hold.status = "CAPTURED"
        return hold

    def release(self, hold_id: str) -> Hold:
        hold = self.holds.get(hold_id)
        if hold is None:
            raise HoldStateError(f"Unknown hold: {hold_id}")
        if hold.status != "ACTIVE":
            raise HoldStateError(f"Hold {hold_id} is not active")
        hold.remaining_amount = 0
        hold.status = "RELEASED"
        return hold

    def expire_up_to(self, tick: int) -> list[str]:
        self.local_tick = max(self.local_tick, tick)
        expired: list[str] = []
        for hid in sorted(self.holds):
            h = self.holds[hid]
            if h.status == "ACTIVE" and h.expires_tick <= self.local_tick:
                h.status = "EXPIRED"
                h.remaining_amount = 0
                expired.append(hid)
        return expired

    def to_dict(self) -> dict:
        return {
            "local_tick": self.local_tick,
            "holds": {
                hid: {
                    "account_id": h.account_id,
                    "currency": h.currency,
                    "original_amount": h.original_amount,
                    "remaining_amount": h.remaining_amount,
                    "created_tick": h.created_tick,
                    "expires_tick": h.expires_tick,
                    "status": h.status,
                }
                for hid, h in sorted(self.holds.items())
            },
            "captures": {
                cid: c.__dict__ for cid, c in sorted(self.captures.items())
            },
            "refunds": dict(sorted(self.refunds.items())),
        }

    def load_dict(self, data: dict) -> None:
        self.holds.clear()
        self.captures.clear()
        self.refunds.clear()
        self.local_tick = int(data.get("local_tick", 0))
        for hid, hd in (data.get("holds") or {}).items():
            self.holds[hid] = Hold(
                hold_id=hid,
                account_id=hd["account_id"],
                currency=hd["currency"],
                original_amount=int(hd["original_amount"]),
                remaining_amount=int(hd["remaining_amount"]),
                created_tick=int(hd["created_tick"]),
                expires_tick=int(hd["expires_tick"]),
                status=str(hd["status"]),
            )
        for cid, cd in (data.get("captures") or {}).items():
            self.captures[cid] = CaptureRecord(**cd)
        self.refunds = dict(data.get("refunds") or {})
