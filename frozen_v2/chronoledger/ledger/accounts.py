"""Account and VaultGroup registry."""

from __future__ import annotations

from ..types import (
    Account,
    ValidationError,
    VaultGroup,
    fx_clearing_account_id,
    treasury_account_id,
)


class AccountRegistry:
    def __init__(self) -> None:
        self.groups: dict[str, VaultGroup] = {}
        self.accounts: dict[str, Account] = {}
        self.group_members: dict[str, set[str]] = {}

    def ensure_system_accounts(self, currency: str) -> None:
        for sys_id in (treasury_account_id(currency), fx_clearing_account_id(currency)):
            if sys_id not in self.accounts:
                self.accounts[sys_id] = Account(
                    account_id=sys_id,
                    currency=currency,
                    group_id=None,
                    credit_limit=10**18,
                )

    def validate_group(
        self, group_id: str, currency: str, credit_limit: int = 0
    ) -> VaultGroup | None:
        if (
            not isinstance(group_id, str)
            or not group_id
            or not isinstance(currency, str)
            or not currency
        ):
            raise ValidationError("group_id and currency are required")
        if type(credit_limit) is not int or credit_limit < 0:
            raise ValidationError("credit_limit must be a non-negative integer")
        if group_id in self.groups:
            existing = self.groups[group_id]
            if existing.currency != currency or existing.credit_limit != credit_limit:
                raise ValidationError(
                    f"VaultGroup {group_id} already exists with different parameters"
                )
            return existing
        return None

    def create_group(
        self, group_id: str, currency: str, credit_limit: int = 0
    ) -> VaultGroup:
        existing = self.validate_group(group_id, currency, credit_limit)
        if existing is not None:
            return existing
        self.ensure_system_accounts(currency)
        grp = VaultGroup(
            group_id=group_id, currency=currency, credit_limit=credit_limit
        )
        self.groups[group_id] = grp
        self.group_members.setdefault(group_id, set())
        return grp

    def validate_account(
        self,
        account_id: str,
        currency: str,
        *,
        group_id: str | None = None,
        credit_limit: int = 0,
    ) -> Account | None:
        if (
            not isinstance(account_id, str)
            or not account_id
            or not isinstance(currency, str)
            or not currency
        ):
            raise ValidationError("account_id and currency are required")
        if type(credit_limit) is not int or credit_limit < 0:
            raise ValidationError("credit_limit must be a non-negative integer")
        if group_id is not None:
            if not isinstance(group_id, str):
                raise ValidationError("Invalid group identifier")
            grp = self.groups.get(group_id)
            if grp is None:
                raise ValidationError(f"Unknown vault group: {group_id}")
            if grp.currency != currency:
                raise ValidationError(
                    f"Account currency {currency} != group currency {grp.currency}"
                )
        if account_id in self.accounts:
            existing = self.accounts[account_id]
            if (
                existing.currency != currency
                or existing.group_id != group_id
                or existing.credit_limit != credit_limit
            ):
                raise ValidationError(
                    f"Account {account_id} already exists with different parameters"
                )
            return existing
        return None

    def create_account(
        self,
        account_id: str,
        currency: str,
        *,
        group_id: str | None = None,
        credit_limit: int = 0,
    ) -> Account:
        existing = self.validate_account(
            account_id, currency, group_id=group_id, credit_limit=credit_limit
        )
        if existing is not None:
            return existing
        self.ensure_system_accounts(currency)
        acc = Account(
            account_id=account_id,
            currency=currency,
            group_id=group_id,
            credit_limit=credit_limit,
        )
        self.accounts[account_id] = acc
        if group_id is not None:
            self.group_members.setdefault(group_id, set()).add(account_id)
        return acc

    def get_account(self, account_id: str) -> Account:
        if not isinstance(account_id, str):
            raise ValidationError("Invalid account ID")
        acc = self.accounts.get(account_id)
        if acc is None:
            raise ValidationError(f"Unknown account: {account_id}")
        return acc

    def get_group(self, group_id: str) -> VaultGroup:
        if not isinstance(group_id, str):
            raise ValidationError("Invalid group ID")
        grp = self.groups.get(group_id)
        if grp is None:
            raise ValidationError(f"Unknown vault group: {group_id}")
        return grp

    def to_dict(self) -> dict:
        return {
            "groups": {
                gid: {"currency": g.currency, "credit_limit": g.credit_limit}
                for gid, g in sorted(self.groups.items())
            },
            "accounts": {
                aid: {
                    "currency": a.currency,
                    "group_id": a.group_id,
                    "credit_limit": a.credit_limit,
                }
                for aid, a in sorted(self.accounts.items())
            },
        }

    def load_dict(self, data: dict) -> None:
        self.groups.clear()
        self.accounts.clear()
        self.group_members.clear()
        for gid, gd in (data.get("groups") or {}).items():
            self.create_group(gid, gd["currency"], int(gd.get("credit_limit", 0)))
        for aid, ad in (data.get("accounts") or {}).items():
            self.create_account(
                aid,
                ad["currency"],
                group_id=ad.get("group_id"),
                credit_limit=int(ad.get("credit_limit", 0)),
            )
