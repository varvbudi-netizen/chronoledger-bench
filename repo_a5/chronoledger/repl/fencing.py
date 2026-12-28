"""Leader epoch fencing guard."""

from __future__ import annotations

from ..types import FencingError


class FencingGuard:
    def __init__(self, initial_epoch: int = 1) -> None:
        self.max_seen_epoch: int = max(1, int(initial_epoch))

    def validate_and_advance(self, epoch: int) -> int:
        if type(epoch) is not int or epoch < 1:
            raise FencingError(f"Invalid epoch: {epoch}")
        if epoch < self.max_seen_epoch:
            raise FencingError(f"Stale epoch {epoch} < current {self.max_seen_epoch}")
        if epoch > self.max_seen_epoch:
            self.max_seen_epoch = epoch
        return self.max_seen_epoch

    def reset(self, epoch: int = 1) -> None:
        self.max_seen_epoch = max(1, int(epoch))
