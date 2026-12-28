"""Composition root for a service partition."""

from ..api import ChronoNode
from ..repl.control import ReplicaControl


class Replica(ChronoNode):
    def __init__(
        self,
        volume,
        *,
        partition_id,
        node_id,
        tenants,
        epoch,
        role,
        quorum_size,
        retention_lsn_window,
    ):
        self.partition_id = partition_id
        self.initial_role = role
        self.quorum_size = quorum_size
        self.control = None
        super().__init__(
            volume,
            node_id=node_id,
            tenants=tenants,
            epoch=epoch,
            retention_lsn_window=retention_lsn_window,
        )

    def recover(self):
        role = self.control.role if self.control else self.initial_role
        self.recovery_failed = True
        super().recover()
        self.control = ReplicaControl(self, role, self.quorum_size)
        self.recovery_failed = False
        return self.control.describe()
