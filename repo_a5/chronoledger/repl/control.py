"""Durable partition-local replication metadata outside the logical LSN stream."""

from dataclasses import dataclass

from ..compat.formats import natural, parse, seal, unseal
from ..routing import identifier, require_integer
from ..types import FencingError, ValidationError, WalCorruptionError


def check_role(role):
    if role not in ("LEADER", "FOLLOWER"):
        raise ValidationError(f"Unknown role {role!r}")
    return role


@dataclass(frozen=True)
class Progress:
    epoch: int
    committed: int

    @classmethod
    def read(cls, node):
        path = f"{node.root}/replication.json"
        if not node.vfs.exists(path):
            return cls(node.epoch, 0)
        data = unseal(parse(node.vfs.read_bytes(path)))
        epoch = natural(data.get("epoch"), "epoch", 1)
        committed = natural(data.get("committed"), "commit index")
        if committed > node.current_lsn:
            raise WalCorruptionError("Missing committed log prefix")
        return cls(max(epoch, node.epoch), committed)

    def write(self, node):
        tmp = f"{node.root}/replication.tmp"
        path = f"{node.root}/replication.json"
        payload = {"epoch": self.epoch, "committed": self.committed}
        node.vfs.write_bytes(tmp, seal(payload))
        node.vfs.fsync(tmp)
        node.vfs.rename(tmp, path)
        node.vfs.fsync_dir(node.root or "/")


class ReplicaControl:
    def __init__(self, node, role, quorum_size):
        self.node = node
        self.role = check_role(role)
        self.quorum_size = require_integer(quorum_size, "quorum_size", 1)
        self.progress = Progress.read(node)
        self.node.set_epoch(self.progress.epoch)

    @property
    def committed(self):
        if self.quorum_size == 1:
            return self.node.current_lsn
        return self.progress.committed

    def require_leader(self):
        if self.role != "LEADER":
            raise FencingError("Only a leader can perform this operation")

    def _advance(self, epoch, confirmed):
        if type(epoch) is not int or epoch < self.node.epoch:
            raise FencingError("Stale epoch")
        if confirmed > self.node.current_lsn:
            raise FencingError("Unconfirmed log prefix")
        updated = Progress(epoch, max(self.committed, confirmed))
        if self.progress != updated:
            updated.write(self.node)
            self.progress = updated
        self.node.set_epoch(epoch)

    def describe(self):
        return {
            "epoch": self.node.epoch,
            "role": self.role,
            "lsn": self.node.current_lsn,
            "committed_lsn": self.committed,
            "format_floor": self.node.format_floor,
        }

    def set_role(self, role, epoch=None):
        check_role(role)
        epoch = self.node.epoch if epoch is None else epoch
        self._advance(epoch, self.committed)
        self.role = role
        return self.describe()

    def promote(self, new_epoch, required):
        require_integer(required, "required_committed_lsn")
        if type(new_epoch) is not int or new_epoch <= self.node.epoch:
            raise FencingError("Promotion requires a newer epoch")
        self._advance(new_epoch, required)
        self.role = "LEADER"
        self.node.repl_stream.clear()
        return self.describe()

    def acknowledge(self, replica_lsns):
        self.require_leader()
        if not isinstance(replica_lsns, dict):
            raise ValidationError("Expected a mapping of replica IDs to LSNs")
        latest = self.node.current_lsn
        confirmed = [latest]
        for replica, lsn in replica_lsns.items():
            identifier(replica, "replica")
            require_integer(lsn, "replica LSN")
            if replica != self.node.node_id:
                confirmed.append(min(lsn, latest))
        if len(confirmed) >= self.quorum_size:
            confirmed.sort(reverse=True)
            self._advance(self.node.epoch, confirmed[self.quorum_size - 1])
        return self.committed

    def follow(self, epoch, committed):
        newer = epoch > self.node.epoch
        self._advance(epoch, min(committed, self.node.current_lsn))
        if newer:
            self.role = "FOLLOWER"
