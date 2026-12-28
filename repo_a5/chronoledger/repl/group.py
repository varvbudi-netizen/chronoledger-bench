"""In-process replication coordinator using only the service's public wire contract."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from threading import RLock
from typing import Any

from ..routing import identifier
from ..types import FencingError, ValidationError


@dataclass(frozen=True)
class ReplicaStatus:
    node_id: str
    role: str
    epoch: int
    lsn: int
    committed: int
    format_floor: int

    @classmethod
    def read(cls, service, partition):
        return cls(
            service.node_id,
            service.role(partition),
            service.epoch(partition),
            service.current_lsn(partition),
            service.committed_lsn(partition),
            service.format_floor(partition),
        )


@dataclass(frozen=True)
class Delivery:
    source: str
    target: str
    partition: str
    bundle: dict[str, Any]


class ReplicaGroup:
    """One explicitly coordinated replication group per partition.

    Delivery is split into export and receive so applications can schedule
    transport separately. Only successful durable applies count as acknowledgments.
    """

    def __init__(self, partition, services, leader_id):
        self.partition = identifier(partition, "partition")
        self.services = {}
        for service in services:
            if service.node_id in self.services:
                raise ValidationError("Duplicate replica identity")
            self.services[service.node_id] = service
        if len(self.services) != 3:
            raise ValidationError("Expected three replicas")
        if leader_id not in self.services:
            raise ValidationError("Unknown group leader")
        self.leader_id = leader_id
        self._lock = RLock()
        self._repair = set()

    @property
    def leader(self):
        return self.services[self.leader_id]

    def _peer(self, node_id):
        if node_id not in self.services:
            raise ValidationError(f"Unknown peer {node_id}")
        return self.services[node_id]

    def followers(self):
        return [name for name in self.services if name != self.leader_id]

    def status(self):
        with self._lock:
            return {
                key: ReplicaStatus.read(service, self.partition)
                for key, service in self.services.items()
            }

    def lag(self):
        states = self.status()
        head = states[self.leader_id].lsn
        return {key: head - state.lsn for key, state in states.items()}

    def prepare(self, target, *, from_lsn=None):
        with self._lock:
            if target == self.leader_id:
                raise ValidationError("Cannot replicate to self")
            service = self._peer(target)
            if from_lsn is None:
                from_lsn = (
                    0 if target in self._repair else service.current_lsn(self.partition)
                )
            packet = self.leader.export_replication(self.partition, from_lsn)
            return Delivery(self.leader_id, target, self.partition, packet)

    def receive(self, delivery):
        if delivery.partition != self.partition:
            raise ValidationError("Wrong partition")
        target = self._peer(delivery.target)
        if delivery.source != self.leader_id:
            raise FencingError("Sender no longer leads this partition")
        return target.apply_replication(self.partition, delivery.bundle)

    def sync(self, targets=None):
        with self._lock:
            targets = self.followers() if targets is None else list(targets)
            deliveries = [self.prepare(key) for key in targets]
            acknowledgments = {}
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = [(d, pool.submit(self.receive, d)) for d in deliveries]
                for delivery, future in results:
                    applied = future.result()
                    self._repair.discard(delivery.target)
                    acknowledgments[delivery.target] = min(
                        delivery.bundle["leader_lsn"], applied["lsn"]
                    )
            confirmed = self.leader.ack_quorum(self.partition, acknowledgments)
            for name, position in acknowledgments.items():
                heartbeat = self.prepare(name, from_lsn=position)
                self.receive(heartbeat)
            return confirmed

    def promote(self, target):
        with self._lock:
            candidate = self._peer(target)
            states = self.status()
            required = max(state.committed for state in states.values())
            if states[target].lsn < required:
                raise FencingError("Candidate behind confirmed prefix")
            epoch = max(state.epoch for state in states.values()) + 1
            for name, service in self.services.items():
                if name != target:
                    service.set_role(self.partition, "FOLLOWER", epoch=epoch)
            result = candidate.promote_leader(
                self.partition, epoch, required_committed_lsn=required
            )
            self._repair = {
                name
                for name, state in states.items()
                if name != target and state.lsn > required
            }
            self.leader_id = target
            return result

    def verify(self, tenants):
        states = self.status()
        leader = states[self.leader_id]
        if leader.role != "LEADER":
            raise FencingError("Group has no active leader")
        for key, state in states.items():
            if key != self.leader_id and state.role != "FOLLOWER":
                raise FencingError("Multiple leaders")
            if state.epoch != leader.epoch:
                raise FencingError("Inconsistent epoch")
            if state.format_floor != leader.format_floor or state.lsn != leader.lsn:
                raise ValidationError("Replica has not caught up")
        result = {}
        for tenant in tenants:
            if self.leader.partition_for(tenant) != self.partition:
                raise ValidationError("Wrong tenant for group")
            digests = {
                service.state_digest(tenant) for service in self.services.values()
            }
            if len(digests) != 1:
                raise ValidationError(f"Divergent replica state for {tenant}")
            result[tenant] = digests.pop()
        return result
