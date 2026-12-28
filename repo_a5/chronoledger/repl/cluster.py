"""Deterministic multi-node cluster harness with controllable packet delivery."""

from __future__ import annotations

import random
from typing import Any


class DeterministicCluster:
    """Runs a 3-node leader/follower cluster with deterministic fault injection."""

    def __init__(self, nodes: list[Any], seed: int = 0) -> None:
        self.nodes = list(nodes)
        self.leader_idx = 0
        self.rng = random.Random(seed)
        self.in_flight: list[tuple[int, list[Any], bytes | None]] = []

    @property
    def leader(self) -> Any:
        return self.nodes[self.leader_idx]

    def promote(self, new_leader_idx: int) -> int:
        self.leader_idx = new_leader_idx
        new_epoch = max(n.epoch for n in self.nodes) + 1
        self.nodes[new_leader_idx].set_epoch(new_epoch)
        return new_epoch

    def enqueue_replication(self, target_idx: int, from_lsn: int | None = None) -> None:
        follower = self.nodes[target_idx]
        since = follower.current_lsn if from_lsn is None else from_lsn
        recs, snap = self.leader.export_wal_since(since)
        self.in_flight.append((target_idx, recs or [], snap))

    def deliver_all(self, *, reorder: bool = False, duplicate: bool = False) -> int:
        queue = list(self.in_flight)
        self.in_flight.clear()
        if reorder:
            self.rng.shuffle(queue)
        delivered = 0
        for target_idx, recs, snap in queue:
            payload = list(recs)
            if reorder and len(payload) > 1:
                self.rng.shuffle(payload)
            if duplicate and payload:
                payload = payload + payload[: max(1, len(payload) // 2)]
            delivered += self.nodes[target_idx].apply_replicated(
                payload, snapshot_bytes=snap
            )
        return delivered

    def sync_all(self) -> None:
        for idx in range(len(self.nodes)):
            if idx == self.leader_idx:
                continue
            self.enqueue_replication(idx)
        self.deliver_all(reorder=False, duplicate=False)
