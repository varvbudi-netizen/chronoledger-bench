"""Sparse serialization graph indexed by the keys touched by overlapping snapshots."""

from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from dataclasses import dataclass

from ..types import SerializationError


@dataclass(frozen=True)
class Write:
    lsn: int
    tx_id: int


@dataclass(frozen=True)
class Dependencies:
    incoming: set[int]
    outgoing: set[int]


class ConflictGraph:
    """Track version order and read-before-write edges until the last snapshot exits.

    Only consecutive writers need a direct version-order edge. For a read, the
    visible writer and the first subsequent writer delimit its legal position.
    """

    def __init__(self):
        self._chains = defaultdict(list)
        self._readers = defaultdict(set)
        self._edges = defaultdict(set)

    def dependencies(self, tx):
        incoming = set()
        outgoing = set()
        for key in tx.read_keys():
            chain = self._chains.get(key)
            if not chain:
                continue
            index = bisect_right(chain, tx.snapshot_lsn, key=lambda event: event.lsn)
            if index:
                incoming.add(chain[index - 1].tx_id)
            if index < len(chain):
                outgoing.add(chain[index].tx_id)
        for key in tx.write_keys():
            chain = self._chains.get(key)
            if chain:
                latest = chain[-1]
                if key[0] == "acc" and latest.lsn > tx.snapshot_lsn:
                    raise SerializationError(f"Concurrent writers on {key[1]}")
                incoming.add(latest.tx_id)
            incoming.update(self._readers.get(key, ()))
        return Dependencies(incoming, outgoing)

    def validate(self, tx):
        links = self.dependencies(tx)
        if not links.incoming or not links.outgoing:
            return
        frontier = list(links.outgoing)
        visited = set()
        while frontier:
            current = frontier.pop()
            if current in links.incoming:
                raise SerializationError("Serialization cycle")
            if current in visited:
                continue
            visited.add(current)
            frontier.extend(self._edges.get(current, set()) - visited)

    def publish(self, tx, lsn):
        links = self.dependencies(tx)
        for parent in links.incoming:
            self._edges[parent].add(tx.tx_id)
        self._edges[tx.tx_id].update(links.outgoing)
        event = Write(lsn, tx.tx_id)
        writes = tx.write_keys()
        for key in writes:
            self._chains[key].append(event)
            self._readers.pop(key, None)
        for key in tx.read_keys() - writes:
            # Readers of obsolete versions already have an edge to the next version.
            chain = self._chains.get(key)
            if not chain or chain[-1].lsn <= tx.snapshot_lsn:
                self._readers[key].add(tx.tx_id)

    def clear(self):
        self._chains.clear()
        self._readers.clear()
        self._edges.clear()
