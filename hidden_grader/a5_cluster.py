"""Parent-owned storage, payment rail and deterministic A5 resident cluster."""
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack
from copy import deepcopy
import json
from pathlib import Path
import socket
import subprocess
import sys
import threading
from queue import Queue

from .resident_ipc import HERE, Resident, Storage, _listeners
from .resident_wire import Channel, reply

N1, N2, N3 = ("node-1", "node-2", "node-3")
A, B = "tenant-a", "tenant-b"
WAIT = 5


def require(condition, detail):
    if not condition:
        raise AssertionError(detail)


class RemoteError(RuntimeError):
    def __init__(self, code, name, message):
        self.code = code
        self.name = name
        super().__init__(f"{name} ({code}): {message}")


def expect(code, func, *args, **kwargs):
    try:
        func(*args, **kwargs)
    except RemoteError as exc:
        require(exc.code == code, f"expected {code}, got {exc}")
        return exc
    raise AssertionError(f"missing {code}")


class TrustedBankRail:
    def __init__(self):
        self.lock = threading.RLock()
        self.active_epoch = 1
        self.plan = {}
        self.records = {}
        self.effects = {}
        self.audit = []

    def program(self, bank_key, outcome):
        if outcome not in ("SETTLED", "TIMEOUT", "REJECTED"):
            raise ValueError(outcome)
        with self.lock:
            self.plan[bank_key] = outcome

    def fence(self, epoch):
        with self.lock:
            self.active_epoch = max(self.active_epoch, epoch)

    def submit(self, bank_key, payload, epoch, *, node=None):
        with self.lock:
            key = bank_key
            ref = None
            if epoch < self.active_epoch:
                status = "STALE_EPOCH"
            elif key in self.records:
                original, status, ref = self.records[key]
                if original != payload:
                    status, ref = "CONFLICT", None
            else:
                status = self.plan.pop(key, "SETTLED")
                final = "SETTLED" if status == "TIMEOUT" else status
                if final == "SETTLED":
                    ref = f"bank-{len(self.effects) + 1}"
                    self.effects[key] = deepcopy(payload)
                self.records[key] = deepcopy(payload), final, ref
                if status == "TIMEOUT":
                    ref = None
            self.audit.append(dict(method="submit", node=node, bank_key=key,
                                   payload=deepcopy(payload), epoch=epoch,
                                   active_epoch=self.active_epoch, status=status, bank_ref=ref))
            return dict(status=status, bank_ref=ref)

    def lookup(self, bank_key, *, node=None):
        with self.lock:
            _, status, ref = self.records.get(bank_key, (None, "NOT_FOUND", None))
            self.audit.append(dict(method="lookup", node=node, bank_key=bank_key,
                                   status=status, bank_ref=ref))
            return dict(status=status, bank_ref=ref)


class Gate:
    """Park only the matching I/O reply. No receiver waits on a barrier."""
    def __init__(self, hook, phase):
        if hook not in ("BANK_SUBMIT", "WAL_FSYNC", "SNAPSHOT_FSYNC"):
            raise ValueError(hook)
        if phase not in ("BEFORE_DURABLE", "AFTER_DURABLE"):
            raise ValueError(phase)
        self.hook, self.phase = hook, phase
        self.resume = None
        self.closed = True
        self.blocked = threading.Event()

    def wait_blocked(self, timeout=WAIT):
        return self.blocked.wait(timeout)

    def is_closed(self):
        return self.closed

    def check(self, task):
        if not self.wait_blocked():
            if task.done():
                task.result()
            raise TimeoutError(f"missing {self.hook} barrier")
        require(self.closed and not task.done() and self.request_id == task.request_id,
                f"wrong request at {self.hook}")

    def release(self):
        self.closed = False
        if self.resume:
            resume, self.resume = self.resume, None
            resume()


def listeners(stack):
    try:
        return _listeners(stack)
    except OSError:  # Windows or a TMPDIR longer than sockaddr_un.sun_path
        pair = []
        for _ in range(2):
            sock = stack.enter_context(socket.socket(socket.AF_INET))
            sock.bind(("127.0.0.1", 0))
            sock.listen(1)
            sock.settimeout(WAIT)
            pair.append(sock)
        return pair


class Node(Resident):
    def __init__(self, repo, node_id, cluster):
        super().__init__(repo)
        self.cluster, self.node_id = cluster, node_id
        self.actors = sorted(set(cluster.partitions.values()))
        self.channels, self.threads = [], []
        self.epoch = 1
        self.role = "LEADER" if node_id == N1 else "FOLLOWER"
        self.write_count = dict.fromkeys(self.actors, 0)

    def volume(self, actor):
        if actor not in self.actors:
            raise ValueError(actor)
        return self.storage.open(self.node_id, actor)

    def start(self, recover=False):
        if self.process:
            raise RuntimeError("already running")
        self.channels, self.threads = [], []
        self.lock, self.events = threading.Lock(), Queue()
        self.pending, self.failure, self.stopping = {}, None, False
        try:
            with ExitStack() as stack:
                pair = listeners(stack)
                self.transport = pair[0].family.name
                endpoints = json.dumps([s.getsockname() for s in pair])
                self.process = subprocess.Popen(
                    [sys.executable, "-I", "-B", str(HERE / "resident_worker_a5.py"),
                     str(self.repo), endpoints], cwd=self.repo, stdin=subprocess.DEVNULL)
                for sock in pair:
                    self.channels.append(Channel(sock.accept()[0]))
            self.control, self.io = self.channels
            for channel in self.channels:
                thread = threading.Thread(target=self._receive, args=(channel,), daemon=True)
                self.threads.append(thread)
                thread.start()
            self.initialize("INIT", recover)
        except BaseException:
            self.kill()
            raise

    def initialize(self, kind, recover):
        self.writes = {p: set() for p in self.actors}
        options = dict(node_id=self.node_id, epoch=self.epoch, role=self.role,
                       partitions=self.cluster.partitions, retention_lsn_window=3,
                       quorum_size=self.cluster.quorum)
        self.version = self.request(kind, "*", options=options, recover=recover).result(WAIT)

    def reset(self, scenario):
        if self.pending or self.gates:
            raise RuntimeError("reset requires idle node")
        self.storage, self.scenario = Storage(), scenario
        self.initialize("RESET", False)

    def request(self, kind, actor, **body):
        # I-B wraps JSON errors in RuntimeError. Preserve the public code.
        result = Future()

        def done(task):
            try:
                value = task.result()
            except Exception as exc:
                if isinstance(exc, RuntimeError) and exc.args and isinstance(exc.args[0], dict):
                    exc = RemoteError(**exc.args[0])
                result.set_exception(exc)
            else:
                result.set_result(value)

        task = self._request(kind, actor, **body)
        result.request_id = task.request_id
        task.add_done_callback(done)
        return result

    def arm_gate(self, actor, hook, phase="BEFORE_DURABLE"):
        if actor in self.gates or actor not in self.actors:
            raise ValueError(actor)
        gate = self.gates[actor] = Gate(hook, phase)
        return gate

    def _io_request(self, msg):
        actor = msg["actor_id"]
        (_, name, args), = msg["ops"]
        hook = None
        if name == "fsync":
            if args[0].endswith(".wal"):
                hook = "WAL_FSYNC"
            elif "/snapshots/" in args[0]:
                hook = "SNAPSHOT_FSYNC"
        elif name == "submit":
            hook = "BANK_SUBMIT"

        def perform():
            try:
                if name in ("submit", "lookup"):
                    value = getattr(self.cluster.bank, name)(*args, node=self.node_id)
                else:
                    if name in ("write_bytes", "append_bytes", "unlink", "truncate", "rename"):
                        self.write_count[actor] += 1
                    value = self._perform(actor, msg["ops"])
                return dict(value=value)
            except Exception as exc:
                return dict(error=type(exc).__name__)

        def respond(kind, value=None):
            if not self.stopping:
                self.io.send(reply(msg, kind, seq=msg["seq"], **(value or perform())))

        gate = self.gates.get(actor)
        if gate and hook == gate.hook and gate.closed and not gate.resume:
            value = perform() if gate.phase == "AFTER_DURABLE" else None
            gate.request_id = msg["request_id"]
            gate.resume = lambda: respond("RELEASE", value)
            self.io.send(reply(msg, "IO_REPLY", seq=msg["seq"], blocked=msg["seq"]))
            gate.blocked.set()
        else:
            respond("IO_REPLY")


class A5Cluster:
    def __init__(self, candidate, *, size=3, roots=None, partitions=None):
        if size not in (1, 3):
            raise ValueError(size)
        self.partitions = partitions or {A: "A", B: "B"}
        self.quorum = 1 if size == 1 else 2
        self.bank = TrustedBankRail()
        self.clock = {}
        self.leader = N1
        self.nodes = {n: Node((roots or {}).get(n, candidate), n, self)
                      for n in (N1, N2, N3)[:size]}
        self.confirmed = dict.fromkeys(self.partitions.values(), 0)

    def __enter__(self):
        try:
            with ThreadPoolExecutor(max_workers=len(self.nodes)) as pool:
                list(pool.map(Node.start, self.nodes.values()))
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        for node in self.nodes.values():
            if node.process:
                node.kill()

    def reset(self, scenario):
        self.bank, self.clock, self.leader = TrustedBankRail(), {}, N1
        self.confirmed = dict.fromkeys(self.confirmed, 0)
        for name, node in self.nodes.items():
            node.epoch = 1
            node.role = "LEADER" if name == N1 else "FOLLOWER"
            node.reset(scenario)

    def kill(self, node):
        self.nodes[node].kill()

    def restart(self, node, repo=None):
        worker = self.nodes[node]
        if worker.process:
            worker.kill()
        if repo is not None:
            worker.repo = Path(repo).resolve()
        worker.start(recover=True)

    def submit(self, method, *args, node=None, **kwargs):
        worker = self.nodes[node or self.leader]
        key = args[0] if args else kwargs.get("tenant", kwargs.get("partition_id"))
        actor = self.partitions.get(key, key)
        if actor not in worker.actors:
            actor = "*"
        return worker.request("CALL", actor, method=method, args=args, kwargs=kwargs)

    def call(self, method, *args, node=None, **kwargs):
        return self.submit(method, *args, node=node, **kwargs).result(WAIT)

    def observe(self, tenant, accounts=(), payouts=(), *, node=None):
        return self.nodes[node or self.leader].request(
            "OBSERVE", self.partitions[tenant], tenant=tenant,
            accounts=accounts, payouts=payouts).result(WAIT)

    def tick(self, tenant, delta=1):
        expired = self.call("advance_tick", tenant, delta)
        self.clock[tenant] = self.clock.get(tenant, 0) + delta
        return expired

    def volume(self, part, node=None):
        return self.nodes[node or self.leader].volume(part)

    def arm_gate(self, part, hook, phase="BEFORE_DURABLE", *, node=None):
        return self.nodes[node or self.leader].arm_gate(part, hook, phase)

    def release(self, part, *, node=None):
        self.nodes[node or self.leader].release(part)

    def versions(self):
        return {n: w.version for n, w in self.nodes.items()}

    def lsns(self):
        return {n: {p: self.call("current_lsn", p, node=n) for p in self.confirmed}
                for n in self.nodes}

    def activate(self, **kwargs):
        return self.call("activate_v3", peer_versions=self.versions(), peer_lsns=self.lsns(),
                         **kwargs)

    def replicate(self, part, followers=None, *, snapshot=False):
        targets = [n for n in self.nodes if n != self.leader] if followers is None else followers
        acks = {self.leader: self.call("current_lsn", part)}
        for n in targets:
            start = self.call("current_lsn", part, node=n)
            bundle = self.call("export_replication", part, start)
            result = self.call("apply_replication", part, bundle, node=n)
            if bundle["format_floor"] == 2:
                require(bundle["format_version"] == 2, "unexpected preactivation format")
            if snapshot:
                require(bundle["snapshot_b64"], "missing snapshot catch-up")
            require(result["lsn"] == bundle["leader_lsn"] == acks[self.leader]
                    and result["format_floor"] == bundle["format_floor"]
                    and result["epoch"] == bundle["epoch"], f"{part}: incomplete replication")
            acks[n] = result["lsn"]
            self.nodes[n].epoch = max(self.nodes[n].epoch, result["epoch"])
        committed = self.call("ack_quorum", part, acks)
        if len(acks) >= self.quorum:
            require(committed == acks[self.leader], "quorum did not commit replicated prefix")
        else:
            require(committed == self.confirmed[part], "commit without quorum")
        self.confirmed[part] = committed
        return committed

    def sync(self):
        for p in self.confirmed:
            self.replicate(p)

    def promote_leader(self, node, *, demote=True):
        epoch = self.bank.active_epoch + 1
        old = self.leader
        for p, lsn in self.confirmed.items():
            self.call("promote_leader", p, epoch, required_committed_lsn=lsn, node=node)
        self.bank.fence(epoch)
        self.leader = node
        self.nodes[node].epoch, self.nodes[node].role = epoch, "LEADER"
        if demote and old != node:
            for p in self.confirmed:
                self.call("set_role", p, "FOLLOWER", epoch=epoch, node=old)
            self.nodes[old].epoch, self.nodes[old].role = epoch, "FOLLOWER"
