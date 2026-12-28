from support import NodeCase, ServiceCase
from chronoledger import (
    FencingError,
    ValidationError,
    SerializationError,
    SnapshotTooOldError,
    WalCorruptionError,
)
from chronoledger.mvcc import historical_read
from chronoledger.repl.group import ReplicaGroup
from chronoledger.wal.install import SnapshotInstall
from chronoledger.compat.snapshots import encode_checkpoint


class Historical(NodeCase):
    def test_explicit_pin(self):
        self.reserve()
        with historical_read(self.n, self.base) as view:
            self.n.compact()
            self.n.run_gc()
            self.assertEqual(view.available("a"), 100)
            self.assertEqual(view.active_holds(), {})
        self.n.run_gc()
        with self.assertRaises(SnapshotTooOldError):
            self.n.balance_at("a", self.base)

    def test_pin_order(self):
        with historical_read(self.n) as first:
            self.reserve()
            with historical_read(self.n) as second:
                self.n.release_hold("h")
                self.n.run_gc()
                self.assertEqual(first.group("g"), 100)
                self.assertEqual(second.group("g"), 20)
                self.assertEqual(second.active_holds()["h"]["remaining_amount"], 80)
        with self.assertRaises(SnapshotTooOldError):
            second.balance("a")

    def test_pin_invalidated_on_restart(self):
        with historical_read(self.n) as view:
            self.n.recover()
            with self.assertRaises(SnapshotTooOldError):
                view.trial_balance()

    def test_future_pin(self):
        with self.assertRaises(ValidationError):
            with historical_read(self.n, self.base + 1):
                self.fail("Opened a future snapshot")

    def test_tx_mutable_operations(self):
        tx = self.n.begin_tx()
        tx.post_transfer("a", "m", "USD", 10)
        tx.operations[0][1]["postings"] = [("a", -100), ("z", 100)]
        self.rejected(SerializationError, self.n.commit_tx, tx)

    def test_install_crash_recovery(self):
        raw = encode_checkpoint(self.n._snapshot())
        self.reserve()
        self.n.compact()
        self.n.deposit("a", "USD", 10)
        installer = SnapshotInstall(self.n)
        installer.begin(raw)
        start = self.v.recorded_steps()
        installer.finish()
        for step in range(start, self.v.recorded_steps()):
            node = type(self.n)(self.v.crash_at_step(step, torn_append=True))
            node.recover()
            self.assertEqual(node.current_lsn, self.base)
            self.assertEqual(node.available_balance("a"), 100)
            self.assertEqual(node.vfs.listdir("/wal"), [])


class Progress(ServiceCase):
    def setUp(self):
        super().setUp()
        self.leader = self.make("l", quorum=2)
        self.peer = self.make("p", "FOLLOWER", 2)
        self.third = self.make("q", "FOLLOWER", 2)
        self.group = ReplicaGroup("x", [self.leader, self.peer, self.third], "l")
        self.leader.create_account("a", "a", "USD")
        self.leader.deposit("a", "a", "USD", 50)
        self.group.sync()

    def test_watch_durable_vs_quorum(self):
        runtime = self.leader.runtime
        quorum = runtime.wait_for_lsn("x", 3)
        local = runtime.wait_for_lsn("x", 3, committed=False)
        self.leader.deposit("a", "a", "USD", 10)
        self.assertEqual(local.result(2).durable, 3)
        self.assertFalse(quorum.done())
        self.group.sync(["p"])
        self.assertEqual(quorum.result(2).committed, 3)

    def test_watch_epoch(self):
        future = self.leader.runtime.wait_for_lsn("x", 30, epoch=1)
        self.group.promote("p")
        with self.assertRaises(FencingError):
            future.result(2)

    def test_watch_close(self):
        future = self.leader.runtime.wait_for_lsn("x", 30)
        self.leader.shutdown("x")
        with self.assertRaises(RuntimeError):
            future.result(2)

    def test_watch_cold(self):
        self.assertEqual(self.leader.runtime.wait_for_lsn("y", 0).result(2).durable, 0)

    def test_watch_cancel(self):
        future = self.leader.runtime.wait_for_lsn("x", 3)
        self.assertTrue(future.cancel())
        self.leader.deposit("a", "a", "USD", 10)
        self.group.sync()
        self.assertTrue(future.cancelled())

    def test_repair_shorter(self):
        self.leader.deposit("a", "a", "USD", 49)
        self.leader.compact("x")
        self.group.promote("p")
        self.group.sync()
        self.leader.recover()
        self.assertEqual(self.leader.posted_balance("a", "a"), 50)
        self.group.verify(["a"])

    def test_repair_reused_lsn(self):
        self.leader.deposit("a", "a", "USD", 49)
        self.group.promote("p")
        self.peer.deposit("a", "a", "USD", 12)
        self.group.sync()
        self.leader.recover()
        self.assertEqual(self.leader.posted_balance("a", "a"), 62)
        self.group.verify(["a"])

    def test_reject_confirmed_overwrite(self):
        bundle = self.leader.export_replication("x", 0)
        bundle["records"][1]["payload"]["postings"] = [
            ["__TREASURY__:USD", -12],
            ["a", 12],
        ]
        with self.assertRaises(FencingError):
            self.peer.apply_replication("x", bundle)
        self.assertEqual(self.peer.posted_balance("a", "a"), 50)

    def test_invalid_record_payload(self):
        self.leader.deposit("a", "a", "USD", 40)
        packet = self.leader.export_replication("x", 2)
        packet["records"][0]["payload"]["postings"] = []
        with self.assertRaises(WalCorruptionError):
            self.peer.apply_replication("x", packet)
        self.assertEqual(self.peer.current_lsn("x"), 2)
