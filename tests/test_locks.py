import unittest

from partition_fsm.locks import LockManager, modes_conflict
from partition_fsm.model import LockMode, LockSpec


class TestConflictMatrix(unittest.TestCase):
    def test_access_share_blocks_access_exclusive(self):
        self.assertTrue(modes_conflict(LockMode.ACCESS_EXCLUSIVE, LockMode.ACCESS_SHARE))
        self.assertTrue(modes_conflict(LockMode.ACCESS_SHARE, LockMode.ACCESS_EXCLUSIVE))

    def test_access_share_does_not_block_sue_on_parent(self):
        # The long query holds AccessShare on the parent; ATTACH takes
        # ShareUpdateExclusive on the parent and must still be granted.
        self.assertFalse(
            modes_conflict(LockMode.SHARE_UPDATE_EXCLUSIVE, LockMode.ACCESS_SHARE)
        )

    def test_row_exclusive_coexists_with_row_exclusive(self):
        # Concurrent DML on the same relation shares RowExclusive locks.
        self.assertFalse(modes_conflict(LockMode.ROW_EXCLUSIVE, LockMode.ROW_EXCLUSIVE))

    def test_access_exclusive_conflicts_with_everything(self):
        for held in LockMode:
            self.assertTrue(modes_conflict(LockMode.ACCESS_EXCLUSIVE, held))


class TestLockManager(unittest.TestCase):
    def test_declared_interval_active_semantics(self):
        manager = LockManager()
        manager.seed_declared(LockSpec(
            id="lk1", relation="p_old", mode="access_share", holder="tx_q",
            acquired_at=1, released_at=9,
        ))
        self.assertEqual([lock.id for lock in manager.active_locks(0)], [])
        self.assertEqual([lock.id for lock in manager.active_locks(1)], ["lk1"])
        self.assertEqual([lock.id for lock in manager.active_locks(8)], ["lk1"])
        self.assertEqual([lock.id for lock in manager.active_locks(9)], [])

    def test_detach_request_waits_behind_old_snapshot_lock(self):
        manager = LockManager()
        manager.seed_declared(LockSpec(
            id="lk_q", relation="p_old", mode="access_share", holder="tx_q",
            acquired_at=1, released_at=None,
        ))
        result = manager.request(
            tick=2, tx="tx_detach", relation="p_old",
            mode=LockMode.ACCESS_EXCLUSIVE, purpose="partition",
        )
        self.assertFalse(result.granted)
        self.assertIsNotNone(result.wait)
        self.assertEqual(len(result.blockers), 1)
        self.assertEqual(result.blockers[0].holder, "tx_q")

        # Still blocked while the old lock is active.
        grants = manager.pump(5)
        self.assertEqual(grants, [])
        self.assertEqual(len(manager.waits), 1)

        # Releasing the blocker lets the FIFO wait grant.
        released = manager.release(lock_id="lk_q")
        self.assertEqual(released, ["lk_q"])
        grants = manager.pump(6)
        self.assertEqual(len(grants), 1)
        self.assertEqual(grants[0].lock.holder, "tx_detach")
        self.assertEqual(manager.waits, [])

    def test_interval_expiry_allows_pending_grant(self):
        manager = LockManager()
        manager.seed_declared(LockSpec(
            id="lk_q", relation="p_old", mode="access_share", holder="tx_q",
            acquired_at=1, released_at=9,
        ))
        result = manager.request(9, "tx_detach", "p_old", LockMode.ACCESS_EXCLUSIVE)
        # At tick 9 the interval [1, 9) no longer covers the slice.
        self.assertTrue(result.granted)

    def test_same_holder_not_self_blocked(self):
        manager = LockManager()
        manager.request(1, "tx_a", "t", LockMode.ACCESS_SHARE)
        result = manager.request(2, "tx_a", "t", LockMode.ACCESS_EXCLUSIVE)
        self.assertTrue(result.granted)

    def test_release_by_holder_clears_dynamic_locks(self):
        manager = LockManager()
        manager.request(1, "tx_ddl", "p", LockMode.ACCESS_EXCLUSIVE)
        manager.request(1, "tx_ddl", "t", LockMode.SHARE_UPDATE_EXCLUSIVE)
        self.assertEqual(len(manager.active_locks(1)), 2)
        released = manager.release_all_for_holder("tx_ddl")
        self.assertEqual(len(released), 2)
        self.assertEqual(manager.active_locks(1), [])

    def test_wait_views_report_blockers(self):
        manager = LockManager()
        manager.request(1, "tx_q", "p", LockMode.ACCESS_SHARE)
        manager.request(2, "tx_d", "p", LockMode.ACCESS_EXCLUSIVE)
        views = manager.wait_views(2)
        self.assertEqual(len(views), 1)
        self.assertEqual(views[0]["blockers"][0]["holder"], "tx_q")
        self.assertEqual(views[0]["mode"], "access_exclusive")


if __name__ == "__main__":
    unittest.main()
