import unittest

from partition_fsm.model import AttachState, PartitionSpec
from partition_fsm.state_machine import PartitionFSM


def make_partition(partition_id="p_new", parent="t", initial="detached"):
    return PartitionSpec(
        id=partition_id, name=partition_id, parent=parent,
        bound=None, initial_state=initial,
    )


class TestAttachStateMachine(unittest.TestCase):
    def test_happy_path_phase_progression(self):
        fsm = PartitionFSM(make_partition())
        self.assertEqual(fsm.state, AttachState.DETACHED.value)
        # Mirror Engine._seed_switch_status: all switchable objects start pending.
        fsm.record_constraint("c_bound", "pending")
        fsm.record_fk("c_fk", "pending")
        fsm.record_index("i1", "pending")
        fsm.record_index("i2", "pending")

        fsm.attach_begin(1, "tx_a", "t")
        self.assertEqual(fsm.state, AttachState.ATTACH_WAIT_LOCK.value)
        fsm.locks_granted(1)
        self.assertEqual(fsm.state, AttachState.ATTACH_RUNNING.value)
        self.assertFalse(fsm.phase_gate_open())

        fsm.constraint_validated(2, "c_bound")
        self.assertEqual(fsm.state, AttachState.ATTACH_CONSTRAINT_OK.value)
        self.assertTrue(fsm.phase_gate_open())

        fsm.fk_switched(3, "c_fk")
        self.assertEqual(fsm.state, AttachState.ATTACH_FK_DONE.value)

        fsm.index_switched(4, "i1")
        self.assertEqual(fsm.state, AttachState.ATTACH_FK_DONE.value)
        fsm.index_switched(5, "i2")
        self.assertTrue(fsm.indexes_ready())
        self.assertEqual(fsm.state, AttachState.ATTACH_INDEX_DONE.value)
        fsm.commit_attach(6)
        self.assertEqual(fsm.state, AttachState.ATTACHED.value)
        self.assertEqual(len(fsm.history), 6)

    def test_constraint_failure_marks_failed(self):
        fsm = PartitionFSM(make_partition())
        fsm.attach_begin(1, "tx_a", "t")
        fsm.locks_granted(1)
        fsm.constraint_failed(2, "c_bound", "row 99 outside bound")
        self.assertEqual(fsm.state, AttachState.ATTACH_FAILED.value)
        self.assertIsNotNone(fsm.failure)
        self.assertEqual(fsm.failure["constraint_id"], "c_bound")
        self.assertEqual(fsm.constraint_status["c_bound"], "failed")

    def test_abort_after_partial_switches_keeps_order(self):
        fsm = PartitionFSM(make_partition())
        fsm.attach_begin(1, "tx_a", "t")
        fsm.locks_granted(1)
        fsm.constraint_validated(2, "c_bound")
        fsm.fk_switched(3, "c_fk")
        fsm.index_switched(4, "i_a")
        fsm.index_switched(5, "i_b")
        fsm.abort_attach(6, "operator rollback")
        self.assertEqual(fsm.state, AttachState.ATTACH_FAILED.value)
        self.assertEqual(fsm.switched_index_order, ["i_a", "i_b"])
        self.assertEqual(fsm.switched_fk_order, ["c_fk"])
        self.assertEqual(fsm.validated_constraint_order, ["c_bound"])

    def test_progress_records_before_locks_grant_are_replayed(self):
        fsm = PartitionFSM(make_partition())
        fsm.attach_begin(1, "tx_a", "t")
        fsm.record_fk("c_fk", "pending")
        fsm.record_index("i1", "pending")
        # Constraint event arrives while lock request is still queued.
        fsm.constraint_validated(2, "c_bound")
        self.assertEqual(fsm.state, AttachState.ATTACH_WAIT_LOCK.value)
        fsm.locks_granted(3)
        self.assertEqual(fsm.state, AttachState.ATTACH_CONSTRAINT_OK.value)


class TestDetachStateMachine(unittest.TestCase):
    def test_detach_blocked_then_committed(self):
        spec = make_partition(partition_id="p_old", initial="attached")
        fsm = PartitionFSM(spec)
        self.assertEqual(fsm.state, AttachState.ATTACHED.value)

        fsm.detach_begin(2, "tx_d")
        self.assertEqual(fsm.state, AttachState.DETACH_WAIT_LOCK.value)
        fsm.locks_granted(9)
        self.assertEqual(fsm.state, AttachState.DETACH_RUNNING.value)
        fsm.commit_detach(10)
        self.assertEqual(fsm.state, AttachState.DETACHED.value)

    def test_detach_abort_restores_attached(self):
        spec = make_partition(partition_id="p_old", initial="attached")
        fsm = PartitionFSM(spec)
        fsm.detach_begin(2, "tx_d")
        fsm.locks_granted(3)
        fsm.abort_detach(4, "lock timeout")
        self.assertEqual(fsm.state, AttachState.ATTACHED.value)
        actions = [record.action for record in fsm.history]
        self.assertIn("detach_rolled_back", actions)


if __name__ == "__main__":
    unittest.main()
