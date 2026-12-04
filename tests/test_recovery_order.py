import unittest

from tests.scenario_builder import ScenarioBuilder, range_bound


def build_partial_attach_abort():
    """Attach reached constraint + FK + two indexes, then the tx is aborted."""
    builder = ScenarioBuilder(name="partial-attach-abort")
    builder.table("t", domain=range_bound(0, 10))
    builder.table("c", kind="ordinary")
    builder.partition("p_old", parent="t", bound=range_bound(0, 10),
                      row_count=1, keys=[1])
    builder.partition("p_new", parent=None, bound=range_bound(0, 10),
                      row_count=1, keys=[1])

    builder.constraint("c_bound", "p_new", kind="partition_bound", validated=False)
    builder.constraint("c_fk", "p_new", kind="foreign_key",
                       referenced="c", validated=False)
    builder.index("ip_k", "t")
    builder.index("ip_pk", "t")
    builder.index("i_a", "p_new", parent_index="ip_k", switched=False)
    builder.index("i_b", "p_new", parent_index="ip_pk", switched=False)

    builder.transaction("tx_att", kind="ddl_attach", start=1)
    builder.event(1, "ATTACH_BEGIN", tx="tx_att", partition="p_new", parent="t")
    builder.event(2, "CONSTRAINT_VALIDATED", constraint="c_bound")
    builder.event(3, "FK_SWITCHED", constraint="c_fk")
    builder.event(4, "INDEX_SWITCHED", index="i_a")
    builder.event(5, "INDEX_SWITCHED", index="i_b")
    builder.event(6, "TX_ABORT", tx="tx_att", reason="operator rollback of partial attach")
    return builder.run()


def build_unresolved_lock_wait():
    """Detach is blocked by a query lock that never releases in the trace."""
    builder = ScenarioBuilder(name="unresolved-lock-wait")
    builder.table("t", domain=range_bound(0, 10))
    builder.partition("p_old", parent="t", bound=range_bound(0, 10))
    builder.transaction("tx_q", kind="query", start=1)
    builder.transaction("tx_det", kind="ddl_detach", start=2)
    builder.lock("lk_hold", "p_old", mode="access_share",
                 holder="tx_q", acquired_at=1, released_at=None)
    builder.event(1, "TX_BEGIN", tx="tx_q")
    builder.event(2, "DETACH_BEGIN", tx="tx_det", partition="p_old")
    return builder.run()


class TestRecoveryOrder(unittest.TestCase):
    def test_partial_attach_abort_emits_reverse_compensation_order(self):
        result = build_partial_attach_abort()
        self.assertEqual(result.errors, [])

        kinds = [incident.kind for incident in result.incidents]
        self.assertIn("tx_aborted", kinds)

        plan = result.recovery_plan
        self.assertEqual(len(plan.incident_plans), 1)
        steps = plan.incident_plans[0].rollback_steps
        actions = [step.action for step in steps]

        # Transaction is already marked aborted by the TX_ABORT event.
        self.assertNotIn("abort_ddl_transaction", actions)
        self.assertIn("release_locks", actions)

        # Indexes revert in reverse switch order: i_b then i_a.
        index_reverts = [step.target for step in steps
                         if step.action == "revert_index_switch"]
        self.assertEqual(index_reverts, ["i_b", "i_a"])

        # FK revert happens after index revert (reverse of forward chain).
        fk_reverts = [step.target for step in steps
                      if step.action == "revert_fk_switch"]
        self.assertEqual(fk_reverts, ["c_fk"])

        constraint_drops = [step.target for step in steps
                            if step.action == "drop_attach_constraint"]
        self.assertIn("c_bound", constraint_drops)

        membership = [step for step in steps
                     if step.action == "remove_partition_membership"]
        self.assertEqual(len(membership), 1)
        self.assertEqual(membership[0].target, "p_new")

        # Global ordering invariant: indexes -> FK -> constraints -> membership -> verify.
        pos = {step.action: step.order for step in steps}
        first_index = min(step.order for step in steps
                          if step.action == "revert_index_switch")
        fk_pos = next(step.order for step in steps if step.action == "revert_fk_switch")
        constraint_pos = next(step.order for step in steps
                              if step.action == "drop_attach_constraint")
        membership_pos = next(step.order for step in steps
                             if step.action == "remove_partition_membership")
        verify_pos = next(step.order for step in steps
                          if step.action == "verify_coverage")
        self.assertLess(first_index, fk_pos)
        self.assertLess(fk_pos, constraint_pos)
        self.assertLess(constraint_pos, membership_pos)
        self.assertLess(membership_pos, verify_pos)
        self.assertEqual(actions[-1], "verify_coverage")

        # Every step after the first depends on the previous one (chain).
        for previous, current in zip(steps, steps[1:]):
            self.assertIn(previous.id, current.depends_on)

        # The failed partition is not queryable at the final slice.
        final_ids = [vp.partition_id for vp in result.slices[-1].queryable["t"]]
        self.assertEqual(final_ids, ["p_old"])

    def test_unresolved_lock_wait_produces_resolution_steps(self):
        result = build_unresolved_lock_wait()
        self.assertEqual(result.errors, [])

        final_slice = result.slices[-1]
        self.assertEqual(len(final_slice.lock_waits), 1)
        wait = final_slice.lock_waits[0]
        self.assertEqual(wait["blockers"][0]["lock_id"], "lk_hold")

        self.assertIn("lock_wait_unresolved",
                      [incident.kind for incident in result.incidents])

        resolution_actions = [step.action for step in result.recovery_plan.resolution_steps]
        self.assertIn("resolve_lock_wait", resolution_actions)
        self.assertIn("wait_or_terminate_blocker", resolution_actions)

        lock_step = next(step for step in result.recovery_plan.resolution_steps
                         if step.action == "resolve_lock_wait")
        blocker_holders = {
            blocker["holder"] for blocker in lock_step.detail["blockers"]
        }
        self.assertEqual(blocker_holders, {"tx_q"})

        # The detach never committed, so the old partition stays queryable.
        final_ids = [vp.partition_id for vp in final_slice.queryable["t"]]
        self.assertEqual(final_ids, ["p_old"])


if __name__ == "__main__":
    unittest.main()
