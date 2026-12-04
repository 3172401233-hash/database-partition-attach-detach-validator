import json
import unittest

from tests.scenario_builder import ScenarioBuilder, range_bound


def build_constraint_conflict_scenario():
    """Detach p_mid first, then attach replacement whose bound fails."""
    builder = ScenarioBuilder(name="constraint-conflict")
    builder.table("t", domain=range_bound(0, 200))

    for pid, lo, hi, key in (
        ("p_left", 0, 50, 10),
        ("p_mid", 50, 100, 55),
        ("p_right", 100, 200, 110),
    ):
        builder.partition(pid, parent="t", bound=range_bound(lo, hi),
                          row_count=1, keys=[key])
        builder.constraint("c_" + pid, pid, kind="partition_bound", validated=True)
        builder.index("i_" + pid, pid, parent_index="ipk", switched=True)

    builder.index("ipk", "t")

    # Replacement overlaps the detached range but carries an out-of-bound key.
    builder.partition("p_repl", parent=None, bound=range_bound(50, 100),
                      row_count=2, keys=[55, 999])
    builder.constraint("c_repl", "p_repl", kind="partition_bound", validated=False)
    builder.index("i_repl", "p_repl", parent_index="ipk", switched=False)

    builder.transaction("tx_det", kind="ddl_detach", start=1)
    builder.transaction("tx_att", kind="ddl_attach", start=3)

    builder.event(1, "DETACH_BEGIN", tx="tx_det", partition="p_mid")
    builder.event(2, "TX_COMMIT", tx="tx_det")
    builder.event(3, "ATTACH_BEGIN", tx="tx_att", partition="p_repl", parent="t")
    builder.event(
        4, "CONSTRAINT_FAILED", constraint="c_repl",
        reason="partition bound check failed: key 999 outside [50,100)",
    )
    builder.event(5, "TX_ABORT", tx="tx_att", reason="constraint validation failed")
    return builder.run()


class TestConstraintConflict(unittest.TestCase):
    def test_one_constraint_incident_and_gap_window(self):
        result = build_constraint_conflict_scenario()
        self.assertEqual(result.errors, [])
        self.assertEqual([incident.kind for incident in result.incidents],
                         ["constraint_failed"])
        incident = result.incidents[0]
        self.assertEqual(incident.partition_id, "p_repl")
        self.assertEqual(incident.constraint_id, "c_repl")
        self.assertEqual(incident.tick, 4)
        self.assertIn("999", incident.message)

        # The gap opens only after the detach commits at t=2 and persists.
        self.assertEqual(result.summary()["missing_ticks"], [2, 3, 4, 5])
        gap_findings = [
            finding for tick in (2, 3, 4, 5)
            for finding in result.slices[tick].missing
            if finding.kind == "coverage_gap"
        ]
        self.assertEqual(len(gap_findings), 4)
        self.assertEqual((gap_findings[0].bound["lo"], gap_findings[0].bound["hi"]),
                         (50, 100))

        # At t=1 the detach is in flight but membership is unchanged.
        self.assertEqual(result.slices[1].missing, [])

        # The failed attach never becomes queryable.
        final_ids = [vp.partition_id for vp in result.slices[5].queryable["t"]]
        self.assertEqual(final_ids, ["p_left", "p_right"])
        self.assertNotIn("p_repl", final_ids)

    def test_rollback_order_for_failed_constraint(self):
        result = build_constraint_conflict_scenario()
        plan = result.recovery_plan
        self.assertEqual(len(plan.incident_plans), 1)
        incident_plan = plan.incident_plans[0]

        actions = [step.action for step in incident_plan.rollback_steps]
        # Transaction was already aborted via TX_ABORT, so no abort step.
        self.assertNotIn("abort_ddl_transaction", actions)
        self.assertIn("release_locks", actions)
        self.assertIn("drop_attach_constraint", actions)
        self.assertIn("remove_partition_membership", actions)
        self.assertEqual(actions[-1], "verify_coverage")
        self.assertLess(actions.index("drop_attach_constraint"),
                        actions.index("remove_partition_membership"))

        drop_step = next(step for step in incident_plan.rollback_steps
                         if step.action == "drop_attach_constraint")
        self.assertEqual(drop_step.target, "c_repl")
        membership_step = next(step for step in incident_plan.rollback_steps
                               if step.action == "remove_partition_membership")
        self.assertEqual(membership_step.target, "p_repl")
        self.assertEqual(membership_step.detail["parent"], "t")

        # Global resolution restores the uncovered range.
        resolution_actions = [step.action for step in plan.resolution_steps]
        self.assertIn("restore_coverage", resolution_actions)
        self.assertEqual(resolution_actions[-1], "verify_final_topology")

        # Flattened rollback order is stable and unique.
        self.assertEqual(len(plan.rollback_order), len(set(plan.rollback_order)))

    def test_report_json_contains_failure_reason(self):
        result = build_constraint_conflict_scenario()
        encoded = json.dumps(result.to_dict(), ensure_ascii=False)
        self.assertIn("key 999 outside [50,100)", encoded)
        payload = json.loads(encoded)
        self.assertEqual(payload["summary"]["incident_counts"],
                         {"constraint_failed": 1})


if __name__ == "__main__":
    unittest.main()
