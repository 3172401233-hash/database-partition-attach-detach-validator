import json
import unittest
from pathlib import Path

from partition_fsm import run_file
from tests.scenario_builder import example_path


REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLES_DIR = REPO_ROOT / "examples"


class TestShippedExamples(unittest.TestCase):
    def test_example_files_exist_and_parse(self):
        for name in ("concurrent_ddl.json", "constraint_failure.json"):
            path = EXAMPLES_DIR / name
            self.assertTrue(path.is_file(), path)
            with path.open(encoding="utf-8") as handle:
                json.load(handle)

    def test_concurrent_ddl_example_invariants(self):
        result = run_file(example_path("concurrent_ddl.json"))
        self.assertEqual(result.errors, [])
        self.assertEqual(result.visibility_mode, "phase_gated")
        self.assertEqual(len(result.slices), 15)  # t=0..14

        summary = result.summary()
        self.assertEqual(summary["duplicate_ticks"], list(range(3, 14)))
        self.assertEqual(summary["missing_ticks"], [])
        self.assertEqual(summary["query_count"], 3)
        self.assertEqual(summary["incident_counts"], {})
        self.assertEqual(summary["final_lock_wait_count"], 0)

        # Exact six duplicated keys throughout the overlap window.
        for tick in (3, 8, 12, 13):
            dups = result.slices[tick].duplicates
            self.assertEqual(len(dups), 1, msg="tick %d" % tick)
            self.assertEqual(dups[0].duplicate_row_count, 6)
            self.assertEqual(dups[0].duplicate_keys, [10, 30, 40, 50, 70, 90])

        # Lock blocking -> grant timeline.
        self.assertEqual(len(result.slices[9].lock_waits), 1)
        self.assertEqual(result.slices[9].lock_waits[0]["blockers"][0]["holder"], "tx_q")
        self.assertEqual(result.slices[13].lock_waits, [])

        # Partial switch window is reported.
        self.assertTrue(any(
            item.partition_id == "p_new" and item.missing_indexes == ["idx_new_pk"]
            for item in result.slices[5].incomplete
        ))
        self.assertFalse(
            any(item.partition_id == "p_new" for item in result.slices[7].incomplete)
        )

        # Old snapshot query at t=12 with snapshot t=1 misses p_new.
        old_query = next(q for q in result.queries if q.query_id == "tx_q")
        self.assertEqual(old_query.snapshot_tick, 1)
        self.assertEqual(
            [vp.partition_id for vp in old_query.visible["t_orders"]],
            ["p_old", "p_future"],
        )
        self.assertEqual(old_query.drift["t_orders"]["stale_missing"], ["p_new"])

        # Final topology is the replacement + future partition, no anomalies.
        final_ids = [vp.partition_id for vp in result.slices[14].queryable["t_orders"]]
        self.assertEqual(final_ids, ["p_future", "p_new"])

    def test_constraint_failure_example_invariants(self):
        result = run_file(example_path("constraint_failure.json"))
        self.assertEqual(result.errors, [])
        self.assertEqual(result.summary()["missing_ticks"], [2, 3, 4, 5, 6])
        self.assertEqual(result.summary()["incident_counts"],
                         {"constraint_failed": 1})

        plan = result.recovery_plan
        self.assertEqual(len(plan.incident_plans), 1)
        actions = [step.action for step in plan.incident_plans[0].rollback_steps]
        self.assertLess(actions.index("drop_attach_constraint"),
                        actions.index("remove_partition_membership"))
        self.assertEqual(actions[-1], "verify_coverage")
        self.assertIn("restore_coverage",
                     [step.action for step in plan.resolution_steps])

        # JSON output is fully serializable.
        encoded = json.dumps(result.to_dict(), ensure_ascii=False)
        self.assertIn("constraint_failed", encoded)


if __name__ == "__main__":
    unittest.main()
