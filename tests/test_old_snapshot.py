import unittest

from tests.scenario_builder import ScenarioBuilder, range_bound


class TestOldSnapshot(unittest.TestCase):
    def test_old_snapshot_misses_newly_attached_partition(self):
        builder = ScenarioBuilder(name="old-snapshot-attach")
        builder.table("t", domain=range_bound(0, 20))
        builder.partition("p_old", parent="t", bound=range_bound(0, 10),
                          row_count=1, keys=[1])
        builder.partition("p_new", parent=None, bound=range_bound(10, 20),
                          row_count=1, keys=[11])
        builder.constraint("c_new", "p_new", validated=False)
        builder.transaction("tx_old", kind="query", start=1, snapshot=1)
        builder.transaction("tx_att", kind="ddl_attach", start=2)

        builder.event(1, "TX_BEGIN", tx="tx_old")
        builder.event(2, "ATTACH_BEGIN", tx="tx_att", partition="p_new", parent="t")
        builder.event(3, "CONSTRAINT_VALIDATED", constraint="c_new")
        builder.event(4, "TX_COMMIT", tx="tx_att")
        # The old query actually executes at t=5 but keeps the t=1 snapshot.
        builder.event(5, "QUERY_RUN", tx="tx_old")

        result = builder.run()
        self.assertEqual(result.errors, [])

        query = result.queries[0]
        self.assertEqual(query.snapshot_tick, 1)
        self.assertEqual(query.run_tick, 5)
        self.assertEqual(
            [vp.partition_id for vp in query.visible["t"]], ["p_old"]
        )
        self.assertEqual(query.drift["t"]["stale_missing"], ["p_new"])
        self.assertEqual(query.drift["t"]["stale_visible"], [])

        # A fresh query at t=5 sees both adjacent (non-overlapping) partitions.
        fresh_ids = [vp.partition_id for vp in result.slices[5].queryable["t"]]
        self.assertEqual(fresh_ids, ["p_old", "p_new"])
        self.assertEqual(result.slices[5].duplicates, [])
        self.assertEqual(result.slices[5].missing, [])

    def test_old_snapshot_still_sees_detached_partition(self):
        builder = ScenarioBuilder(name="old-snapshot-detach")
        builder.table("t", domain=range_bound(0, 10))
        builder.partition("p_old", parent="t", bound=range_bound(0, 10),
                          row_count=2, keys=[1, 2])
        builder.transaction("tx_old", kind="query", start=1, snapshot=1)
        builder.transaction("tx_det", kind="ddl_detach", start=2)
        builder.transaction("tx_new", kind="query", start=4, snapshot=4)

        builder.event(1, "TX_BEGIN", tx="tx_old")
        builder.event(2, "DETACH_BEGIN", tx="tx_det", partition="p_old")
        builder.event(3, "TX_COMMIT", tx="tx_det")
        builder.event(4, "QUERY_RUN", tx="tx_old")
        builder.event(5, "QUERY_RUN", tx="tx_new")

        result = builder.run()
        old_query = next(q for q in result.queries if q.query_id == "tx_old")
        new_query = next(q for q in result.queries if q.query_id == "tx_new")

        # Old snapshot (t=1) still routes to the partition that detached at t=3.
        self.assertEqual(
            [vp.partition_id for vp in old_query.visible["t"]], ["p_old"]
        )
        self.assertEqual(old_query.drift["t"]["stale_visible"], ["p_old"])
        self.assertEqual(old_query.drift["t"]["stale_missing"], [])

        # New snapshot sees an empty parent set and reports the coverage gap.
        self.assertEqual([vp.partition_id for vp in new_query.visible["t"]], [])
        # Snapshot t=4 is taken after the t=3 detach commit, so it matches
        # the current committed topology and has no drift.
        self.assertEqual(new_query.drift, {})

        final_slice = result.slices[5]
        self.assertEqual([vp.partition_id for vp in final_slice.queryable["t"]], [])
        gap_kinds = [finding.kind for finding in final_slice.missing]
        self.assertIn("coverage_gap", gap_kinds)

    def test_snapshot_duplicate_is_reported_scoped_to_query(self):
        builder = ScenarioBuilder(name="snapshot-overlap")
        builder.table("t", domain=range_bound(0, 10))
        # Snapshot at t=1 already contains two overlapping partitions.
        builder.partition("p_a", parent="t", bound=range_bound(0, 10),
                          row_count=2, keys=[1, 2])
        builder.partition("p_b", parent="t", bound=range_bound(0, 10),
                          row_count=2, keys=[1, 2])
        builder.transaction("tx_q", kind="query", start=1, snapshot=1)
        builder.event(1, "QUERY_RUN", tx="tx_q")

        result = builder.run()
        query = result.queries[0]
        self.assertEqual(len(query.duplicates), 1)
        self.assertEqual(query.duplicates[0].scope, "snapshot")
        self.assertEqual(query.duplicates[0].query_id, "tx_q")
        self.assertEqual(query.duplicates[0].duplicate_row_count, 2)
        # Slice-level analysis sees the same overlap for the live set.
        self.assertEqual(len(result.slices[1].duplicates), 1)
        self.assertEqual(result.slices[1].duplicates[0].scope, "slice")


if __name__ == "__main__":
    unittest.main()
