import json
import unittest

from tests.scenario_builder import ScenarioBuilder, range_bound


def build_concurrent_scenario(mode="phase_gated"):
    """Compact version of the detach/attach-while-old-lock-held narrative."""
    builder = ScenarioBuilder(name="concurrent-ddl", mode=mode)
    builder.table("t", domain=range_bound(0, 100))
    builder.table("c", kind="ordinary")

    builder.partition("p_old", parent="t", bound=range_bound(0, 100),
                      row_count=4, keys=[1, 2, 3, 4])
    builder.partition("p_new", parent=None, bound=range_bound(0, 100),
                      row_count=4, keys=[1, 2, 3, 4])

    builder.constraint("c_old", "p_old", validated=True)
    builder.constraint("c_new", "p_new", validated=False)
    builder.constraint("fk_new", "p_new", kind="foreign_key",
                       referenced="c", validated=False)

    builder.index("ipk", "t")
    builder.index("i_old", "p_old", parent_index="ipk", switched=True)
    builder.index("i_new", "p_new", parent_index="ipk", switched=False)

    builder.transaction("tx_q", kind="query", start=1, snapshot=1)
    builder.transaction("tx_att", kind="ddl_attach", start=2)
    builder.transaction("tx_det", kind="ddl_detach", start=8)

    # Old snapshot query keeps AccessShare on the old partition until t=10.
    builder.lock("lk_q", "p_old", mode="access_share", holder="tx_q",
                 acquired_at=1, released_at=10)

    builder.event(1, "TX_BEGIN", tx="tx_q")
    builder.event(2, "ATTACH_BEGIN", tx="tx_att", partition="p_new", parent="t")
    builder.event(3, "CONSTRAINT_VALIDATED", constraint="c_new")
    builder.event(4, "FK_SWITCHED", constraint="fk_new")
    builder.event(5, "INDEX_SWITCHED", index="i_new")
    builder.event(6, "TX_COMMIT", tx="tx_att")
    builder.event(7, "QUERY_RUN", tx="tx_q")
    builder.event(8, "DETACH_BEGIN", tx="tx_det", partition="p_old")
    builder.event(10, "TX_COMMIT", tx="tx_q")
    builder.event(11, "TX_COMMIT", tx="tx_det")
    return builder.run()


class TestConcurrentDDL(unittest.TestCase):
    def test_full_timeline_and_anomaly_window(self):
        result = build_concurrent_scenario()
        self.assertEqual(result.errors, [])
        self.assertEqual(len(result.slices), 12)  # ticks 0..11

        summary = result.summary()
        # Overlap is visible from the gated attach (t=3) until detach commit (t=11).
        self.assertEqual(summary["duplicate_ticks"], [3, 4, 5, 6, 7, 8, 9, 10])

        # Exact duplicate rows from declared keys.
        slice_t6 = result.slices[6]
        self.assertEqual(len(slice_t6.duplicates), 1)
        finding = slice_t6.duplicates[0]
        self.assertEqual((finding.partition_a, finding.partition_b), ("p_old", "p_new"))
        self.assertTrue(finding.exact)
        self.assertEqual(finding.duplicate_row_count, 4)
        self.assertEqual(finding.duplicate_keys, [1, 2, 3, 4])

        # Lock held by the old query blocks the detach request at t=8/9.
        slice_t8 = result.slices[8]
        self.assertEqual(len(slice_t8.lock_waits), 1)
        wait = slice_t8.lock_waits[0]
        self.assertEqual(wait["tx"], "tx_det")
        self.assertEqual(wait["relation"], "p_old")
        self.assertEqual(wait["mode"], "access_exclusive")
        self.assertEqual(wait["blockers"][0]["holder"], "tx_q")
        self.assertEqual(wait["blockers"][0]["lock_id"], "lk_q")
        self.assertEqual(len(result.slices[9].lock_waits), 1)

        # At t=10 the interval lock expires and the FIFO wait is granted.
        self.assertEqual(result.slices[10].lock_waits, [])
        granted = [rec for rec in result.slices[10].events
                   if rec.get("type") == "LOCK_GRANTED"]
        self.assertTrue(any(rec.get("relation") == "p_old" for rec in granted))

        # After detach commit at t=11 only the replacement remains.
        final_ids = [vp.partition_id for vp in result.slices[11].queryable["t"]]
        self.assertEqual(final_ids, ["p_new"])
        self.assertEqual(result.slices[11].duplicates, [])

    def test_partial_attach_readiness_progression(self):
        result = build_concurrent_scenario()

        vp_t3 = next(vp for vp in result.slices[3].queryable["t"]
                     if vp.partition_id == "p_new")
        self.assertEqual(vp_t3.source, "phase_gated")
        self.assertEqual(vp_t3.state, "attach_constraint_validated")
        self.assertFalse(vp_t3.ready)
        self.assertEqual(vp_t3.indexes_pending, ["i_new"])

        vp_t4 = next(vp for vp in result.slices[4].queryable["t"]
                     if vp.partition_id == "p_new")
        self.assertTrue(vp_t4.constraint_validated)
        self.assertTrue(vp_t4.fk_switched)
        self.assertEqual(vp_t4.indexes_pending, ["i_new"])

        vp_t5 = next(vp for vp in result.slices[5].queryable["t"]
                     if vp.partition_id == "p_new")
        self.assertTrue(vp_t5.ready)
        self.assertEqual(vp_t5.indexes_switched, ["i_new"])

        incomplete_t3 = [item for item in result.slices[3].incomplete
                         if item.partition_id == "p_new"]
        self.assertEqual(len(incomplete_t3), 1)
        self.assertEqual(incomplete_t3[0].missing_fk, ["fk_new"])
        self.assertEqual(incomplete_t3[0].missing_indexes, ["i_new"])

    def test_old_snapshot_query_sees_stale_topology(self):
        result = build_concurrent_scenario()
        query = next(q for q in result.queries if q.query_id == "tx_q")
        self.assertEqual(query.snapshot_tick, 1)
        self.assertEqual(query.run_tick, 7)
        snapshot_ids = [vp.partition_id for vp in query.visible["t"]]
        self.assertEqual(snapshot_ids, ["p_old"])
        self.assertEqual(query.drift["t"]["stale_missing"], ["p_new"])
        self.assertEqual(query.drift["t"]["stale_visible"], [])

    def test_result_is_json_serializable(self):
        result = build_concurrent_scenario()
        encoded = json.dumps(result.to_dict(), ensure_ascii=False)
        decoded = json.loads(encoded)
        self.assertEqual(decoded["summary"]["slice_count"], 12)


class TestVisibilityMode(unittest.TestCase):
    def test_mvcc_hides_uncommitted_gated_attach(self):
        builder = ScenarioBuilder(mode="mvcc")
        builder.table("t", domain=range_bound(0, 10))
        builder.partition("p_old", parent="t", bound=range_bound(0, 10))
        builder.partition("p_new", parent=None, bound=range_bound(0, 10))
        builder.constraint("c_new", "p_new", validated=False)
        builder.transaction("tx_a", kind="ddl_attach", start=1)
        builder.event(1, "ATTACH_BEGIN", tx="tx_a", partition="p_new", parent="t")
        builder.event(2, "CONSTRAINT_VALIDATED", constraint="c_new")

        mvcc_result = builder.run()
        mvcc_ids = [vp.partition_id for vp in mvcc_result.slices[2].queryable["t"]]
        self.assertEqual(mvcc_ids, ["p_old"])

        gated_builder = ScenarioBuilder(mode="phase_gated")
        gated_builder.data = json.loads(json.dumps(builder.data))
        gated_builder.data["visibility_mode"] = "phase_gated"
        gated_result = gated_builder.run()
        gated_ids = [vp.partition_id for vp in gated_result.slices[2].queryable["t"]]
        self.assertEqual(set(gated_ids), {"p_old", "p_new"})

    def test_unknown_event_is_reported_not_fatal(self):
        builder = ScenarioBuilder()
        builder.table("t")
        builder.event(1, "NOT_A_REAL_EVENT", foo="bar")
        result = builder.run()
        self.assertEqual(len(result.errors), 1)
        self.assertIn("NOT_A_REAL_EVENT", result.errors[0])
        self.assertEqual(len(result.slices), 2)  # ticks 0..1


if __name__ == "__main__":
    unittest.main()
