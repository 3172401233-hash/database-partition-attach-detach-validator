import unittest

from partition_fsm.bounds import (
    HashBound,
    ListBound,
    RangeBound,
    parse_bound,
    range_gaps,
    missing_list_values,
    ScenarioError,
)


class TestRangeBound(unittest.TestCase):
    def test_half_open_covers(self):
        bound = RangeBound(0, 10)
        self.assertTrue(bound.covers(0))
        self.assertTrue(bound.covers(9))
        self.assertFalse(bound.covers(10))
        self.assertFalse(bound.covers(-1))

    def test_inclusive_endpoint_touch_overlap(self):
        left = RangeBound(0, 10, hi_inclusive=True)
        right = RangeBound(10, 20)
        overlap = left.overlap(right)
        self.assertIsNotNone(overlap)
        self.assertEqual(overlap.intersection.lo, 10)
        self.assertTrue(overlap.intersection.hi_inclusive)

    def test_adjacent_half_open_do_not_overlap(self):
        left = RangeBound(0, 10)
        right = RangeBound(10, 20)
        self.assertIsNone(left.overlap(right))

    def test_partial_overlap_fractions(self):
        old = RangeBound(0, 100)
        new = RangeBound(30, 60)
        overlap = old.overlap(new)
        self.assertIsNotNone(overlap)
        self.assertEqual(overlap.intersection.to_dict()["lo"], 30)
        self.assertEqual(overlap.intersection.to_dict()["hi"], 60)
        self.assertAlmostEqual(overlap.fraction_a, 0.3)
        self.assertAlmostEqual(overlap.fraction_b, 1.0)

    def test_range_gaps_detect_hole(self):
        domain = RangeBound(0, 200)
        visible = [RangeBound(0, 50), RangeBound(100, 200)]
        gaps = range_gaps(domain, visible)
        self.assertEqual(len(gaps), 1)
        self.assertEqual((gaps[0].lo, gaps[0].hi), (50, 100))

    def test_range_gaps_no_hole_when_contiguous(self):
        domain = RangeBound(0, 200)
        gaps = range_gaps(domain, [RangeBound(0, 100), RangeBound(100, 200)])
        self.assertEqual(gaps, [])

    def test_range_gaps_clipped_to_domain(self):
        domain = RangeBound(10, 100)
        gaps = range_gaps(domain, [RangeBound(0, 20), RangeBound(90, 200)])
        self.assertEqual((gaps[0].lo, gaps[0].hi), (20, 90))


class TestListAndHashBound(unittest.TestCase):
    def test_list_overlap_exact(self):
        first = ListBound(values=(1, 2, 3, 4))
        second = ListBound(values=(3, 4, 5, 6))
        overlap = first.overlap(second)
        self.assertIsNotNone(overlap)
        self.assertEqual(overlap.common_keys, [3, 4])
        self.assertFalse(overlap.estimated)

    def test_range_list_overlap(self):
        range_bound = RangeBound(10, 30)
        list_bound = ListBound(values=(5, 15, 25, 40))
        overlap = range_bound.overlap(list_bound)
        self.assertIsNotNone(overlap)
        self.assertEqual(overlap.common_keys, [15, 25])

    def test_missing_list_values(self):
        domain = ListBound(values=(1, 2, 3, 4))
        visible = [ListBound(values=(1, 2)), RangeBound(3, 4)]
        missing = missing_list_values(domain, visible)
        self.assertEqual(missing, [4])

    def test_hash_same_modulus_remainder(self):
        first = HashBound(modulus=4, remainder=1)
        second = HashBound(modulus=4, remainder=1)
        self.assertTrue(first.covers(5))
        self.assertFalse(first.covers(4))
        overlap = first.overlap(second)
        self.assertIsNotNone(overlap)
        self.assertFalse(overlap.estimated)

    def test_hash_different_remainder_disjoint(self):
        first = HashBound(modulus=4, remainder=1)
        second = HashBound(modulus=4, remainder=2)
        self.assertIsNone(first.overlap(second))

    def test_hash_cross_modulus_marked_estimated(self):
        first = HashBound(modulus=4, remainder=1)
        second = HashBound(modulus=6, remainder=1)
        overlap = first.overlap(second)
        self.assertIsNotNone(overlap)
        self.assertTrue(overlap.estimated)


class TestParseBound(unittest.TestCase):
    def test_parse_all_kinds_and_roundtrip(self):
        range_bound = parse_bound({"type": "range", "lo": 1, "hi": 9})
        self.assertIsInstance(range_bound, RangeBound)
        self.assertEqual(range_bound.to_dict()["type"], "range")
        list_bound = parse_bound({"type": "list", "values": [1, 2]})
        self.assertIsInstance(list_bound, ListBound)
        hash_bound = parse_bound({"type": "hash", "modulus": 3, "remainder": 2})
        self.assertIsInstance(hash_bound, HashBound)

    def test_parse_unknown_kind_raises(self):
        with self.assertRaises(ScenarioError):
            parse_bound({"type": "bogus"})

    def test_passthrough_bound(self):
        bound = RangeBound(0, 1)
        self.assertIs(parse_bound(bound), bound)


if __name__ == "__main__":
    unittest.main()
