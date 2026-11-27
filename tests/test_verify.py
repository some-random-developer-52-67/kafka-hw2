import io
from contextlib import redirect_stdout
from pathlib import Path
import runpy
import unittest


report = runpy.run_path(str(Path(__file__).resolve().parents[1] / "verify"))["report"]


class VerifyExamples(unittest.TestCase):
    def check(self, counts, rows, dlt, duplicates, expected_code, *lines):
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(report(counts, rows, dlt, duplicates), expected_code)
        for line in lines:
            self.assertIn(line, output.getvalue())

    def test_poison_in_dlt_and_discarded_duplicate(self):
        ordinary = list(range(1, 50)) + [51]
        self.check({42: 51}, {42: ordinary}, {42: {50}}, {42: 1}, 0,
                   "Итого: sink=50 dlt=1 missing=0 misrouted=0 unexpected=0 duplicates=1 out_of_order=0")

    def test_middle_tail_absent_user_and_late_arrivals(self):
        self.check({7: 2, 42: 7}, {42: [3, 4, 1, 2, 6]}, {}, {}, 1,
                   "пропущенные seq: 1..2", "пропущенные seq: 5, 7",
                   "Итого: sink=5 dlt=0 missing=4 misrouted=0 unexpected=0 duplicates=0 out_of_order=2")

    def test_wrong_destination_both_destinations_and_unexpected_user(self):
        self.check({1: 50}, {1: list(range(1, 49)) + [50], 8: [1]}, {1: {1, 49}}, {}, 1,
                   "неверный маршрут seq: [1, 49, 50]",
                   "Итого: sink=50 dlt=2 missing=0 misrouted=3 unexpected=1 duplicates=0 out_of_order=0")

    def test_extra_sink_row_is_an_integrity_error_even_when_in_order(self):
        self.check({1: 2, 2: 0}, {1: [1, 2, 2]}, {}, {}, 1,
                   "повторные seq в sink: [2]",
                   "Итого: sink=3 dlt=0 missing=0 misrouted=0 unexpected=1 duplicates=0 out_of_order=0")
