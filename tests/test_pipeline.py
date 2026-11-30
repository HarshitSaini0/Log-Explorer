"""Run from the project root:  python -m unittest discover -s tests -v"""
import contextlib
import csv
import io
import os
import random
import sys
import tempfile
import unittest
from collections import Counter
from itertools import combinations

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from common import parse_and_clean, partition_of, window_start  # noqa: E402
from local_runner import JobFailed, run_job  # noqa: E402
import run_pipeline  # noqa: E402

DATA = os.path.join(ROOT, "data", "01_cybersecurity_logs.csv")
EDGE = os.path.join(ROOT, "tests", "edge_cases.csv")
HEADER = "event_id,timestamp,host,user,event_type,source_ip,severity"
GOOD = "1,2026-10-01T06:00:00,host-A,alice,login_failed,10.0.0.1,low"


def rows(path):
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def run_quietly(input_path, output_dir, **kwargs):
    with contextlib.redirect_stdout(io.StringIO()):
        return run_pipeline.run(input_path, output_dir, **kwargs)


class ParsingTests(unittest.TestCase):
    def test_valid_row(self):
        rec, reason, repairs = parse_and_clean(GOOD)
        self.assertIsNone(reason)
        self.assertEqual(rec["host"], "host-A")
        self.assertEqual(repairs, [])

    def test_missing_user_is_kept(self):
        rec, reason, repairs = parse_and_clean(GOOD.replace("alice", ""))
        self.assertIsNone(reason)
        self.assertEqual(rec["user"], "UNKNOWN")
        self.assertEqual(repairs, ["missing_user_filled"])

    def test_case_and_spaces_are_normalised(self):
        rec, _, _ = parse_and_clean(" 007 ,2026-10-01T06:00:00, HOST-a ,Alice, LOGIN_FAILED ,10.0.0.1,LOW")
        self.assertEqual((rec["event_id"], rec["host"], rec["user"], rec["event_type"], rec["severity"]),
                         ("7", "host-A", "alice", "login_failed", "low"))

    def test_invalid_values_are_rejected(self):
        cases = {
            "": "blank_line",
            GOOD.replace("2026-10-01T06:00:00", "yesterday"): "invalid_timestamp",
            GOOD.replace("host-A", ""): "invalid_host",
            GOOD.replace("login_failed", "reboot"): "invalid_event_type",
            GOOD.replace("10.0.0.1", "999.1.1.1"): "invalid_source_ip",
            GOOD.replace(",low", ",urgent"): "invalid_severity",
            GOOD.replace("alice", "a|b"): "invalid_user",
            GOOD.rsplit(",", 1)[0]: "wrong_field_count",
            "x" + GOOD: "invalid_event_id",
            GOOD.replace("alice", '"alice'): "unparseable_csv",
            GOOD.replace(",alice,", ",al\tice,"): "contains_tab",
        }
        for line, expected in cases.items():
            with self.subTest(expected=expected):
                self.assertEqual(parse_and_clean(line)[1], expected)

    def test_window_start(self):
        self.assertEqual(window_start("2026-10-01T11:59:59", 6), "2026-10-01T06:00")
        self.assertEqual(window_start("2026-10-01T12:00:00", 6), "2026-10-01T12:00")

    def test_partitioner_is_stable_and_in_range(self):
        self.assertEqual(partition_of("host-A", 4), partition_of("host-A", 4))
        self.assertTrue(all(0 <= partition_of(str(i), 3) < 3 for i in range(100)))


class RunnerTests(unittest.TestCase):
    def test_failed_script_raises(self):
        with self.assertRaises(JobFailed):
            run_job("bad", ["a\t1"], ["topk_reducer.py", "--k", 0], ["sum_reducer.py"])

    def test_empty_job(self):
        out, stats = run_job("empty", [], ["aggregate_mapper.py"], ["sum_reducer.py"], ["sum_reducer.py"])
        self.assertEqual(out, [])
        self.assertEqual(stats["shuffle_records"], 0)

    def test_dedup_ignores_value_order(self):
        lines = [HEADER, GOOD, GOOD.replace("low", "high")]
        expected = None
        for seed in range(4):
            shuffled = lines[:]
            random.Random(seed).shuffle(shuffled)
            out, _ = run_job("clean", shuffled, ["clean_mapper.py"], ["clean_reducer.py"], num_maps=2)
            expected = expected or out
            self.assertEqual(out, expected)


class RealDataTests(unittest.TestCase):
    """Compare pipeline output with a separate, non-MapReduce calculation."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.out = cls.tmp.name
        cls.summary = run_quietly(DATA, cls.out)
        unique = {}
        for r in rows(DATA):
            unique.setdefault(r["event_id"], r)
        cls.events = list(unique.values())
        cls.failed = [r for r in cls.events if r["event_type"] == "login_failed"]

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def result(self, name):
        return rows(os.path.join(self.out, name))

    def test_cleaning_totals(self):
        self.assertEqual(self.summary["input_records"], len(rows(DATA)))
        self.assertEqual(self.summary["clean_records"], len(self.events))
        self.assertEqual(self.summary["exact_duplicates_removed"], len(rows(DATA)) - len(self.events))
        self.assertEqual(self.summary["missing_user_filled"], sum(not r["user"] for r in self.events))
        self.assertEqual(self.summary["rejected_records"], 0)

    def test_event_types(self):
        got = {r["event_type"]: int(r["events"]) for r in self.result("event_type_summary.csv")}
        self.assertEqual(got, dict(Counter(r["event_type"] for r in self.events)))

    def test_hosts(self):
        events = Counter(r["host"] for r in self.events)
        failed = Counter(r["host"] for r in self.failed)
        for r in self.result("host_summary.csv"):
            self.assertEqual(int(r["events"]), events[r["host"]])
            self.assertEqual(int(r["login_failed"]), failed[r["host"]])

    def test_chi_square_uses_login_attempts(self):
        failed = Counter(r["host"] for r in self.failed)
        success = Counter(r["host"] for r in self.events if r["event_type"] == "login_success")
        p = sum(failed.values()) / (sum(failed.values()) + sum(success.values()))
        expected = sum((failed[h] - (failed[h] + success[h]) * p) ** 2 /
                       ((failed[h] + success[h]) * p * (1 - p)) for h in failed)
        host_rows = [(h, 0, failed[h], success[h]) for h in failed]
        stat, df = run_pipeline.chi_square_failed_by_host(host_rows)
        self.assertAlmostEqual(stat, expected, places=2)
        self.assertEqual(df, len(failed) - 1)

    def test_top_k_matches_full_sort(self):
        top = self.result("top_k.csv")
        for name, field in [("host_failed", "host"), ("ip_failed", "source_ip"), ("user_failed", "user")]:
            counts = Counter(r[field] for r in self.failed)
            expected = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
            got = [(r["item"], int(r["count"])) for r in top if r["metric"] == name]
            self.assertEqual(got, expected, name)

    def test_apriori_matches_brute_force(self):
        baskets = {}
        for r in self.events:
            key = (r["host"], window_start(r["timestamp"], 6))
            baskets.setdefault(key, set()).add(r["event_type"])
        expected = {}
        for size in (1, 2, 3):
            counts = Counter(c for items in baskets.values() for c in combinations(sorted(items), size))
            expected.update({" + ".join(c): n for c, n in counts.items() if n / len(baskets) >= 0.30})
        got = {r["itemset"]: int(r["baskets"]) for r in self.result("frequent_itemsets.csv")}
        self.assertEqual(got, expected)

    def test_same_answers_for_any_task_count(self):
        with tempfile.TemporaryDirectory() as other:
            run_quietly(DATA, other, num_maps=1, num_reducers=5)
            for name in ("top_k.csv", "host_summary.csv", "frequent_itemsets.csv", "clean_events.csv"):
                self.assertEqual(rows(os.path.join(other, name)), self.result(name), name)


class EdgeCaseTests(unittest.TestCase):
    def test_edge_case_file(self):
        with tempfile.TemporaryDirectory() as out:
            summary = run_quietly(EDGE, out)
            self.assertEqual(summary["clean_records"], 5)  # ids 1, 2, 3, 4, 15
            self.assertEqual(summary["exact_duplicates_removed"], 1)
            self.assertEqual(summary["conflicting_ids_resolved"], 1)
            self.assertEqual(summary["missing_user_filled"], 1)
            self.assertEqual(summary["rejected_records"], 12)
            self.assertEqual(summary["input_records"], 5 + 1 + 1 + 12)

    def test_empty_and_header_only_files(self):
        for content in ("", HEADER + "\n"):
            with self.subTest(content=content), tempfile.TemporaryDirectory() as out:
                path = os.path.join(out, "in.csv")
                with open(path, "w", encoding="utf-8") as handle:
                    handle.write(content)
                summary = run_quietly(path, os.path.join(out, "result"))
                self.assertEqual(summary["clean_records"], 0)
                self.assertEqual(rows(os.path.join(out, "result", "top_k.csv")), [])

    def test_all_rows_invalid_and_bad_bytes(self):
        with tempfile.TemporaryDirectory() as out:
            path = os.path.join(out, "in.csv")
            with open(path, "wb") as handle:
                handle.write((HEADER + "\r\n").encode() + b"\xff\xfe garbage\r\n")
            summary = run_quietly(path, os.path.join(out, "result"))
            self.assertEqual((summary["clean_records"], summary["rejected_records"]), (0, 1))

    def test_missing_file(self):
        with tempfile.TemporaryDirectory() as out, self.assertRaises(FileNotFoundError):
            run_quietly(os.path.join(out, "nope.csv"), out)

    def test_bad_settings(self):
        with tempfile.TemporaryDirectory() as out:
            for kwargs in ({"k": 0}, {"min_support": 0}, {"min_support": 1.5}):
                with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                    run_quietly(DATA, out, **kwargs)


if __name__ == "__main__":
    unittest.main()
