#!/usr/bin/env python3
"""Measure the aggregate job with and without a combiner on scaled-up data.

    python src/benchmark.py --input data/01_cybersecurity_logs.csv --output outputs

Scaled data = copies of the cleaned log with new event ids and each copy moved
7 days later. It is for load testing only, not for security findings.
"""
import argparse
import csv
import os
import platform
import statistics
from datetime import datetime, timedelta

from common import TIME_FORMAT, parse_and_clean, record_to_csv
from local_runner import run_job


def load_unique(path):
    records = {}
    with open(path, encoding="utf-8", errors="replace") as handle:
        for line in handle.read().split("\n")[1:]:
            rec = parse_and_clean(line.rstrip("\r"))[0]
            if rec:
                records.setdefault(rec["event_id"], rec)
    return list(records.values())


def scaled(records, factor):
    lines, next_id = [], 0
    for copy in range(factor):
        shift = timedelta(days=7 * copy)
        for rec in records:
            new = dict(rec, event_id=str(next_id))
            new["timestamp"] = (datetime.strptime(rec["timestamp"], TIME_FORMAT) + shift).strftime(TIME_FORMAT)
            lines.append("CLEAN\t" + record_to_csv(new))
            next_id += 1
    return lines


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", default=os.path.join("data", "01_cybersecurity_logs.csv"))
    parser.add_argument("--output", default="outputs")
    parser.add_argument("--factors", type=int, nargs="+", default=[1, 10, 100, 500])
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    records = load_unique(args.input)
    results = []
    print("Python %s, %s, %s CPU cores" % (platform.python_version(), platform.system(), os.cpu_count()))
    for factor in args.factors:
        lines = scaled(records, factor)
        answers = None
        for maps in (1, 4):
            for use_combiner in (False, True):
                times = []
                for _ in range(args.repeats):
                    out, stats = run_job("bench", lines, ["aggregate_mapper.py"], ["sum_reducer.py"],
                                         ["sum_reducer.py"] if use_combiner else None,
                                         num_maps=maps, num_reducers=2)
                    times.append(stats["seconds"])
                    if answers is None:
                        answers = sorted(out)
                    elif sorted(out) != answers:
                        raise RuntimeError("results differ between configurations")
                row = {"events": len(lines), "map_tasks": maps, "combiner": "yes" if use_combiner else "no",
                       "shuffle_records": stats["shuffle_records"], "shuffle_bytes": stats["shuffle_bytes"],
                       "median_seconds": round(statistics.median(times), 3),
                       "min_seconds": round(min(times), 3), "max_seconds": round(max(times), 3)}
                results.append(row)
                print(row, flush=True)
    os.makedirs(args.output, exist_ok=True)
    with open(os.path.join(args.output, "benchmark.csv"), "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(results[0]))
        writer.writeheader()
        writer.writerows(results)


if __name__ == "__main__":
    main()
