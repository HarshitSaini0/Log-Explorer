#!/usr/bin/env python3
"""Run the whole Cybersecurity Log Explorer pipeline and write the reports.

    python src/run_pipeline.py --input data/01_cybersecurity_logs.csv --output outputs
"""
import argparse
import csv
import json
import os
import sys
from collections import Counter
from itertools import combinations

from common import EVENT_TYPES, FIELDS, clean_records, partition_of
from local_runner import run_job


def write_csv(path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


def table(title, header, rows, limit=None):
    shown = rows if limit is None else rows[:limit]
    print("\n" + title)
    if not shown:
        print("  (no data)")
        return
    cells = [[str(c) for c in header]] + [[str(c) for c in r] for r in shown]
    widths = [max(len(row[i]) for row in cells) for i in range(len(header))]
    for index, row in enumerate(cells):
        print("  " + "  ".join(c.ljust(w) for c, w in zip(row, widths)).rstrip())
        if index == 0:
            print("  " + "  ".join("-" * w for w in widths))


def parse_counts(lines):
    counts = {}
    for line in lines:
        key, total = line.split("\t")
        counts[key] = int(total)
    return counts


def metric(counts, name):
    """All (dimensions tuple, count) pairs of one metric, sorted by dimensions."""
    prefix = name + "|"
    return sorted((tuple(k[len(prefix):].split("|")), v)
                  for k, v in counts.items() if k.startswith(prefix))


def apriori(basket_lines, min_support, max_size, work_dir, options, all_stats):
    """Frequent itemsets, one MapReduce job per itemset size."""
    total = len(basket_lines)
    frequent = {}
    previous_path = None
    for k in range(1, max_size + 1):
        mapper = ["itemset_mapper.py", "--k", k]
        if previous_path:
            mapper += ["--previous", previous_path]
        out, stats = run_job("apriori_pass_%d" % k, basket_lines, mapper, ["sum_reducer.py"],
                             combiner=["sum_reducer.py"], **options)
        all_stats.append(stats)
        level = {}
        for line in out:
            items, support_count = line.split("\t")
            if total and int(support_count) / total >= min_support:
                level[tuple(items.split(","))] = int(support_count)
        if not level:
            break
        frequent.update(level)
        previous_path = os.path.join(work_dir, "frequent_%d.tsv" % k)
        with open(previous_path, "w", encoding="utf-8") as handle:
            for items, support_count in sorted(level.items()):
                handle.write("%s\t%d\n" % (",".join(items), support_count))
    return frequent


def association_rules(frequent, total, min_confidence):
    rules = []
    for items, together in frequent.items():
        for size in range(1, len(items)):
            for left in combinations(items, size):
                right = tuple(i for i in items if i not in left)
                confidence = together / frequent[left]
                if confidence >= min_confidence:
                    lift = confidence / (frequent[right] / total)
                    rules.append((" + ".join(left), " + ".join(right), together,
                                  round(together / total, 3), round(confidence, 3), round(lift, 3)))
    return sorted(rules, key=lambda r: (-r[5], -r[4], r[0], r[1]))


def chi_square_failed_by_host(host_rows):
    """Does the failed share of login attempts differ between hosts? (df = hosts - 1)"""
    logins = [(r[2], r[3]) for r in host_rows if r[2] + r[3]]
    failed = sum(f for f, _ in logins)
    success = sum(s for _, s in logins)
    if len(logins) < 2 or not failed or not success:
        return None
    share = failed / (failed + success)
    stat = 0.0
    for f, s in logins:
        for observed, expected in ((f, (f + s) * share), (s, (f + s) * (1 - share))):
            stat += (observed - expected) ** 2 / expected
    return round(stat, 3), len(logins) - 1


def partition_skew(records, reducers):
    """Records each reducer would receive (no combiner) for different key choices."""
    choices = {
        "event_id": lambda r: r["event_id"],
        "host": lambda r: r["host"],
        "event_type": lambda r: r["event_type"],
        "host|event_type": lambda r: r["host"] + "|" + r["event_type"],
        "source_ip": lambda r: r["source_ip"],
    }
    rows = []
    for name, key_of in choices.items():
        keys = Counter(key_of(r) for r in records)
        loads = [0] * reducers
        for key, n in keys.items():
            loads[partition_of(key, reducers)] += n
        mean = sum(loads) / reducers
        rows.append([name, len(keys), max(keys.values(), default=0)] + loads +
                    [round(max(loads) / mean, 2) if mean else 0])
    return rows


def run(input_path, output_dir, k=5, window_hours=6, min_support=0.30, min_confidence=0.60,
        num_maps=4, num_reducers=2, skew_reducers=4, salts=8):
    if not 0 < min_support <= 1 or not 0 <= min_confidence <= 1:
        raise ValueError("support must be in (0, 1] and confidence in [0, 1]")
    if k < 1 or salts < 1 or skew_reducers < 1:
        raise ValueError("k, salts and skew reducers must be at least 1")
    with open(input_path, encoding="utf-8", errors="replace", newline="") as handle:
        raw = handle.read().split("\n")
    if raw and raw[-1] == "":
        raw.pop()
    raw = [line.rstrip("\r") for line in raw]

    work_dir = os.path.join(output_dir, "work")
    os.makedirs(work_dir, exist_ok=True)
    options = {"num_maps": num_maps, "num_reducers": num_reducers}
    all_stats = []

    def job(name, lines, mapper, reducer, combiner=None, **override):
        out, stats = run_job(name, lines, mapper, reducer, combiner, **dict(options, **override))
        all_stats.append(stats)
        return out, stats

    def save_lines(name, lines):
        with open(os.path.join(work_dir, name), "w", encoding="utf-8", newline="\n") as handle:
            handle.writelines(line + "\n" for line in lines)

    out_path = lambda name: os.path.join(output_dir, name)

    # ---- Job 1: clean and de-duplicate
    cleaned, clean_stats = job("clean", raw, ["clean_mapper.py"], ["clean_reducer.py"])
    records = sorted(clean_records(cleaned), key=lambda r: int(r["event_id"]))
    rejects = sorted(line.split("\t")[1:] for line in cleaned if line.startswith("REJECT\t"))
    clean_lines = [line for line in cleaned if line.startswith("CLEAN\t")]
    save_lines("clean.tsv", clean_lines)
    write_csv(out_path("clean_events.csv"), FIELDS, [[r[f] for f in FIELDS] for r in records])
    write_csv(out_path("rejected_records.csv"), ["reason", "raw_line"], rejects)
    c = clean_stats["counters"]
    summary = {
        "input_records": c.get("clean.input_records", 0),
        "clean_records": len(records),
        "rejected_records": len(rejects),
        "exact_duplicates_removed": c.get("clean.exact_duplicates_removed", 0),
        "conflicting_ids_resolved": c.get("clean.conflicting_ids_resolved", 0),
        "missing_user_filled": c.get("clean.missing_user_filled", 0),
        "rejected_by_reason": dict(sorted(Counter(r[0] for r in rejects).items())),
    }
    with open(out_path("cleaning_summary.json"), "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)

    # ---- Job 2: counts (with combiner), plus the same job without it for comparison
    agg_mapper = ["aggregate_mapper.py", "--window-hours", window_hours]
    counted, _ = job("aggregate", clean_lines, agg_mapper, ["sum_reducer.py"], ["sum_reducer.py"])
    plain, _ = job("aggregate_no_combiner", clean_lines, agg_mapper, ["sum_reducer.py"])
    if sorted(counted) != sorted(plain):
        raise RuntimeError("combiner changed the results")
    save_lines("counts.tsv", sorted(counted))
    counts = parse_counts(counted)

    # ---- Job 3: Top-K
    top_out, _ = job("top_k", sorted(counted), ["topk_mapper.py"], ["topk_reducer.py", "--k", k],
                     ["topk_reducer.py", "--k", k])
    top_rows = []
    for line in top_out:
        name, total, item = line.split("\t")
        top_rows.append((name, item, int(total)))
    top_rows.sort(key=lambda r: (r[0], -r[2], r[1]))
    ranked = []
    for name, item, total in top_rows:
        rank = 1 + sum(1 for r in ranked if r[0] == name)
        tied = sum(1 for key, v in counts.items() if key.startswith(name + "|") and v == total)
        ranked.append((name, rank, item, total, tied))
    write_csv(out_path("top_k.csv"), ["metric", "rank", "item", "count", "items_with_same_count"], ranked)

    # ---- Reports built from job 2
    total_events = len(records)
    type_rows = sorted(((d[0], n, round(100 * n / total_events, 1)) for d, n in metric(counts, "event_type")),
                       key=lambda r: (-r[1], r[0]))
    write_csv(out_path("event_type_summary.csv"), ["event_type", "events", "percent"], type_rows)

    host_rows = []
    for (host,), events in metric(counts, "host_events"):
        failed = counts.get("host_event|%s|login_failed" % host, 0)
        success = counts.get("host_event|%s|login_success" % host, 0)
        attempts = failed + success
        host_rows.append((host, events, failed, success,
                          round(100 * failed / attempts, 1) if attempts else ""))
    host_rows.sort(key=lambda r: (-r[1], r[0]))
    write_csv(out_path("host_summary.csv"),
              ["host", "events", "login_failed", "login_success", "failed_login_percent"], host_rows)

    matrix = [[h[0]] + [counts.get("host_event|%s|%s" % (h[0], e), 0) for e in sorted(EVENT_TYPES)]
              for h in sorted(host_rows)]
    write_csv(out_path("host_event_matrix.csv"), ["host"] + sorted(EVENT_TYPES), matrix)

    days = sorted({d[0] for d, _ in metric(counts, "day_event")})
    daily = [[day] + [counts.get("day_event|%s|%s" % (day, e), 0) for e in sorted(EVENT_TYPES)]
             for day in days]
    write_csv(out_path("daily_events.csv"), ["day"] + sorted(EVENT_TYPES), daily)

    windows = sorted(((d[0], d[1], n) for d, n in metric(counts, "window_failed")),
                     key=lambda r: (-r[2], r[1], r[0]))
    write_csv(out_path("failed_login_windows.csv"), ["host", "window_start", "failed_logins"], windows)

    severity = [(d[0], n) for d, n in metric(counts, "severity")]
    write_csv(out_path("severity_summary.csv"), ["severity", "events"], severity)

    # ---- Job 4 and Apriori passes
    baskets, _ = job("baskets", clean_lines, ["basket_mapper.py", "--window-hours", window_hours],
                     ["basket_reducer.py"], ["basket_combiner.py"])
    baskets.sort()
    save_lines("baskets.tsv", baskets)
    frequent = apriori(baskets, min_support, 3, work_dir, options, all_stats)
    n_baskets = len(baskets)
    itemset_rows = sorted(((len(i), " + ".join(i), n, round(n / n_baskets, 3)) for i, n in frequent.items()),
                          key=lambda r: (r[0], -r[2], r[1]))
    write_csv(out_path("frequent_itemsets.csv"), ["size", "itemset", "baskets", "support"], itemset_rows)
    rules = association_rules(frequent, n_baskets, min_confidence)
    write_csv(out_path("association_rules.csv"),
              ["if_basket_has", "then_also_has", "baskets", "support", "confidence", "lift"], rules)

    # ---- Skew: key choice, then salting the event_type key
    skew_rows = partition_skew(records, skew_reducers)
    skew_header = ["key", "distinct_keys", "largest_key"] + \
        ["reducer_%d" % i for i in range(skew_reducers)] + ["max_over_mean"]
    write_csv(out_path("partition_skew.csv"), skew_header, skew_rows)

    salt_rows = []
    for n_salts in sorted({1, salts}):
        stage_a, stats_a = job("salt_%d_stage_a" % n_salts, clean_lines,
                               ["salt_mapper.py", "--salts", n_salts], ["sum_reducer.py"],
                               num_reducers=skew_reducers)
        merged, _ = job("salt_%d_stage_b" % n_salts, stage_a, ["unsalt_mapper.py"], ["sum_reducer.py"])
        if parse_counts(merged) != {d[0]: n for d, n in metric(counts, "event_type")}:
            raise RuntimeError("salted totals do not match the unsalted totals")
        loads = stats_a["reducer_input_records"]
        mean = sum(loads) / len(loads)
        salt_rows.append([n_salts] + loads + [round(max(loads) / mean, 2) if mean else 0])
    write_csv(out_path("salting_comparison.csv"),
              ["salts"] + ["reducer_%d" % i for i in range(skew_reducers)] + ["max_over_mean"], salt_rows)

    with open(out_path("job_counters.json"), "w", encoding="utf-8") as handle:
        json.dump(all_stats, handle, indent=2)

    # ---- Console report
    print("=" * 72)
    print("CYBERSECURITY LOG EXPLORER")
    print("=" * 72)
    print("Input: %s" % input_path.replace(os.sep, "/"))
    print("Settings: k=%d, window=%dh, min_support=%.2f, min_confidence=%.2f, maps=%d, reducers=%d"
          % (k, window_hours, min_support, min_confidence, num_maps, num_reducers))
    table("Cleaning", ["measure", "value"],
          [(key, value) for key, value in summary.items() if key != "rejected_by_reason"])
    if summary["rejected_by_reason"]:
        table("Rejected lines by reason", ["reason", "lines"], sorted(summary["rejected_by_reason"].items()))
    if not records:
        print("\nNo valid events were found, so there is nothing to analyse.")
    table("Event types", ["event_type", "events", "percent"], type_rows)
    table("Hosts (most active first)", ["host", "events", "failed", "success", "failed_%"], host_rows)
    chi = chi_square_failed_by_host(host_rows)
    if chi:
        print("  Chi-square, failed share of logins across hosts: %.3f (df=%d)" % chi)
    for name, title in [("host_failed", "failed logins by host"), ("user_failed", "failed logins by user"),
                        ("ip_failed", "failed logins by source IP"), ("combo", "host|user|event combinations"),
                        ("window_failed", "host|window with most failed logins")]:
        table("Top %d: %s" % (k, title), ["rank", "item", "count", "tied"],
              [r[1:] for r in ranked if r[0] == name])
    table("Frequent event-type itemsets (%d host/window baskets)" % n_baskets,
          ["size", "itemset", "baskets", "support"], itemset_rows)
    table("Association rules (highest lift first)",
          ["if", "then", "baskets", "support", "confidence", "lift"], rules, limit=8)
    table("Reducer load by key choice (%d reducers)" % skew_reducers, skew_header, skew_rows)
    table("Salting the event_type key",
          ["salts"] + ["reducer_%d" % i for i in range(skew_reducers)] + ["max_over_mean"], salt_rows)
    table("Job statistics", ["job", "map_in", "map_out", "shuffle_rec", "shuffle_bytes", "out", "seconds"],
          [(s["job"], s["map_input_records"], s["map_output_records"], s["shuffle_records"],
            s["shuffle_bytes"], s["output_records"], s["seconds"]) for s in all_stats])
    print("\nReports written to %s" % output_dir.replace(os.sep, "/"))
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", default=os.path.join("data", "01_cybersecurity_logs.csv"))
    parser.add_argument("--output", default="outputs")
    parser.add_argument("--k", type=int, default=5, help="size of each Top-K list")
    parser.add_argument("--window-hours", type=int, default=6, choices=[1, 2, 3, 4, 6, 8, 12, 24])
    parser.add_argument("--min-support", type=float, default=0.30)
    parser.add_argument("--min-confidence", type=float, default=0.60)
    parser.add_argument("--maps", type=int, default=4)
    parser.add_argument("--reducers", type=int, default=2)
    args = parser.parse_args(argv)
    try:
        run(args.input, args.output, args.k, args.window_hours, args.min_support,
            args.min_confidence, args.maps, args.reducers)
    except FileNotFoundError as error:
        sys.exit("Error: file not found: %s" % error.filename)
    except ValueError as error:
        sys.exit("Error: %s" % error)


if __name__ == "__main__":
    main()
