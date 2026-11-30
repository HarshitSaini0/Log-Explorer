#!/usr/bin/env python3
"""Draw the report figures from the CSV files in the output folder (needs matplotlib).

    python src/make_figures.py --output outputs
"""
import argparse
import csv
import os
from datetime import datetime, timedelta

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyBboxPatch  # noqa: E402

BLUE, GREY, INK = "#2a78d6", "#b8b7b2", "#0b0b0b"


def read(folder, name):
    with open(os.path.join(folder, name), newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def finish(fig, folder, name):
    fig.tight_layout()
    fig.savefig(os.path.join(folder, name), dpi=160)
    plt.close(fig)
    print("wrote", name)


def axes(title, size=(8, 4.2)):
    fig, ax = plt.subplots(figsize=size)
    ax.set_title(title, loc="left", fontsize=12, color=INK)
    ax.spines[["top", "right"]].set_visible(False)
    return fig, ax


def event_types(out, figs):
    data = read(out, "event_type_summary.csv")[::-1]
    fig, ax = axes("Events by type")
    bars = ax.barh([r["event_type"] for r in data], [int(r["events"]) for r in data], color=BLUE)
    ax.bar_label(bars, padding=3)
    ax.set_xlabel("events")
    finish(fig, figs, "01_event_types.png")


def failed_by_host(out, figs):
    data = sorted(read(out, "host_summary.csv"), key=lambda r: r["host"])
    fig, ax = axes("Failed and successful logins by host")
    x = range(len(data))
    for offset, field, colour, label in [(-0.2, "login_failed", BLUE, "failed"),
                                         (0.2, "login_success", GREY, "success")]:
        bars = ax.bar([i + offset for i in x], [int(r[field]) for r in data], 0.38, color=colour, label=label)
        ax.bar_label(bars, padding=2, fontsize=9)
    ax.set_xticks(list(x), [r["host"] for r in data])
    ax.set_ylabel("events")
    ax.legend(frameon=False, ncols=2, loc="upper right")
    ax.set_ylim(0, ax.get_ylim()[1] * 1.15)
    finish(fig, figs, "02_logins_by_host.png")


def window_heatmap(out, figs):
    data = read(out, "failed_login_windows.csv")
    if not data:
        return
    hosts = sorted({r["host"] for r in data})
    # all windows from the first to the last cleaned event, including empty ones
    stamps = [datetime.strptime(r["window_start"], "%Y-%m-%dT%H:%M") for r in data]
    step = 6 * 3600
    first, last = min(stamps), max(stamps)
    n = int((last - first).total_seconds() // step) + 1
    grid = [[0] * n for _ in hosts]
    for r, stamp in zip(data, stamps):
        grid[hosts.index(r["host"])][int((stamp - first).total_seconds() // step)] = int(r["failed_logins"])
    fig, ax = plt.subplots(figsize=(9, 3.6))
    ax.set_title("Failed logins per host in each 6-hour window", loc="left", fontsize=12)
    image = ax.imshow(grid, aspect="auto", cmap="Blues", vmin=0)
    ax.set_yticks(range(len(hosts)), hosts)
    ticks = [i for i in range(n) if (first.hour + 6 * i) % 24 == 0]
    ax.set_xticks(ticks, [(first + timedelta(hours=6 * i)).strftime("%b %d") for i in ticks])
    fig.colorbar(image, ax=ax, label="failed logins", fraction=0.025)
    finish(fig, figs, "03_failed_login_windows.png")


def salting(out, figs):
    data = read(out, "salting_comparison.csv")
    names = [k for k in data[0] if k.startswith("reducer_")]
    fig, ax = axes("Records per reducer: event_type key, before and after salting")
    for row, offset, colour in zip(data, (-0.2, 0.2), (GREY, BLUE)):
        label = "no salt" if row["salts"] == "1" else "%s salts" % row["salts"]
        bars = ax.bar([i + offset for i in range(len(names))], [int(row[n]) for n in names], 0.38,
                      color=colour, label="%s (max/mean %s)" % (label, row["max_over_mean"]))
        ax.bar_label(bars, padding=2, fontsize=9)
    ax.set_xticks(range(len(names)), [n.replace("_", " ") for n in names])
    ax.set_ylabel("input records")
    ax.set_ylim(0, ax.get_ylim()[1] * 1.2)
    ax.legend(frameon=False, loc="upper left")
    finish(fig, figs, "04_salting.png")


def benchmark(out, figs):
    if not os.path.exists(os.path.join(out, "benchmark.csv")):
        print("benchmark.csv not found, skipping benchmark figure")
        return
    data = [r for r in read(out, "benchmark.csv") if r["map_tasks"] == "4"]
    sizes = sorted({int(r["events"]) for r in data})
    pick = lambda c, field: [float(r[field]) for s in sizes for r in data
                             if int(r["events"]) == s and r["combiner"] == c]
    fig, (left, right) = plt.subplots(1, 2, figsize=(10, 4))
    for ax, field, scale, title, unit in [(left, "shuffle_bytes", 1e-6, "Shuffle volume", "MB"),
                                          (right, "median_seconds", 1, "Median run time", "seconds")]:
        for combiner, colour, label in [("no", GREY, "no combiner"), ("yes", BLUE, "combiner")]:
            ax.plot(sizes, [v * scale for v in pick(combiner, field)], marker="o", color=colour, label=label)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_title(title + " (4 map tasks)", loc="left", fontsize=11)
        ax.set_xlabel("events (log scale)")
        ax.set_ylabel(unit + " (log scale)")
        ax.spines[["top", "right"]].set_visible(False)
        ax.legend(frameon=False)
    finish(fig, figs, "05_benchmark.png")


def pipeline(figs):
    fig, ax = plt.subplots(figsize=(9, 6.2))
    ax.set_xlim(0, 90)
    ax.set_ylim(0, 62)
    ax.axis("off")

    def box(x, y, w, text, strong=False):
        ax.add_patch(FancyBboxPatch((x, y), w, 8, boxstyle="round,pad=0,rounding_size=1.2",
                                    fc="#e6f0fb" if strong else "white", ec=BLUE if strong else "#777"))
        ax.text(x + w / 2, y + 4, text, ha="center", va="center", fontsize=9)

    def arrow(a, b):
        ax.annotate("", xy=b, xytext=a, arrowprops=dict(arrowstyle="->", color="#555"))

    box(30, 52, 30, "Raw security log (CSV)")
    box(24, 38, 42, "Job 1: clean + de-duplicate\nkey = event_id", True)
    arrow((45, 52), (45, 46))
    box(2, 22, 40, "Job 2: aggregate (combiner)\nkey = metric | dimensions", True)
    box(48, 22, 40, "Job 4: build baskets (combiner)\nkey = host | 6 h window", True)
    arrow((35, 38), (22, 30))
    arrow((55, 38), (68, 30))
    box(2, 6, 40, "Job 3: Top-K (combiner)\nkey = metric", True)
    box(48, 6, 40, "Apriori passes 1-3 (combiner)\nkey = itemset", True)
    arrow((22, 22), (22, 14))
    arrow((68, 22), (68, 14))
    ax.text(45, 1.5, "Outputs: CSV reports, console log, job counters, figures", ha="center", fontsize=9)
    arrow((22, 6), (30, 3))
    arrow((68, 6), (60, 3))
    finish(fig, figs, "00_pipeline.png")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output", default="outputs")
    args = parser.parse_args()
    figs = os.path.join(args.output, "figures")
    os.makedirs(figs, exist_ok=True)
    pipeline(figs)
    if not read(args.output, "event_type_summary.csv"):
        print("no events, so no data figures")
        return
    for draw in (event_types, failed_by_host, window_heatmap, salting, benchmark):
        draw(args.output, figs)


if __name__ == "__main__":
    main()
