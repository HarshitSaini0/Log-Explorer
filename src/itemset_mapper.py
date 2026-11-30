#!/usr/bin/env python3
"""Apriori pass k map: emit each candidate k-itemset found in a basket.

For k > 1 a candidate is counted only if all of its (k-1)-subsets were frequent
in the previous pass. Those are read from a small side file (Hadoop: -files).
"""
import argparse
from itertools import combinations

from common import emit, read_lines


def load_frequent(path):
    with open(path, encoding="utf-8") as handle:
        return {tuple(line.split("\t")[0].split(",")) for line in handle if line.strip()}


def candidates(items, k, previous):
    for combo in combinations(sorted(items), k):
        if previous is None or all(sub in previous for sub in combinations(combo, k - 1)):
            yield combo


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--k", type=int, required=True)
    parser.add_argument("--previous", help="frequent (k-1)-itemsets file")
    args = parser.parse_args()
    if args.k > 1 and not args.previous:
        parser.error("--previous is required when k > 1")
    previous = load_frequent(args.previous) if args.previous else None
    for line in read_lines():
        if line.startswith("BASKET\t"):
            items = line.split("\t")[2].split(",")
            for combo in candidates(items, args.k, previous):
                emit(",".join(combo), 1)


if __name__ == "__main__":
    main()
