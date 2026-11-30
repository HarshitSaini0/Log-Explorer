#!/usr/bin/env python3
"""Job 3 combine/reduce: keep the K largest items per metric with a size-K heap.

Ties are broken alphabetically so every run gives the same answer.
Input and output have the same format, so this is also the combiner.
"""
import argparse
import heapq

from common import emit, grouped_by_key, read_lines


def top_k(pairs, k):
    """pairs: iterable of (count, item). Largest count first, then item A-Z."""
    return heapq.nsmallest(k, pairs, key=lambda p: (-p[0], p[1]))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--k", type=int, default=5)
    args = parser.parse_args()
    if args.k < 1:
        parser.error("--k must be at least 1")
    for metric, values in grouped_by_key(read_lines()):
        pairs = ((int(c), item) for c, item in (v.split("\t", 1) for v in values))
        for total, item in top_k(pairs, args.k):
            emit(metric, total, item)


if __name__ == "__main__":
    main()
