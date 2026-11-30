#!/usr/bin/env python3
"""Used between Apriori passes on Hadoop: keep itemsets that reach min support."""
import argparse

from common import emit, read_lines


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--baskets", type=int, required=True)
    parser.add_argument("--min-support", type=float, default=0.30)
    args = parser.parse_args()
    for line in read_lines():
        items, total = line.split("\t")
        if args.baskets and int(total) / args.baskets >= args.min_support:
            emit(items, total)


if __name__ == "__main__":
    main()
