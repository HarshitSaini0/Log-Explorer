#!/usr/bin/env python3
"""Job 4 reduce: one line per basket with its distinct event types."""
from common import count, emit, grouped_by_key, read_lines


def main():
    for key, values in grouped_by_key(read_lines()):
        emit("BASKET", key, ",".join(sorted(set(values))))
        count("itemsets", "baskets")


if __name__ == "__main__":
    main()
