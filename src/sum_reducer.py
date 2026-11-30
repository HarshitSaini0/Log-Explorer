#!/usr/bin/env python3
"""Sum integer values per key. Safe as BOTH combiner and reducer (associative)."""
from common import emit, grouped_by_key, read_lines


def main():
    for key, values in grouped_by_key(read_lines()):
        emit(key, sum(int(v) for v in values))


if __name__ == "__main__":
    main()
