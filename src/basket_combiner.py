#!/usr/bin/env python3
"""Job 4 combine: drop repeated event types inside a basket before the shuffle."""
from common import emit, grouped_by_key, read_lines


def main():
    for key, values in grouped_by_key(read_lines()):
        for item in sorted(set(values)):
            emit(key, item)


if __name__ == "__main__":
    main()
