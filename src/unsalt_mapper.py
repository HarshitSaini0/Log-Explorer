#!/usr/bin/env python3
"""Skew demo, stage B map: remove the salt so partial totals can be merged."""
from common import emit, read_lines


def main():
    for line in read_lines():
        if "\t" in line:
            key, total = line.split("\t", 1)
            emit(key.rsplit("#", 1)[0], total)


if __name__ == "__main__":
    main()
