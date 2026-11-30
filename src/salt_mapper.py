#!/usr/bin/env python3
"""Skew demo, stage A map: split each event_type key into SALTS sub-keys.

With --salts 1 this is the unsalted baseline.
"""
import argparse

from common import clean_records, emit, read_lines


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--salts", type=int, default=8)
    args = parser.parse_args()
    for r in clean_records(read_lines()):
        key = r["event_type"]
        if args.salts > 1:
            key = "%s#%d" % (key, int(r["event_id"]) % args.salts)
        emit(key, 1)


if __name__ == "__main__":
    main()
