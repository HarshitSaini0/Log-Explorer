#!/usr/bin/env python3
"""Job 4 map: build baskets. Key = host|window start, value = event type."""
import argparse

from common import clean_records, emit, read_lines, window_start


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--window-hours", type=int, default=6, choices=[1, 2, 3, 4, 6, 8, 12, 24])
    args = parser.parse_args()
    for r in clean_records(read_lines()):
        emit("%s|%s" % (r["host"], window_start(r["timestamp"], args.window_hours)), r["event_type"])


if __name__ == "__main__":
    main()
