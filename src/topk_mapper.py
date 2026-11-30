#!/usr/bin/env python3
"""Job 3 map: regroup counts by metric. Key = metric, value = count<TAB>item."""
from common import emit, read_lines

RANKED = {"host_failed", "host_events", "user_failed", "ip_failed", "combo", "window_failed"}


def main():
    for line in read_lines():
        if "\t" not in line:
            continue
        key, total = line.split("\t", 1)
        metric, _, item = key.partition("|")
        if metric in RANKED:
            emit(metric, total, item)


if __name__ == "__main__":
    main()
