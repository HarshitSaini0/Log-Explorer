#!/usr/bin/env python3
"""Job 1 map: parse and validate raw CSV. Key = event_id (so duplicates meet)."""
from common import count, emit, is_header, parse_and_clean, read_lines, record_to_csv


def main():
    for line in read_lines():
        if is_header(line):
            count("clean", "header_lines")
            continue
        count("clean", "input_records")
        rec, reason, repairs = parse_and_clean(line)
        if rec is None:
            count("clean", "rejected_" + reason)
            emit("R:" + reason, line.replace("\t", " "))
            continue
        for repair in repairs:
            count("clean", repair)
        emit("E:" + rec["event_id"], record_to_csv(rec))


if __name__ == "__main__":
    main()
