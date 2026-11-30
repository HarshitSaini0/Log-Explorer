#!/usr/bin/env python3
"""Job 1 reduce: keep one record per event_id; pass rejected lines through."""
from common import count, emit, grouped_by_key, read_lines


def main():
    for key, values in grouped_by_key(read_lines()):
        kind, ident = key.split(":", 1)
        if kind == "R":
            for raw in values:
                emit("REJECT", ident, raw)
            continue
        total, versions = 0, set()
        for value in values:
            total += 1
            versions.add(value)
        # Hadoop does not order values, so pick the smallest for repeatable output.
        emit("CLEAN", min(versions))
        count("clean", "output_records")
        if total > len(versions):
            count("clean", "exact_duplicates_removed", total - len(versions))
        if len(versions) > 1:
            count("clean", "conflicting_ids_resolved", len(versions) - 1)


if __name__ == "__main__":
    main()
