#!/usr/bin/env python3
"""Job 2 map: one pass over clean events emits every counting key.

Key = metric|dimension[|dimension...], value = 1.
"""
import argparse

from common import clean_records, emit, read_lines, window_start


def keys_for(r, window_hours):
    host, user, etype, ip = r["host"], r["user"], r["event_type"], r["source_ip"]
    day = r["timestamp"][:10]
    yield "event_type|" + etype
    yield "severity|" + r["severity"]
    yield "host_events|" + host
    yield "host_event|%s|%s" % (host, etype)
    yield "day_event|%s|%s" % (day, etype)
    yield "combo|%s|%s|%s" % (host, user, etype)
    if etype == "login_failed":
        yield "host_failed|" + host
        yield "user_failed|" + user
        yield "ip_failed|" + ip
        yield "hour_failed|" + r["timestamp"][11:13]
        yield "window_failed|%s|%s" % (host, window_start(r["timestamp"], window_hours))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--window-hours", type=int, default=6, choices=[1, 2, 3, 4, 6, 8, 12, 24])
    args = parser.parse_args()
    for rec in clean_records(read_lines()):
        for key in keys_for(rec, args.window_hours):
            emit(key, 1)


if __name__ == "__main__":
    main()
