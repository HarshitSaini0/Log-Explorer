"""Shared helpers for every mapper, combiner and reducer.

Each job script reads lines from stdin and writes tab-separated lines to stdout,
so the same files run under the local runner and under Hadoop Streaming.
"""
import csv
import ipaddress
import re
import sys
import zlib
from datetime import datetime
from itertools import groupby

FIELDS = ["event_id", "timestamp", "host", "user", "event_type", "source_ip", "severity"]
EVENT_TYPES = {"login_failed", "login_success", "file_access", "malware_alert", "privilege_change"}
SEVERITIES = {"low", "medium", "high"}
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
UNKNOWN_USER = "UNKNOWN"
HOST_PATTERN = re.compile(r"^host-[A-Z0-9]+$")
USER_PATTERN = re.compile(r"^[a-z0-9._-]+$")


# ---------------------------------------------------------------- stream I/O
def read_lines():
    """Yield stdin lines without line endings. Bad bytes never crash a task."""
    for raw in sys.stdin.buffer:
        yield raw.decode("utf-8", errors="replace").rstrip("\r\n")


def emit(*parts):
    sys.stdout.buffer.write(("\t".join(str(p) for p in parts) + "\n").encode("utf-8"))


def count(group, name, amount=1):
    """Hadoop Streaming counter protocol (written to stderr)."""
    sys.stderr.write("reporter:counter:%s,%s,%d\n" % (group, name, amount))


def grouped_by_key(lines):
    """Group key-sorted 'key<TAB>value' lines into (key, iterator of values)."""
    pairs = (line.split("\t", 1) for line in lines if "\t" in line)
    for key, group in groupby(pairs, key=lambda kv: kv[0]):
        yield key, (kv[1] for kv in group)


# ---------------------------------------------------------------- partitioning
def partition_of(key, num_partitions):
    """Stable hash partitioner (Python's hash() changes between processes)."""
    return zlib.crc32(key.encode("utf-8")) % num_partitions


# ---------------------------------------------------------------- parsing
def is_header(line):
    return line.lstrip("\ufeff").strip().lower().startswith("event_id,")


def parse_and_clean(line):
    """Return (record, None, repairs) for a usable line, else (None, reason, [])."""
    if not line.strip():
        return None, "blank_line", []
    if "\t" in line:
        return None, "contains_tab", []
    try:
        row = next(csv.reader([line.lstrip("\ufeff")], strict=True))
    except (csv.Error, StopIteration):
        return None, "unparseable_csv", []
    if len(row) != len(FIELDS):
        return None, "wrong_field_count", []

    rec = {name: value.strip() for name, value in zip(FIELDS, row)}
    repairs = []

    if not re.match(r"^[0-9]+$", rec["event_id"]):
        return None, "invalid_event_id", []
    rec["event_id"] = str(int(rec["event_id"]))

    try:
        stamp = datetime.strptime(rec["timestamp"], TIME_FORMAT)
    except ValueError:
        return None, "invalid_timestamp", []
    rec["timestamp"] = stamp.strftime(TIME_FORMAT)

    if rec["host"].lower().startswith("host-"):
        rec["host"] = "host-" + rec["host"][5:].upper()
    if not HOST_PATTERN.match(rec["host"]):
        return None, "invalid_host", []

    rec["event_type"] = rec["event_type"].lower()
    if rec["event_type"] not in EVENT_TYPES:
        return None, "invalid_event_type", []

    try:
        rec["source_ip"] = str(ipaddress.IPv4Address(rec["source_ip"]))
    except ValueError:
        return None, "invalid_source_ip", []

    rec["severity"] = rec["severity"].lower()
    if rec["severity"] not in SEVERITIES:
        return None, "invalid_severity", []

    # A missing user does not make a security event useless, so it is kept.
    user = rec["user"].lower()
    if not user or user == "unknown":
        if not user:
            repairs.append("missing_user_filled")
        user = UNKNOWN_USER
    elif not USER_PATTERN.match(user):
        return None, "invalid_user", []
    rec["user"] = user

    return rec, None, repairs


def record_to_csv(rec):
    return ",".join(rec[f] for f in FIELDS)


def clean_records(lines):
    """Read the cleaning job's output and yield record dictionaries."""
    for line in lines:
        if line.startswith("CLEAN\t"):
            yield dict(zip(FIELDS, line.split("\t", 1)[1].split(",")))


def window_start(timestamp, hours):
    """Start of the fixed (tumbling) window that contains the timestamp."""
    stamp = datetime.strptime(timestamp, TIME_FORMAT)
    floored = stamp.replace(hour=stamp.hour - stamp.hour % hours, minute=0, second=0)
    return floored.strftime("%Y-%m-%dT%H:%M")
