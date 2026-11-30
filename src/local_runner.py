"""A small local stand-in for Hadoop Streaming.

It runs the real mapper/combiner/reducer scripts as separate processes and
performs the steps Hadoop would: input splits, hash partitioning, sort by key,
per-map-task combine, shuffle, then one reducer per partition. It also records
record and byte counts so shuffle volume and skew can be measured.
"""
import os
import subprocess
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from common import partition_of

SRC = os.path.dirname(os.path.abspath(__file__))


class JobFailed(RuntimeError):
    pass


def _run_script(command, lines, counters):
    script, args = command[0], [str(a) for a in command[1:]]
    data = "".join(line + "\n" for line in lines).encode("utf-8")
    proc = subprocess.run([sys.executable, os.path.join(SRC, script)] + args,
                          input=data, capture_output=True)
    errors = proc.stderr.decode("utf-8", errors="replace")
    if proc.returncode != 0:
        raise JobFailed("%s exited with %d:\n%s" % (script, proc.returncode, errors))
    for line in errors.splitlines():
        if line.startswith("reporter:counter:"):
            group, name, amount = line[len("reporter:counter:"):].split(",")
            counters[group + "." + name] += int(amount)
    # split on "\n" only: str.splitlines() would also break on rare Unicode separators
    output = proc.stdout.decode("utf-8").split("\n")
    return [line.rstrip("\r") for line in output if line.rstrip("\r")]


def _key(line):
    return line.split("\t", 1)[0]


def _split(lines, parts):
    """Contiguous input splits of near-equal size (at least one split)."""
    parts = max(1, min(parts, len(lines) or 1))
    size, extra = divmod(len(lines), parts)
    start = 0
    for index in range(parts):
        end = start + size + (1 if index < extra else 0)
        yield lines[start:end]
        start = end


def run_job(name, lines, mapper, reducer, combiner=None, num_maps=4, num_reducers=2, workers=None):
    """Run one MapReduce job. Returns (output_lines, statistics)."""
    if num_maps < 1 or num_reducers < 1:
        raise ValueError("num_maps and num_reducers must be at least 1")
    started = time.perf_counter()
    splits = list(_split(lines, num_maps))
    workers = workers or min(len(splits), os.cpu_count() or 1)

    def map_task(split):
        counters = Counter()
        mapped = _run_script(mapper, split, counters)
        buckets = [[] for _ in range(num_reducers)]
        for line in mapped:
            buckets[partition_of(_key(line), num_reducers)].append(line)
        shuffled = []
        for bucket in buckets:
            bucket.sort(key=_key)  # sort by key only, as Hadoop does
            if combiner and bucket:
                bucket = _run_script(combiner, bucket, counters)
            shuffled.append(bucket)
        return len(mapped), shuffled, counters

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(map_task, splits))

    counters = Counter()
    for _, _, task_counters in results:
        counters.update(task_counters)
    partitions = [sorted((line for _, shuffled, _ in results for line in shuffled[r]), key=_key)
                  for r in range(num_reducers)]

    def reduce_task(partition):
        task_counters = Counter()
        return _run_script(reducer, partition, task_counters), task_counters

    with ThreadPoolExecutor(max_workers=workers) as pool:
        reduced = list(pool.map(reduce_task, partitions))

    output = []
    for lines_out, task_counters in reduced:
        output.extend(lines_out)
        counters.update(task_counters)

    stats = {
        "job": name,
        "map_tasks": len(splits),
        "reduce_tasks": num_reducers,
        "combiner": bool(combiner),
        "map_input_records": len(lines),
        "map_output_records": sum(r[0] for r in results),
        "shuffle_records": sum(len(p) for p in partitions),
        "shuffle_bytes": sum(len(line.encode("utf-8")) + 1 for p in partitions for line in p),
        "reducer_input_records": [len(p) for p in partitions],
        "output_records": len(output),
        "seconds": round(time.perf_counter() - started, 4),
        "counters": dict(sorted(counters.items())),
    }
    return output, stats
