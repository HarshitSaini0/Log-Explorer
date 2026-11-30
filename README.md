# Cybersecurity Log Explorer (COMP 455 group project)

MapReduce-style Python (Hadoop Streaming layout) that analyses a security log:
failed logins, event types, most active hosts and repeated event combinations.

## Requirements
- Python 3.8 or newer. The pipeline and tests use only the standard library.
  (Tested on Linux with Python 3.13 and 3.8; not tested on Windows or macOS.)
- `matplotlib` only if you want to redraw the figures.

On Windows, type `python` where a command shows `python3`.

## Setup
```bash
cd cybersec-log-explorer
pip install -r requirements.txt      # optional, figures only
```

## Run (from the project folder)
```bash
python3 src/run_pipeline.py                      # analyses data/01_cybersecurity_logs.csv into outputs/
python3 -m unittest discover -s tests -v         # 21 tests
python3 src/run_pipeline.py --input tests/edge_cases.csv --output outputs/edge_case_run
python3 src/benchmark.py                         # scaling test, about 3-5 minutes
python3 src/make_figures.py                      # needs matplotlib
```
Options of `run_pipeline.py`: `--input`, `--output`, `--k`, `--window-hours`,
`--min-support`, `--min-confidence`, `--maps`, `--reducers`.

### Hadoop Streaming
```bash
HADOOP_STREAMING_JAR=/path/to/hadoop-streaming.jar bash scripts/run_hadoop.sh
```
This runs jobs 1-4 and the Apriori passes (not the association rules, skew test
or CSV reports, which `run_pipeline.py` produces). **It has not been run on a
real Hadoop cluster**; its logic was checked with stand-in commands only.
`bash scripts/run_with_pipes.sh` shows the same idea with Unix pipes.

## Dataset
`data/01_cybersecurity_logs.csv`, provided in the COMP 455 project data pack.
721 data rows, 720 unique events, 1-7 October 2026. One row = one security event.
Fields: event_id, timestamp, host, user, event_type, source_ip, severity.
Known issues: one exact duplicate (event_id 29), one missing user (event_id 11).

## Pipeline
| Step | Files | Key |
|---|---|---|
| 1 Clean and de-duplicate | clean_mapper.py, clean_reducer.py | event_id |
| 2 Aggregate (with combiner) | aggregate_mapper.py, sum_reducer.py | metric and dimensions |
| 3 Top-K | topk_mapper.py, topk_reducer.py | metric |
| 4 Baskets | basket_mapper.py, basket_combiner.py, basket_reducer.py | host and 6 h window |
| 5 Apriori passes | itemset_mapper.py, sum_reducer.py, filter_frequent.py (Hadoop) | itemset |
| 6 Skew and salting | salt_mapper.py, unsalt_mapper.py | event_type with salt |

`common.py` holds parsing and partitioning; `local_runner.py` imitates Hadoop
(splits, partition, sort, combine, shuffle, reduce) with separate processes.

## Output files (in `outputs/`)
| File | Content |
|---|---|
| run_log.txt, test_log.txt, edge_case_log.txt, benchmark_log.txt | captured console output |
| cleaning_summary.json, clean_events.csv, rejected_records.csv | cleaning evidence |
| event_type_summary.csv, host_summary.csv, host_event_matrix.csv, daily_events.csv, severity_summary.csv | counts |
| top_k.csv, failed_login_windows.csv | rankings and time windows |
| frequent_itemsets.csv, association_rules.csv | itemsets and rules |
| partition_skew.csv, salting_comparison.csv, benchmark.csv, job_counters.json | performance |
| figures/ | charts and pipeline diagram |
| work/ | intermediate job outputs |

`run_pipeline.py` prints the console report; the `*_log.txt` files were saved by
redirecting it (`> outputs/run_log.txt`). Timings differ between machines.
