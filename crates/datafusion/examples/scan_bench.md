# Iceberg scan benchmark: `ArrowReader` vs DataFusion's `ParquetSource`

This compares two ways DataFusion can scan an Iceberg table:

- **Upstream `main`**: [apache/datafusion-iceberg@40c385a](https://github.com/apache/datafusion-iceberg/commit/40c385a). The scan reads data files through iceberg-rust's `ArrowReader` (iceberg-rust pinned at `90e454aa`). It uses the default lazy file planning.
- **New scan**: [debugmiller/datafusion-iceberg `parquet-source-scan`](https://github.com/debugmiller/datafusion-iceberg/tree/parquet-source-scan) (`328faad`), built on [debugmiller/iceberg-rust `file-read-api`](https://github.com/debugmiller/iceberg-rust/tree/file-read-api) (`29afb61`). The scan is a `DataSourceExec` over DataFusion's own Parquet reader (`ParquetSource`), using iceberg-rust's `FileScanTask::column_plan` to map columns and `DeleteLoader` for deletes.

Both use DataFusion 56.0.0 and arrow/parquet 60.2.0. Each harness runs the same queries against the same table; only the table provider differs.

## Summary

- **Single-threaded** (`target_partitions = 1`), the new scan runs the query set in 2.40 s against 3.02 s (sum of per-query medians).
  - It is 3.2× faster on a group-by over a nested struct field and 2.2× faster on `ORDER BY … LIMIT`.
  - It is 1.3× faster on a selective string filter, and about the same on plain scans and aggregations.
  - It is slower on a hash join, a narrow time range and `SELECT * … LIMIT 10`.
- **With default parallelism**, the totals are 0.41 s against 0.52 s.
- **Reading seven low-cardinality string columns as dictionaries** makes distinct counts, group-bys and joins on them 1.7–3.1× faster single-threaded, and a filter on one of them 1.3× faster. This uses DataFusion's `enable_rle_to_dictionary` plus dictionary types in the table schema, and needs no change in iceberg-rust.
- All 12 queries return identical results in all six configurations.

## Environment

- Apple M1 Pro (10 cores), 16 GB, macOS 27.2.1, local SSD.
- rustc 1.98.1, release builds.
- Data files in the OS page cache: every query has an untimed warm-up run.

## Data

[flaws.cloud](http://flaws.cloud) CloudTrail logs published by Summit Route: 1,939,207 events, loaded 5 times for 9,696,035 rows.

- The loader inserts each of the 20 input files 5 times through `iceberg-datafusion`'s `INSERT INTO`, with one writer per insert. That makes 100 Parquet data files of about 10.4 MB each, about 1 GB in total.
- Columns:
  - `event_time` (`timestamp`);
  - 12 top-level strings, several of them low cardinality (`event_source`, `event_name`, `aws_region`, `error_code`, …);
  - a `user_identity` struct of 6 strings;
  - `request_parameters` and `response_elements` (JSON text).

## Method

- Each query runs once untimed, then 7 timed runs; the reported figure is the median.
- Timing is end to end, `ctx.sql(..).collect()`, including planning.
- The first run's result is hashed (row count for `limit_star`), and the hashes match across all configurations.
- `target_partitions = 1` runs the whole query on one thread for both scans. This compares the readers rather than how each splits work.
- "Default" uses DataFusion's default `target_partitions`, which is 10 on this machine.
- "+ dictionaries" sets `datafusion.execution.parquet.enable_rle_to_dictionary = true`. It also declares `event_source`, `event_name`, `aws_region`, `error_code`, `event_type`, `event_version` and `recipient_account_id` as `Dictionary(Int32, Utf8)` in the provider's schema (`ICEBERG_DICT_COLUMNS`, bench only).

## Queries

| Name | SQL |
|---|---|
| count | `SELECT COUNT(*) FROM t` |
| distinct_event_name | `SELECT COUNT(DISTINCT event_name) FROM t` |
| group_event_source | `SELECT event_source, COUNT(*) c FROM t GROUP BY event_source ORDER BY c DESC, event_source LIMIT 10` |
| group_region_event | `SELECT aws_region, event_name, COUNT(*) c FROM t GROUP BY 1, 2 ORDER BY c DESC, 1, 2 LIMIT 10` |
| filter_error_code | `SELECT COUNT(*) FROM t WHERE error_code = 'AccessDenied'` |
| time_range | `SELECT COUNT(*), COUNT(DISTINCT source_ip) FROM t WHERE event_time >= TIMESTAMP '2018-06-01' AND event_time < TIMESTAMP '2018-07-01'` |
| topk_latest | `SELECT event_time, event_id, event_name FROM t ORDER BY event_time DESC, event_id LIMIT 10` |
| wide_strings | `SELECT SUM(length(user_agent)), SUM(length(request_parameters)), SUM(length(response_elements)) FROM t` |
| nested_group | `SELECT user_identity['type'] AS ty, COUNT(*) c FROM t GROUP BY 1 ORDER BY c DESC, ty` |
| limit_star | `SELECT * FROM t LIMIT 10` |
| like_user_agent | `SELECT COUNT(*) FROM t WHERE user_agent LIKE '%Boto3%'` |
| join_dynamic_filter | `SELECT COUNT(*) FROM t JOIN (VALUES ('GetObject'), ('ListBuckets')) v(n) ON t.event_name = v.n` |

## Results

Median ms. "Speedup" is upstream time divided by new-scan time.

### Single-threaded (`target_partitions = 1`)

| Query | Upstream `main` | New scan | Speedup | New scan + dictionaries |
|---|---:|---:|---:|---:|
| count | 18.1 | 14.4 | 1.26× | 15.0 |
| distinct_event_name | 166.3 | 164.5 | 1.01× | 79.7 |
| group_event_source | 163.5 | 161.7 | 1.01× | 97.6 |
| group_region_event | 374.0 | 375.5 | 1.00× | 122.5 |
| filter_error_code | 61.4 | 46.5 | 1.32× | 34.5 |
| time_range | 6.8 | 8.7 | 0.78× | 8.5 |
| topk_latest | 519.8 | 240.6 | 2.16× | 228.9 |
| wide_strings | 914.9 | 925.6 | 0.99× | 926.4 |
| nested_group | 527.9 | 162.6 | 3.25× | 164.1 |
| limit_star | 10.3 | 12.8 | 0.80× | 12.9 |
| like_user_agent | 129.3 | 129.6 | 1.00× | 131.3 |
| join_dynamic_filter | 125.7 | 152.6 | 0.82× | 64.7 |
| **total** | **3018.1** | **2395.2** | **1.26×** | **1886.1** |

### Default parallelism (10 partitions)

| Query | Upstream `main` | New scan | Speedup | New scan + dictionaries |
|---|---:|---:|---:|---:|
| count | 4.8 | 5.0 | 0.96× | 5.0 |
| distinct_event_name | 25.7 | 26.3 | 0.98× | 14.7 |
| group_event_source | 24.9 | 26.0 | 0.96× | 17.1 |
| group_region_event | 53.9 | 55.2 | 0.98× | 22.4 |
| filter_error_code | 10.5 | 9.6 | 1.09× | 9.3 |
| time_range | 3.0 | 4.1 | 0.73× | 4.1 |
| topk_latest | 80.5 | 27.3 | 2.95× | 26.4 |
| wide_strings | 172.7 | 172.1 | 1.00× | 176.6 |
| nested_group | 82.2 | 25.3 | 3.25× | 26.2 |
| limit_star | 14.6 | 12.7 | 1.15× | 14.4 |
| like_user_agent | 22.5 | 23.4 | 0.96× | 24.1 |
| join_dynamic_filter | 20.3 | 23.4 | 0.87× | 12.9 |
| **total** | **515.4** | **410.5** | **1.26×** | **353.2** |

## Notes

- **Where the wins come from:**
  - `nested_group`: DataFusion reads only the `user_identity.type` leaf, where `ArrowReader` reads the whole struct.
  - `topk_latest`: DataFusion prunes with the running top-10 while it scans.
  - The dictionary results: DataFusion decodes dictionary pages straight into dictionary arrays.
- **Parallelism:**
  - The new scan hands DataFusion its files. DataFusion spreads them across partitions, and its `repartition_file_scans` rule splits files into byte ranges, so each row group is read by one partition.
  - Upstream distributes files with its own code.
- **Same scan, slightly different iceberg-rust:** upstream `main` pins an older iceberg-rust (`90e454aa`) than the new scan's branch, so the two `ArrowReader`s are not byte-for-byte the same.
- **Not measured:**
  - object storage;
  - tables with delete files;
  - upstream's eager file planning (`iceberg.execution.eager_file_planning`), which can answer `COUNT(*)` from row-count statistics.

## Reproduce

You need Rust (the repositories pin the toolchain), Python 3 and about 10 GB of disk (6 GB of data, 1.6 GB per release build). Use the harness branches [`parquet-source-scan-bench`](https://github.com/debugmiller/datafusion-iceberg/tree/parquet-source-scan-bench) (`453c516`) and [`upstream-main-bench`](https://github.com/debugmiller/datafusion-iceberg/tree/upstream-main-bench) (`48b3f61`, which is `40c385a` plus the same query harness).

```sh
# Data: 250 MB download, 2.2 GB of JSON once unpacked.
curl -LO https://summitroute.com/downloads/flaws_cloudtrail_logs.tar
tar xf flaws_cloudtrail_logs.tar
gunzip flaws_cloudtrail_logs/*.json.gz

# Harnesses.
git clone -b parquet-source-scan-bench https://github.com/debugmiller/datafusion-iceberg.git new-scan
git clone -b upstream-main-bench https://github.com/debugmiller/datafusion-iceberg.git upstream-scan
(cd new-scan && cargo build --release -p iceberg-datafusion --example scan_bench)
(cd upstream-scan && cargo build --release -p iceberg-datafusion --example scan_bench)

# Flatten the logs to newline-delimited JSON.
mkdir ndjson
python3 new-scan/crates/datafusion/examples/scan_bench_to_ndjson.py flaws_cloudtrail_logs ndjson

# Load the table with the new-scan build, then run every configuration.
new-scan/crates/datafusion/examples/run_scan_bench.sh \
  new-scan/target/release/examples/scan_bench \
  upstream-scan/target/release/examples/scan_bench \
  ndjson work > results.txt
```

`run_scan_bench.sh` writes the table under `work/warehouse` and prints each configuration's per-query medians, minimums and result hashes, followed by the total. To run one query: `scan_bench query <metadata file> <runs> <query name>`; the metadata file's path is in `work/metadata_location`.
