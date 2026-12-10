# Iceberg scan benchmark: `ArrowReader` vs DataFusion's `ParquetSource`

This compares two ways DataFusion can scan an Iceberg table:

- **Upstream `main`**: [apache/datafusion-iceberg@40c385a](https://github.com/apache/datafusion-iceberg/commit/40c385a). The scan reads data files through iceberg-rust's `ArrowReader` (iceberg-rust pinned at `90e454aa`). It uses the default lazy file planning.
- **New scan**: [debugmiller/datafusion-iceberg `parquet-source-scan`](https://github.com/debugmiller/datafusion-iceberg/tree/parquet-source-scan) (`b3c359d`), built on [debugmiller/iceberg-rust `file-read-api`](https://github.com/debugmiller/iceberg-rust/tree/file-read-api) (`29afb61`). The scan is a `DataSourceExec` over DataFusion's own Parquet reader (`ParquetSource`), using iceberg-rust's `FileScanTask::column_plan` to map columns and `DeleteLoader` for deletes.

Both use DataFusion 56.0.0 and arrow/parquet 60.2.0. Each harness runs the same queries against the same table; only the table provider differs.

## Summary

- **Single-threaded** (`target_partitions = 1`), the new scan runs the query set in 2.25 s against 3.02 s (sum of per-query medians).
  - It is 3.4× faster on a group-by over a nested struct field and 2.4× faster on `ORDER BY … LIMIT`.
  - It is 1.4× faster on a selective string filter, and within 10% on plain scans and aggregations.
  - It is a few ms slower on a narrow time range and `SELECT * … LIMIT 10`, and 6% slower on a hash join, where the cost is DataFusion's join dynamic filter (see Notes).
- **With default parallelism**, the totals are 0.38 s against 0.47 s.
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
- Differences under about 10% are within session-to-session variance: the same binaries on the same table vary that much between sessions, though far less between runs within one.
- The new-scan harness reads DataFusion options from `DATAFUSION_*` environment variables, for example `DATAFUSION_OPTIMIZER_ENABLE_JOIN_DYNAMIC_FILTER_PUSHDOWN=false`.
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
| count | 19.0 | 13.8 | 1.38× | 13.7 |
| distinct_event_name | 167.6 | 152.7 | 1.10× | 76.6 |
| group_event_source | 165.0 | 151.5 | 1.09× | 89.4 |
| group_region_event | 366.9 | 357.2 | 1.03× | 115.3 |
| filter_error_code | 62.9 | 44.3 | 1.42× | 34.1 |
| time_range | 6.7 | 7.5 | 0.89× | 8.0 |
| topk_latest | 538.3 | 225.1 | 2.39× | 218.2 |
| wide_strings | 911.4 | 892.7 | 1.02× | 883.2 |
| nested_group | 523.1 | 152.3 | 3.43× | 154.0 |
| limit_star | 9.3 | 12.0 | 0.78× | 12.1 |
| like_user_agent | 128.0 | 120.5 | 1.06× | 121.9 |
| join_dynamic_filter | 117.1 | 124.4 | 0.94× | 51.3 |
| **total** | **3015.5** | **2254.0** | **1.34×** | **1777.9** |

### Default parallelism (10 partitions)

| Query | Upstream `main` | New scan | Speedup | New scan + dictionaries |
|---|---:|---:|---:|---:|
| count | 4.5 | 4.4 | 1.02× | 4.6 |
| distinct_event_name | 23.7 | 25.3 | 0.94× | 13.8 |
| group_event_source | 23.8 | 24.2 | 0.98× | 15.3 |
| group_region_event | 50.9 | 52.0 | 0.98× | 20.1 |
| filter_error_code | 9.9 | 8.6 | 1.15× | 8.5 |
| time_range | 2.8 | 3.5 | 0.80× | 3.6 |
| topk_latest | 69.7 | 26.4 | 2.64× | 23.7 |
| wide_strings | 158.2 | 157.3 | 1.01× | 153.7 |
| nested_group | 76.4 | 23.9 | 3.20× | 24.0 |
| limit_star | 13.4 | 11.4 | 1.18× | 11.6 |
| like_user_agent | 20.2 | 21.4 | 0.94× | 21.7 |
| join_dynamic_filter | 18.7 | 21.8 | 0.86× | 12.0 |
| **total** | **472.2** | **380.2** | **1.24×** | **312.5** |

## Notes

- **Where the wins come from:**
  - `nested_group`: DataFusion reads only the `user_identity.type` leaf, where `ArrowReader` reads the whole struct.
  - `topk_latest`: DataFusion prunes with the running top-10 while it scans.
  - The dictionary results: DataFusion decodes dictionary pages straight into dictionary arrays.
- **The hash join:**
  - The new scan accepts DataFusion's join dynamic filter, so each file is checked against the join keys before it is read. `event_name` values are spread across every row group, so the check prunes almost nothing (no row groups, 10 of 485 pages) and costs about 13 ms single-threaded.
  - Upstream's scan does not accept dynamic filters, so it does not pay that cost.
  - With `DATAFUSION_OPTIMIZER_ENABLE_JOIN_DYNAMIC_FILTER_PUSHDOWN=false`, the new scan's join takes 122.6 ms single-threaded and 21.3 ms with default parallelism.
  - Plain `register_parquet` over the same files pays the same cost: 67.9 ms with the filter, 56.1 ms without.
- **Parallelism:**
  - The new scan hands DataFusion its files. DataFusion spreads them across partitions, and its `repartition_file_scans` rule splits files into byte ranges, so each row group is read by one partition.
  - Upstream distributes files with its own code.
- **Same scan, slightly different iceberg-rust:** upstream `main` pins an older iceberg-rust (`90e454aa`) than the new scan's branch, so the two `ArrowReader`s are not byte-for-byte the same.
- **Not measured:**
  - object storage;
  - tables with delete files;
  - upstream's eager file planning (`iceberg.execution.eager_file_planning`), which can answer `COUNT(*)` from row-count statistics.

## Reproduce

You need Rust (the repositories pin the toolchain), Python 3 and about 10 GB of disk (6 GB of data, 1.6 GB per release build). Use the harness branches [`parquet-source-scan-bench`](https://github.com/debugmiller/datafusion-iceberg/tree/parquet-source-scan-bench) (`60c13f2`) and [`upstream-main-bench`](https://github.com/debugmiller/datafusion-iceberg/tree/upstream-main-bench) (`48b3f61`, which is `40c385a` plus the same query harness).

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
