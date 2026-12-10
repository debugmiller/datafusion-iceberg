//! Bench only: times upstream's scan on the scan_bench table.
//!
//! scan_bench query <metadata file> <runs> [query]

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::TableIdent;
use iceberg::io::FileIO;
use iceberg::table::StaticTable;

const QUERIES: &[(&str, &str)] = &[
    ("count", "SELECT COUNT(*) FROM t"),
    (
        "distinct_event_name",
        "SELECT COUNT(DISTINCT event_name) FROM t",
    ),
    (
        "group_event_source",
        "SELECT event_source, COUNT(*) c FROM t GROUP BY event_source ORDER BY c DESC, event_source LIMIT 10",
    ),
    (
        "group_region_event",
        "SELECT aws_region, event_name, COUNT(*) c FROM t GROUP BY 1, 2 ORDER BY c DESC, 1, 2 LIMIT 10",
    ),
    (
        "filter_error_code",
        "SELECT COUNT(*) FROM t WHERE error_code = 'AccessDenied'",
    ),
    (
        "time_range",
        "SELECT COUNT(*), COUNT(DISTINCT source_ip) FROM t WHERE event_time >= TIMESTAMP '2018-06-01' AND event_time < TIMESTAMP '2018-07-01'",
    ),
    (
        "topk_latest",
        "SELECT event_time, event_id, event_name FROM t ORDER BY event_time DESC, event_id LIMIT 10",
    ),
    (
        "wide_strings",
        "SELECT SUM(length(user_agent)), SUM(length(request_parameters)), SUM(length(response_elements)) FROM t",
    ),
    (
        "nested_group",
        "SELECT user_identity['type'] AS ty, COUNT(*) c FROM t GROUP BY 1 ORDER BY c DESC, ty",
    ),
    ("limit_star", "SELECT * FROM t LIMIT 10"),
    (
        "like_user_agent",
        "SELECT COUNT(*) FROM t WHERE user_agent LIKE '%Boto3%'",
    ),
    (
        "join_dynamic_filter",
        "SELECT COUNT(*) FROM t JOIN (VALUES ('GetObject'), ('ListBuckets')) v(n) ON t.event_name = v.n",
    ),
];

async fn query(metadata: &str, runs: usize, only: Option<&str>) {
    let file_io = FileIO::new_with_fs();
    let table = StaticTable::from_metadata_file(
        metadata,
        TableIdent::from_strs(["bench", "cloudtrail"]).unwrap(),
        file_io,
    )
    .await
    .unwrap()
    .into_table();
    let mut config = SessionConfig::new()
        .with_option_extension(iceberg_datafusion::IcebergDataFusionConfig::default());
    if std::env::var("EAGER").is_ok() {
        config = config.set_bool("iceberg.execution.eager_file_planning", true);
    }
    if let Ok(partitions) = std::env::var("TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions.parse().unwrap());
    }
    let ctx = SessionContext::new_with_config(config);
    ctx.register_table(
        "t",
        Arc::new(
            iceberg_datafusion::IcebergTableProvider::from_table(table, None).unwrap(),
        ),
    )
    .unwrap();
    let mut total = Duration::ZERO;
    for (name, sql) in QUERIES {
        if only.is_some_and(|only| only != *name) {
            continue;
        }
        let mut times = Vec::with_capacity(runs);
        let mut digest = 0;
        // The first run warms the file cache and is not counted.
        for run in 0..=runs {
            let started = Instant::now();
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let elapsed = started.elapsed();
            if run == 0 {
                let text = pretty_format_batches(&batches).unwrap().to_string();
                let mut hasher = DefaultHasher::new();
                if *name == "limit_star" {
                    batches
                        .iter()
                        .map(|b| b.num_rows())
                        .sum::<usize>()
                        .hash(&mut hasher);
                } else {
                    text.hash(&mut hasher);
                }
                digest = hasher.finish();
            } else {
                times.push(elapsed);
            }
        }
        times.sort();
        let median = times[times.len() / 2];
        total += median;
        let min = times[0];
        println!(
            "{name:<22} median {:>9.1} ms  min {:>9.1} ms  digest {digest:016x}",
            ms(median),
            ms(min)
        );
    }
    if only.is_none() {
        println!("{:<22} {:>9.1} ms (sum of medians)", "total", ms(total));
    }
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(query(
        &args[2],
        args[3].parse().unwrap(),
        args.get(4).map(String::as_str),
    ));
}
