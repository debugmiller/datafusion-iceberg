//! Bench only: compares the ArrowReader scan with the DataFusion Parquet scan.
//!
//! scan_bench load <ndjson dir> <warehouse dir> <copies>
//! scan_bench query <metadata file> <runs>

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::{JsonReadOptions, SessionConfig, SessionContext};
use iceberg::io::{FileIO, LocalFsStorageFactory};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{NestedField, PrimitiveType, Schema, StructType, Type};
use iceberg::table::StaticTable;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_datafusion::{IcebergCatalogProvider, IcebergStaticTableProvider};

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

fn table_schema() -> Schema {
    let string = |id, name: &str| {
        NestedField::optional(id, name, Type::Primitive(PrimitiveType::String)).into()
    };
    Schema::builder()
        .with_fields(vec![
            NestedField::optional(
                1,
                "event_time",
                Type::Primitive(PrimitiveType::Timestamp),
            )
            .into(),
            string(2, "event_source"),
            string(3, "event_name"),
            string(4, "aws_region"),
            string(5, "source_ip"),
            string(6, "user_agent"),
            string(7, "error_code"),
            string(8, "error_message"),
            string(9, "event_type"),
            string(10, "event_id"),
            string(11, "request_id"),
            string(12, "recipient_account_id"),
            string(13, "event_version"),
            NestedField::optional(
                14,
                "user_identity",
                Type::Struct(StructType::new(vec![
                    string(15, "type"),
                    string(16, "principal_id"),
                    string(17, "arn"),
                    string(18, "account_id"),
                    string(19, "access_key_id"),
                    string(20, "user_name"),
                ])),
            )
            .into(),
            string(21, "request_parameters"),
            string(22, "response_elements"),
        ])
        .build()
        .unwrap()
}

fn json_schema() -> ArrowSchema {
    let s = |name: &str| Field::new(name, DataType::Utf8, true);
    ArrowSchema::new(vec![
        s("eventTime"),
        s("eventSource"),
        s("eventName"),
        s("awsRegion"),
        s("sourceIPAddress"),
        s("userAgent"),
        s("errorCode"),
        s("errorMessage"),
        s("eventType"),
        s("eventID"),
        s("requestID"),
        s("recipientAccountId"),
        s("eventVersion"),
        Field::new(
            "userIdentity",
            DataType::Struct(Fields::from(vec![
                s("type"),
                s("principalId"),
                s("arn"),
                s("accountId"),
                s("accessKeyId"),
                s("userName"),
            ])),
            true,
        ),
        s("requestParameters"),
        s("responseElements"),
    ])
}

async fn load(ndjson_dir: &str, warehouse: &str, copies: usize) {
    let catalog = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    warehouse.to_string(),
                )]),
            )
            .await
            .unwrap(),
    );
    let namespace = NamespaceIdent::new("bench".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .unwrap();
    catalog
        .create_table(
            &namespace,
            TableCreation::builder()
                .name("cloudtrail".to_string())
                .schema(table_schema())
                .build(),
        )
        .await
        .unwrap();

    // One writer per insert, so each input file becomes one data file.
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_catalog(
        "catalog",
        Arc::new(
            IcebergCatalogProvider::try_new(catalog.clone())
                .await
                .unwrap(),
        ),
    );
    let mut files: Vec<_> = std::fs::read_dir(ndjson_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "ndjson"))
        .collect();
    files.sort();
    for copy in 0..copies {
        for path in &files {
            let started = Instant::now();
            ctx.register_json(
                "src",
                path.to_str().unwrap(),
                JsonReadOptions::default()
                    .file_extension(".ndjson")
                    .schema(&json_schema()),
            )
            .await
            .unwrap();
            ctx.sql(
                r#"INSERT INTO catalog.bench.cloudtrail SELECT
                    CAST(to_timestamp_micros("eventTime") AS TIMESTAMP),
                    "eventSource", "eventName", "awsRegion", "sourceIPAddress", "userAgent",
                    "errorCode", "errorMessage", "eventType", "eventID", "requestID",
                    "recipientAccountId", "eventVersion",
                    named_struct(
                        'type', "userIdentity"['type'],
                        'principal_id', "userIdentity"['principalId'],
                        'arn', "userIdentity"['arn'],
                        'account_id', "userIdentity"['accountId'],
                        'access_key_id', "userIdentity"['accessKeyId'],
                        'user_name', "userIdentity"['userName']),
                    "requestParameters", "responseElements"
                FROM src"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
            ctx.deregister_table("src").unwrap();
            println!("copy {copy} {} in {:?}", path.display(), started.elapsed());
        }
    }
    let table = catalog
        .load_table(&TableIdent::new(namespace, "cloudtrail".to_string()))
        .await
        .unwrap();
    println!("METADATA {}", table.metadata_location().unwrap());
}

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
    let mut config = SessionConfig::from_env().unwrap();
    if let Ok(partitions) = std::env::var("TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions.parse().unwrap());
    }
    if std::env::var("ICEBERG_DICT_COLUMNS").is_ok_and(|c| !c.is_empty()) {
        config
            .options_mut()
            .execution
            .parquet
            .enable_rle_to_dictionary = true;
    }
    let ctx = SessionContext::new_with_config(config);
    if let Ok(dir) = std::env::var("RAW_PARQUET_DIR") {
        // The same data files read as a plain Parquet table.
        ctx.register_parquet("t", &dir, Default::default())
            .await
            .unwrap();
    } else {
        ctx.register_table(
            "t",
            Arc::new(IcebergStaticTableProvider::try_new_from_table(table).unwrap()),
        )
        .unwrap();
    }
    if let Some(sql) =
        only.filter(|only| only.starts_with("SELECT") || only.starts_with("EXPLAIN"))
    {
        match ctx.sql(sql).await.unwrap().collect().await {
            Ok(batches) => println!("{}", pretty_format_batches(&batches).unwrap()),
            Err(err) => println!("ERROR {err}"),
        }
        return;
    }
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
    runtime.block_on(async {
        match args[1].as_str() {
            "load" => load(&args[2], &args[3], args[4].parse().unwrap()).await,
            "query" => {
                query(
                    &args[2],
                    args[3].parse().unwrap(),
                    args.get(4).map(String::as_str),
                )
                .await
            }
            other => panic!("unknown command {other}"),
        }
    });
}
