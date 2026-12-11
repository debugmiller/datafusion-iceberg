// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Scans an Iceberg table with DataFusion's own Parquet reader.
//!
//! Each [`FileScanTask`] becomes one [`PartitionedFile`] of a
//! [`DataSourceExec`] over a [`ParquetSource`]. Position deletes and deletion
//! vectors become a [`ParquetRowSelection`], a
//! [`PhysicalExprAdapter`](datafusion::physical_expr_adapter::PhysicalExprAdapter)
//! maps the table's columns onto each file by field id with
//! [`FileColumnPlan`](iceberg::arrow::FileColumnPlan), and an
//! [`EqualityDeleteExec`] above the scan drops rows that equality deletes
//! delete.
//!
//! The adapter factory gets only the logical and physical schemas, not the
//! file, so everything specific to one file reaches DataFusion through the
//! [`PartitionedFile`]: identity partition values as exact column statistics,
//! which the opener turns into literals, and the task's index for the reader
//! and the equality delete filter.

mod adapter;
mod equality_deletes;
mod reader;

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, SchemaRef as ArrowSchemaRef};
use datafusion::catalog::Session;
use datafusion::common::config::TableParquetOptions;
use datafusion::common::stats::Precision;
use datafusion::common::{
    ColumnStatistics, ScalarValue, Statistics, exec_datafusion_err, not_impl_err,
};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use futures::TryStreamExt;
use iceberg::arrow::delete_file_loader::DeleteLoader;
use iceberg::arrow::{CachingDeleteFileLoader, constants_map};
use iceberg::delete_vector::DeleteVector;
use iceberg::io::FileIO;
use iceberg::scan::FileScanTask;
use iceberg::spec::{
    DataContentType, DataFileFormat, Schema as IcebergSchema, Transform,
};
use iceberg::table::Table;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};

use self::adapter::{IcebergPhysicalExprAdapterFactory, field_id, literal};
use self::equality_deletes::{EqualityDeleteExec, equality_field_ids, field_path};
use self::reader::{IcebergParquetFileReaderFactory, file_row_count};
use super::predicate::convert_filters_to_predicate;
use crate::to_datafusion_error;

/// The partition column that carries each row's task index to an
/// [`EqualityDeleteExec`].
const TASK_INDEX_COLUMN: &str = "__iceberg_task_index";

const PARQUET_FIELD_ID_META_KEY: &str = "PARQUET:field_id";

/// The index of a [`PartitionedFile`]'s task in the scan's tasks.
#[derive(Debug, Clone, Copy)]
struct TaskIndex(usize);

/// Plans a scan of `table` that reads its data files with DataFusion's Parquet
/// reader and returns the columns of `schema` at `projection`.
///
/// # Errors
///
/// Returns an error if planning fails, a position delete file cannot be read,
/// or a data file is not Parquet.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn parquet_scan(
    state: &dyn Session,
    table: &Table,
    snapshot_id: Option<i64>,
    schema: &ArrowSchemaRef,
    projection: Option<&[usize]>,
    filters: &[Expr],
    limit: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let scan_builder = match snapshot_id {
        Some(snapshot_id) => table.scan().snapshot_id(snapshot_id),
        None => table.scan(),
    };
    // Select every column so each file's plan covers any column a pushed-down
    // predicate or an equality delete refers to. DataFusion reads only the
    // columns it needs.
    let mut scan_builder = scan_builder.select_all();
    if let Some(predicate) = convert_filters_to_predicate(filters) {
        scan_builder = scan_builder.with_filter(predicate);
    }
    let tasks: Vec<FileScanTask> = scan_builder
        .build()
        .map_err(to_datafusion_error)?
        .plan_files()
        .await
        .map_err(to_datafusion_error)?
        .try_collect()
        .await
        .map_err(to_datafusion_error)?;
    parquet_scan_of_tasks(
        state,
        table.file_io(),
        table.delete_loader(),
        schema,
        tasks,
        projection,
        limit,
    )
    .await
}

/// Plans a scan of `tasks`, as [`parquet_scan`] does.
async fn parquet_scan_of_tasks(
    state: &dyn Session,
    file_io: &FileIO,
    delete_loader: CachingDeleteFileLoader,
    schema: &ArrowSchemaRef,
    tasks: Vec<FileScanTask>,
    projection: Option<&[usize]>,
    limit: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(task) = tasks
        .iter()
        .find(|task| task.data_file_format() != DataFileFormat::Parquet)
    {
        return not_impl_err!(
            "reading {} data file {}",
            task.data_file_format(),
            task.data_file_path()
        );
    }

    let concurrency = state.config().target_partitions().max(1);
    let equality_ids = equality_field_ids(&tasks);
    let has_equality_deletes = !equality_ids.is_empty();

    let mut files = Vec::with_capacity(tasks.len());
    for (task_index, task) in tasks.iter().enumerate() {
        let mut file =
            PartitionedFile::new(task.data_file_path(), task.file_size_in_bytes())
                .with_range(task.start() as i64, (task.start() + task.length()) as i64)
                .with_extension(TaskIndex(task_index));
        if let Some(statistics) = partition_statistics(task, schema)? {
            file = file.with_statistics(Arc::new(statistics));
        }
        if has_equality_deletes {
            file.partition_values = vec![ScalarValue::UInt64(Some(task_index as u64))];
        }
        if task
            .deletes()
            .iter()
            .any(|delete| delete.file_type() != DataContentType::EqualityDeletes)
        {
            let deletes = delete_loader
                .load_position_deletes(task.deletes(), task.data_file_path())
                .await
                .map_err(to_datafusion_error)?;
            if !deletes.is_empty() {
                let rows = match task.record_count() {
                    Some(rows) => rows,
                    None => file_row_count(file_io, task).await?,
                };
                file = file.with_extension(ParquetRowSelection::new(rows_not_deleted(
                    &deletes, rows,
                )));
            }
        }
        files.push(file);
    }

    // With equality deletes, the scan also reads the columns they compare and
    // the task index, and the delete filter drops them again.
    let requested: Vec<usize> = match projection {
        Some(projection) => projection.to_vec(),
        None => (0..schema.fields().len()).collect(),
    };
    // Rejects an out-of-range index, which the scan config would panic on.
    schema.project(&requested)?;
    let (table_schema, scan_projection) = if has_equality_deletes {
        let mut scan_projection = requested.clone();
        for field_id in &equality_ids {
            let column = field_path(schema.fields(), *field_id).ok_or_else(|| {
                exec_datafusion_err!(
                    "equality delete field id {field_id} is not in the table"
                )
            })?[0];
            if !scan_projection.contains(&column) {
                scan_projection.push(column);
            }
        }
        scan_projection.push(schema.fields().len());
        let task_index = Arc::new(Field::new(TASK_INDEX_COLUMN, DataType::UInt64, false));
        (
            TableSchema::builder(Arc::clone(schema))
                .with_table_partition_cols(vec![task_index])
                .build(),
            scan_projection,
        )
    } else {
        (TableSchema::from(Arc::clone(schema)), requested.clone())
    };

    // Deletes and filters only remove rows, so this is an upper bound. Join
    // selection needs it to build its hash table from the smaller side.
    let num_rows = tasks
        .iter()
        .map(|task| task.record_count().map(|rows| rows as usize))
        .sum::<Option<usize>>()
        .map_or(Precision::Absent, Precision::Inexact);
    let statistics =
        Statistics::new_unknown(table_schema.table_schema()).with_num_rows(num_rows);

    let tasks: Arc<[FileScanTask]> = tasks.into();
    let parquet_options = TableParquetOptions {
        global: state.config_options().execution.parquet.clone(),
        ..Default::default()
    };
    let source = ParquetSource::new(table_schema)
        .with_table_parquet_options(parquet_options)
        .with_parquet_file_reader_factory(Arc::new(IcebergParquetFileReaderFactory {
            file_io: file_io.clone(),
            tasks: Arc::clone(&tasks),
        }));
    let config =
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
            .with_file_groups(file_groups(files, concurrency))
            .with_statistics(statistics)
            .with_projection_indices(Some(scan_projection))?
            // A limit below the delete filter would stop before enough rows survive it.
            .with_limit(if has_equality_deletes { None } else { limit })
            .with_expr_adapter(Some(Arc::new(IcebergPhysicalExprAdapterFactory {
                template: template_task(&tasks)?,
            })))
            .build();
    let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    if !has_equality_deletes {
        return Ok(scan);
    }
    Ok(Arc::new(EqualityDeleteExec::try_new(
        scan,
        (0..requested.len()).collect(),
        delete_loader,
        tasks,
    )?))
}

/// Statistics that give each of `task`'s identity partition values as its
/// column's only value, or `None` if the task has none.
///
/// Null partition values are left out, as `constants_map` leaves them out: the
/// column is then read from the file, or takes its default if the file lacks it.
fn partition_statistics(
    task: &FileScanTask,
    schema: &ArrowSchemaRef,
) -> Result<Option<Statistics>> {
    let (Some(spec), Some(partition)) = (task.partition_spec(), task.partition()) else {
        return Ok(None);
    };
    let constants =
        constants_map(spec, partition, task.schema()).map_err(to_datafusion_error)?;
    let mut statistics = Statistics::new_unknown(schema);
    let mut any = false;
    for (index, field) in schema.fields().iter().enumerate() {
        let Some(datum) = field_id(field).and_then(|id| constants.get(&id)) else {
            continue;
        };
        let value = literal(Some(datum.literal()), field.data_type())?;
        statistics.column_statistics[index] = ColumnStatistics::new_unknown()
            .with_min_value(Precision::Exact(value.clone()))
            .with_max_value(Precision::Exact(value))
            .with_null_count(Precision::Exact(0));
        any = true;
    }
    Ok(any.then_some(statistics))
}

/// A task with the scan's schema, projection and name mapping, and no data
/// file or partition, to plan any file's columns from its schema alone.
///
/// Identity partition source columns are optional in its schema. A file that
/// lacks one gets its partition value from the statistics, or, when that value
/// is null, a null; the template must not reject the file for lacking it.
fn template_task(tasks: &[FileScanTask]) -> Result<FileScanTask> {
    let builder = FileScanTask::builder()
        .with_file_size_in_bytes(0)
        .with_start(0)
        .with_length(0)
        .with_data_file_path(String::new())
        .with_data_file_format(DataFileFormat::Parquet);
    let Some(task) = tasks.first() else {
        return builder
            .with_schema(Arc::new(
                IcebergSchema::builder()
                    .build()
                    .map_err(to_datafusion_error)?,
            ))
            .with_project_field_ids(vec![])
            .with_case_sensitive(true)
            .build()
            .map_err(to_datafusion_error);
    };
    let identity_sources: HashSet<i32> = tasks
        .iter()
        .filter_map(|task| task.partition_spec())
        .flat_map(|spec| spec.fields())
        .filter(|field| field.transform == Transform::Identity)
        .map(|field| field.source_id)
        .collect();
    let fields = task.schema().as_struct().fields().iter().map(|field| {
        if field.required && identity_sources.contains(&field.id) {
            let mut field = field.as_ref().clone();
            field.required = false;
            Arc::new(field)
        } else {
            Arc::clone(field)
        }
    });
    let schema = IcebergSchema::builder()
        .with_schema_id(task.schema().schema_id())
        .with_fields(fields)
        .build()
        .map_err(to_datafusion_error)?;
    builder
        .with_schema(Arc::new(schema))
        .with_project_field_ids(task.project_field_ids().to_vec())
        .with_name_mapping(task.name_mapping().cloned())
        .with_case_sensitive(task.case_sensitive())
        .build()
        .map_err(to_datafusion_error)
}

/// Splits `files` into at most `concurrency` groups, keeping one empty group
/// when there are no files so the scan still has a partition to execute.
fn file_groups(files: Vec<PartitionedFile>, concurrency: usize) -> Vec<FileGroup> {
    if files.is_empty() {
        return vec![FileGroup::default()];
    }
    FileGroup::new(files).split_files(concurrency)
}

/// The positions of the first `rows` rows of a file that `deletes` does not delete.
fn rows_not_deleted(deletes: &DeleteVector, rows: u64) -> RowSelection {
    let mut selectors = Vec::new();
    let mut next = 0u64;
    for deleted in deletes.iter().take_while(|&deleted| deleted < rows) {
        if deleted > next {
            selectors.push(RowSelector::select((deleted - next) as usize));
            selectors.push(RowSelector::skip(1));
        } else if let Some(last) = selectors.last_mut().filter(|last| last.skip) {
            last.row_count += 1;
        } else {
            selectors.push(RowSelector::skip(1));
        }
        next = deleted + 1;
    }
    if next < rows {
        selectors.push(RowSelector::select((rows - next) as usize));
    }
    RowSelection::from(selectors)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs::File;

    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::array::{
        ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    };
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{Fields, Schema as ArrowSchema};
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::physical_plan::{StatisticsArgs, StatisticsContext, collect};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use iceberg::TableIdent;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::scan::FileScanTaskDeleteFile;
    use iceberg::spec::{
        FormatVersion, Literal, NestedField, PartitionSpec, PrimitiveType, Schema,
        SchemaRef, SortOrder, Struct, StructType, TableMetadataBuilder, Transform, Type,
    };
    use parquet::arrow::ArrowWriter;

    use super::*;

    fn field(name: &str, data_type: DataType, nullable: bool, field_id: i32) -> Field {
        Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            field_id.to_string(),
        )]))
    }

    fn write_parquet(path: &str, batch: &RecordBatch) -> u64 {
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        std::fs::metadata(path).unwrap().len()
    }

    fn delete_file(
        path: &str,
        size: u64,
        file_type: DataContentType,
        equality_ids: Option<Vec<i32>>,
    ) -> FileScanTaskDeleteFile {
        FileScanTaskDeleteFile::builder()
            .with_file_size_in_bytes(size)
            .with_file_path(path.to_string())
            .with_file_type(file_type)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .with_equality_ids(equality_ids)
            .build()
            .unwrap()
    }

    fn data_task(
        path: &str,
        size: u64,
        schema: &SchemaRef,
        deletes: Vec<FileScanTaskDeleteFile>,
    ) -> FileScanTask {
        FileScanTask::builder()
            .with_file_size_in_bytes(size)
            .with_start(0)
            .with_length(size)
            .with_data_file_path(path.to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::clone(schema))
            .with_project_field_ids(
                schema
                    .as_struct()
                    .fields()
                    .iter()
                    .map(|field| field.id)
                    .collect(),
            )
            .with_deletes(deletes)
            .with_case_sensitive(true)
            .build()
            .unwrap()
    }

    fn delete_loader() -> CachingDeleteFileLoader {
        let metadata = TableMetadataBuilder::new(
            Schema::builder().build().unwrap(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "/unused".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        Table::builder()
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "t"]).unwrap())
            .file_io(FileIO::new_with_fs())
            .runtime(iceberg::Runtime::try_current().unwrap())
            .build()
            .unwrap()
            .delete_loader()
    }

    async fn scan(
        schema: &SchemaRef,
        tasks: Vec<FileScanTask>,
        projection: Option<&[usize]>,
    ) -> RecordBatch {
        let arrow_schema = Arc::new(schema_to_arrow_schema(schema).unwrap());
        let ctx = SessionContext::new();
        let plan = parquet_scan_of_tasks(
            &ctx.state(),
            &FileIO::new_with_fs(),
            delete_loader(),
            &arrow_schema,
            tasks,
            projection,
            None,
        )
        .await
        .unwrap();
        let output_schema = plan.schema();
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        concat_batches(&output_schema, &batches).unwrap()
    }

    #[tokio::test]
    async fn estimates_row_count_from_task_record_counts() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))
                        .into(),
                ])
                .build()
                .unwrap(),
        );
        let arrow_schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let task = |path: &str, rows: Option<u64>| {
            FileScanTask::builder()
                .with_file_size_in_bytes(100)
                .with_start(0)
                .with_length(100)
                .with_record_count(rows)
                .with_data_file_path(path.to_string())
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(Arc::clone(&schema))
                .with_project_field_ids(vec![1])
                .with_case_sensitive(true)
                .build()
                .unwrap()
        };
        let ctx = SessionContext::new();
        let num_rows = async |tasks| {
            let plan = parquet_scan_of_tasks(
                &ctx.state(),
                &FileIO::new_with_fs(),
                delete_loader(),
                &arrow_schema,
                tasks,
                None,
                None,
            )
            .await
            .unwrap();
            StatisticsContext::new()
                .compute(plan.as_ref(), &StatisticsArgs::new())
                .unwrap()
                .num_rows
        };

        assert_eq!(
            num_rows(vec![
                task("/a.parquet", Some(3)),
                task("/b.parquet", Some(4))
            ])
            .await,
            Precision::Inexact(7)
        );
        assert_eq!(
            num_rows(vec![task("/a.parquet", Some(3)), task("/b.parquet", None)]).await,
            Precision::Absent
        );
    }

    #[tokio::test]
    async fn applies_position_deletes_to_a_file_split_across_partitions() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = format!("{}/data.parquet", dir.path().display());
        let deletes_path = format!("{}/deletes.parquet", dir.path().display());

        let rows = 20_000i64;
        let data_schema = Arc::new(ArrowSchema::new(vec![field(
            "id",
            DataType::Int64,
            false,
            1,
        )]));
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(1_000))
            .build();
        let mut writer = ArrowWriter::try_new(
            File::create(&data_path).unwrap(),
            Arc::clone(&data_schema),
            Some(props),
        )
        .unwrap();
        writer
            .write(
                &RecordBatch::try_new(
                    Arc::clone(&data_schema),
                    vec![Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef],
                )
                .unwrap(),
            )
            .unwrap();
        writer.close().unwrap();
        let data_size = std::fs::metadata(&data_path).unwrap().len();

        let deleted: Vec<i64> = (0..rows)
            .filter(|pos| pos % 997 == 3 || *pos == rows - 1)
            .collect();
        let deletes_size = write_parquet(
            &deletes_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    field("file_path", DataType::Utf8, false, 2147483546),
                    field("pos", DataType::Int64, false, 2147483545),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![data_path.as_str(); deleted.len()]))
                        as ArrayRef,
                    Arc::new(Int64Array::from(deleted.clone())),
                ],
            )
            .unwrap(),
        );

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))
                        .into(),
                ])
                .build()
                .unwrap(),
        );
        let task = data_task(
            &data_path,
            data_size,
            &schema,
            vec![delete_file(
                &deletes_path,
                deletes_size,
                DataContentType::PositionDeletes,
                None,
            )],
        );

        let arrow_schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let mut config = SessionConfig::new().with_target_partitions(4);
        config.options_mut().optimizer.repartition_file_min_size = 0;
        let ctx = SessionContext::new_with_config(config);
        let plan = parquet_scan_of_tasks(
            &ctx.state(),
            &FileIO::new_with_fs(),
            delete_loader(),
            &arrow_schema,
            vec![task],
            None,
            None,
        )
        .await
        .unwrap();
        let plan = plan
            .repartitioned(4, ctx.state().config_options())
            .unwrap()
            .expect("the file is split across partitions");
        assert_eq!(plan.output_partitioning().partition_count(), 4);
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        ids.sort_unstable();

        let expected: Vec<i64> = (0..rows).filter(|pos| !deleted.contains(pos)).collect();
        assert_eq!(ids, expected);
    }

    #[tokio::test]
    async fn reads_evolved_columns_partition_values_and_position_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = format!("{}/data.parquet", dir.path().display());
        let deletes_path = format!("{}/deletes.parquet", dir.path().display());

        // Written before `name` was renamed from `old_name` and before
        // `added` existed. `category` is an identity partition column that
        // the file does not store.
        let data_size = write_parquet(
            &data_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    field("id", DataType::Int64, false, 1),
                    field("old_name", DataType::Utf8, false, 2),
                ])),
                vec![
                    Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4, 5])) as ArrayRef,
                    Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e", "f"])),
                ],
            )
            .unwrap(),
        );
        let deletes_size = write_parquet(
            &deletes_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    field("file_path", DataType::Utf8, false, 2147483546),
                    field("pos", DataType::Int64, false, 2147483545),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![data_path.as_str(); 2])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![1, 4])),
                ],
            )
            .unwrap(),
        );

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))
                        .into(),
                    NestedField::required(
                        2,
                        "name",
                        Type::Primitive(PrimitiveType::String),
                    )
                    .into(),
                    NestedField::optional(
                        3,
                        "added",
                        Type::Primitive(PrimitiveType::Int),
                    )
                    .with_initial_default(Literal::int(7))
                    .into(),
                    NestedField::required(
                        4,
                        "category",
                        Type::Primitive(PrimitiveType::String),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = PartitionSpec::builder(Arc::clone(&schema))
            .add_partition_field("category", "category", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        // No record count, so the scan reads it from the footer to apply the
        // position deletes.
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(data_size)
            .with_start(0)
            .with_length(data_size)
            .with_data_file_path(data_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::clone(&schema))
            .with_project_field_ids(vec![1, 2, 3, 4])
            .with_partition(Some(Struct::from_iter([Some(Literal::string("books"))])))
            .with_partition_spec(Some(Arc::new(partition_spec)))
            .with_deletes(vec![delete_file(
                &deletes_path,
                deletes_size,
                DataContentType::PositionDeletes,
                None,
            )])
            .with_case_sensitive(true)
            .build()
            .unwrap();

        let batch = scan(&schema, vec![task], None).await;

        let expected = RecordBatch::try_new(
            Arc::new(schema_to_arrow_schema(&schema).unwrap()),
            vec![
                Arc::new(Int64Array::from(vec![0, 2, 3, 5])) as ArrayRef,
                Arc::new(StringArray::from(vec!["a", "c", "d", "f"])),
                Arc::new(Int32Array::from(vec![7; 4])),
                Arc::new(StringArray::from(vec!["books"; 4])),
            ],
        )
        .unwrap();
        assert_eq!(batch, expected);
    }

    #[tokio::test]
    async fn drops_rows_matching_equality_deletes_of_unprojected_columns() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = format!("{}/data.parquet", dir.path().display());
        let other_path = format!("{}/other.parquet", dir.path().display());
        let deletes_path = format!("{}/deletes.parquet", dir.path().display());

        let data_schema = Arc::new(ArrowSchema::new(vec![
            field("id", DataType::Int64, false, 1),
            field("name", DataType::Utf8, true, 2),
        ]));
        let data_size = write_parquet(
            &data_path,
            &RecordBatch::try_new(
                Arc::clone(&data_schema),
                vec![
                    Arc::new(Int64Array::from(vec![0, 1, 2, 3])) as ArrayRef,
                    Arc::new(StringArray::from(vec![
                        Some("a"),
                        None,
                        Some("b"),
                        Some("c"),
                    ])),
                ],
            )
            .unwrap(),
        );
        let other_size = write_parquet(
            &other_path,
            &RecordBatch::try_new(
                Arc::clone(&data_schema),
                vec![
                    Arc::new(Int64Array::from(vec![10, 11])) as ArrayRef,
                    Arc::new(StringArray::from(vec![Some("b"), None])),
                ],
            )
            .unwrap(),
        );
        // A null key deletes rows whose name is null.
        let deletes_size = write_parquet(
            &deletes_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![field(
                    "name",
                    DataType::Utf8,
                    true,
                    2,
                )])),
                vec![Arc::new(StringArray::from(vec![Some("b"), None])) as ArrayRef],
            )
            .unwrap(),
        );

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))
                        .into(),
                    NestedField::optional(
                        2,
                        "name",
                        Type::Primitive(PrimitiveType::String),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let deletes = vec![delete_file(
            &deletes_path,
            deletes_size,
            DataContentType::EqualityDeletes,
            Some(vec![2]),
        )];
        // The deletes apply to the first file only.
        let tasks = vec![
            data_task(&data_path, data_size, &schema, deletes),
            data_task(&other_path, other_size, &schema, vec![]),
        ];

        let batch = scan(&schema, tasks, Some(&[0])).await;

        let expected = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![field(
                "id",
                DataType::Int64,
                false,
                1,
            )])),
            vec![Arc::new(Int64Array::from(vec![0, 3, 10, 11])) as ArrayRef],
        )
        .unwrap();
        assert_eq!(batch, expected);
    }

    #[tokio::test]
    async fn drops_rows_matching_equality_deletes_of_nested_field_in_either_layout() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = format!("{}/data.parquet", dir.path().display());
        let nested_path = format!("{}/nested.parquet", dir.path().display());
        let flat_path = format!("{}/flat.parquet", dir.path().display());

        let struct_fields = Fields::from(vec![field("a", DataType::Int32, true, 3)]);
        let s_field = field("s", DataType::Struct(struct_fields.clone()), true, 2);
        let data_size = write_parquet(
            &data_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    field("id", DataType::Int64, false, 1),
                    s_field.clone(),
                ])),
                vec![
                    Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])) as ArrayRef,
                    Arc::new(StructArray::new(
                        struct_fields.clone(),
                        vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef],
                        Some(vec![true, true, true, false, true].into()),
                    )),
                ],
            )
            .unwrap(),
        );
        let nested_size = write_parquet(
            &nested_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![s_field])),
                vec![Arc::new(StructArray::new(
                    struct_fields,
                    vec![Arc::new(Int32Array::from(vec![2])) as ArrayRef],
                    None,
                )) as ArrayRef],
            )
            .unwrap(),
        );
        let flat_size = write_parquet(
            &flat_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![field("a", DataType::Int32, true, 3)])),
                vec![Arc::new(Int32Array::from(vec![5])) as ArrayRef],
            )
            .unwrap(),
        );

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))
                        .into(),
                    NestedField::optional(
                        2,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(
                                3,
                                "a",
                                Type::Primitive(PrimitiveType::Int),
                            )
                            .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let deletes = vec![
            delete_file(
                &nested_path,
                nested_size,
                DataContentType::EqualityDeletes,
                Some(vec![3]),
            ),
            delete_file(
                &flat_path,
                flat_size,
                DataContentType::EqualityDeletes,
                Some(vec![3]),
            ),
        ];
        let tasks = vec![data_task(&data_path, data_size, &schema, deletes)];

        let batch = scan(&schema, tasks, Some(&[0])).await;

        let expected = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![field(
                "id",
                DataType::Int64,
                false,
                1,
            )])),
            vec![Arc::new(Int64Array::from(vec![0, 2, 3])) as ArrayRef],
        )
        .unwrap();
        assert_eq!(batch, expected);
    }

    #[tokio::test]
    async fn fills_struct_field_added_after_file_was_written() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = format!("{}/data.parquet", dir.path().display());

        let file_struct = Fields::from(vec![field("a", DataType::Int32, false, 3)]);
        let data_size = write_parquet(
            &data_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![field(
                    "s",
                    DataType::Struct(file_struct.clone()),
                    false,
                    1,
                )])),
                vec![Arc::new(StructArray::new(
                    file_struct,
                    vec![Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef],
                    None,
                )) as ArrayRef],
            )
            .unwrap(),
        );

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(
                        1,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::required(
                                3,
                                "a",
                                Type::Primitive(PrimitiveType::Int),
                            )
                            .into(),
                            NestedField::optional(
                                4,
                                "b",
                                Type::Primitive(PrimitiveType::Int),
                            )
                            .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );

        let batch = scan(
            &schema,
            vec![data_task(&data_path, data_size, &schema, vec![])],
            None,
        )
        .await;

        let arrow_schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let DataType::Struct(table_struct) = arrow_schema.field(0).data_type().clone()
        else {
            unreachable!()
        };
        let expected = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(StructArray::new(
                table_struct,
                vec![
                    Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
                    Arc::new(Int32Array::from(vec![None, None])),
                ],
                None,
            )) as ArrayRef],
        )
        .unwrap();
        assert_eq!(batch, expected);
    }

    #[test]
    fn rows_not_deleted_skips_deleted_positions() {
        let mut deletes = DeleteVector::default();
        deletes.insert_positions(&[0, 1, 4, 9, 12]).unwrap();

        let selection = rows_not_deleted(&deletes, 10);

        assert_eq!(
            selection,
            RowSelection::from(vec![
                RowSelector::skip(2),
                RowSelector::select(2),
                RowSelector::skip(1),
                RowSelector::select(4),
                RowSelector::skip(1),
            ])
        );
    }
}
