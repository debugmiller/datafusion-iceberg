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
//! vectors become a [`ParquetRowSelection`], and a [`PhysicalExprAdapter`]
//! maps the table's columns onto each file by field id with
//! [`FileColumnPlan`].
//!
//! The adapter factory gets only the logical and physical schemas, not the
//! file. The reader therefore adds [`TASK_INDEX_KEY`] to each file's key-value
//! metadata, which DataFusion's opener carries into the physical schema the
//! adapter sees.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, Field, SchemaRef as ArrowSchemaRef};
use datafusion::catalog::Session;
use datafusion::common::config::TableParquetOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{ScalarValue, exec_datafusion_err, exec_err, not_impl_err};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr_adapter::{
    PhysicalExprAdapter, PhysicalExprAdapterFactory,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::prelude::Expr;
use futures::future::BoxFuture;
use futures::{FutureExt, TryStreamExt};
use iceberg::Runtime;
use iceberg::arrow::delete_file_loader::DeleteLoader;
use iceberg::arrow::{
    ArrowFileReader, CachingDeleteFileLoader, ColumnConstant, ColumnSource,
    FileColumnPlan, PromotePlan,
};
use iceberg::delete_vector::DeleteVector;
use iceberg::io::{FileIO, FileMetadata};
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataContentType, PrimitiveLiteral};
use iceberg::table::Table;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, RowSelection, RowSelector};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::{KeyValue, ParquetMetaData, ParquetMetaDataBuilder};

use super::predicate::convert_filters_to_predicate;
use crate::to_datafusion_error;

/// Key-value metadata entry, added to each file's footer as it is read, that
/// names the file's task by its index into the scan's tasks.
const TASK_INDEX_KEY: &str = "iceberg.datafusion.task-index";

const PARQUET_FIELD_ID_META_KEY: &str = "PARQUET:field_id";

/// Builds a [`DataSourceExec`] that reads `table` with DataFusion's Parquet
/// reader, or returns `None` if the scan needs something it does not support
/// yet: equality deletes, position deletes on a file without a record count,
/// an encrypted data file, or a data file that is not Parquet.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_parquet_scan(
    state: &dyn Session,
    table: &Table,
    snapshot_id: Option<i64>,
    schema: &ArrowSchemaRef,
    projection: Option<&[usize]>,
    filters: &[Expr],
    limit: Option<usize>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let scan_builder = match snapshot_id {
        Some(snapshot_id) => table.scan().snapshot_id(snapshot_id),
        None => table.scan(),
    };
    // Select every column so each file's plan covers any column a pushed-down
    // predicate refers to. DataFusion reads only the columns it needs.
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
    parquet_scan_of_tasks(state, table.file_io(), schema, tasks, projection, limit).await
}

/// Builds a [`DataSourceExec`] that reads `tasks`, or returns `None` as
/// [`try_parquet_scan`] does.
async fn parquet_scan_of_tasks(
    state: &dyn Session,
    file_io: &FileIO,
    schema: &ArrowSchemaRef,
    tasks: Vec<FileScanTask>,
    projection: Option<&[usize]>,
    limit: Option<usize>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let supported = tasks.iter().all(|task| {
        task.data_file_format() == iceberg::spec::DataFileFormat::Parquet
            && task.key_metadata().is_none()
            && task
                .deletes()
                .iter()
                .all(|delete| delete.file_type() != DataContentType::EqualityDeletes)
            && (task.deletes().is_empty() || task.record_count().is_some())
    });
    if !supported {
        return Ok(None);
    }

    let runtime = Runtime::try_current().map_err(to_datafusion_error)?;
    let delete_loader = CachingDeleteFileLoader::new(
        file_io.clone(),
        state.config().target_partitions(),
        runtime,
    );

    let mut files = Vec::with_capacity(tasks.len());
    for (task_index, task) in tasks.iter().enumerate() {
        let mut file =
            PartitionedFile::new(task.data_file_path(), task.file_size_in_bytes())
                .with_range(task.start() as i64, (task.start() + task.length()) as i64)
                .with_extension(TaskIndex(task_index));
        if !task.deletes().is_empty() {
            let deletes = delete_loader
                .load_position_deletes(task.deletes(), task.data_file_path())
                .await
                .map_err(to_datafusion_error)?;
            if !deletes.is_empty() {
                let rows = task
                    .record_count()
                    .ok_or_else(|| exec_datafusion_err!("task has no record count"))?;
                file = file.with_extension(ParquetRowSelection::new(rows_not_deleted(
                    &deletes, rows,
                )));
            }
        }
        files.push(file);
    }

    let tasks: Arc<[FileScanTask]> = tasks.into();
    let parquet_options = TableParquetOptions {
        global: state.config_options().execution.parquet.clone(),
        ..Default::default()
    };
    let source = ParquetSource::new(Arc::clone(schema))
        .with_table_parquet_options(parquet_options)
        .with_parquet_file_reader_factory(Arc::new(IcebergParquetFileReaderFactory {
            file_io: file_io.clone(),
            tasks: Arc::clone(&tasks),
        }));

    let target_partitions = state.config().target_partitions().max(1);
    let file_groups = FileGroup::new(files).split_files(target_partitions);
    let config =
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
            .with_file_groups(file_groups)
            .with_projection_indices(projection.map(<[usize]>::to_vec))?
            .with_limit(limit)
            .with_expr_adapter(Some(Arc::new(IcebergPhysicalExprAdapterFactory {
                tasks,
            })))
            .build();
    Ok(Some(DataSourceExec::from_data_source(config)))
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

/// The index of a [`PartitionedFile`]'s task in the scan's tasks.
#[derive(Debug, Clone, Copy)]
struct TaskIndex(usize);

/// Opens data files with the table's [`FileIO`], so the scan needs no
/// DataFusion object store.
#[derive(Debug)]
struct IcebergParquetFileReaderFactory {
    file_io: FileIO,
    tasks: Arc<[FileScanTask]>,
}

impl ParquetFileReaderFactory for IcebergParquetFileReaderFactory {
    fn create_reader(
        &self,
        _partition_index: usize,
        partitioned_file: PartitionedFile,
        _metadata_size_hint: Option<usize>,
        _metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let TaskIndex(task_index) = *partitioned_file
            .extensions
            .get::<TaskIndex>()
            .ok_or_else(|| exec_datafusion_err!("file has no Iceberg task"))?;
        let task = self
            .tasks
            .get(task_index)
            .ok_or_else(|| exec_datafusion_err!("no Iceberg task {task_index}"))?;
        Ok(Box::new(IcebergParquetFileReader {
            file_io: self.file_io.clone(),
            path: task.data_file_path().to_string(),
            size: task.file_size_in_bytes(),
            task_index,
            inner: None,
        }))
    }
}

/// Opens the file on first use, as [`ParquetFileReaderFactory::create_reader`]
/// cannot wait, and marks its metadata with its task.
struct IcebergParquetFileReader {
    file_io: FileIO,
    path: String,
    size: u64,
    task_index: usize,
    inner: Option<ArrowFileReader>,
}

impl IcebergParquetFileReader {
    async fn inner(&mut self) -> parquet::errors::Result<&mut ArrowFileReader> {
        if self.inner.is_none() {
            let reader = self
                .file_io
                .new_input(&self.path)
                .map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))?
                .reader()
                .await
                .map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))?;
            self.inner = Some(ArrowFileReader::new(
                FileMetadata { size: self.size },
                reader,
            ));
        }
        Ok(self.inner.as_mut().expect("opened above"))
    }
}

impl AsyncFileReader for IcebergParquetFileReader {
    fn get_bytes(
        &mut self,
        range: Range<u64>,
    ) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move { self.inner().await?.get_bytes(range).await }.boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        async move { self.inner().await?.get_byte_ranges(ranges).await }.boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let task_index = self.task_index;
            let metadata = self.inner().await?.get_metadata(options).await?;
            let mut key_values = metadata
                .file_metadata()
                .key_value_metadata()
                .cloned()
                .unwrap_or_default();
            key_values.retain(|kv| kv.key != TASK_INDEX_KEY);
            key_values.push(KeyValue::new(
                TASK_INDEX_KEY.to_string(),
                task_index.to_string(),
            ));
            let metadata =
                ParquetMetaDataBuilder::new_from_metadata(Arc::unwrap_or_clone(metadata))
                    .set_key_value_metadata(Some(key_values))
                    .build();
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

/// Maps the table's columns onto each file with the file's [`FileColumnPlan`].
#[derive(Debug)]
struct IcebergPhysicalExprAdapterFactory {
    tasks: Arc<[FileScanTask]>,
}

impl PhysicalExprAdapterFactory for IcebergPhysicalExprAdapterFactory {
    fn create(
        &self,
        logical_file_schema: ArrowSchemaRef,
        physical_file_schema: ArrowSchemaRef,
    ) -> Result<Arc<dyn PhysicalExprAdapter>> {
        let task_index: usize = physical_file_schema
            .metadata()
            .get(TASK_INDEX_KEY)
            .and_then(|index| index.parse().ok())
            .ok_or_else(|| {
                exec_datafusion_err!("file schema does not name its Iceberg task")
            })?;
        let task = self
            .tasks
            .get(task_index)
            .ok_or_else(|| exec_datafusion_err!("no Iceberg task {task_index}"))?;
        let plan = FileColumnPlan::try_new_for_file_schema(task, &physical_file_schema)
            .map_err(to_datafusion_error)?;
        let plan_index_by_field_id = plan
            .output_schema()
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(index, field)| Some((field_id(field)?, index)))
            .collect();
        Ok(Arc::new(IcebergPhysicalExprAdapter {
            logical_file_schema,
            physical_file_schema,
            plan,
            plan_index_by_field_id,
        }))
    }
}

#[derive(Debug)]
struct IcebergPhysicalExprAdapter {
    logical_file_schema: ArrowSchemaRef,
    physical_file_schema: ArrowSchemaRef,
    plan: FileColumnPlan,
    plan_index_by_field_id: HashMap<i32, usize>,
}

impl PhysicalExprAdapter for IcebergPhysicalExprAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        expr.transform(|expr| {
            let Some(column) = expr.downcast_ref::<Column>() else {
                return Ok(Transformed::no(expr));
            };
            Ok(Transformed::yes(self.rewrite_column(column)?))
        })
        .map(|transformed| transformed.data)
    }
}

impl IcebergPhysicalExprAdapter {
    fn rewrite_column(&self, column: &Column) -> Result<Arc<dyn PhysicalExpr>> {
        let logical_field = self.logical_file_schema.field(column.index());
        let field_id = field_id(logical_field).ok_or_else(|| {
            exec_datafusion_err!("column {} has no Iceberg field id", column.name())
        })?;
        let plan_index =
            *self.plan_index_by_field_id.get(&field_id).ok_or_else(|| {
                exec_datafusion_err!(
                    "field id {field_id} is not in the file's column plan"
                )
            })?;
        let target_type = logical_field.data_type();
        let physical_column = |source_index: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(Column::new(
                self.physical_file_schema.field(source_index).name(),
                source_index,
            ))
        };
        let cast =
            |expr: Arc<dyn PhysicalExpr>, from: &DataType| -> Arc<dyn PhysicalExpr> {
                if from == target_type {
                    expr
                } else {
                    Arc::new(CastExpr::new(expr, target_type.clone(), None))
                }
            };
        match &self.plan.columns()[plan_index] {
            ColumnSource::PassThrough { source_index } => Ok(cast(
                physical_column(*source_index),
                self.physical_file_schema.field(*source_index).data_type(),
            )),
            ColumnSource::Promote {
                plan: PromotePlan::PassThrough | PromotePlan::Cast(_),
                source_index,
            } => Ok(cast(
                physical_column(*source_index),
                self.physical_file_schema.field(*source_index).data_type(),
            )),
            ColumnSource::Add { value, .. } => Ok(Arc::new(Literal::new(literal(
                value.as_ref(),
                target_type,
            )?))),
            ColumnSource::ConstantLookup { field_id, .. } => {
                match self.plan.constants().get(field_id) {
                    Some(ColumnConstant::Scalar(datum)) => Ok(Arc::new(Literal::new(
                        literal(Some(datum.literal()), target_type)?,
                    ))),
                    Some(ColumnConstant::Null(_)) => {
                        Ok(Arc::new(Literal::new(literal(None, target_type)?)))
                    }
                    _ => not_impl_err!(
                        "Iceberg constant for field id {field_id} in the Parquet scan"
                    ),
                }
            }
            other => not_impl_err!("Iceberg column source {other:?} in the Parquet scan"),
        }
    }
}

fn field_id(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|id| id.parse().ok())
}

/// `value` as a scalar of `data_type`, or a null of that type for `None`.
fn literal(
    value: Option<&PrimitiveLiteral>,
    data_type: &DataType,
) -> Result<ScalarValue> {
    let Some(value) = value else {
        return ScalarValue::try_from(data_type);
    };
    let scalar = match (value, data_type) {
        (PrimitiveLiteral::Int128(v), DataType::Decimal128(precision, scale)) => {
            return Ok(ScalarValue::Decimal128(Some(*v), *precision, *scale));
        }
        (PrimitiveLiteral::UInt128(v), DataType::FixedSizeBinary(16)) => {
            return Ok(ScalarValue::FixedSizeBinary(
                16,
                Some(v.to_be_bytes().to_vec()),
            ));
        }
        (PrimitiveLiteral::Binary(v), DataType::FixedSizeBinary(size)) => {
            return Ok(ScalarValue::FixedSizeBinary(*size, Some(v.clone())));
        }
        (PrimitiveLiteral::Boolean(v), _) => ScalarValue::Boolean(Some(*v)),
        (PrimitiveLiteral::Int(v), _) => ScalarValue::Int32(Some(*v)),
        (PrimitiveLiteral::Long(v), _) => ScalarValue::Int64(Some(*v)),
        (PrimitiveLiteral::Float(v), _) => ScalarValue::Float32(Some(v.0)),
        (PrimitiveLiteral::Double(v), _) => ScalarValue::Float64(Some(v.0)),
        (PrimitiveLiteral::String(v), _) => ScalarValue::Utf8(Some(v.clone())),
        (PrimitiveLiteral::Binary(v), _) => ScalarValue::Binary(Some(v.clone())),
        (value, data_type) => {
            return exec_err!("cannot convert Iceberg literal {value:?} to {data_type}");
        }
    };
    scalar.cast_to(data_type)
}

#[cfg(test)]
mod tests {
    use std::fs::File;

    use datafusion::arrow::array::{
        ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray,
    };
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::Schema as ArrowSchema;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::scan::FileScanTaskDeleteFile;
    use iceberg::spec::{
        DataFileFormat, Literal, NestedField, PartitionSpec, PrimitiveType, Schema,
        Struct, Transform, Type,
    };
    use parquet::arrow::ArrowWriter;

    use super::*;

    fn field(name: &str, data_type: DataType, field_id: i32) -> Field {
        Field::new(name, data_type, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            field_id.to_string(),
        )]))
    }

    fn write_parquet(path: &str, batch: &RecordBatch) {
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
    }

    #[tokio::test]
    async fn reads_evolved_columns_partition_values_and_position_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = format!("{}/data.parquet", dir.path().display());
        let deletes_path = format!("{}/deletes.parquet", dir.path().display());

        // Written before `name` was renamed from `old_name` and before
        // `added` existed. `category` is an identity partition column that
        // the file does not store.
        write_parquet(
            &data_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    field("id", DataType::Int64, 1),
                    field("old_name", DataType::Utf8, 2),
                ])),
                vec![
                    Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4, 5])) as ArrayRef,
                    Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e", "f"])),
                ],
            )
            .unwrap(),
        );
        write_parquet(
            &deletes_path,
            &RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    field("file_path", DataType::Utf8, 2147483546),
                    field("pos", DataType::Int64, 2147483545),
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
        let file_io = FileIO::new_with_fs();
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(&data_path).unwrap().len())
            .with_start(0)
            .with_length(std::fs::metadata(&data_path).unwrap().len())
            .with_record_count(Some(6))
            .with_data_file_path(data_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::clone(&schema))
            .with_project_field_ids(vec![1, 2, 3, 4])
            .with_partition(Some(Struct::from_iter([Some(Literal::string("books"))])))
            .with_partition_spec(Some(Arc::new(partition_spec)))
            .with_deletes(vec![
                FileScanTaskDeleteFile::builder()
                    .with_file_size_in_bytes(
                        std::fs::metadata(&deletes_path).unwrap().len(),
                    )
                    .with_file_path(deletes_path)
                    .with_file_type(DataContentType::PositionDeletes)
                    .with_file_format(DataFileFormat::Parquet)
                    .with_partition_spec_id(0)
                    .build()
                    .unwrap(),
            ])
            .with_case_sensitive(true)
            .build()
            .unwrap();
        let arrow_schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());

        let ctx = SessionContext::new();
        let plan = parquet_scan_of_tasks(
            &ctx.state(),
            &file_io,
            &arrow_schema,
            vec![task],
            None,
            None,
        )
        .await
        .unwrap()
        .expect("a Parquet scan");
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();

        let expected = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int64Array::from(vec![0, 2, 3, 5])) as ArrayRef,
                Arc::new(StringArray::from(vec!["a", "c", "d", "f"])),
                Arc::new(Int32Array::from(vec![7; 4])),
                Arc::new(StringArray::from(vec!["books"; 4])),
            ],
        )
        .unwrap();
        assert_eq!(concat_batches(&arrow_schema, &batches).unwrap(), expected);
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
