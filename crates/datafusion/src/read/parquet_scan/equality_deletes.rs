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

//! Drops the rows that equality delete files delete.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, RecordBatch, make_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{
    DataType, Fields, SchemaRef as ArrowSchemaRef, UInt64Type,
};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{exec_datafusion_err, internal_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties,
};
use futures::{StreamExt, TryStreamExt};
use iceberg::Runtime;
use iceberg::arrow::CachingDeleteFileLoader;
use iceberg::arrow::delete_file_loader::DeleteLoader;
use iceberg::io::FileIO;
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{DataContentType, Schema};
use tokio::sync::OnceCell;

use crate::to_datafusion_error;

/// The field ids of every equality delete in `tasks`.
pub(super) fn equality_field_ids(tasks: &[FileScanTask]) -> HashSet<i32> {
    tasks
        .iter()
        .flat_map(|task| task.deletes())
        .filter(|delete| delete.file_type() == DataContentType::EqualityDeletes)
        .flat_map(|delete| delete.equality_ids().into_iter().flatten().copied())
        .collect()
}

/// The indices, from the top-level column down through struct fields, of the
/// field with `field_id` in `fields`.
pub(super) fn field_path(fields: &Fields, field_id: i32) -> Option<Vec<usize>> {
    fields.iter().enumerate().find_map(|(index, field)| {
        if super::adapter::field_id(field) == Some(field_id) {
            return Some(vec![index]);
        }
        let DataType::Struct(children) = field.data_type() else {
            return None;
        };
        let mut path = field_path(children, field_id)?;
        path.insert(0, index);
        Some(path)
    })
}

/// Filters its input, a scan whose last column is each row's task index, by
/// the equality deletes of that task, then keeps `output_columns`.
///
/// Delete files load on first execution and are shared by all partitions.
#[derive(Debug)]
pub(super) struct EqualityDeleteExec {
    input: Arc<dyn ExecutionPlan>,
    output_columns: Vec<usize>,
    deletes: Arc<EqualityDeletes>,
    schema: ArrowSchemaRef,
    properties: Arc<PlanProperties>,
}

impl EqualityDeleteExec {
    pub(super) fn try_new(
        input: Arc<dyn ExecutionPlan>,
        output_columns: Vec<usize>,
        file_io: FileIO,
        tasks: Arc<[FileScanTask]>,
        concurrency: usize,
    ) -> Result<Self> {
        let schema = Arc::new(input.schema().project(&output_columns)?);
        let deletes = Arc::new(EqualityDeletes {
            file_io,
            tasks,
            concurrency,
            input_schema: input.schema(),
            loaded: OnceCell::new(),
        });
        Ok(Self::new(input, output_columns, deletes, schema))
    }

    fn new(
        input: Arc<dyn ExecutionPlan>,
        output_columns: Vec<usize>,
        deletes: Arc<EqualityDeletes>,
        schema: ArrowSchemaRef,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(
                input.output_partitioning().partition_count(),
            ),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            input,
            output_columns,
            deletes,
            schema,
            properties,
        }
    }
}

impl DisplayAs for EqualityDeleteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "IcebergEqualityDeleteExec")
    }
}

impl ExecutionPlan for EqualityDeleteExec {
    fn name(&self) -> &str {
        "IcebergEqualityDeleteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = <[_; 1]>::try_from(children).map_err(|children| {
            exec_datafusion_err!(
                "IcebergEqualityDeleteExec takes one child, not {}",
                children.len()
            )
        })?;
        if input.schema() != self.deletes.input_schema {
            return internal_err!("IcebergEqualityDeleteExec's input schema changed");
        }
        Ok(Arc::new(Self::new(
            input,
            self.output_columns.clone(),
            Arc::clone(&self.deletes),
            Arc::clone(&self.schema),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let deletes = Arc::clone(&self.deletes);
        let output_columns = self.output_columns.clone();
        let stream = futures::stream::once(async move {
            let loaded = deletes.loaded().await?;
            Ok::<_, DataFusionError>(input.map(move |batch| {
                let batch = loaded.retain_live_rows(&batch?)?;
                Ok(batch.project(&output_columns)?)
            }))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        )))
    }
}

#[derive(Debug)]
struct EqualityDeletes {
    file_io: FileIO,
    tasks: Arc<[FileScanTask]>,
    concurrency: usize,
    input_schema: ArrowSchemaRef,
    loaded: OnceCell<Arc<LoadedDeletes>>,
}

impl EqualityDeletes {
    async fn loaded(&self) -> Result<Arc<LoadedDeletes>> {
        self.loaded
            .get_or_try_init(|| async { self.load().await.map(Arc::new) })
            .await
            .cloned()
    }

    async fn load(&self) -> Result<LoadedDeletes> {
        let runtime = Runtime::try_current().map_err(to_datafusion_error)?;
        let loader =
            CachingDeleteFileLoader::new(self.file_io.clone(), self.concurrency, runtime);
        let mut keys: HashMap<Vec<i32>, Arc<KeyColumns>> = HashMap::new();
        let mut deleted: HashMap<(String, Vec<i32>), Arc<DeletedKeys>> = HashMap::new();
        let mut by_task = HashMap::new();
        for (task_index, task) in self.tasks.iter().enumerate() {
            let mut groups: BTreeMap<Vec<i32>, Vec<&FileScanTaskDeleteFile>> =
                BTreeMap::new();
            for delete in task.deletes() {
                if delete.file_type() != DataContentType::EqualityDeletes {
                    continue;
                }
                let mut ids =
                    delete.equality_ids().map(<[i32]>::to_vec).ok_or_else(|| {
                        exec_datafusion_err!("{} has no equality ids", delete.file_path())
                    })?;
                ids.sort_unstable();
                groups.entry(ids).or_default().push(delete);
            }
            let mut task_groups = Vec::with_capacity(groups.len());
            for (ids, files) in groups {
                let key = match keys.get(&ids) {
                    Some(key) => Arc::clone(key),
                    None => {
                        let key =
                            Arc::new(KeyColumns::try_new(&self.input_schema, &ids)?);
                        keys.insert(ids.clone(), Arc::clone(&key));
                        key
                    }
                };
                let mut sets = Vec::with_capacity(files.len());
                for file in files {
                    let cache_key = (file.file_path().to_string(), ids.clone());
                    if let Some(set) = deleted.get(&cache_key) {
                        sets.push(Arc::clone(set));
                        continue;
                    }
                    let projection = Arc::new(
                        Schema::builder()
                            .with_fields(
                                ids.iter()
                                    .map(|id| {
                                        task.schema()
                                            .field_by_id(*id)
                                            .cloned()
                                            .ok_or_else(|| {
                                                exec_datafusion_err!(
                                                    "no field with id {id}"
                                                )
                                            })
                                    })
                                    .collect::<Result<Vec<_>>>()?,
                            )
                            .build()
                            .map_err(to_datafusion_error)?,
                    );
                    let batches = loader
                        .load_equality_deletes(std::slice::from_ref(file), projection)
                        .await
                        .map_err(to_datafusion_error)?;
                    let set = Arc::new(key.deleted_keys(&batches)?);
                    deleted.insert(cache_key, Arc::clone(&set));
                    sets.push(set);
                }
                task_groups.push(TaskDeleteGroup { key, sets });
            }
            if !task_groups.is_empty() {
                by_task.insert(task_index as u64, task_groups);
            }
        }
        Ok(LoadedDeletes {
            task_index_column: self.input_schema.fields().len() - 1,
            by_task,
        })
    }
}

/// Equality delete keys, encoded by their [`KeyColumns`]' converter.
type DeletedKeys = HashSet<Box<[u8]>>;

#[derive(Debug)]
struct LoadedDeletes {
    task_index_column: usize,
    by_task: HashMap<u64, Vec<TaskDeleteGroup>>,
}

/// The equality delete files of one task that share equality ids.
#[derive(Debug)]
struct TaskDeleteGroup {
    key: Arc<KeyColumns>,
    sets: Vec<Arc<DeletedKeys>>,
}

/// The columns of an equality delete key, and how to encode them as rows.
#[derive(Debug)]
struct KeyColumns {
    /// Paths into the input's columns, in field id order.
    paths: Vec<Vec<usize>>,
    types: Vec<DataType>,
    converter: RowConverter,
}

impl KeyColumns {
    fn try_new(input_schema: &ArrowSchemaRef, field_ids: &[i32]) -> Result<Self> {
        let paths = field_ids
            .iter()
            .map(|id| {
                field_path(input_schema.fields(), *id).ok_or_else(|| {
                    exec_datafusion_err!(
                        "equality delete field id {id} is not read by the scan"
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let types = paths
            .iter()
            .map(|path| {
                let mut field = input_schema.field(path[0]);
                for &index in &path[1..] {
                    let DataType::Struct(children) = field.data_type() else {
                        unreachable!("field_path descends only into structs");
                    };
                    field = &children[index];
                }
                field.data_type().clone()
            })
            .collect::<Vec<_>>();
        let converter =
            RowConverter::new(types.iter().cloned().map(SortField::new).collect())?;
        Ok(Self {
            paths,
            types,
            converter,
        })
    }

    /// The encoded keys of the rows in `batches`, read from a delete file
    /// with one column per key field.
    fn deleted_keys(&self, batches: &[RecordBatch]) -> Result<DeletedKeys> {
        let mut keys = HashSet::new();
        for batch in batches {
            let columns = batch
                .columns()
                .iter()
                .zip(&self.types)
                .map(|(column, data_type)| Ok(cast(column, data_type)?))
                .collect::<Result<Vec<_>>>()?;
            let rows = self.converter.convert_columns(&columns)?;
            keys.extend(rows.iter().map(|row| Box::<[u8]>::from(row.as_ref())));
        }
        Ok(keys)
    }

    /// The key columns of `batch`. A field under a null struct reads as null.
    fn columns(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        self.paths
            .iter()
            .map(|path| {
                let mut array = Arc::clone(batch.column(path[0]));
                for &index in &path[1..] {
                    let parent = array.as_struct();
                    let child = parent.column(index);
                    let nulls = NullBuffer::union(parent.nulls(), child.nulls());
                    array =
                        make_array(child.to_data().into_builder().nulls(nulls).build()?);
                }
                Ok(array)
            })
            .collect()
    }
}

impl LoadedDeletes {
    fn retain_live_rows(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if self.by_task.is_empty() || batch.num_rows() == 0 {
            return Ok(batch.clone());
        }
        let task_indices = batch
            .column(self.task_index_column)
            .as_primitive_opt::<UInt64Type>()
            .ok_or_else(|| exec_datafusion_err!("task index column is not UInt64"))?;
        let mut encoded: HashMap<*const KeyColumns, datafusion::arrow::row::Rows> =
            HashMap::new();
        let mut live = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let Some(groups) = self.by_task.get(&task_indices.value(row)) else {
                live.push(true);
                continue;
            };
            let mut deleted = false;
            for group in groups {
                let rows = match encoded.entry(Arc::as_ptr(&group.key)) {
                    std::collections::hash_map::Entry::Occupied(entry) => {
                        entry.into_mut()
                    }
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let columns = group.key.columns(batch)?;
                        entry.insert(group.key.converter.convert_columns(&columns)?)
                    }
                };
                let key = rows.row(row);
                if group.sets.iter().any(|set| set.contains(key.as_ref())) {
                    deleted = true;
                    break;
                }
            }
            live.push(!deleted);
        }
        if live.iter().all(|&live| live) {
            return Ok(batch.clone());
        }
        Ok(filter_record_batch(batch, &BooleanArray::from(live))?)
    }
}
