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

//! Maps the table's columns onto each data file by field id.

use std::collections::HashMap;
use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{
    DataType, Field, Schema, SchemaRef as ArrowSchemaRef,
};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{
    ScalarValue, exec_datafusion_err, exec_err, internal_err, not_impl_err,
};
use datafusion::error::Result;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr_adapter::{
    PhysicalExprAdapter, PhysicalExprAdapterFactory,
};
use iceberg::arrow::{ColumnConstant, ColumnSource, FileColumnPlan, PromotePlan};
use iceberg::scan::FileScanTask;
use iceberg::spec::PrimitiveLiteral;

use super::{PARQUET_FIELD_ID_META_KEY, TASK_INDEX_KEY};
use crate::to_datafusion_error;

/// Rewrites each file's expressions with the file's [`FileColumnPlan`]: a
/// column becomes the file column with its field id, converted to the table
/// type, or a literal for a partition value or a field the file lacks.
///
/// The factory gets only schemas, so it finds the file's task through
/// [`TASK_INDEX_KEY`] in the physical schema's metadata.
#[derive(Debug)]
pub(super) struct IcebergPhysicalExprAdapterFactory {
    pub(super) tasks: Arc<[FileScanTask]>,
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
            plan: Arc::new(plan),
            plan_index_by_field_id,
        }))
    }
}

#[derive(Debug)]
struct IcebergPhysicalExprAdapter {
    logical_file_schema: ArrowSchemaRef,
    physical_file_schema: ArrowSchemaRef,
    plan: Arc<FileColumnPlan>,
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
        let cast = |source_index: usize| -> Arc<dyn PhysicalExpr> {
            let column = physical_column(source_index);
            if self.physical_file_schema.field(source_index).data_type() == target_type {
                column
            } else {
                Arc::new(CastExpr::new(column, target_type.clone(), None))
            }
        };
        match &self.plan.columns()[plan_index] {
            ColumnSource::PassThrough { source_index } => Ok(cast(*source_index)),
            ColumnSource::Promote {
                plan: PromotePlan::PassThrough | PromotePlan::Cast(_),
                source_index,
            } => Ok(cast(*source_index)),
            ColumnSource::Promote { source_index, .. } => Ok(Arc::new(PromoteExpr {
                source: physical_column(*source_index),
                plan: Arc::clone(&self.plan),
                plan_index,
                field: Arc::new(logical_field.clone()),
            })),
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
                    _ => not_impl_err!("Iceberg constant for field id {field_id}"),
                }
            }
            other => not_impl_err!("Iceberg column source {other:?}"),
        }
    }
}

/// A file column converted to the table type by its [`PromotePlan`], for
/// changes a cast cannot make: fields added to, dropped from, or renamed in a
/// struct, list element or map entry, and shredded variants.
#[derive(Debug)]
struct PromoteExpr {
    source: Arc<dyn PhysicalExpr>,
    /// Shared by every expression for the file. `plan_index` names the column.
    plan: Arc<FileColumnPlan>,
    plan_index: usize,
    field: Arc<Field>,
}

impl PromoteExpr {
    fn promote_plan(&self) -> Result<&PromotePlan> {
        match &self.plan.columns()[self.plan_index] {
            ColumnSource::Promote { plan, .. } => Ok(plan),
            other => internal_err!("expected a promoted column, found {other:?}"),
        }
    }
}

impl PartialEq for PromoteExpr {
    fn eq(&self, other: &Self) -> bool {
        self.source.eq(&other.source)
            && Arc::ptr_eq(&self.plan, &other.plan)
            && self.plan_index == other.plan_index
    }
}

impl Eq for PromoteExpr {}

impl Hash for PromoteExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.source.hash(state);
        Arc::as_ptr(&self.plan).hash(state);
        self.plan_index.hash(state);
    }
}

impl Display for PromoteExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "iceberg_promote({})", self.source)
    }
}

impl PhysicalExpr for PromoteExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(self.field.data_type().clone())
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(self.field.is_nullable())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let source = self.source.evaluate(batch)?.into_array(batch.num_rows())?;
        let promoted = self
            .promote_plan()?
            .apply(&source)
            .map_err(to_datafusion_error)?;
        Ok(ColumnarValue::Array(promoted))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.source]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let [source] = <[_; 1]>::try_from(children)
            .map_err(|_| exec_datafusion_err!("iceberg_promote takes one argument"))?;
        Ok(Arc::new(Self {
            source,
            plan: Arc::clone(&self.plan),
            plan_index: self.plan_index,
            field: Arc::clone(&self.field),
        }))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "iceberg_promote(")?;
        self.source.fmt_sql(f)?;
        write!(f, ")")
    }
}

pub(super) fn field_id(field: &Field) -> Option<i32> {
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
