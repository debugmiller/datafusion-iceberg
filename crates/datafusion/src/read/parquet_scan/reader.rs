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

//! Reads data files through the table's [`FileIO`].

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::common::exec_datafusion_err;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::error::Result;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::FutureExt;
use futures::future::BoxFuture;
use iceberg::arrow::ArrowFileReader;
use iceberg::encryption::StandardKeyMetadata;
use iceberg::io::{FileIO, FileMetadata};
use iceberg::scan::FileScanTask;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::encryption::decrypt::FileDecryptionProperties;
use parquet::errors::ParquetError;
use parquet::file::metadata::{KeyValue, ParquetMetaData, ParquetMetaDataBuilder};

use super::{TASK_INDEX_KEY, TaskIndex};
use crate::to_datafusion_error;

/// Opens each [`PartitionedFile`] with its task's [`FileIO`] path, size and
/// key metadata, so the scan needs no DataFusion object store.
#[derive(Debug)]
pub(super) struct IcebergParquetFileReaderFactory {
    pub(super) file_io: FileIO,
    pub(super) tasks: Arc<[FileScanTask]>,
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
        Ok(Box::new(IcebergParquetFileReader::try_new(
            self.file_io.clone(),
            task,
            Some(task_index),
        )?))
    }
}

/// Opens the file on first use, as [`ParquetFileReaderFactory::create_reader`]
/// cannot wait. Decrypts the file with its key metadata and, given a task
/// index, adds it to the metadata under [`TASK_INDEX_KEY`].
pub(super) struct IcebergParquetFileReader {
    file_io: FileIO,
    path: String,
    size: u64,
    decryption: Option<Arc<FileDecryptionProperties>>,
    task_index: Option<usize>,
    inner: Option<ArrowFileReader>,
}

impl IcebergParquetFileReader {
    pub(super) fn try_new(
        file_io: FileIO,
        task: &FileScanTask,
        task_index: Option<usize>,
    ) -> Result<Self> {
        Ok(Self {
            file_io,
            path: task.data_file_path().to_string(),
            size: task.file_size_in_bytes(),
            decryption: task.key_metadata().map(decryption_properties).transpose()?,
            task_index,
            inner: None,
        })
    }

    async fn inner(&mut self) -> parquet::errors::Result<&mut ArrowFileReader> {
        if self.inner.is_none() {
            let reader = self
                .file_io
                .new_input(&self.path)
                .map_err(|e| ParquetError::External(Box::new(e)))?
                .reader()
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))?;
            self.inner = Some(ArrowFileReader::new(
                FileMetadata { size: self.size },
                reader,
            ));
        }
        Ok(self.inner.as_mut().expect("opened above"))
    }
}

/// Decryption properties for a Parquet file encrypted with the standard
/// encryption scheme, from its key metadata.
fn decryption_properties(key_metadata: &[u8]) -> Result<Arc<FileDecryptionProperties>> {
    let key_metadata =
        StandardKeyMetadata::decode(key_metadata).map_err(to_datafusion_error)?;
    let mut builder = FileDecryptionProperties::builder(
        key_metadata.encryption_key().as_bytes().to_vec(),
    );
    if let Some(aad_prefix) = key_metadata.aad_prefix() {
        builder = builder.with_aad_prefix(aad_prefix.to_vec());
    }
    Ok(builder.build()?)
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
            let options = match &self.decryption {
                Some(decryption) => Some(
                    options
                        .cloned()
                        .unwrap_or_default()
                        .with_file_decryption_properties(Arc::clone(decryption)),
                ),
                None => options.cloned(),
            };
            let task_index = self.task_index;
            let metadata = self.inner().await?.get_metadata(options.as_ref()).await?;
            let Some(task_index) = task_index else {
                return Ok(metadata);
            };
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

/// The number of rows in `task`'s data file, from its footer.
pub(super) async fn file_row_count(file_io: &FileIO, task: &FileScanTask) -> Result<u64> {
    let mut reader = IcebergParquetFileReader::try_new(file_io.clone(), task, None)?;
    let metadata = reader.get_metadata(None).await?;
    Ok(metadata.file_metadata().num_rows() as u64)
}
