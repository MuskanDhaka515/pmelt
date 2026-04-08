use anyhow::Result;
use arrow::record_batch::RecordBatch;
use arrow_schema::SchemaRef;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::path::Path;
use tracing::{debug, info};

use crate::error::PmeltError;

/// Wraps a Parquet file and exposes row-group-level streaming.
/// This avoids loading the full file into memory.
pub struct ParquetReader {
    path: std::path::PathBuf,
    schema: SchemaRef,
    num_row_groups: usize,
    total_rows: i64,
}

impl ParquetReader {
    pub fn new(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path)
            .map_err(|e| PmeltError::IoError(e))?;

        // Read metadata only — no data loaded yet
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(PmeltError::ParquetError)?;

        let schema = builder.schema().clone();
        let metadata = builder.metadata().clone();
        let num_row_groups = metadata.num_row_groups();
        let total_rows = metadata
            .row_groups()
            .iter()
            .map(|rg| rg.num_rows())
            .sum();

        info!(
            "Opened Parquet file: {} ({} row groups, {} total rows, {} columns)",
            path.display(),
            num_row_groups,
            total_rows,
            schema.fields().len()
        );

        Ok(Self {
            path: path.to_path_buf(),
            schema,
            num_row_groups,
            total_rows,
        })
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn num_row_groups(&self) -> usize {
        self.num_row_groups
    }

    pub fn total_rows(&self) -> i64 {
        self.total_rows
    }

    /// Iterate over batches, one row group at a time.
    /// Uses a batch size of 8192 rows per batch within each row group.
    pub fn iter_batches(&self, batch_size: usize) -> Result<impl Iterator<Item = Result<RecordBatch>>> {
        let file = std::fs::File::open(&self.path)
            .map_err(PmeltError::IoError)?;

        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(PmeltError::ParquetError)?
            .with_batch_size(batch_size)
            .build()
            .map_err(PmeltError::ParquetError)?;

        debug!("Starting streaming read with batch_size={}", batch_size);

        Ok(reader.map(|batch| batch.map_err(|e| anyhow::anyhow!(PmeltError::ArrowError(e)))))
    }
}
