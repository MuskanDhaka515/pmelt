use anyhow::Result;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::path::{Path, PathBuf};
use tracing::debug;

use crate::config::Config;
use crate::error::PmeltError;

pub enum OutputWriter {
    Csv(CsvWriter),
    Parquet(ParquetOutputWriter),
}

impl OutputWriter {
    pub fn new(config: &Config) -> Result<Self> {
        if config.is_parquet_output() {
            Ok(OutputWriter::Parquet(ParquetOutputWriter::new(&config.output)?))
        } else {
            Ok(OutputWriter::Csv(CsvWriter::new(
                &config.output,
                config.csv_delimiter_byte()?,
            )?))
        }
    }

    pub fn write_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        match self {
            OutputWriter::Csv(w) => w.write_batch(batch),
            OutputWriter::Parquet(w) => w.write_batch(batch),
        }
    }

    pub fn finish(self) -> Result<()> {
        match self {
            OutputWriter::Csv(w) => w.finish(),
            OutputWriter::Parquet(w) => w.finish(),
        }
    }
}

// ─── CSV Writer ─────────────────────────────────────────────

pub struct CsvWriter {
    writer: csv::Writer<File>,
    header_written: bool,
}

impl CsvWriter {
    pub fn new(path: &Path, delimiter: u8) -> Result<Self> {
        let file = File::create(path).map_err(PmeltError::IoError)?;

        let writer = csv::WriterBuilder::new()
            .delimiter(delimiter)
            .has_headers(false)
            .from_writer(file);

        Ok(Self {
            writer,
            header_written: false,
        })
    }

    pub fn write_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let schema = batch.schema();

        if !self.header_written {
            let headers: Vec<&str> =
                schema.fields().iter().map(|f| f.name().as_str()).collect();
            self.writer.write_record(&headers)?;
            self.header_written = true;
            debug!("CSV header written: {:?}", headers);
        }

        let num_rows = batch.num_rows();
        let num_cols = batch.num_columns();

        for row in 0..num_rows {
            let mut record: Vec<String> = Vec::with_capacity(num_cols);

            for col in 0..num_cols {
                let array = batch.column(col);
                let val = array_value_to_string(array.as_ref(), row);
                record.push(val);
            }

            self.writer.write_record(&record)?;
        }

        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        self.writer.flush()?;
        Ok(())
    }
}

// ─── Parquet Writer ─────────────────────────────────────────

pub struct ParquetOutputWriter {
    path: PathBuf,
    writer: Option<ArrowWriter<File>>,
}

impl ParquetOutputWriter {
    pub fn new(path: &Path) -> Result<Self> {
    // We delay Parquet writer creation until the first melted batch arrives.
    // That lets us use the real output schema instead of guessing it up front.
    Ok(Self {
        path: path.to_path_buf(),
        writer: None,
    })
}

    pub fn write_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.writer.is_none() {
            let file = File::create(&self.path).map_err(PmeltError::IoError)?;

            let props = WriterProperties::builder()
                .set_compression(parquet::basic::Compression::SNAPPY)
                .build();

            let schema = batch.schema();

            let writer = ArrowWriter::try_new(file, schema, Some(props))
                .map_err(PmeltError::ParquetError)?;

            self.writer = Some(writer);
            debug!("Initialized Parquet writer with real schema");
        }

        if let Some(writer) = &mut self.writer {
            writer
                .write(batch)
                .map_err(|e| anyhow::anyhow!(PmeltError::ParquetError(e)))?;
        }

        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        if let Some(writer) = self.writer.take() {
            writer
                .close()
                .map_err(|e| anyhow::anyhow!(PmeltError::ParquetError(e)))?;
        }
        Ok(())
    }
}

// ─── Helpers ────────────────────────────────────────────────

pub(crate) fn array_value_to_string_pub(
    array: &dyn arrow::array::Array,
    row: usize,
) -> String {
    array_value_to_string(array, row)
}

pub(crate) fn array_value_to_string(
    array: &dyn arrow::array::Array,
    row: usize,
) -> String {
    use arrow::array::*;

    if array.is_null(row) {
        return String::new();
    }

    macro_rules! downcast_and_get {
        ($ty:ty) => {
            if let Some(a) = array.as_any().downcast_ref::<$ty>() {
                return a.value(row).to_string();
            }
        };
    }

    downcast_and_get!(Int8Array);
    downcast_and_get!(Int16Array);
    downcast_and_get!(Int32Array);
    downcast_and_get!(Int64Array);
    downcast_and_get!(UInt8Array);
    downcast_and_get!(UInt16Array);
    downcast_and_get!(UInt32Array);
    downcast_and_get!(UInt64Array);
    downcast_and_get!(Float32Array);
    downcast_and_get!(Float64Array);
    downcast_and_get!(BooleanArray);

    if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
        return a.value(row).to_string();
    }
    if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
        return a.value(row).to_string();
    }

    format!("{:?}", array)
}