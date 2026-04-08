use anyhow::Result;
use arrow::array::{ArrayRef, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use indicatif::{ProgressBar, ProgressStyle};
use std::sync::Arc;
use tracing::{debug, error, info, warn};

use crate::config::Config;
use crate::error::PmeltError;
use crate::io::{reader::ParquetReader, writer::OutputWriter};

/// Summary statistics returned after a melt run
#[derive(Debug, Default)]
pub struct MeltSummary {
    pub rows_read: u64,
    pub rows_written: u64,
    pub errors: u64,
    pub batches_processed: u64,
}

/// Core transformation engine
pub struct Melter {
    config: Config,
}

impl Melter {
    pub fn new(config: Config) -> Self {
        Self { config }
    }

    /// Auto-detect likely identifier/time columns when the user does not pass --id.
/// This makes the CLI easier to use and avoids treating stable key columns
/// as meltable features by mistake.
    fn auto_detect_id_indices(&self, schema: &Arc<Schema>) -> Vec<usize> {
        let id_like_names = [
            "id",
            "timestamp",
            "time",
            "date",
            "datetime",
            "created_at",
            "updated_at",
            "event_time",
        ];

        schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(idx, field)| {
                let name = field.name().to_lowercase();

                let looks_like_id =
                    id_like_names.contains(&name.as_str()) || name.ends_with("_id");

                if looks_like_id {
                    Some(idx)
                } else {
                    None
                }
            })
            .collect()
    }

    /// Perform streaming melt: reads batches, melts each one, writes output.
    /// Never loads the full file into memory.
    pub fn melt_streaming(
        &self,
        reader: ParquetReader,
        mut writer: OutputWriter,
    ) -> Result<MeltSummary> {
        let schema = reader.schema().clone();

        // Decide which columns stay fixed (IDs) and which get unpivoted into rows.
// Doing this once per file avoids repeated schema work for every batch.
        let (id_indices, feature_indices) = self.resolve_columns(&schema)?;

        info!(
            "ID columns: {:?}",
            id_indices
                .iter()
                .map(|&i| schema.field(i).name())
                .collect::<Vec<_>>()
        );
        info!(
            "Feature columns: {:?}",
            feature_indices
                .iter()
                .map(|&i| schema.field(i).name())
                .collect::<Vec<_>>()
        );

        // Build the output schema for melted data
        let melted_schema = self.build_output_schema(&schema, &id_indices);

        // Progress bar
        let pb = ProgressBar::new(reader.total_rows() as u64);
        pb.set_style(
            ProgressStyle::with_template(
                "{spinner:.green} [{bar:40.cyan/blue}] {pos}/{len} rows ({eta} remaining)",
            )
            .unwrap()
            .progress_chars("=>-"),
        );

        let batch_size = 8192;
        let mut summary = MeltSummary::default();

        for batch_result in reader.iter_batches(batch_size)? {
            match batch_result {
                Ok(batch) => {
                    let rows_in = batch.num_rows() as u64;
                    summary.rows_read += rows_in;

                    match self.melt_batch(&batch, &id_indices, &feature_indices, &melted_schema) {
                        Ok(melted) => {
                            let rows_out = melted.num_rows() as u64;
                            writer.write_batch(&melted)?;
                            summary.rows_written += rows_out;
                            summary.batches_processed += 1;
                            pb.inc(rows_in);
                            debug!(
                                "Batch {}: {} rows in → {} rows out",
                                summary.batches_processed, rows_in, rows_out
                            );
                        }
                        Err(e) => {
                            summary.errors += 1;
                            error!("Error melting batch: {}", e);
                            if !self.config.skip_nulls {
                                pb.finish_with_message("Failed");
                                return Err(e);
                            }
                            warn!("Skipping failed batch due to --skip-nulls flag");
                        }
                    }
                }
                Err(e) => {
                    summary.errors += 1;
                    error!("Error reading batch: {}", e);
                    if !self.config.skip_nulls {
                        pb.finish_with_message("Failed");
                        return Err(e);
                    }
                }
            }
        }

        pb.finish_with_message("Done");
        writer.finish()?;

        info!(
            "Melt complete: {} rows read, {} rows written, {} errors",
            summary.rows_read, summary.rows_written, summary.errors
        );

        Ok(summary)
    }

    /// Melt a single RecordBatch: wide → long
    ///
    /// For each row in the input batch, produces N output rows
    /// where N = number of feature columns.
    pub fn melt_batch(
        &self,
        batch: &RecordBatch,
        id_indices: &[usize],
        feature_indices: &[usize],
        output_schema: &Arc<Schema>,
    ) -> Result<RecordBatch> {
        let num_rows = batch.num_rows();
        let num_features = feature_indices.len();
        let out_rows = num_rows * num_features;

        if out_rows == 0 {
            return Ok(RecordBatch::new_empty(output_schema.clone()));
        }

        // Build id columns: each repeated num_features times
        // e.g., row 0 repeated for temp, humidity, pressure
        let mut id_cols: Vec<ArrayRef> = Vec::with_capacity(id_indices.len());
        for &idx in id_indices {
            let col = batch.column(idx);
            let repeated = repeat_array(col, num_features)?;
            id_cols.push(repeated);
        }

        // Build feature_name column: cycling through feature names for each row
        let schema = batch.schema();
        let mut feature_names: Vec<Option<&str>> = Vec::with_capacity(out_rows);
        let mut values: Vec<Option<String>> = Vec::with_capacity(out_rows);

        for row in 0..num_rows {
            for &feat_idx in feature_indices {
                let feat_name = schema.field(feat_idx).name().as_str();
                let col = batch.column(feat_idx);

                let val = if col.is_null(row) {
                    if self.config.skip_nulls {
                        None
                    } else {
                        None
                    }
                } else {
                    Some(crate::io::writer::array_value_to_string_pub(col.as_ref(), row))
                };

                feature_names.push(Some(feat_name));
                values.push(val);
            }
        }

        // Assemble the output RecordBatch
        let feature_name_col: ArrayRef = Arc::new(StringArray::from(feature_names));
        let value_col: ArrayRef = Arc::new(StringArray::from(
            values
                .iter()
                .map(|v| v.as_deref())
                .collect::<Vec<Option<&str>>>(),
        ));

        let mut columns: Vec<ArrayRef> = id_cols;
        columns.push(feature_name_col);
        columns.push(value_col);

        let record_batch = RecordBatch::try_new(output_schema.clone(), columns)
            .map_err(PmeltError::ArrowError)?;

        Ok(record_batch)
    }

    /// Resolve column positions from the schema based on config
    pub fn resolve_columns(&self, schema: &Arc<Schema>) -> Result<(Vec<usize>, Vec<usize>)> {
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        // Resolve ID columns:
        // - use explicit --id columns if provided
        // - otherwise auto-detect likely identifier/time columns
        let id_indices = if self.config.id_columns.is_empty() {
            let detected = self.auto_detect_id_indices(schema);

            if detected.is_empty() {
                warn!(
                    "No --id columns specified and no ID columns could be auto-detected. All columns will be treated as features."
                );
            } else {
                let detected_names: Vec<&str> = detected
                    .iter()
                    .map(|&i| schema.field(i).name().as_str())
                    .collect();

                info!("Auto-detected ID columns: {:?}", detected_names);
            }

            detected
        } else {
            let mut indices = Vec::new();
            for id_col in &self.config.id_columns {
                match field_names.iter().position(|&n| n == id_col.as_str()) {
                    Some(idx) => indices.push(idx),
                    None => {
                        return Err(PmeltError::MissingIdColumn(id_col.clone()).into());
                    }
                }
            }
            indices
        };

        // Resolve feature columns
        let feature_indices = if self.config.feature_columns.is_empty() {
            // Default: all non-ID columns
            (0..schema.fields().len())
                .filter(|idx| !id_indices.contains(idx))
                .collect()
        } else {
            let mut feat_idx = Vec::new();
            for feat_col in &self.config.feature_columns {
                match field_names.iter().position(|&n| n == feat_col.as_str()) {
                    Some(idx) => feat_idx.push(idx),
                    None => {
                        return Err(PmeltError::MissingFeatureColumn(feat_col.clone()).into());
                    }
                }
            }
            feat_idx
        };

        if feature_indices.is_empty() {
            return Err(PmeltError::SchemaError(
                "No feature columns to melt. Check --id and --feature arguments.".to_string(),
            )
            .into());
        }

        Ok((id_indices, feature_indices))
    }

    /// Build the Arrow schema for the output long-format data
    pub fn build_output_schema(&self, input_schema: &Arc<Schema>, id_indices: &[usize]) -> Arc<Schema> {
        let mut fields: Vec<Field> = Vec::new();

        // Keep ID columns with their original types
        for &idx in id_indices {
            fields.push(input_schema.field(idx).clone());
        }

        // Add feature_name and value columns (both Utf8/String)
        fields.push(Field::new(&self.config.var_name, DataType::Utf8, false));
        fields.push(Field::new(&self.config.value_name, DataType::Utf8, true));

        Arc::new(Schema::new(fields))
    }
}

/// Repeat each element row-wise instead of duplicating the whole array.
/// Example: [A, B] with n=3 becomes [A, A, A, B, B, B].
/// This is important for preserving row alignment after melting.
fn repeat_array(array: &ArrayRef, n: usize) -> Result<ArrayRef> {
    use arrow::array::*;

    if n == 0 {
        return Ok(arrow::array::new_empty_array(array.data_type()));
    }

    // We need interleaving repetition, not whole-array concatenation.
    // Example: [A, B] × 3 -> [A, A, A, B, B, B]
    let len = array.len();
    let mut indices: Vec<u32> = Vec::with_capacity(len * n);
    for row in 0..len {
        for _ in 0..n {
            indices.push(row as u32);
        }
    }

    let index_array = UInt32Array::from(indices);
    let result = arrow::compute::take(array.as_ref(), &index_array, None)
        .map_err(PmeltError::ArrowError)?;
    Ok(result)
}

#[cfg(test)]
mod transform_tests {
    use super::*;
    use arrow::array::{Float64Array, Int32Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn make_wide_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("device_id", DataType::Utf8, false),
            Field::new("timestamp", DataType::Utf8, false),
            Field::new("temp", DataType::Float64, true),
            Field::new("humidity", DataType::Int32, true),
            Field::new("pressure", DataType::Int32, true),
        ]));

        let device_id: ArrayRef = Arc::new(StringArray::from(vec!["D101", "D102"]));
        let timestamp: ArrayRef = Arc::new(StringArray::from(vec![
            "2026-03-25 10:00:00",
            "2026-03-25 10:00:00",
        ]));
        let temp: ArrayRef = Arc::new(Float64Array::from(vec![24.5, 22.1]));
        let humidity: ArrayRef = Arc::new(Int32Array::from(vec![60, 55]));
        let pressure: ArrayRef = Arc::new(Int32Array::from(vec![1012, 1009]));

        RecordBatch::try_new(
            schema,
            vec![device_id, timestamp, temp, humidity, pressure],
        )
        .unwrap()
    }

    fn make_config() -> Config {
        Config {
            input: "/tmp/in.parquet".into(),
            output: "/tmp/out.csv".into(),
            id_columns: vec!["device_id".to_string(), "timestamp".to_string()],
            feature_columns: vec![],
            var_name: "feature_name".to_string(),
            value_name: "value".to_string(),
            threads: 1,
            skip_nulls: false,
            output_format: "csv".to_string(),
        }
    }

    #[test]
    fn test_melt_batch_row_count() {
        let batch = make_wide_batch();
        let config = make_config();
        let melter = Melter::new(config.clone());

        let schema = batch.schema();
        let (id_indices, feature_indices) = melter.resolve_columns(&schema).unwrap();
        let out_schema = melter.build_output_schema(&schema, &id_indices);

        let result = melter
            .melt_batch(&batch, &id_indices, &feature_indices, &out_schema)
            .unwrap();

        // 2 rows × 3 features = 6 rows
        assert_eq!(result.num_rows(), 6);
    }

    #[test]
    fn test_melt_batch_column_count() {
        let batch = make_wide_batch();
        let config = make_config();
        let melter = Melter::new(config);
        let schema = batch.schema();
        let (id_indices, feature_indices) = melter.resolve_columns(&schema).unwrap();
        let out_schema = melter.build_output_schema(&schema, &id_indices);
        let result = melter
            .melt_batch(&batch, &id_indices, &feature_indices, &out_schema)
            .unwrap();

        // device_id, timestamp, feature_name, value = 4 columns
        assert_eq!(result.num_columns(), 4);
    }

    #[test]
    fn test_melt_feature_names_correct() {
        let batch = make_wide_batch();
        let config = make_config();
        let melter = Melter::new(config);
        let schema = batch.schema();
        let (id_indices, feature_indices) = melter.resolve_columns(&schema).unwrap();
        let out_schema = melter.build_output_schema(&schema, &id_indices);
        let result = melter
            .melt_batch(&batch, &id_indices, &feature_indices, &out_schema)
            .unwrap();

        let feature_col = result
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        // Row order: D101-temp, D101-humidity, D101-pressure, D102-temp, ...
        assert_eq!(feature_col.value(0), "temp");
        assert_eq!(feature_col.value(1), "humidity");
        assert_eq!(feature_col.value(2), "pressure");
        assert_eq!(feature_col.value(3), "temp");
    }

    #[test]
    fn test_missing_id_column_error() {
        let batch = make_wide_batch();
        let mut config = make_config();
        config.id_columns = vec!["nonexistent_col".to_string()];
        let melter = Melter::new(config);
        let result = melter.resolve_columns(&batch.schema());
        assert!(result.is_err());
    }

    #[test]
    fn test_missing_feature_column_error() {
        let batch = make_wide_batch();
        let mut config = make_config();
        config.feature_columns = vec!["ghost_col".to_string()];
        let melter = Melter::new(config);
        let result = melter.resolve_columns(&batch.schema());
        assert!(result.is_err());
    }

    #[test]
    fn test_subset_feature_columns() {
        let batch = make_wide_batch();
        let mut config = make_config();
        config.feature_columns = vec!["temp".to_string()];
        let melter = Melter::new(config);
        let schema = batch.schema();
        let (id_indices, feature_indices) = melter.resolve_columns(&schema).unwrap();
        let out_schema = melter.build_output_schema(&schema, &id_indices);
        let result = melter
            .melt_batch(&batch, &id_indices, &feature_indices, &out_schema)
            .unwrap();

        // 2 rows × 1 feature = 2 rows
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn test_repeat_array() {
        let arr: ArrayRef = Arc::new(Int32Array::from(vec![10, 20]));
        let repeated = repeat_array(&arr, 3).unwrap();
        let result = repeated
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(result.len(), 6);
        assert_eq!(result.value(0), 10);
        assert_eq!(result.value(1), 10);
        assert_eq!(result.value(2), 10);
        assert_eq!(result.value(3), 20);
    }
}