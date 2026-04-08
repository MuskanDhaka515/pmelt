use std::fs;
use tempfile::tempdir;

use pmelt::config::Config;
use pmelt::io::{reader::ParquetReader, writer::OutputWriter};
use pmelt::transform::Melter;

use arrow::array::{Float64Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use std::fs::File;
use std::sync::Arc;

/// Create a small sample Parquet file for tests
fn write_test_parquet(path: &std::path::Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("device_id", DataType::Utf8, false),
        Field::new("timestamp", DataType::Utf8, false),
        Field::new("temp", DataType::Float64, false),
        Field::new("humidity", DataType::Int64, false),
        Field::new("pressure", DataType::Int64, false),
    ]));

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["D001", "D002", "D003"])),
            Arc::new(StringArray::from(vec![
                "2026-03-25 10:00:00",
                "2026-03-25 10:05:00",
                "2026-03-25 10:10:00",
            ])),
            Arc::new(Float64Array::from(vec![28.9, 29.5, 30.1])),
            Arc::new(Int64Array::from(vec![41, 74, 63])),
            Arc::new(Int64Array::from(vec![1018, 997, 1005])),
        ],
    )
    .unwrap();

    let file = File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
fn test_end_to_end_csv_output() {
    let dir = tempdir().unwrap();
    let input_path = dir.path().join("wide.parquet");
    let output_path = dir.path().join("long.csv");

    write_test_parquet(&input_path);

    let config = Config {
        input: input_path.clone(),
        output: output_path.clone(),
        id_columns: vec!["device_id".to_string(), "timestamp".to_string()],
        feature_columns: vec![],
        var_name: "feature_name".to_string(),
        value_name: "value".to_string(),
        threads: 1,
        skip_nulls: false,
        output_format: "csv".to_string(),
        output_delimiter: ",".to_string(),
    };

    let reader = ParquetReader::new(&config.input).unwrap();
    let writer = OutputWriter::new(&config).unwrap();
    let melter = Melter::new(config.clone());

    let summary = melter.melt_streaming(reader, writer).unwrap();

    assert_eq!(summary.rows_read, 3);
    assert_eq!(summary.rows_written, 9);
    assert_eq!(summary.errors, 0);

    let contents = fs::read_to_string(&output_path).unwrap();
    assert!(contents.contains("device_id,timestamp,feature_name,value"));
    assert!(contents.contains("D001,2026-03-25 10:00:00,temp,28.9"));
    assert!(contents.contains("D002,2026-03-25 10:05:00,humidity,74"));
}

#[test]
fn test_custom_var_and_value_names() {
    let dir = tempdir().unwrap();
    let input_path = dir.path().join("wide.parquet");
    let output_path = dir.path().join("custom.csv");

    write_test_parquet(&input_path);

    let config = Config {
        input: input_path.clone(),
        output: output_path.clone(),
        id_columns: vec!["device_id".to_string(), "timestamp".to_string()],
        feature_columns: vec![],
        var_name: "sensor_type".to_string(),
        value_name: "reading".to_string(),
        threads: 1,
        skip_nulls: false,
        output_format: "csv".to_string(),
        output_delimiter: ",".to_string(),
    };

    let reader = ParquetReader::new(&config.input).unwrap();
    let writer = OutputWriter::new(&config).unwrap();
    let melter = Melter::new(config.clone());

    melter.melt_streaming(reader, writer).unwrap();

    let contents = fs::read_to_string(&output_path).unwrap();
    assert!(contents.contains("device_id,timestamp,sensor_type,reading"));
}

#[test]
fn test_missing_input_file_errors() {
    let dir = tempdir().unwrap();
    let input_path = dir.path().join("missing.parquet");
    let output_path = dir.path().join("out.csv");

    let config = Config {
        input: input_path.clone(),
        output: output_path.clone(),
        id_columns: vec!["device_id".to_string()],
        feature_columns: vec![],
        var_name: "feature_name".to_string(),
        value_name: "value".to_string(),
        threads: 1,
        skip_nulls: false,
        output_format: "csv".to_string(),
        output_delimiter: ",".to_string(),
    };

    let result = ParquetReader::new(&config.input);
    assert!(result.is_err());
}

#[test]
fn test_unwritable_output_path_errors() {
    let dir = tempdir().unwrap();
    let input_path = dir.path().join("wide.parquet");
    write_test_parquet(&input_path);

    // Intentionally invalid output path
    let output_path = dir.path().join("nonexistent_folder").join("out.csv");

    let config = Config {
        input: input_path.clone(),
        output: output_path.clone(),
        id_columns: vec!["device_id".to_string()],
        feature_columns: vec![],
        var_name: "feature_name".to_string(),
        value_name: "value".to_string(),
        threads: 1,
        skip_nulls: false,
        output_format: "csv".to_string(),
        output_delimiter: ",".to_string(),
    };

    let result = OutputWriter::new(&config);
    assert!(result.is_err());
}

#[test]
fn test_no_id_columns_all_features() {
    let dir = tempdir().unwrap();
    let input_path = dir.path().join("wide.parquet");
    let output_path = dir.path().join("long.csv");

    write_test_parquet(&input_path);

    // No explicit ID columns
    let config = Config {
        input: input_path.clone(),
        output: output_path.clone(),
        id_columns: vec![],
        feature_columns: vec![],
        var_name: "feature_name".to_string(),
        value_name: "value".to_string(),
        threads: 1,
        skip_nulls: false,
        output_format: "csv".to_string(),
        output_delimiter: ",".to_string(),
    };

    let reader = ParquetReader::new(&config.input).unwrap();
    let writer = OutputWriter::new(&config).unwrap();
    let melter = Melter::new(config.clone());

    let summary = melter.melt_streaming(reader, writer).unwrap();

    // Auto-detect should pick device_id and timestamp as IDs
    // so only temp, humidity, pressure remain as features
    // 3 rows × 3 features = 9 rows
    assert_eq!(summary.rows_written, 9);
}

#[test]
fn test_null_values_handled() {
    let dir = tempdir().unwrap();
    let input_path = dir.path().join("wide.parquet");
    let output_path = dir.path().join("long.csv");

    // Build schema with nullable temp
    let schema = Arc::new(Schema::new(vec![
        Field::new("device_id", DataType::Utf8, false),
        Field::new("timestamp", DataType::Utf8, false),
        Field::new("temp", DataType::Float64, true),
        Field::new("humidity", DataType::Int64, false),
    ]));

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["D001", "D002", "D003"])),
            Arc::new(StringArray::from(vec![
                "2026-03-25 10:00:00",
                "2026-03-25 10:05:00",
                "2026-03-25 10:10:00",
            ])),
            Arc::new(Float64Array::from(vec![Some(28.9), None, Some(30.1)])),
            Arc::new(Int64Array::from(vec![41, 74, 63])),
        ],
    )
    .unwrap();

    let file = File::create(&input_path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let config = Config {
        input: input_path.clone(),
        output: output_path.clone(),
        id_columns: vec!["device_id".to_string(), "timestamp".to_string()],
        feature_columns: vec![],
        var_name: "feature_name".to_string(),
        value_name: "value".to_string(),
        threads: 1,
        skip_nulls: true,
        output_format: "csv".to_string(),
        output_delimiter: ",".to_string(),
    };

    let reader = ParquetReader::new(&config.input).unwrap();
    let writer = OutputWriter::new(&config).unwrap();
    let melter = Melter::new(config.clone());

    let summary = melter.melt_streaming(reader, writer).unwrap();

    // 3 rows × 2 features = 6 possible
    // one temp is null and skipped → 5 written
    assert_eq!(summary.rows_written, 5);
}

#[test]
fn test_semicolon_delimiter_output() {
    let dir = tempdir().unwrap();
    let input_path = dir.path().join("wide.parquet");
    let output_path = dir.path().join("semi.csv");

    write_test_parquet(&input_path);

    let config = Config {
        input: input_path.clone(),
        output: output_path.clone(),
        id_columns: vec!["device_id".to_string(), "timestamp".to_string()],
        feature_columns: vec![],
        var_name: "feature_name".to_string(),
        value_name: "value".to_string(),
        threads: 1,
        skip_nulls: false,
        output_format: "csv".to_string(),
        output_delimiter: ";".to_string(),
    };

    let reader = ParquetReader::new(&config.input).unwrap();
    let writer = OutputWriter::new(&config).unwrap();
    let melter = Melter::new(config.clone());

    melter.melt_streaming(reader, writer).unwrap();

    let contents = fs::read_to_string(&output_path).unwrap();
    assert!(contents.contains("device_id;timestamp;feature_name;value"));
    assert!(contents.contains("D001;2026-03-25 10:00:00;temp;28.9"));
}