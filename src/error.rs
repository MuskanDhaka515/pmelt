use std::path::PathBuf;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PmeltError {
    #[error("Input file not found: {0}")]
    InputNotFound(PathBuf),

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),

    #[error("Schema error: {0}")]
    SchemaError(String),

    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),

    #[error("Parquet error: {0}")]
    ParquetError(#[from] parquet::errors::ParquetError),

    #[error("Arrow error: {0}")]
    ArrowError(#[from] arrow::error::ArrowError),

    #[error("ID column '{0}' not found in schema")]
    MissingIdColumn(String),

    #[error("Feature column '{0}' not found in schema")]
    MissingFeatureColumn(String),

    #[error("Row group {0} failed to process: {1}")]
    RowGroupError(usize, String),
}
