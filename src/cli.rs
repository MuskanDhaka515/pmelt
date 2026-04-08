use clap::{Parser, Subcommand};
use std::path::PathBuf;

/// pmelt — Wide-to-Long Parquet transformer
///
/// Converts wide-format Parquet or CSV data into long (tidy) format
/// using streaming row-group processing for large file support.
#[derive(Parser, Debug)]
#[command(
    name = "pmelt",
    author,
    version,
    about = "Wide-to-Long Parquet/CSV transformer",
    long_about = "
pmelt transforms wide-format datasets into long (tidy) format.

Wide format (one row per entity, many feature columns):
  device_id | timestamp           | temp | humidity | pressure
  D101      | 2026-03-25 10:00:00 | 24.5 | 60       | 1012

Long format (one row per entity+feature):
  device_id | timestamp           | feature_name | value
  D101      | 2026-03-25 10:00:00 | temp         | 24.5
  D101      | 2026-03-25 10:00:00 | humidity     | 60
  D101      | 2026-03-25 10:00:00 | pressure     | 1012

This is useful for:
  - Feeding into ML pipelines that expect tidy data
  - Aggregating across variable attributes
  - Standardizing datasets with hundreds of feature columns
"
)]
pub struct Cli {
    /// Enable verbose/debug logging
    #[arg(short, long, global = true)]
    pub verbose: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Melt (unpivot) a wide Parquet file into long format
    Melt(MeltArgs),
}

#[derive(Parser, Debug, Clone)]
pub struct MeltArgs {
    /// Input Parquet file (wide format)
    #[arg(value_name = "INPUT")]
    pub input: PathBuf,

    /// Output file (CSV or Parquet, detected by extension)
    #[arg(value_name = "OUTPUT")]
    pub output: PathBuf,

    /// ID columns to keep as-is (can specify multiple times)
    ///
    /// Example: --id device_id --id timestamp
    #[arg(short, long = "id", value_name = "COLUMN", required = false)]
    pub id_columns: Vec<String>,

    /// Feature columns to melt (defaults to all non-ID columns)
    ///
    /// Example: --feature temp --feature humidity
    #[arg(short, long = "feature", value_name = "COLUMN")]
    pub feature_columns: Vec<String>,

    /// Name for the feature name column in output
    #[arg(long, default_value = "feature_name", value_name = "NAME")]
    pub var_name: String,

    /// Name for the value column in output
    #[arg(long, default_value = "value", value_name = "NAME")]
    pub value_name: String,

    /// Path to TOML config file (CLI args override config values)
    #[arg(short, long, value_name = "FILE")]
    pub config: Option<PathBuf>,

    /// Preview schema transformation without writing output
    #[arg(long)]
    pub dry_run: bool,

    /// Number of threads for parallel processing
    #[arg(short, long, default_value = "1", value_name = "N")]
    pub threads: usize,

    /// Skip rows with missing/null values instead of erroring
    #[arg(long)]
    pub skip_nulls: bool,

    /// Output format override: csv or parquet (auto-detected from extension)
    #[arg(long, value_name = "FORMAT")]
    pub format: Option<OutputFormat>,

    /// Output delimiter for CSV files.
    /// Examples:
    ///   --output-delimiter ,
    ///   --output-delimiter ";"
    ///   --output-delimiter "\t"
    #[arg(long, default_value = ",", value_name = "DELIM")]
    pub output_delimiter: String,
}

#[derive(clap::ValueEnum, Clone, Debug, PartialEq)]
pub enum OutputFormat {
    Csv,
    Parquet,
}