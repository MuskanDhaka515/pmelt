use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tracing::warn;

use crate::cli::{MeltArgs, OutputFormat};
use crate::error::PmeltError;

/// Configuration — can come from a TOML file, CLI args, or both.
/// CLI args always override config file values.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub input: PathBuf,
    pub output: PathBuf,
    pub id_columns: Vec<String>,
    pub feature_columns: Vec<String>,
    pub var_name: String,
    pub value_name: String,
    pub threads: usize,
    pub skip_nulls: bool,
    pub output_format: String, // "csv" or "parquet"
    pub output_delimiter: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            input: PathBuf::new(),
            output: PathBuf::new(),
            id_columns: vec![],
            feature_columns: vec![],
            var_name: "feature_name".to_string(),
            value_name: "value".to_string(),
            threads: 1,
            skip_nulls: false,
            output_format: "csv".to_string(),
            output_delimiter: ",".to_string(),
        }
    }
}

impl Config {
    /// Load config from a TOML file
    pub fn from_file(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("Cannot read config file: {}", path.display()))?;
        let config: Config = toml::from_str(&content)
            .with_context(|| format!("Invalid TOML in config file: {}", path.display()))?;
        Ok(config)
    }

    /// Apply CLI arguments on top of config (CLI wins)
    pub fn apply_cli_overrides(&mut self, args: &MeltArgs) {
        // Paths always come from CLI
        self.input = args.input.clone();
        self.output = args.output.clone();

        if !args.id_columns.is_empty() {
            self.id_columns = args.id_columns.clone();
        }

        if !args.feature_columns.is_empty() {
            self.feature_columns = args.feature_columns.clone();
        }

        if args.var_name != "feature_name" {
            self.var_name = args.var_name.clone();
        }

        if args.value_name != "value" {
            self.value_name = args.value_name.clone();
        }

        if args.threads != 1 {
            self.threads = args.threads;
        }

        if args.skip_nulls {
            self.skip_nulls = true;
        }

        if args.output_delimiter != "," {
            self.output_delimiter = args.output_delimiter.clone();
        }

        // Determine output format
        self.output_format = match &args.format {
            Some(OutputFormat::Csv) => "csv".to_string(),
            Some(OutputFormat::Parquet) => "parquet".to_string(),
            None => {
                // Auto-detect from extension
                match args.output.extension().and_then(|e| e.to_str()) {
                    Some("parquet") | Some("pq") => "parquet".to_string(),
                    _ => "csv".to_string(),
                }
            }
        };
    }

    /// Validate the final config before running
    pub fn validate(&self) -> Result<()> {
        if !self.input.exists() {
            return Err(PmeltError::InputNotFound(self.input.clone()).into());
        }

        let ext = self.input.extension().and_then(|e| e.to_str()).unwrap_or("");
        if ext != "parquet" && ext != "pq" {
            warn!(
                "Input file '{}' does not have .parquet extension — attempting anyway",
                self.input.display()
            );
        }

        if self.id_columns.is_empty() {
    warn!(
        "No --id columns specified. The tool will try to auto-detect likely ID columns from the input schema."
    );
}

        if self.threads == 0 {
            return Err(PmeltError::InvalidConfig("--threads must be >= 1".to_string()).into());
        }

        if self.output_delimiter.chars().count() != 1 {
            return Err(PmeltError::InvalidConfig(
                "--output-delimiter must be exactly one character".to_string(),
            )
            .into());
        }

        Ok(())
    }

    pub fn is_parquet_output(&self) -> bool {
        self.output_format == "parquet"
    }

    pub fn csv_delimiter_byte(&self) -> Result<u8> {
        let delim = match self.output_delimiter.as_str() {
            r"\t" => b'\t',
            s if s.chars().count() == 1 => s.as_bytes()[0],
            _ => {
                return Err(PmeltError::InvalidConfig(
                    "Invalid CSV delimiter. Use a single character or '\\t'.".to_string(),
                )
                .into())
            }
        };

        Ok(delim)
    }
}

#[cfg(test)]
mod config_tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_default_config() {
        let cfg = Config::default();
        assert_eq!(cfg.var_name, "feature_name");
        assert_eq!(cfg.value_name, "value");
        assert_eq!(cfg.threads, 1);
        assert!(!cfg.skip_nulls);
        assert_eq!(cfg.output_delimiter, ",");
    }

    #[test]
    fn test_load_toml_config() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
input = "/tmp/input.parquet"
output = "/tmp/output.csv"
id_columns = ["device_id", "timestamp"]
feature_columns = []
var_name = "metric"
value_name = "reading"
threads = 4
skip_nulls = true
output_format = "csv"
output_delimiter = ";"
"#
        )
        .unwrap();

        let cfg = Config::from_file(f.path()).unwrap();
        assert_eq!(cfg.id_columns, vec!["device_id", "timestamp"]);
        assert_eq!(cfg.var_name, "metric");
        assert_eq!(cfg.threads, 4);
        assert!(cfg.skip_nulls);
        assert_eq!(cfg.output_delimiter, ";");
    }

    #[test]
    fn test_output_format_detection() {
        let mut cfg = Config::default();

        cfg.output_format = "parquet".to_string();
        assert!(cfg.is_parquet_output());

        cfg.output_format = "csv".to_string();
        assert!(!cfg.is_parquet_output());
    }

    #[test]
    fn test_csv_delimiter_comma() {
        let cfg = Config::default();
        assert_eq!(cfg.csv_delimiter_byte().unwrap(), b',');
    }

    #[test]
    fn test_csv_delimiter_tab() {
        let mut cfg = Config::default();
        cfg.output_delimiter = r"\t".to_string();
        assert_eq!(cfg.csv_delimiter_byte().unwrap(), b'\t');
    }
}