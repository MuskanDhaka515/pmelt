# pmelt — Wide-to-Long Parquet Transformer

A production-ready CLI tool written in **Rust** that converts wide-format Parquet datasets into long (tidy) format using **streaming row-group processing** — handles files of any size without memory blowups.

---

## Why This Exists

Many datasets arrive in **wide format** — one row per entity, with dozens or hundreds of feature columns:

| device_id | timestamp           | temp | humidity | pressure |
|-----------|---------------------|------|----------|----------|
| D101      | 2026-03-25 10:00:00 | 24.5 | 60       | 1012     |
| D102      | 2026-03-25 10:00:00 | 22.1 | 55       | 1009     |

Most ML pipelines, analytics tools, and databases prefer **long format** — one row per entity+feature:

| device_id | timestamp           | feature_name | value |
|-----------|---------------------|--------------|-------|
| D101      | 2026-03-25 10:00:00 | temp         | 24.5  |
| D101      | 2026-03-25 10:00:00 | humidity     | 60    |
| D101      | 2026-03-25 10:00:00 | pressure     | 1012  |
| D102      | 2026-03-25 10:00:00 | temp         | 22.1  |
| D102      | 2026-03-25 10:00:00 | humidity     | 55    |
| D102      | 2026-03-25 10:00:00 | pressure     | 1009  |

**Why not just use pandas?**
- `pd.melt()` loads the entire file into memory — blows up on large files
- pmelt uses **streaming row-group processing** — constant memory regardless of file size
- Rust gives native performance: typically **5–10× faster** than Python equivalents

---

## Installation

### Prerequisites
- Rust toolchain: https://rustup.rs

```bash
# Clone the repo
git clone https://github.com/yourname/pmelt
cd pmelt

# Build release binary
cargo build --release

# Binary is at: ./target/release/pmelt
# Optionally install globally:
cargo install --path .
```

---

## Usage

### Basic Usage
```bash
# Melt wide.parquet → long.csv (auto-detects output format from extension)
pmelt melt --id device_id --id timestamp wide.parquet long.csv
```

### Output as Parquet
```bash
pmelt melt --id device_id --id timestamp wide.parquet long.parquet
```

### Select specific feature columns
```bash
pmelt melt --id device_id --id timestamp \
           --feature temp --feature pressure \
           wide.parquet long.csv
```

### Custom column names
```bash
pmelt melt --id device_id \
           --var-name metric --value-name reading \
           wide.parquet long.csv
```

### Dry run (preview schema without writing)
```bash
pmelt melt --id device_id --id timestamp --dry-run wide.parquet long.csv
```

### Use a config file
```bash
pmelt melt --config pmelt.toml wide.parquet long.csv
```

### Verbose logging
```bash
pmelt --verbose melt --id device_id wide.parquet long.csv
```

### Skip null/missing values instead of erroring
```bash
pmelt melt --id device_id --skip-nulls wide.parquet long.csv
```

### Full help
```bash
pmelt --help
pmelt melt --help
```

---

## All Flags

| Flag | Short | Description | Default |
|------|-------|-------------|---------|
| `--id <COLUMN>` | `-i` | ID column (repeatable) | none |
| `--feature <COLUMN>` | `-f` | Feature column to melt (repeatable, default: all non-ID) | all |
| `--var-name <NAME>` | | Name of the output variable/feature column | `feature_name` |
| `--value-name <NAME>` | | Name of the output value column | `value` |
| `--config <FILE>` | `-c` | TOML config file | none |
| `--dry-run` | | Preview schema transformation, no output written | off |
| `--skip-nulls` | | Skip rows/values with nulls instead of erroring | off |
| `--threads <N>` | `-t` | Number of threads | `1` |
| `--format <FORMAT>` | | Output format: `csv` or `parquet` | auto-detect |
| `--verbose` | `-v` | Enable debug logging | off |

---

## Config File (TOML)

CLI arguments always take precedence over config file values.

```toml
# pmelt.toml
input = "data/wide.parquet"
output = "data/long.csv"
id_columns = ["device_id", "timestamp"]
feature_columns = []          # empty = all non-id columns
var_name = "feature_name"
value_name = "value"
threads = 1
skip_nulls = false
output_format = "csv"
```

---

## Generating Test Data

A Python helper script is included to generate sample wide Parquet files:

```bash
pip install pandas pyarrow

# Generate 1000 rows, 5 feature columns
python scripts/generate_test_data.py

# Generate large file: 1 million rows, 10 features
python scripts/generate_test_data.py --rows 1000000 --features 10 --out data/wide_large.parquet
```

---

## Running Tests

```bash
# Unit tests (embedded in each module)
cargo test

# Integration tests (creates real Parquet files)
cargo test --test integration_tests

# All tests with output
cargo test -- --nocapture
```

---

## Benchmarks

```bash
# Run criterion benchmarks (generates HTML report in target/criterion/)
cargo bench

# View report
open target/criterion/report/index.html
```

Example results on a MacBook M2:
| Rows | Features | Time |
|------|----------|------|
| 1,000 | 10 | ~0.8ms |
| 10,000 | 50 | ~42ms |
| 10,000 | 100 | ~85ms |

---

## Architecture

```
pmelt/
├── src/
│   ├── main.rs          # Entry point, orchestration, summary output
│   ├── cli.rs           # All CLI argument definitions (clap derive)
│   ├── config.rs        # TOML config + CLI override logic + validation
│   ├── error.rs         # Custom error types (thiserror)
│   ├── transform.rs     # Core melt logic: wide → long (Arrow RecordBatch)
│   └── io/
│       ├── reader.rs    # Streaming Parquet reader (row-group iteration)
│       └── writer.rs    # CSV and Parquet output writers
├── tests/
│   └── integration_tests.rs   # End-to-end tests with real Parquet files
├── benches/
│   └── melt_bench.rs    # Criterion benchmarks
├── scripts/
│   └── generate_test_data.py  # Python helper to create test data
└── pmelt.toml           # Example config file
```

### Key Design Decisions

**Streaming over loading**: Parquet files are read row-group by row-group (default 8192 rows/batch). This means memory usage stays constant at ~batch_size × columns regardless of total file size.

**Arrow RecordBatch as the unit of work**: The melt transformation operates on `RecordBatch` objects — the native unit in Apache Arrow. This avoids any row-by-row overhead and keeps data columnar until the final write.

**String values in output**: The `value` column is stored as `Utf8` (string) in the output to handle mixed-type feature columns cleanly. This mirrors how pandas `melt()` behaves when columns have different dtypes.

---

## Limitations

- Input must be Parquet format (CSV input planned for future)
- Value column is always `Utf8` in output (typed value columns planned)
- Single-threaded streaming (multi-thread row-group parallel processing planned)

---

## License

MIT
