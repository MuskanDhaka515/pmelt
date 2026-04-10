# pmelt

**pmelt** is a high-performance **Rust CLI tool** that transforms **wide-format datasets** into **long (tidy) format**.

It is designed for **data engineering pipelines**, analytics workflows, and machine learning preprocessing where structured, normalized data is easier to process and analyze.

---

## Problem Statement

Many real-world datasets are stored in **wide format**, where each row contains several feature columns.

Example:

| device_id | timestamp           | temp | humidity | pressure |
|----------|---------------------|------|----------|----------|
| D001     | 2026-03-25 10:00:00 | 28.9 | 41       | 1018     |

This format is often difficult to use in:

- ML pipelines
- aggregation workflows
- feature-level analysis
- visualization tools

So **pmelt** converts it into **long format**:

| device_id | timestamp           | feature_name | value |
|----------|---------------------|--------------|-------|
| D001     | 2026-03-25 10:00:00 | temp         | 28.9  |
| D001     | 2026-03-25 10:00:00 | humidity     | 41    |
| D001     | 2026-03-25 10:00:00 | pressure     | 1018  |

---

## Why This Matters in Data Engineering

This tool is useful because long-format data is better for:

- ETL pipelines
- feature-level transformations
- aggregation and grouping
- tidy analytics workflows
- scalable preprocessing for machine learning

It also demonstrates practical **Rust-based data engineering thinking**, such as:

- CLI design
- streaming-friendly transformation
- schema handling
- logging and observability
- validation and testing

---

## Features

- Convert **wide → long** format
- Supports **CSV and Parquet output**
- **Auto-detects ID columns** when not provided
- Supports `--dry-run` mode for schema preview
- Custom output column names:
  - `--var-name`
  - `--value-name`
- Supports custom CSV delimiter:
  - comma
  - semicolon
  - tab
- Handles **moderately large datasets**
- Structured logging using `tracing`
- End-of-run summary:
  - rows read
  - rows written
  - errors found
  - time taken
- Config file support using **TOML**
- Integration tests included
- Benchmarking support included

---

## Project Structure

```bash
pmelt/
├── benches/
├── screenshots/
├── scripts/
├── src/
│   ├── cli.rs
│   ├── config.rs
│   ├── error.rs
│   ├── lib.rs
│   ├── main.rs
│   ├── transform.rs
│   └── io/
├── tests/
├── Cargo.toml
├── Cargo.lock
├── README.md
└── pmelt.toml

Installation

Clone the repository:

git clone https://github.com/MuskanDhaka515/pmelt.git
cd pmelt

Build the project:

cargo build

Or run directly:

cargo run -- --help
CLI Usage
Show help
.\target\debug\pmelt.exe --help
Basic melt command
cargo run -- melt wide.parquet final_output.csv --id device_id --id timestamp
Dry run (preview transformation without writing output)
.\target\debug\pmelt.exe melt wide.parquet preview.csv --dry-run
Auto-detect ID columns
cargo run -- melt wide_large.parquet large_output.csv --id device_id --id timestamp
Custom delimiter (semicolon)
cargo run -- melt wide.parquet semi_output.csv --id device_id --id timestamp --delimiter semicolon
Custom delimiter (tab)
cargo run -- melt wide.parquet tab_output.csv --id device_id --id timestamp --delimiter tab
Example Input

Wide format input:

device_id,timestamp,temp,humidity,pressure,co2,noise,light,voltage
D001,2026-03-25 10:00:00,28.9,41,1018,681,43.5,142,234.73
D002,2026-03-25 10:05:00,29.5,74,997,1004,53.2,30,221.87
Example Output

Long format output:

device_id,timestamp,feature_name,value
D001,2026-03-25 10:00:00,temp,28.9
D001,2026-03-25 10:00:00,humidity,41
D001,2026-03-25 10:00:00,pressure,1018
D001,2026-03-25 10:00:00,co2,681

Logging and Summary Output

The tool provides structured runtime logs and a final summary including:

input file
output file
rows read
rows written
errors found
time taken

This improves observability and makes the tool easier to debug and monitor.

Configuration Support

pmelt supports configuration through a TOML config file.

Example:

input = "wide.parquet"
output = "output.csv"
id_columns = ["device_id", "timestamp"]
dry_run = false
skip_nulls = false
threads = 1
delimiter = "comma"

CLI arguments override config values when both are provided.

Testing

Run integration tests:

cargo test

Test coverage includes:

missing input file
unwritable output path
null handling
end-to-end CSV transformation
custom output column names
no-ID-column scenario

Benchmarking

Benchmarking support is included to evaluate performance.

Run benchmarks:

cargo bench

This helps demonstrate performance awareness and efficiency considerations in Rust.

Performance Notes

This project is designed with efficiency in mind:

avoids unnecessary complexity
supports row-group based processing
handles larger files reliably
demonstrates practical CLI-based data transformation in Rust

Screenshots
1. Help Command

2. Basic Melt Run

3. Dry Run Preview

4. Auto-Detect ID Columns

5. Large File Execution

Tech Stack
Rust
Clap (CLI parsing)
Tracing (logging)
Arrow / Parquet
Criterion (benchmarking)
TOML config support

Author

Muskan Dhaka
Master’s Student in Data Science
Rowan University

GitHub: MuskanDhaka515
