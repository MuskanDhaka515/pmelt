use anyhow::Result;
use chrono::Local;
use clap::Parser;
use tracing::{error, info};

use pmelt::cli::{Cli, Commands};
use pmelt::config::Config;
use pmelt::io::{reader::ParquetReader, writer::OutputWriter};
use pmelt::transform::Melter;

fn main() {
    let cli = Cli::parse();

    // Init logging based on verbosity flag
    let log_level = if cli.verbose { "debug" } else { "info" };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(log_level)),
        )
        .with_target(false)
        .init();

    if let Err(e) = run(cli) {
        error!("Fatal error: {:#}", e);
        std::process::exit(1);
    }
}

fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Commands::Melt(args) => {
            // Load config file if specified, then CLI overrides
            let mut config = if let Some(ref cfg_path) = args.config {
                info!("Loading config from: {}", cfg_path.display());
                Config::from_file(cfg_path)?
            } else {
                Config::default()
            };

            // CLI args override config
            config.apply_cli_overrides(&args);
            config.validate()?;

            info!("pmelt v{} starting", env!("CARGO_PKG_VERSION"));
            info!("Input:  {}", config.input.display());
            info!("Output: {}", config.output.display());
            info!("ID columns: {:?}", config.id_columns);

            let start = std::time::Instant::now();

            if args.dry_run {
                info!("DRY RUN mode — no files will be written");

                let reader = ParquetReader::new(&config.input)?;
                let schema = reader.schema().clone();

                // Use the same column resolution logic as the real melt path
                let melter = Melter::new(config.clone());
                let (id_indices, feature_indices) = melter.resolve_columns(&schema)?;

                let id_names: Vec<&str> = id_indices
                    .iter()
                    .map(|&i| schema.field(i).name().as_str())
                    .collect();

                let feature_names: Vec<&str> = feature_indices
                    .iter()
                    .map(|&i| schema.field(i).name().as_str())
                    .collect();

                println!("\n=== DRY RUN: Schema Preview ===");
                println!("Input columns ({} total):", schema.fields().len());

                for (idx, field) in schema.fields().iter().enumerate() {
                    let tag = if id_indices.contains(&idx) {
                        "[ID]"
                    } else {
                        "[feature]"
                    };
                    println!("  {} {}", tag, field.name());
                }

                println!(
                    "\nOutput will have columns: {:?} + {} + {}",
                    id_names, config.var_name, config.value_name
                );
                println!(
                    "Each input row → {} output rows (one per feature column)",
                    feature_names.len()
                );
                println!("Dry run complete. No files written.\n");

                return Ok(());
            }

            // Real run
            let reader = ParquetReader::new(&config.input)?;
            let total_row_groups = reader.num_row_groups();
            info!("Row groups to process: {}", total_row_groups);

            let melter = Melter::new(config.clone());
            let writer = OutputWriter::new(&config)?;

            let summary = melter.melt_streaming(reader, writer)?;

            let elapsed = start.elapsed();

            // Final summary
            println!("\n========== pmelt Summary ==========");
            println!("  Input file   : {}", config.input.display());
            println!("  Output file  : {}", config.output.display());
            println!("  Rows read    : {}", summary.rows_read);
            println!("  Rows written : {}", summary.rows_written);
            println!("  Errors found : {}", summary.errors);
            println!("  Time taken   : {:.2?}", elapsed);
            println!("  Finished at  : {}", Local::now().format("%Y-%m-%d %H:%M:%S"));
            println!("===================================\n");

            if summary.errors > 0 {
                std::process::exit(2);
            }

            Ok(())
        }
    }
}