use std::{path::PathBuf, process::ExitCode};

use b2_weight_transfer::{
    Config, Layout, Limits, Transfer, TransferError, fresh_prefix, validate_ceiling,
    validate_file_name, validate_segment,
};
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
    /// Root prefix permitted by the B2 application key.
    #[arg(long, global = true)]
    prefix: Option<String>,
    /// Peak process memory budget in MiB.
    #[arg(long, global = true, default_value_t = 192)]
    memory_mib: u64,
    /// Multipart part and download range size in MiB.
    #[arg(long, global = true, default_value_t = 8)]
    chunk_mib: u64,
    /// Maximum concurrent parts or ranges.
    #[arg(long, global = true, default_value_t = 4)]
    jobs: usize,
}

#[derive(Subcommand)]
enum Command {
    /// Upload one or more files and publish their SHA-256 manifest.
    Push {
        #[arg(long)]
        model: String,
        #[arg(long)]
        version: String,
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
    /// Stage verified files locally and write a cold-start report.
    Pull {
        #[arg(long)]
        model: String,
        #[arg(long)]
        version: String,
        #[arg(long)]
        destination: PathBuf,
        #[arg(long)]
        host: String,
        /// Measured receive ceiling in Mbit/s. Omit to run two B2 receive probes.
        #[arg(long)]
        ceiling_mbps: Option<f64>,
    },
    /// Stage a generated weight shard and measure the B2 receive path.
    Demo,
    /// Remove the known demo objects under the given root.
    CleanDemo,
}

fn validate(cli: &Cli) -> Result<(), &'static str> {
    Limits::new(cli.memory_mib, cli.chunk_mib, cli.jobs)?;
    let fresh = fresh_prefix();
    let prefix = cli.prefix.as_deref();
    match &cli.command {
        Command::Push {
            model,
            version,
            files,
        } => {
            Layout::new(prefix.unwrap_or(&fresh), model, version)?;
            for path in files {
                let name = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("");
                validate_file_name(name)?;
            }
        }
        Command::Pull {
            model,
            version,
            destination: _,
            host,
            ceiling_mbps,
        } => {
            Layout::new(
                prefix.ok_or("pull requires --prefix from push")?,
                model,
                version,
            )?;
            validate_segment(host)?;
            if let Some(ceiling_mbps) = ceiling_mbps {
                validate_ceiling(*ceiling_mbps)?;
            }
        }
        Command::Demo => {
            Layout::new(prefix.unwrap_or(&fresh), "demo", "v1")?;
        }
        Command::CleanDemo => {
            Layout::new(
                prefix.ok_or("clean-demo requires --prefix from demo")?,
                "demo",
                "v1",
            )?;
        }
    }
    Ok(())
}

#[tokio::main(worker_threads = 4)]
async fn main() -> ExitCode {
    let mut cli = Cli::parse();
    if cli.prefix.is_none() && matches!(cli.command, Command::Push { .. } | Command::Demo) {
        cli.prefix = Some(fresh_prefix());
    }
    if let Err(error) = validate(&cli) {
        eprintln!("{error}");
        return ExitCode::from(2);
    }
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(2);
        }
    };
    match run(cli, config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(error.exit_code())
        }
    }
}

async fn run(cli: Cli, config: Config) -> Result<(), TransferError> {
    let (model, version) = match &cli.command {
        Command::Push { model, version, .. } | Command::Pull { model, version, .. } => {
            (model.as_str(), version.as_str())
        }
        Command::Demo | Command::CleanDemo => ("demo", "v1"),
    };
    let layout = Layout::new(cli.prefix.as_deref().unwrap(), model, version).unwrap();
    let limits = Limits::new(cli.memory_mib, cli.chunk_mib, cli.jobs).unwrap();
    let transfer = Transfer::connect(config, layout, limits).await?;
    match cli.command {
        Command::Push { files, .. } => {
            transfer.push(&files).await?;
        }
        Command::Pull {
            destination,
            host,
            ceiling_mbps,
            ..
        } => {
            let ceiling = match ceiling_mbps {
                Some(value) => value,
                None => transfer.measure_receive_ceiling().await?,
            };
            transfer.pull(&destination, &host, ceiling).await?;
        }
        Command::Demo => {
            transfer.demo().await?;
        }
        Command::CleanDemo => transfer.clean_demo().await?,
    };
    Ok(())
}
