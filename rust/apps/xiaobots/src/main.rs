use clap::{Parser, Subcommand};
use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use xiaobots::{
    Result,
    deployment::Deployment,
    runner::{self, RunOptions},
};
use xiaobots_data::{ExportContract, Session, export_sft};

#[derive(Parser)]
#[command(
    name = "xiaobots",
    about = "Registered-component Rust robotics runtime"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Validate and show a graph without invoking components or opening hardware.
    Inspect {
        #[arg(long)]
        deployment: PathBuf,
    },
    /// Execute a deployment graph. Live motion requires an explicit deployment capability.
    Run {
        #[arg(long)]
        deployment: PathBuf,
        #[arg(long, default_value_t = 5.0)]
        duration: f64,
        #[arg(long)]
        record: Option<PathBuf>,
        #[arg(long)]
        foxglove: bool,
        #[arg(long, default_value = "127.0.0.1")]
        bind: String,
        #[arg(long, default_value_t = 8765)]
        port: u16,
    },
    /// Verify an immutable recording, image hashes and source message identities.
    Session {
        #[arg(long)]
        session: PathBuf,
        /// Fail if any recorder or source gap was reported; this does not certify calibration.
        #[arg(long)]
        require_no_loss: bool,
    },
    /// Build versioned supervised examples using an explicit observation/action contract.
    Export {
        #[arg(long)]
        session: PathBuf,
        #[arg(long)]
        contract: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
    /// Rerun processing graphs from recorded sources with hardware capability removed.
    Replay {
        #[arg(long)]
        deployment: PathBuf,
        #[arg(long)]
        session: PathBuf,
        #[arg(long, default_value_t = 5.0)]
        duration: f64,
        #[arg(long)]
        record: Option<PathBuf>,
    },
}
fn main() {
    if let Err(e) = execute(Cli::parse()) {
        eprintln!("xiaobots: {e}");
        std::process::exit(1);
    }
}
fn execute(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Inspect { deployment } => {
            let d = Deployment::load(&deployment)?;
            let mut runtime = xiaobots::registry::build(
                &d,
                Arc::new(xiaobots_runtime::MonotonicClock::default()),
            )?;
            println!("{}", serde_json::to_string_pretty(runtime.graph())?);
            let report = runtime.shutdown(Duration::from_millis(200));
            if !report.completed {
                return Err("inspection worker shutdown incomplete".into());
            }
        }
        Command::Run {
            deployment,
            duration,
            record,
            foxglove,
            bind,
            port,
        } => {
            if !duration.is_finite() || duration <= 0.0 || duration > 86400.0 {
                return Err("duration must be finite in (0,86400] seconds".into());
            }
            let d = Deployment::load(&deployment)?;
            let stop = stop_flag()?;
            let report = runner::run(
                &d,
                RunOptions {
                    duration: Duration::from_secs_f64(duration),
                    record,
                    websocket: foxglove.then_some((bind, port)),
                    stop,
                },
            )?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            report.validate_health(&d)?;
        }
        Command::Session {
            session,
            require_no_loss,
        } => {
            let session = Session::open(session)?;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &serde_json::json!({"manifest":session.manifest,"report":session.report,"records":session.records().len()})
                )?
            );
            if require_no_loss
                && (session.report.dropped > 0
                    || session.report.rejected > 0
                    || !session.report.gaps.is_empty()
                    || session
                        .records()
                        .iter()
                        .any(|r| matches!(r.payload, xiaobots_data::Payload::Gap(_))))
            {
                return Err("recording contains reported data loss".into());
            }
        }
        Command::Export {
            session,
            contract,
            output,
        } => {
            let session = Session::open(session)?;
            let contract: ExportContract = serde_json::from_slice(&std::fs::read(contract)?)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&export_sft(&session, &contract, output)?)?
            );
        }
        Command::Replay {
            deployment,
            session,
            duration,
            record,
        } => {
            if !duration.is_finite() || duration <= 0.0 || duration > 86400.0 {
                return Err("invalid replay duration".into());
            }
            let d = xiaobots::replay::prepare(Deployment::load(&deployment)?, &session)?;
            let report = runner::run(
                &d,
                RunOptions {
                    duration: Duration::from_secs_f64(duration),
                    record,
                    websocket: None,
                    stop: stop_flag()?,
                },
            )?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            report.validate_health(&d)?;
        }
    }
    Ok(())
}

fn stop_flag() -> Result<Arc<AtomicBool>> {
    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, stop.clone())?;
    signal_hook::flag::register(signal_hook::consts::SIGTERM, stop.clone())?;
    Ok(stop)
}
