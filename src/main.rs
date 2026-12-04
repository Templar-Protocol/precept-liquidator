//! Binary entry point: set up logging, build the configuration, dispatch on
//! run mode, and exit with a code that says what happened.
//!
//! Exit codes: `0` success, `1` a fatal failure once running (chain, store,
//! ledger or tracker), `2` a configuration problem — including a failed
//! `check-config` — caught before any of that ran, and `130` for a second
//! `SIGINT`/`SIGTERM` (`service::spawn_shutdown_listener`). A task's panic
//! ends the process with Rust's own panic exit code, `101`, once the other
//! tasks have shut down and the notifier has drained: every build unwinds,
//! and `Service::run` resumes the panic only after that drain.

use clap::Parser;
use precept_liquidator::config::{Args, LogFormat, RunMode};
use precept_liquidator::service::Service;
use precept_liquidator::LiquidatorError;
use tracing_subscriber::EnvFilter;

/// A configuration problem, caught before the bot did anything with it.
const EXIT_CONFIG: i32 = 2;
/// A fatal failure after the bot started running.
const EXIT_FATAL: i32 = 1;

#[tokio::main]
async fn main() {
    let args = Args::parse();

    // RUST_LOG wins when set; otherwise info for everything, debug for this
    // crate — the same posture the container image ships with.
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,precept_liquidator=debug"));

    match args.log_format {
        LogFormat::Text => tracing_subscriber::fmt().with_env_filter(filter).init(),
        LogFormat::Json => tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .init(),
    }

    // Logged at startup on purpose. When this bot can move inventory, the
    // single most important thing an operator needs from the first line of a
    // log is whether it is armed.
    tracing::info!(
        dry_run = args.dry_run,
        alert_only = args.alert_only,
        version = env!("CARGO_PKG_VERSION"),
        "precept-liquidator starting"
    );

    if args.alert_only {
        tracing::info!(
            "alert-only: watching for liquidatable positions; the auctioneer, filler and unwind are not started"
        );
    } else if args.dry_run {
        tracing::info!("dry-run: no transaction will be submitted");
    } else {
        tracing::warn!("LIVE: transactions will be submitted");
    }

    let config = match args.service() {
        Ok(config) => config,
        Err(error) => {
            tracing::error!(%error, "configuration error");
            std::process::exit(EXIT_CONFIG);
        }
    };

    // Both arrive from the environment, never argv: a signing key on the
    // command line is readable from `/proc/<pid>/cmdline` and shows up in
    // `ps` and `docker inspect`. Neither is a clap argument for exactly
    // that reason — see `Args::signing_keys`' own doc. An empty value
    // counts as absent, the same treatment `Args::chain` and
    // `Args::service` give `RPC_API_KEY` and `DATABASE_URL`.
    //
    // Both are read, and both are parsed, even though at most one of them
    // signs: the auctioneer must refuse to act on *either* address, and a
    // filler key that is never parsed is an address the bot does not know
    // is its own.
    let keys = match args.signing_keys(
        std::env::var("FILLER_SECRET_KEY")
            .ok()
            .filter(|key| !key.is_empty()),
        std::env::var("AUCTIONEER_SECRET_KEY")
            .ok()
            .filter(|key| !key.is_empty()),
    ) {
        Ok(keys) => keys,
        Err(error) => {
            tracing::error!(%error, "configuration error");
            std::process::exit(EXIT_CONFIG);
        }
    };

    let exit_code = match config.run_mode {
        RunMode::CheckConfig => match Service::check_config(&config, keys).await {
            Ok(_warnings) => 0,
            Err(error) => {
                tracing::error!(%error, "configuration check failed");
                EXIT_CONFIG
            }
        },
        RunMode::Loop => match Service::run(config, keys).await {
            Ok(()) => 0,
            Err(error @ LiquidatorError::Config(_)) => {
                tracing::error!(%error, "configuration error");
                EXIT_CONFIG
            }
            Err(error) => {
                tracing::error!(%error, "fatal error");
                EXIT_FATAL
            }
        },
        RunMode::ScanOnce => match Service::scan_once(config, keys).await {
            Ok(()) => 0,
            Err(error @ LiquidatorError::Config(_)) => {
                tracing::error!(%error, "configuration error");
                EXIT_CONFIG
            }
            Err(error) => {
                tracing::error!(%error, "fatal error");
                EXIT_FATAL
            }
        },
    };
    std::process::exit(exit_code);
}
