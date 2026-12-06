use clap::Parser;
use mimalloc::MiMalloc;
use rk_cli::{Cli, CliOutput, run_cli};
use tracing_subscriber::EnvFilter;

// Use mimalloc as the default global allocator so multi-threaded broker workloads
// avoid glibc ptmalloc2 arena retention out-of-the-box without requiring env vars.
// Advanced users can still override tuning knobs via standard `MIMALLOC_*` env vars.
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[tokio::main]
async fn main() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let log_json = std::env::var("RUSTKAFKA_LOG_FORMAT")
        .map(|v| v.eq_ignore_ascii_case("json"))
        .unwrap_or(false);
    if log_json {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }

    let cli = Cli::parse();
    match run_cli(cli).await {
        Ok(CliOutput::Text(output)) if !output.is_empty() => {
            println!("{output}");
        }
        Ok(CliOutput::Text(_) | CliOutput::Silent) => {}
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(1);
        }
    }
}
