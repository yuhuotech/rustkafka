use clap::Parser;
use mimalloc::MiMalloc;
use rk_cli::{Cli, CliOutput, run_cli};
use tracing_subscriber::EnvFilter;

// Use mimalloc as the default global allocator (with `no_thp` on Linux to avoid 2MB THP
// RSS amplification inside 1GB arenas) so multi-threaded broker workloads avoid glibc
// ptmalloc2 arena retention out-of-the-box without requiring env vars.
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

#[cfg(test)]
mod tests {
    #[test]
    fn mimalloc_global_allocator_handles_repeated_short_thread_rearm_cycles() {
        for _ in 0..8 {
            let handle = std::thread::Builder::new()
                .name("rk-alloc-rearm-test".into())
                .spawn(|| {
                    let cap = std::hint::black_box(64usize);
                    let mut buf = Vec::<u8>::with_capacity(cap);
                    buf.push(std::hint::black_box(1u8));
                    let _ = std::hint::black_box(buf[0]);
                })
                .expect("spawn mimalloc rearm test thread");
            handle.join().expect("join mimalloc rearm test thread");
        }
    }
}
