use std::sync::Arc;
use std::time::Instant;

use rk_admin_http::AdminHttpServer;
use rk_broker::Broker;
use rk_common::RkResult;
use rk_config::{Config, RunMode};

use crate::args::{CliOutput, StartArgs};

pub fn build_start_config(args: &StartArgs) -> RkResult<Config> {
    let mut cfg = if let Some(path) = &args.config {
        Config::from_file(path)?
    } else if args.ephemeral {
        Config::ephemeral()
    } else {
        Config::standalone()
    };
    cfg.apply_env_overrides()?;

    if args.ephemeral {
        cfg.mode = RunMode::Ephemeral;
    } else if args.cluster || !args.join.is_empty() {
        cfg.mode = RunMode::Cluster;
    }
    if let Some(id) = args.node_id {
        cfg.node_id = id;
    }
    if let Some(l) = &args.listen {
        cfg.listen_addr = l.clone();
    }
    if let Some(a) = &args.advertise {
        cfg.advertise_host = a.clone();
    }
    if let Some(c) = &args.cluster_addr {
        cfg.cluster_addr = c.clone();
    }
    if let Some(h) = &args.http_addr {
        cfg.http_addr = h.clone();
    }
    if !args.join.is_empty() {
        cfg.seed_nodes = args.join.clone();
    }
    if !args.data_dir.is_empty() {
        cfg.data_dirs = args.data_dir.clone();
    }
    if let Some(rack) = &args.rack {
        cfg.rack = Some(rack.clone());
    }
    if args.no_web_ui {
        cfg.advanced.enable_web_ui = false;
    }
    cfg.validate()?;
    Ok(cfg)
}

async fn wait_for_shutdown_signal() -> RkResult<()> {
    #[cfg(unix)]
    {
        use rk_common::RkError;
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate())
            .map_err(|e| RkError::Internal(format!("install SIGTERM handler: {e}")))?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => { res?; }
            _ = sigterm.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
        Ok(())
    }
}

pub(crate) async fn run_start(args: StartArgs) -> RkResult<CliOutput> {
    let t0 = Instant::now();
    let cfg = build_start_config(&args)?;
    let http_addr = cfg.http_addr.clone();
    let mode = cfg.mode;
    let broker = Broker::start(cfg).await?;
    let http = match AdminHttpServer::start(&http_addr, Arc::clone(broker.inner())).await {
        Ok(srv) => srv,
        Err(err) => {
            let _ = broker.shutdown().await;
            return Err(err);
        }
    };
    let boot_ms = t0.elapsed().as_millis();

    println!("============================================================");
    println!(
        "  RustKafka v{} ready in {}ms ({:?})",
        env!("CARGO_PKG_VERSION"),
        boot_ms,
        mode
    );
    println!("  Kafka Protocol : {}", broker.kafka_addr());
    println!("  Cluster Raft   : {}", broker.cluster_addr());
    println!(
        "  Web UI/Metrics : http://{}/  (Prometheus: /metrics)",
        http.addr()
    );
    println!("============================================================");

    wait_for_shutdown_signal().await?;
    println!("\nShutting down gracefully (Controlled Shutdown)...");
    http.shutdown_async().await;
    broker.shutdown().await?;
    Ok(CliOutput::Silent)
}
