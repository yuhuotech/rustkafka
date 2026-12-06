//! Unified CLI command router and zero-JVM async Kafka wire client for RustKafka.

mod args;
pub mod client;
mod commands;

use rk_common::RkResult;

pub use args::{Cli, CliOutput, ClusterCmd, Commands, GroupCmd, PerfArgs, StartArgs, TopicCmd};
pub use commands::cluster::{run_cluster_cmd, run_cluster_cmd_with_config};
pub use commands::group::{run_group_cmd, run_group_cmd_with_config};
pub use commands::perf::run_perf_benchmark;
pub use commands::start::build_start_config;
pub use commands::topic::{run_topic_cmd, run_topic_cmd_with_config};

pub async fn run_cli(cli: Cli) -> RkResult<CliOutput> {
    match cli.command {
        Commands::Start(args) => commands::start::run_start(args).await,
        Commands::Topic {
            bootstrap,
            conn,
            action,
        } => Ok(CliOutput::Text(
            run_topic_cmd_with_config(&bootstrap, &conn, action).await?,
        )),
        Commands::Group {
            bootstrap,
            conn,
            action,
        } => Ok(CliOutput::Text(
            run_group_cmd_with_config(&bootstrap, &conn, action).await?,
        )),
        Commands::Cluster {
            bootstrap,
            conn,
            action,
        } => Ok(CliOutput::Text(
            run_cluster_cmd_with_config(&bootstrap, &conn, action).await?,
        )),
        Commands::Config { config } => Ok(CliOutput::Text(commands::config::run_config(
            config.as_deref(),
        )?)),
        Commands::Doctor { config } => Ok(CliOutput::Text(commands::config::run_doctor(
            config.as_deref(),
        )?)),
        Commands::Perf(args) => Ok(CliOutput::Text(run_perf_benchmark(args).await?)),
    }
}
