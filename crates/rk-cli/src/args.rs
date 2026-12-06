use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

use crate::client::ClientConnConfig;

/// Structured output from `run_cli`, distinguishing printable command output from long-running
/// commands (`start`) that manage their own stdout lifecycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliOutput {
    Text(String),
    Silent,
}

impl CliOutput {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Text(s) => s.as_str(),
            Self::Silent => "",
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "rustkafka",
    version,
    about = "RustKafka — High-performance, 100% Kafka-protocol-compatible streaming platform"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Start a RustKafka node (zero-config standalone by default, or --cluster / --ephemeral)
    Start(StartArgs),
    /// Manage Kafka topics over standard Kafka protocol
    Topic {
        #[arg(long, default_value = "127.0.0.1:9092", global = true)]
        bootstrap: String,
        #[command(flatten)]
        conn: ClientConnConfig,
        #[command(subcommand)]
        action: TopicCmd,
    },
    /// Manage Kafka consumer groups (Classic & KIP-848)
    Group {
        #[arg(long, default_value = "127.0.0.1:9092", global = true)]
        bootstrap: String,
        #[command(flatten)]
        conn: ClientConnConfig,
        #[command(subcommand)]
        action: GroupCmd,
    },
    /// Inspect cluster topology and Raft controller quorum
    Cluster {
        #[arg(long, default_value = "127.0.0.1:9092", global = true)]
        bootstrap: String,
        #[command(flatten)]
        conn: ClientConnConfig,
        #[command(subcommand)]
        action: ClusterCmd,
    },
    /// Show resolved configuration (TOML + ENV + auto-tuning)
    Config {
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Run pre-flight environment and configuration diagnostics
    Doctor {
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Built-in high-speed Kafka protocol producer benchmark
    Perf(PerfArgs),
}

#[derive(Debug, Args)]
pub struct StartArgs {
    #[arg(short, long)]
    pub config: Option<PathBuf>,
    #[arg(long)]
    pub ephemeral: bool,
    #[arg(long)]
    pub cluster: bool,
    #[arg(long)]
    pub node_id: Option<i32>,
    #[arg(long)]
    pub listen: Option<String>,
    #[arg(long)]
    pub advertise: Option<String>,
    #[arg(long)]
    pub cluster_addr: Option<String>,
    #[arg(long)]
    pub http_addr: Option<String>,
    #[arg(long)]
    pub join: Vec<String>,
    #[arg(long)]
    pub data_dir: Vec<PathBuf>,
    #[arg(long)]
    pub rack: Option<String>,
    #[arg(long)]
    pub no_web_ui: bool,
}

#[derive(Debug, Subcommand)]
pub enum TopicCmd {
    List,
    Create {
        name: String,
        #[arg(short, long, default_value_t = 1)]
        partitions: i32,
        #[arg(short, long, default_value_t = 1)]
        replication_factor: i16,
    },
    Describe {
        name: String,
    },
    Delete {
        name: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum GroupCmd {
    List,
    Describe { group_id: String },
    Delete { group_id: String },
}

#[derive(Debug, Subcommand)]
pub enum ClusterCmd {
    Info,
    Quorum,
}

#[derive(Debug, Args)]
pub struct PerfArgs {
    #[arg(long, default_value = "127.0.0.1:9092")]
    pub bootstrap: String,
    #[command(flatten)]
    pub conn: ClientConnConfig,
    #[arg(long, default_value = "rustkafka-perf")]
    pub topic: String,
    #[arg(long, default_value_t = 10_000)]
    pub records: usize,
    #[arg(long, default_value_t = 256)]
    pub record_size: usize,
    #[arg(long, default_value_t = 100)]
    pub batch_size: usize,
    #[arg(long, default_value = "none")]
    pub compression: String,
}
