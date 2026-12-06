pub mod client;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use clap::{Args, Parser, Subcommand};
use rk_admin_http::AdminHttpServer;
use rk_broker::Broker;
use rk_common::{ErrorCode, RkError, RkResult};
use rk_config::{CheckStatus, Config, HardwareProfile, RunMode};
use rk_protocol::messages::create_topics_request::{CreatableTopic, CreateTopicsRequest};
use rk_protocol::messages::delete_groups_request::DeleteGroupsRequest;
use rk_protocol::messages::delete_topics_request::{DeleteTopicState, DeleteTopicsRequest};
use rk_protocol::messages::describe_cluster_request::DescribeClusterRequest;
use rk_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use rk_protocol::messages::describe_quorum_request::DescribeQuorumRequest;
use rk_protocol::messages::list_groups_request::ListGroupsRequest;
use rk_protocol::messages::metadata_request::{MetadataRequest, MetadataRequestTopic};
use rk_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use rk_protocol::{CompressionType, RecordBatchBuilder, RequestBody, ResponseBody};

use crate::client::{ClientConnConfig, KafkaWireClient};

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

fn redact_config_for_display(cfg: &mut Config) {
    for v in cfg.security.static_users.values_mut() {
        *v = "***".to_string();
    }
    if cfg.security.oauth_shared_secret.is_some() {
        cfg.security.oauth_shared_secret = Some("***".to_string());
    }
    if cfg.security.admin_http_token.is_some() {
        cfg.security.admin_http_token = Some("***".to_string());
    }
    if cfg.security.inter_broker_password.is_some() {
        cfg.security.inter_broker_password = Some("***".to_string());
    }
    if cfg.security.cluster_auth_token.is_some() {
        cfg.security.cluster_auth_token = Some("***".to_string());
    }
    if cfg.tiered_storage.s3_access_key.is_some() {
        cfg.tiered_storage.s3_access_key = Some("***".to_string());
    }
    if cfg.tiered_storage.s3_secret_key.is_some() {
        cfg.tiered_storage.s3_secret_key = Some("***".to_string());
    }
}

pub async fn run_cli(cli: Cli) -> RkResult<String> {
    match cli.command {
        Commands::Start(args) => {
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
            println!("  RustKafka v{} ready in {}ms ({:?})", env!("CARGO_PKG_VERSION"), boot_ms, mode);
            println!("  Kafka Protocol : {}", broker.kafka_addr());
            println!("  Cluster Raft   : {}", broker.cluster_addr());
            println!("  Web UI/Metrics : http://{}/  (Prometheus: /metrics)", http.addr());
            println!("============================================================");

            wait_for_shutdown_signal().await?;
            println!("\nShutting down gracefully (Controlled Shutdown)...");
            http.shutdown_async().await;
            broker.shutdown().await?;
            Ok("stopped".into())
        }
        Commands::Topic {
            bootstrap,
            conn,
            action,
        } => run_topic_cmd_with_config(&bootstrap, &conn, action).await,
        Commands::Group {
            bootstrap,
            conn,
            action,
        } => run_group_cmd_with_config(&bootstrap, &conn, action).await,
        Commands::Cluster {
            bootstrap,
            conn,
            action,
        } => run_cluster_cmd_with_config(&bootstrap, &conn, action).await,
        Commands::Config { config } => {
            let mut cfg = match config {
                Some(p) => Config::from_file(&p)?,
                None => Config::standalone(),
            };
            cfg.apply_env_overrides()?;
            redact_config_for_display(&mut cfg);
            let toml_out = toml::to_string_pretty(&cfg)
                .map_err(|e| RkError::Config(format!("serialize config: {e}")))?;
            Ok(toml_out)
        }
        Commands::Doctor { config } => {
            let mut cfg = match config {
                Some(p) => Config::from_file(&p)?,
                None => Config::standalone(),
            };
            cfg.apply_env_overrides()?;
            let hw = HardwareProfile::detect();
            let checks = cfg.doctor_checks();
            let mut out = format!(
                "RustKafka Doctor (os={}, cores={}, auto_budget={}MB)\n",
                hw.os,
                hw.cpu_cores,
                hw.recommended_memory_budget_bytes() / (1024 * 1024)
            );
            let mut fail_count = 0usize;
            for c in checks {
                let tag = match c.status {
                    CheckStatus::Ok => "[OK]  ",
                    CheckStatus::Warn => "[WARN]",
                    CheckStatus::Fail => {
                        fail_count += 1;
                        "[FAIL]"
                    }
                };
                out.push_str(&format!("{tag} {}: {}\n", c.name, c.detail));
                if let Some(rec) = c.recommendation {
                    out.push_str(&format!("       -> {rec}\n"));
                }
            }
            if fail_count > 0 {
                return Err(RkError::Config(format!(
                    "{out}doctor found {fail_count} failing pre-flight check(s)"
                )));
            }
            Ok(out)
        }
        Commands::Perf(args) => run_perf_benchmark(args).await,
    }
}

pub async fn run_topic_cmd(bootstrap: &str, action: TopicCmd) -> RkResult<String> {
    run_topic_cmd_with_config(bootstrap, &ClientConnConfig::default(), action).await
}

pub async fn run_topic_cmd_with_config(
    bootstrap: &str,
    conn: &ClientConnConfig,
    action: TopicCmd,
) -> RkResult<String> {
    let mut cli = KafkaWireClient::connect_with_config(bootstrap, conn).await?;
    match action {
        TopicCmd::List => {
            let ResponseBody::Metadata(meta) = cli
                .send(
                    12,
                    &RequestBody::Metadata(MetadataRequest {
                        topics: None,
                        ..Default::default()
                    }),
                )
                .await?
            else {
                return Err(RkError::Protocol("unexpected Metadata response".into()));
            };
            let mut names: Vec<String> = meta
                .topics
                .into_iter()
                .filter_map(|t| t.name)
                .collect();
            names.sort();
            Ok(names.join("\n"))
        }
        TopicCmd::Create {
            name,
            partitions,
            replication_factor,
        } => {
            let ResponseBody::CreateTopics(res) = cli
                .send(
                    7,
                    &RequestBody::CreateTopics(CreateTopicsRequest {
                        topics: vec![CreatableTopic {
                            name: name.clone(),
                            num_partitions: partitions,
                            replication_factor,
                            ..Default::default()
                        }],
                        timeout_ms: 5000,
                        ..Default::default()
                    }),
                )
                .await?
            else {
                return Err(RkError::Protocol("unexpected CreateTopics response".into()));
            };
            let r = res.topics.first().ok_or_else(|| {
                RkError::Protocol("broker returned empty CreateTopics response".into())
            })?;
            if r.error_code != 0 {
                return Err(RkError::kafka(
                    ErrorCode::from_code(r.error_code),
                    r.error_message.clone().unwrap_or_default(),
                ));
            }
            Ok(format!(
                "Created topic '{}' (partitions={}, rf={})",
                r.name, partitions, replication_factor
            ))
        }
        TopicCmd::Describe { name } => {
            let ResponseBody::Metadata(meta) = cli
                .send(
                    12,
                    &RequestBody::Metadata(MetadataRequest {
                        topics: Some(vec![MetadataRequestTopic {
                            name: Some(name.clone()),
                            ..Default::default()
                        }]),
                        allow_auto_topic_creation: false,
                        ..Default::default()
                    }),
                )
                .await?
            else {
                return Err(RkError::Protocol("unexpected Metadata response".into()));
            };
            let t = meta
                .topics
                .first()
                .ok_or_else(|| RkError::kafka(ErrorCode::UnknownTopicOrPartition, "not found"))?;
            if t.error_code != 0 {
                return Err(RkError::kafka(ErrorCode::from_code(t.error_code), name));
            }
            let mut out = format!("Topic: {} (id={})\n", name, t.topic_id);
            for p in &t.partitions {
                out.push_str(&format!(
                    "  partition={} leader={} epoch={} replicas={:?} isr={:?}\n",
                    p.partition_index, p.leader_id, p.leader_epoch, p.replica_nodes, p.isr_nodes
                ));
            }
            Ok(out)
        }
        TopicCmd::Delete { name } => {
            let ResponseBody::DeleteTopics(res) = cli
                .send(
                    6,
                    &RequestBody::DeleteTopics(DeleteTopicsRequest {
                        topics: vec![DeleteTopicState {
                            name: Some(name.clone()),
                            ..Default::default()
                        }],
                        timeout_ms: 5000,
                        ..Default::default()
                    }),
                )
                .await?
            else {
                return Err(RkError::Protocol("unexpected DeleteTopics response".into()));
            };
            let r = res.responses.first().ok_or_else(|| {
                RkError::Protocol("broker returned empty DeleteTopics response".into())
            })?;
            if r.error_code != 0 {
                return Err(RkError::kafka(
                    ErrorCode::from_code(r.error_code),
                    r.error_message.clone().unwrap_or_default(),
                ));
            }
            Ok(format!("Deleted topic '{name}'"))
        }
    }
}

pub async fn run_group_cmd(bootstrap: &str, action: GroupCmd) -> RkResult<String> {
    run_group_cmd_with_config(bootstrap, &ClientConnConfig::default(), action).await
}

pub async fn run_group_cmd_with_config(
    bootstrap: &str,
    conn: &ClientConnConfig,
    action: GroupCmd,
) -> RkResult<String> {
    let mut cli = KafkaWireClient::connect_with_config(bootstrap, conn).await?;
    match action {
        GroupCmd::List => {
            let ResponseBody::ListGroups(res) = cli
                .send(5, &RequestBody::ListGroups(ListGroupsRequest::default()))
                .await?
            else {
                return Err(RkError::Protocol("unexpected ListGroups response".into()));
            };
            if res.error_code != 0 {
                return Err(RkError::kafka(
                    ErrorCode::from_code(res.error_code),
                    "ListGroups failed",
                ));
            }
            let lines: Vec<String> = res
                .groups
                .into_iter()
                .map(|g| format!("{}\t{}\t{}\t{}", g.group_id, g.group_type, g.group_state, g.protocol_type))
                .collect();
            Ok(lines.join("\n"))
        }
        GroupCmd::Describe { group_id } => {
            let ResponseBody::DescribeGroups(res) = cli
                .send(
                    5,
                    &RequestBody::DescribeGroups(DescribeGroupsRequest {
                        groups: vec![group_id],
                        ..Default::default()
                    }),
                )
                .await?
            else {
                return Err(RkError::Protocol("unexpected DescribeGroups response".into()));
            };
            let g = res.groups.first().ok_or_else(|| {
                RkError::Protocol("broker returned empty DescribeGroups response".into())
            })?;
            if g.error_code != 0 {
                return Err(RkError::kafka(
                    ErrorCode::from_code(g.error_code),
                    g.error_message
                        .clone()
                        .unwrap_or_else(|| format!("DescribeGroups failed for '{}'", g.group_id)),
                ));
            }
            Ok(format!(
                "Group: {} state={} protocol={} members={}",
                g.group_id,
                g.group_state,
                g.protocol_data,
                g.members.len()
            ))
        }
        GroupCmd::Delete { group_id } => {
            let ResponseBody::DeleteGroups(res) = cli
                .send(
                    2,
                    &RequestBody::DeleteGroups(DeleteGroupsRequest {
                        groups_names: vec![group_id.clone()],
                        ..Default::default()
                    }),
                )
                .await?
            else {
                return Err(RkError::Protocol("unexpected DeleteGroups response".into()));
            };
            let r = res.results.first().ok_or_else(|| {
                RkError::Protocol("broker returned empty DeleteGroups response".into())
            })?;
            if r.error_code != 0 {
                return Err(RkError::kafka(
                    ErrorCode::from_code(r.error_code),
                    group_id,
                ));
            }
            Ok(format!("Deleted group '{group_id}'"))
        }
    }
}

pub async fn run_cluster_cmd(bootstrap: &str, action: ClusterCmd) -> RkResult<String> {
    run_cluster_cmd_with_config(bootstrap, &ClientConnConfig::default(), action).await
}

pub async fn run_cluster_cmd_with_config(
    bootstrap: &str,
    conn: &ClientConnConfig,
    action: ClusterCmd,
) -> RkResult<String> {
    let mut cli = KafkaWireClient::connect_with_config(bootstrap, conn).await?;
    match action {
        ClusterCmd::Info => {
            let ResponseBody::DescribeCluster(res) = cli
                .send(
                    0,
                    &RequestBody::DescribeCluster(DescribeClusterRequest::default()),
                )
                .await?
            else {
                return Err(RkError::Protocol("unexpected DescribeCluster response".into()));
            };
            if res.error_code != 0 {
                return Err(RkError::kafka(
                    ErrorCode::from_code(res.error_code),
                    res.error_message
                        .unwrap_or_else(|| "DescribeCluster failed".into()),
                ));
            }
            let mut out = format!(
                "Cluster: {} (controller_id={})\n",
                res.cluster_id, res.controller_id
            );
            for b in res.brokers {
                out.push_str(&format!(
                    "  broker={} endpoint={}:{} rack={}\n",
                    b.broker_id,
                    b.host,
                    b.port,
                    b.rack.as_deref().unwrap_or("-")
                ));
            }
            Ok(out)
        }
        ClusterCmd::Quorum => {
            let ResponseBody::DescribeQuorum(res) = cli
                .send(
                    1,
                    &RequestBody::DescribeQuorum(DescribeQuorumRequest::default()),
                )
                .await?
            else {
                return Err(RkError::Protocol("unexpected DescribeQuorum response".into()));
            };
            if res.error_code != 0 {
                return Err(RkError::kafka(
                    ErrorCode::from_code(res.error_code),
                    res.error_message
                        .unwrap_or_else(|| "DescribeQuorum failed".into()),
                ));
            }
            let p = res
                .topics
                .first()
                .and_then(|t| t.partitions.first())
                .ok_or_else(|| {
                    RkError::Protocol("broker returned empty DescribeQuorum partitions".into())
                })?;
            if p.error_code != 0 {
                return Err(RkError::kafka(
                    ErrorCode::from_code(p.error_code),
                    p.error_message
                        .clone()
                        .unwrap_or_else(|| "DescribeQuorum partition error".into()),
                ));
            }
            let voters: Vec<i32> = p.current_voters.iter().map(|v| v.replica_id).collect();
            Ok(format!(
                "Controller Quorum: leader={} hw={} voters={:?}",
                p.leader_id, p.high_watermark, voters
            ))
        }
    }
}

pub async fn run_perf_benchmark(args: PerfArgs) -> RkResult<String> {
    if args.records == 0 {
        return Err(RkError::Config("--records must be > 0".into()));
    }
    let codec = CompressionType::from_name(&args.compression)?;
    let mut cli = KafkaWireClient::connect_with_config(&args.bootstrap, &args.conn).await?;

    // Ensure topic exists (ignore TopicAlreadyExists; surface auth or broker errors)
    let create_res = cli
        .send(
            7,
            &RequestBody::CreateTopics(CreateTopicsRequest {
                topics: vec![CreatableTopic {
                    name: args.topic.clone(),
                    num_partitions: 1,
                    replication_factor: 1,
                    ..Default::default()
                }],
                timeout_ms: 5000,
                ..Default::default()
            }),
        )
        .await?;
    if let ResponseBody::CreateTopics(ct) = create_res
        && let Some(t) = ct.topics.first()
        && t.error_code != ErrorCode::None.code()
        && t.error_code != ErrorCode::TopicAlreadyExists.code()
    {
        return Err(RkError::kafka(
            ErrorCode::from_code(t.error_code),
            t.error_message
                .clone()
                .unwrap_or_else(|| "perf CreateTopics failed".into()),
        ));
    }

    let payload = Bytes::from(vec![b'x'; args.record_size]);
    let batch_size = args.batch_size.max(1);
    let mut sent = 0usize;
    let mut latencies_us = Vec::with_capacity(args.records.div_ceil(batch_size));
    let total_start = Instant::now();

    while sent < args.records {
        let count = (args.records - sent).min(batch_size);
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let mut builder = RecordBatchBuilder::new(0, now_ms);
        builder.compression = codec;
        for _ in 0..count {
            builder.push_record(None, Some(payload.clone()));
        }
        let raw = builder.build()?;
        let t0 = Instant::now();
        let ResponseBody::Produce(resp) = cli
            .send(
                9,
                &RequestBody::Produce(ProduceRequest {
                    acks: -1,
                    timeout_ms: 10_000,
                    topic_data: vec![TopicProduceData {
                        name: args.topic.clone(),
                        partition_data: vec![PartitionProduceData {
                            index: 0,
                            records: Some(raw),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await?
        else {
            return Err(RkError::Protocol("unexpected Produce response".into()));
        };
        let pres = resp
            .responses
            .first()
            .and_then(|t| t.partition_responses.first())
            .ok_or_else(|| RkError::Protocol("broker returned empty Produce response".into()))?;
        if pres.error_code != 0 {
            return Err(RkError::kafka(
                ErrorCode::from_code(pres.error_code),
                pres.error_message
                    .clone()
                    .unwrap_or_else(|| "perf produce failed".into()),
            ));
        }
        latencies_us.push(t0.elapsed().as_micros() as u64);
        sent += count;
    }

    let elapsed = total_start.elapsed().as_secs_f64().max(0.0001);
    latencies_us.sort_unstable();
    let p50 = latencies_us[latencies_us.len() / 2] as f64 / 1000.0;
    let p99 = latencies_us[((latencies_us.len() - 1) * 99) / 100] as f64 / 1000.0;
    let msgs_sec = args.records as f64 / elapsed;
    let mb_sec = ((args.records * args.record_size) as f64 / (1024.0 * 1024.0)) / elapsed;

    Ok(format!(
        "Produced {} records ({}B each, batch={}, codec={:?}) in {:.3}s: {:.0} msg/s, {:.2} MB/s, P50={:.2}ms, P99={:.2}ms",
        args.records, args.record_size, batch_size, codec, elapsed, msgs_sec, mb_sec, p50, p99
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cli_topic_cluster_group_doctor_config_and_perf_end_to_end() {
        let broker = Broker::start_ephemeral().await.unwrap();
        let addr = broker.kafka_addr().to_string();

        // Doctor & config commands
        let doc = run_cli(Cli {
            command: Commands::Doctor { config: None },
        })
        .await
        .unwrap();
        assert!(doc.contains("[OK]"));

        let cfg_out = run_cli(Cli {
            command: Commands::Config { config: None },
        })
        .await
        .unwrap();
        assert!(cfg_out.contains("listen_addr"));

        // Topic create -> list -> describe -> delete
        let created = run_topic_cmd(
            &addr,
            TopicCmd::Create {
                name: "cli-demo".into(),
                partitions: 2,
                replication_factor: 1,
            },
        )
        .await
        .unwrap();
        assert!(created.contains("cli-demo"));
        assert!(run_topic_cmd(&addr, TopicCmd::List).await.unwrap().contains("cli-demo"));
        assert!(
            run_topic_cmd(&addr, TopicCmd::Describe { name: "cli-demo".into() })
                .await
                .unwrap()
                .contains("partition=1")
        );

        // Cluster info & quorum
        assert!(run_cluster_cmd(&addr, ClusterCmd::Info).await.unwrap().contains("broker=1"));
        assert!(run_cluster_cmd(&addr, ClusterCmd::Quorum).await.unwrap().contains("leader=1"));

        // Group list
        let _ = run_group_cmd(&addr, GroupCmd::List).await.unwrap();

        // Built-in perf benchmark
        let perf = run_perf_benchmark(PerfArgs {
            bootstrap: addr.clone(),
            conn: ClientConnConfig::default(),
            topic: "cli-demo".into(),
            records: 500,
            record_size: 128,
            batch_size: 50,
            compression: "lz4".into(),
        })
        .await
        .unwrap();
        assert!(perf.contains("Produced 500 records"));

        // --records 0 must return Config error instead of panicking
        assert!(
            run_perf_benchmark(PerfArgs {
                bootstrap: addr.clone(),
                conn: ClientConnConfig::default(),
                topic: "cli-demo".into(),
                records: 0,
                record_size: 128,
                batch_size: 50,
                compression: "none".into(),
            })
            .await
            .is_err()
        );

        assert!(
            run_topic_cmd(&addr, TopicCmd::Delete { name: "cli-demo".into() })
                .await
                .unwrap()
                .contains("Deleted")
        );

        // Exercise build_start_config with cluster/rack/flags
        let start_cfg = build_start_config(&StartArgs {
            config: None,
            ephemeral: false,
            cluster: true,
            node_id: Some(3),
            listen: Some("127.0.0.1:19092".into()),
            advertise: Some("127.0.0.1".into()),
            cluster_addr: Some("127.0.0.1:19093".into()),
            http_addr: Some("127.0.0.1:18080".into()),
            join: vec!["127.0.0.1:9093".into()],
            data_dir: vec![PathBuf::from("./tmp-cli-data")],
            rack: Some("az-1".into()),
            no_web_ui: true,
        })
        .unwrap();
        assert_eq!(start_cfg.mode, RunMode::Cluster);
        assert_eq!(start_cfg.node_id, 3);
        assert!(!start_cfg.advanced.enable_web_ui);

        // Group describe & delete error path
        let gd = run_group_cmd(&addr, GroupCmd::Describe { group_id: "missing".into() })
            .await
            .unwrap();
        assert!(gd.contains("Dead"));
        assert!(
            run_group_cmd(&addr, GroupCmd::Delete { group_id: "missing".into() })
                .await
                .is_err()
        );

        broker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cli_connects_over_tls_with_sasl_plain_and_redacts_config_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert_p = dir.path().join("server.crt");
        let key_p = dir.path().join("server.key");
        std::fs::write(&cert_p, ck.cert.pem()).unwrap();
        std::fs::write(&key_p, ck.key_pair.serialize_pem()).unwrap();

        let mut cfg = Config::ephemeral();
        cfg.security.tls = true;
        cfg.security.cert_path = Some(cert_p.clone());
        cfg.security.key_path = Some(key_p.clone());
        cfg.security.auth = rk_config::AuthMode::Plain;
        cfg.security.static_users.insert("admin".into(), "topsecret".into());
        cfg.security.admin_http_token = Some("tok-secret".into());
        let broker = Broker::start(cfg).await.unwrap();
        let addr = broker.kafka_addr().to_string();

        let conn = ClientConnConfig {
            tls: true,
            ca_cert: Some(cert_p.clone()),
            client_cert: None,
            client_key: None,
            tls_server_name: Some("localhost".into()),
            sasl_mechanism: Some("PLAIN".into()),
            sasl_username: Some("admin".into()),
            sasl_password: Some("topsecret".into()),
        };
        let info = run_cluster_cmd_with_config(&addr, &conn, ClusterCmd::Info)
            .await
            .unwrap();
        assert!(info.contains("broker=1"), "got: {info}");

        // Config command redacts secrets
        let cfg_file = dir.path().join("sec.toml");
        std::fs::write(
            &cfg_file,
            "advertise_host = \"127.0.0.1\"\n[security]\nadmin_http_token = \"plain-secret-val\"\n[security.static_users]\nadmin = \"super-pass\"\n",
        )
        .unwrap();
        let shown = run_cli(Cli {
            command: Commands::Config {
                config: Some(cfg_file),
            },
        })
        .await
        .unwrap();
        assert!(!shown.contains("plain-secret-val"));
        assert!(!shown.contains("super-pass"));
        assert!(shown.contains("***"));

        broker.shutdown().await.unwrap();
    }
}
