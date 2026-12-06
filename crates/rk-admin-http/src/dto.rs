use std::collections::BTreeMap;

use rk_broker::MetricsSnapshot;
use rk_metadata::BrokerInfo;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize)]
pub struct OverviewResponse {
    pub version: String,
    pub mode: String,
    pub flush_policy: String,
    pub listen_addr: String,
    pub cluster_addr: String,
    pub http_addr: String,
    pub cluster_id: String,
    pub node_id: i32,
    pub controller_id: i32,
    pub topic_count: usize,
    pub partition_count: usize,
    pub under_replicated_partitions: usize,
    pub total_messages: i64,
    pub total_storage_bytes: u64,
    pub active_txns_count: usize,
    pub share_groups_count: usize,
    pub brokers: Vec<BrokerInfo>,
    pub metrics: MetricsSnapshot,
}

#[derive(Debug, Serialize)]
pub struct PartitionSummary {
    pub partition_id: i32,
    pub leader: i32,
    pub leader_epoch: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub elr: Vec<i32>,
    pub log_start_offset: i64,
    pub log_end_offset: i64,
    pub high_watermark: i64,
    pub size_bytes: u64,
    pub segment_count: usize,
}

#[derive(Debug, Serialize)]
pub struct TopicSummary {
    pub name: String,
    pub topic_id: String,
    pub is_internal: bool,
    pub replication_factor: usize,
    pub total_messages: i64,
    pub size_bytes: u64,
    pub configs: BTreeMap<String, String>,
    pub partitions: Vec<PartitionSummary>,
}

#[derive(Debug, Deserialize)]
pub struct CreateTopicBody {
    pub name: String,
    #[serde(default = "default_one")]
    pub num_partitions: i32,
    #[serde(default)]
    pub replication_factor: Option<i16>,
    #[serde(default)]
    pub configs: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
pub struct ScalePartitionsBody {
    pub new_total_count: i32,
}

fn default_one() -> i32 {
    1
}

#[derive(Debug, Serialize)]
pub struct GroupMemberSummary {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    pub instance_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct GroupOffsetSummary {
    pub topic: String,
    pub partition: i32,
    pub committed_offset: i64,
    pub log_end_offset: i64,
    pub lag: i64,
}

#[derive(Debug, Serialize)]
pub struct GroupSummary {
    pub group_id: String,
    pub protocol_type: String,
    pub state: String,
    pub group_type: String,
    pub member_count: usize,
    pub total_lag: i64,
    pub members: Vec<GroupMemberSummary>,
    pub offsets: Vec<GroupOffsetSummary>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MessageHeaderDto {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct PreviewMessage {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<String>,
    pub value: Option<String>,
    pub headers: Vec<MessageHeaderDto>,
    pub size_bytes: usize,
}

#[derive(Debug, Deserialize)]
pub struct MessagesQuery {
    pub partition: Option<i32>,
    pub offset: Option<i64>,
    pub limit: Option<usize>,
    pub search: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ProduceMessageBody {
    pub partition: Option<i32>,
    pub key: Option<String>,
    pub value: Option<String>,
    #[serde(default)]
    pub headers: Vec<MessageHeaderDto>,
}

#[derive(Debug, Serialize)]
pub struct TxnSummary {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub state: String,
    pub partitions_count: usize,
    pub txn_timeout_ms: i32,
    pub last_update_ms: i64,
}

#[derive(Debug, Serialize)]
pub struct ShareGroupSummary {
    pub group_id: String,
    pub state: String,
    pub member_count: usize,
    pub group_epoch: i32,
}

#[derive(Debug, Serialize)]
pub struct TransactionsResponse {
    pub transactions: Vec<TxnSummary>,
    pub share_groups: Vec<ShareGroupSummary>,
}
