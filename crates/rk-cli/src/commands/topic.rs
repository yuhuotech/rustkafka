use rk_common::{ErrorCode, RkError, RkResult};
use rk_protocol::messages::delete_topics_request::{DeleteTopicState, DeleteTopicsRequest};
use rk_protocol::messages::metadata_request::{MetadataRequest, MetadataRequestTopic};
use rk_protocol::{RequestBody, ResponseBody};

use crate::args::TopicCmd;
use crate::client::{ClientConnConfig, KafkaWireClient};

use super::create_single_topic;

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
            let mut names: Vec<String> = meta.topics.into_iter().filter_map(|t| t.name).collect();
            names.sort();
            Ok(names.join("\n"))
        }
        TopicCmd::Create {
            name,
            partitions,
            replication_factor,
        } => {
            let created =
                create_single_topic(&mut cli, &name, partitions, replication_factor, false).await?;
            Ok(format!(
                "Created topic '{created}' (partitions={partitions}, rf={replication_factor})"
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
