pub(crate) mod cluster;
pub(crate) mod config;
pub(crate) mod group;
pub(crate) mod perf;
pub(crate) mod start;
pub(crate) mod topic;

use std::path::Path;

use rk_common::{ErrorCode, RkError, RkResult};
use rk_config::Config;
use rk_protocol::messages::create_topics_request::{CreatableTopic, CreateTopicsRequest};
use rk_protocol::{RequestBody, ResponseBody};

use crate::client::KafkaWireClient;

pub(crate) fn load_config_with_env(path: Option<&Path>) -> RkResult<Config> {
    let mut cfg = match path {
        Some(p) => Config::from_file(p)?,
        None => Config::standalone(),
    };
    cfg.apply_env_overrides()?;
    Ok(cfg)
}

pub(crate) async fn create_single_topic(
    cli: &mut KafkaWireClient,
    name: &str,
    partitions: i32,
    replication_factor: i16,
    ignore_already_exists: bool,
) -> RkResult<String> {
    let ResponseBody::CreateTopics(res) = cli
        .send(
            7,
            &RequestBody::CreateTopics(CreateTopicsRequest {
                topics: vec![CreatableTopic {
                    name: name.to_string(),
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
    let r = res
        .topics
        .first()
        .ok_or_else(|| RkError::Protocol("broker returned empty CreateTopics response".into()))?;
    if r.error_code != ErrorCode::None.code()
        && !(ignore_already_exists && r.error_code == ErrorCode::TopicAlreadyExists.code())
    {
        return Err(RkError::kafka(
            ErrorCode::from_code(r.error_code),
            r.error_message
                .clone()
                .unwrap_or_else(|| "CreateTopics failed".into()),
        ));
    }
    Ok(r.name.clone())
}
