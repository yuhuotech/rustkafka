use rk_common::{ErrorCode, RkError, RkResult};
use rk_protocol::messages::describe_cluster_request::DescribeClusterRequest;
use rk_protocol::messages::describe_quorum_request::DescribeQuorumRequest;
use rk_protocol::{RequestBody, ResponseBody};

use crate::args::ClusterCmd;
use crate::client::{ClientConnConfig, KafkaWireClient};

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
                return Err(RkError::Protocol(
                    "unexpected DescribeCluster response".into(),
                ));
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
                return Err(RkError::Protocol(
                    "unexpected DescribeQuorum response".into(),
                ));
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
