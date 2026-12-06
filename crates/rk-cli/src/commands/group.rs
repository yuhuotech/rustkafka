use rk_common::{ErrorCode, RkError, RkResult};
use rk_protocol::messages::delete_groups_request::DeleteGroupsRequest;
use rk_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use rk_protocol::messages::list_groups_request::ListGroupsRequest;
use rk_protocol::{RequestBody, ResponseBody};

use crate::args::GroupCmd;
use crate::client::{ClientConnConfig, KafkaWireClient};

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
                .map(|g| {
                    format!(
                        "{}\t{}\t{}\t{}",
                        g.group_id, g.group_type, g.group_state, g.protocol_type
                    )
                })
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
                return Err(RkError::Protocol(
                    "unexpected DescribeGroups response".into(),
                ));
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
                return Err(RkError::kafka(ErrorCode::from_code(r.error_code), group_id));
            }
            Ok(format!("Deleted group '{group_id}'"))
        }
    }
}
