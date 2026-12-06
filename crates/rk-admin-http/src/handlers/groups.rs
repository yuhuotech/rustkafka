use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use rk_broker::BrokerInner;

use crate::dto::{
    GroupMemberSummary, GroupOffsetSummary, GroupSummary, ShareGroupSummary, TransactionsResponse,
    TxnSummary,
};

pub(crate) async fn api_list_groups(
    State(broker): State<Arc<BrokerInner>>,
) -> Json<Vec<GroupSummary>> {
    let gc = broker.group_coordinator.read();
    let list = gc
        .list_groups()
        .into_iter()
        .map(|(group_id, protocol_type, state, group_type)| {
            let mut members = Vec::new();
            let mut offsets = Vec::new();
            let mut total_lag = 0i64;

            if group_type == "consumer" {
                if let Some(g) = gc.describe_kip848_group(&group_id) {
                    for m in g.members.values() {
                        members.push(GroupMemberSummary {
                            member_id: m.member_id.clone(),
                            client_id: m.client_id.clone(),
                            client_host: m.client_host.clone(),
                            instance_id: m.instance_id.clone(),
                        });
                    }
                }
            } else if let Some(g) = gc.describe_classic_group(&group_id) {
                for m in g.members.values() {
                    members.push(GroupMemberSummary {
                        member_id: m.member_id.clone(),
                        client_id: m.client_id.clone(),
                        client_host: m.client_host.clone(),
                        instance_id: m.group_instance_id.clone(),
                    });
                }
            }

            for (tp, co) in gc.fetch_offsets(&group_id, None) {
                let leo = broker
                    .storage
                    .get_partition(&tp)
                    .map(|l| l.read().log_end_offset())
                    .unwrap_or(co.offset);
                let lag = (leo - co.offset).max(0);
                total_lag += lag;
                offsets.push(GroupOffsetSummary {
                    topic: tp.topic,
                    partition: tp.partition,
                    committed_offset: co.offset,
                    log_end_offset: leo,
                    lag,
                });
            }

            GroupSummary {
                group_id,
                protocol_type,
                state,
                group_type,
                member_count: members.len(),
                total_lag,
                members,
                offsets,
            }
        })
        .collect();
    Json(list)
}

pub(crate) async fn api_list_transactions(
    State(broker): State<Arc<BrokerInner>>,
) -> Json<TransactionsResponse> {
    let transactions = broker
        .txn_coordinator
        .read()
        .list()
        .into_iter()
        .map(|t| TxnSummary {
            transactional_id: t.transactional_id.clone(),
            producer_id: t.producer_id,
            producer_epoch: t.producer_epoch,
            state: t.state.as_kafka_str().to_string(),
            partitions_count: t.partitions.len(),
            txn_timeout_ms: t.txn_timeout_ms,
            last_update_ms: t.last_update_ms,
        })
        .collect();

    let sc = broker.share_coordinator.read();
    let share_groups = sc
        .list_group_ids()
        .into_iter()
        .filter_map(|gid| {
            sc.describe_group(&gid).map(|g| ShareGroupSummary {
                group_id: gid,
                state: g.state_str().to_string(),
                member_count: g.members.len(),
                group_epoch: g.group_epoch,
            })
        })
        .collect();

    Json(TransactionsResponse {
        transactions,
        share_groups,
    })
}
