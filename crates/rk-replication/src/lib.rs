//! Pure deterministic data-plane replication state machine: Leader HW/ISR/ELR tracking,
//! KIP-101 epoch-fenced follower truncation, and controlled shutdown leader transfer planning.

mod leader;
mod shutdown;
mod truncation;

pub use leader::{FollowerProgress, IsrChangeDecision, LeaderReplicaState};
pub use shutdown::plan_controlled_shutdown_transfers;
pub use truncation::{
    compute_follower_truncation, compute_follower_truncation_with_local_epoch_end,
};

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rk_metadata::{BrokerInfo, ClusterMetadata, MetadataCommand, PartitionMetadata};
    use uuid::Uuid;

    use super::*;

    fn sample_part() -> PartitionMetadata {
        PartitionMetadata {
            partition_id: 0,
            leader: 1,
            leader_epoch: 2,
            replicas: vec![1, 2, 3],
            isr: vec![1, 2, 3],
            elr: vec![],
            last_known_elr: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
            offline_replicas: vec![],
        }
    }

    #[test]
    fn leader_hw_advances_with_isr_and_shrinks_then_expands() {
        let mut st = LeaderReplicaState::from_metadata(&sample_part(), 0, 1000);
        st.check_min_insync_replicas(2).unwrap();

        // Leader appends 10 records: HW stays 0 until followers fetch
        assert_eq!(st.update_leader_leo(10), 0);

        // Follower 2 catches up to 10 and keeps heartbeating; follower 3 still at 0 -> HW still 0
        let (hw, dec) = st.on_follower_fetch(2, 10, 2000);
        assert_eq!(hw, 0);
        assert!(dec.is_none());
        let (hw_hb, _) = st.on_follower_fetch(2, 10, 25_000);
        assert_eq!(hw_hb, 0);

        // Follower 3 lags past replica_lag_time_max_ms -> shrunk from ISR, HW jumps to 10!
        let shrink = st.check_isr_shrink(35_000, 30_000).unwrap();
        assert_eq!(shrink.new_isr, vec![1, 2]);
        assert_eq!(shrink.new_high_watermark, 10);
        st.check_min_insync_replicas(2).unwrap();

        // Even with no new writes, if follower 2 goes silent past replica_lag_time_max_ms -> ISR shrinks to [1]
        let shrink_idle = st.plan_isr_shrink(60_000, 30_000).unwrap();
        assert_eq!(shrink_idle.new_isr, vec![1]);

        // If leader writes to 20 and follower 2 also lags -> ISR becomes [1] -> min.insync.replicas=2 rejects produce
        assert_eq!(st.update_leader_leo(20), 10);
        let shrink2 = st.check_isr_shrink(70_000, 30_000).unwrap();
        assert_eq!(shrink2.new_isr, vec![1]);
        assert!(st.check_min_insync_replicas(2).is_err());

        // Follower 3 catches up to 20 -> proposes re-joining ISR (committed via apply_committed_isr)
        let (_hw2, expand) = st.on_follower_fetch(3, 20, 71_000);
        let expand_dec = expand.unwrap();
        assert_eq!(expand_dec.new_isr, vec![1, 3]);
        assert_eq!(st.apply_committed_isr(&expand_dec.new_isr), 20);
    }

    #[test]
    fn sync_metadata_updates_epoch_recomputes_hw_and_tracks_low_watermark() {
        let mut part = sample_part();
        let mut st = LeaderReplicaState::from_metadata(&part, 10, 1000);
        st.on_follower_fetch_with_start(2, 10, 5, 2000);
        st.update_leader_log_start_offset(8);
        assert_eq!(st.high_watermark, 0); // follower 3 still at 0
        assert_eq!(st.low_watermark_across_isr(), 0);
        assert_eq!(st.isr_log_start_replicated_count(5), 2);
        assert_eq!(st.replicated_count_at_least(10), 2);

        // Shrink ISR via metadata sync and bump leader_epoch -> HW must advance to 10
        part.leader_epoch = 4;
        part.isr = vec![1, 2];
        st.sync_metadata(&part, 3000);
        assert_eq!(st.leader_epoch, 4);
        assert_eq!(st.high_watermark, 10);
        assert_eq!(st.low_watermark_across_isr(), 5);

        // Untracked ISR member must be conservatively treated as LEO=0 (never overestimates HW)
        let mut desync_part = sample_part();
        desync_part.replicas = vec![1, 2];
        desync_part.isr = vec![1, 2, 99];
        let st_untracked = LeaderReplicaState::from_metadata(&desync_part, 50, 1000);
        assert_eq!(st_untracked.high_watermark, 0);
    }

    #[test]
    fn kip101_truncates_divergent_lower_epoch_and_new_leader_starts_hw_conservatively() {
        assert_eq!(
            compute_follower_truncation_with_local_epoch_end(8, 2, 1, 10, Some(5)),
            Some(5)
        );
        let st = LeaderReplicaState::from_metadata_with_hw(&sample_part(), 100, 80, 1000);
        assert_eq!(st.high_watermark, 80);
    }

    #[test]
    fn kip101_epoch_truncation_and_controlled_shutdown_plan() {
        assert_eq!(compute_follower_truncation(15, 2, 2, 12), Some(12));
        assert_eq!(compute_follower_truncation(12, 2, 2, 12), None);
        assert_eq!(compute_follower_truncation(12, 2, -1, -1), None);

        let mut meta = ClusterMetadata::new("c1");
        for id in 1..=3 {
            meta.apply(MetadataCommand::RegisterBroker(BrokerInfo {
                node_id: id,
                host: "127.0.0.1".into(),
                port: 9090 + id,
                cluster_addr: format!("127.0.0.1:{}", 9190 + id),
                rack: None,
                epoch: 1,
                fenced: false,
                last_heartbeat_ms: 1000,
            }));
        }
        meta.apply(MetadataCommand::CreateTopic {
            name: "events".into(),
            topic_id: Uuid::new_v4(),
            num_partitions: 3,
            replication_factor: 3,
            manual_assignments: None,
            configs: BTreeMap::new(),
            is_internal: false,
        });

        let transfers = plan_controlled_shutdown_transfers(&meta, 1);
        assert_eq!(transfers.len(), 1);
        assert_ne!(transfers[0].1, 1);
    }
}
