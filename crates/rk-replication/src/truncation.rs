//! KIP-101 epoch-fenced follower log truncation calculation.

use rk_common::{LeaderEpoch, Offset};

/// Computes exact KIP-101 truncation target on a Follower after `OffsetsForLeaderEpoch`.
pub fn compute_follower_truncation(
    local_leo: Offset,
    local_last_epoch: LeaderEpoch,
    leader_response_epoch: LeaderEpoch,
    leader_end_offset: Offset,
) -> Option<Offset> {
    compute_follower_truncation_with_local_epoch_end(
        local_leo,
        local_last_epoch,
        leader_response_epoch,
        leader_end_offset,
        None,
    )
}

/// Full KIP-101 truncation calculation taking the follower's own end offset for
/// `leader_response_epoch` when `leader_response_epoch < local_last_epoch`, ensuring
/// divergent follower epochs are always truncated even when `local_leo <= leader_end_offset`.
pub fn compute_follower_truncation_with_local_epoch_end(
    local_leo: Offset,
    local_last_epoch: LeaderEpoch,
    leader_response_epoch: LeaderEpoch,
    leader_end_offset: Offset,
    local_end_for_resp_epoch: Option<Offset>,
) -> Option<Offset> {
    if leader_response_epoch < 0 || leader_end_offset < 0 {
        return None;
    }
    if leader_response_epoch < local_last_epoch {
        let bound = match local_end_for_resp_epoch {
            Some(local_end) if local_end >= 0 => leader_end_offset.min(local_end),
            _ => leader_end_offset,
        };
        let target = bound.min(local_leo);
        if target < local_leo {
            Some(target)
        } else {
            None
        }
    } else if leader_end_offset < local_leo {
        Some(leader_end_offset)
    } else {
        None
    }
}
