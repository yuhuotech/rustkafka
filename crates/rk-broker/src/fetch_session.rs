use std::collections::BTreeMap;

use rk_common::{ErrorCode, Offset, PartitionId, TimestampMs, TopicId};
use rk_protocol::messages::fetch_request::{FetchPartition, FetchTopic, ForgottenTopic};
use rk_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use uuid::Uuid;

const MAX_FETCH_SESSIONS: usize = 1_000;
const FETCH_SESSION_IDLE_EVICT_MS: i64 = 120_000;

fn next_positive_i32(v: i32) -> i32 {
    if !(0..i32::MAX).contains(&v) {
        1
    } else {
        v + 1
    }
}

/// Stable topic key supporting both Fetch v7–v12 (name-based) and v13+ (UUID-based).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct FetchTopicKey {
    pub topic_id: TopicId,
    pub topic_name: String,
}

impl FetchTopicKey {
    pub fn from_req(topic_id: TopicId, topic_name: &str) -> Self {
        if !topic_id.is_nil() {
            Self {
                topic_id,
                topic_name: String::new(),
            }
        } else {
            Self {
                topic_id: Uuid::nil(),
                topic_name: topic_name.to_string(),
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct CachedFetchPartition {
    pub fetch_offset: Offset,
    pub current_leader_epoch: i32,
    pub last_fetched_epoch: i32,
    pub log_start_offset: Offset,
    pub partition_max_bytes: i32,
    /// Last metadata returned to the client for incremental delta suppression.
    pub last_hw: Offset,
    pub last_lso: Offset,
    pub last_log_start: Offset,
    pub last_error: i16,
    pub has_returned: bool,
}

#[derive(Debug, Clone)]
struct FetchSession {
    epoch: i32,
    last_used_ms: TimestampMs,
    partitions: BTreeMap<(FetchTopicKey, PartitionId), CachedFetchPartition>,
}

/// Plan returned by `FetchSessionCache::prepare_fetch` telling `handle_fetch` what topics to fetch
/// and what `session_id` to echo back.
#[derive(Debug)]
pub struct FetchSessionPlan {
    pub session_id: i32,
    pub is_incremental: bool,
    pub topics: Vec<FetchTopic>,
}

/// Bounded LRU KIP-227 Incremental Fetch Session Cache.
#[derive(Debug, Default)]
pub struct FetchSessionCache {
    next_session_id: i32,
    sessions: BTreeMap<i32, FetchSession>,
}

impl FetchSessionCache {
    pub fn new() -> Self {
        Self {
            next_session_id: 1,
            sessions: BTreeMap::new(),
        }
    }

    /// Resolves a Fetch request's `(session_id, session_epoch, topics, forgotten_topics_data)`
    /// into the effective list of `FetchTopic`s to read and the response `session_id`.
    pub fn prepare_fetch(
        &mut self,
        session_id: i32,
        session_epoch: i32,
        req_topics: Vec<FetchTopic>,
        forgotten: &[ForgottenTopic],
        now_ms: TimestampMs,
    ) -> Result<FetchSessionPlan, ErrorCode> {
        self.evict_expired(now_ms);

        // Sessionless fetch (or explicit close when session_epoch == -1)
        if session_epoch < 0 {
            if session_id > 0 {
                self.sessions.remove(&session_id);
            }
            return Ok(FetchSessionPlan {
                session_id: 0,
                is_incremental: false,
                topics: req_topics,
            });
        }

        // Full fetch creating (or replacing) a session (session_epoch == 0)
        if session_epoch == 0 {
            if session_id > 0 {
                self.sessions.remove(&session_id);
            }
            if req_topics.is_empty() {
                return Ok(FetchSessionPlan {
                    session_id: 0,
                    is_incremental: false,
                    topics: req_topics,
                });
            }
            if self.sessions.len() >= MAX_FETCH_SESSIONS {
                self.evict_oldest();
            }
            let new_id = self.allocate_id();
            let mut parts = BTreeMap::new();
            for t in &req_topics {
                let tkey = FetchTopicKey::from_req(t.topic_id, &t.topic);
                for p in &t.partitions {
                    parts.insert(
                        (tkey.clone(), p.partition),
                        CachedFetchPartition {
                            fetch_offset: p.fetch_offset,
                            current_leader_epoch: p.current_leader_epoch,
                            last_fetched_epoch: p.last_fetched_epoch,
                            log_start_offset: p.log_start_offset,
                            partition_max_bytes: p.partition_max_bytes,
                            last_hw: -1,
                            last_lso: -1,
                            last_log_start: -1,
                            last_error: 0,
                            has_returned: false,
                        },
                    );
                }
            }
            self.sessions.insert(
                new_id,
                FetchSession {
                    epoch: 1,
                    last_used_ms: now_ms,
                    partitions: parts,
                },
            );
            return Ok(FetchSessionPlan {
                session_id: new_id,
                is_incremental: false,
                topics: req_topics,
            });
        }

        // Incremental fetch (session_epoch > 0)
        if session_id <= 0 {
            return Err(ErrorCode::FetchSessionIdNotFound);
        }
        let Some(sess) = self.sessions.get_mut(&session_id) else {
            return Err(ErrorCode::FetchSessionIdNotFound);
        };
        if sess.epoch != session_epoch {
            return Err(ErrorCode::InvalidFetchSessionEpoch);
        }
        sess.epoch = next_positive_i32(sess.epoch);
        sess.last_used_ms = now_ms;

        // Remove forgotten partitions
        for ft in forgotten {
            let tkey = FetchTopicKey::from_req(ft.topic_id, &ft.topic);
            for &pid in &ft.partitions {
                sess.partitions.remove(&(tkey.clone(), pid));
            }
        }

        // Upsert changed/added partitions
        for t in &req_topics {
            let tkey = FetchTopicKey::from_req(t.topic_id, &t.topic);
            for p in &t.partitions {
                let entry = sess.partitions.entry((tkey.clone(), p.partition));
                entry
                    .and_modify(|c| {
                        c.fetch_offset = p.fetch_offset;
                        c.current_leader_epoch = p.current_leader_epoch;
                        c.last_fetched_epoch = p.last_fetched_epoch;
                        c.log_start_offset = p.log_start_offset;
                        c.partition_max_bytes = p.partition_max_bytes;
                        c.has_returned = false;
                    })
                    .or_insert_with(|| CachedFetchPartition {
                        fetch_offset: p.fetch_offset,
                        current_leader_epoch: p.current_leader_epoch,
                        last_fetched_epoch: p.last_fetched_epoch,
                        log_start_offset: p.log_start_offset,
                        partition_max_bytes: p.partition_max_bytes,
                        last_hw: -1,
                        last_lso: -1,
                        last_log_start: -1,
                        last_error: 0,
                        has_returned: false,
                    });
            }
        }

        // Materialize full session partition list grouped by topic
        let mut by_topic: BTreeMap<FetchTopicKey, Vec<FetchPartition>> = BTreeMap::new();
        for ((tkey, pid), cached) in &sess.partitions {
            by_topic
                .entry(tkey.clone())
                .or_default()
                .push(FetchPartition {
                    partition: *pid,
                    current_leader_epoch: cached.current_leader_epoch,
                    fetch_offset: cached.fetch_offset,
                    last_fetched_epoch: cached.last_fetched_epoch,
                    log_start_offset: cached.log_start_offset,
                    partition_max_bytes: cached.partition_max_bytes,
                    ..Default::default()
                });
        }
        let topics = by_topic
            .into_iter()
            .map(|(tkey, partitions)| FetchTopic {
                topic: tkey.topic_name,
                topic_id: tkey.topic_id,
                partitions,
                ..Default::default()
            })
            .collect();

        Ok(FetchSessionPlan {
            session_id,
            is_incremental: true,
            topics,
        })
    }

    /// Updates session partition baselines and, for incremental fetches, omits partitions
    /// with zero records, zero error, and unchanged HW/LSO/log_start_offset per KIP-227.
    pub fn record_and_filter_responses(
        &mut self,
        session_id: i32,
        is_incremental: bool,
        responses: Vec<FetchableTopicResponse>,
    ) -> Vec<FetchableTopicResponse> {
        if session_id <= 0 {
            return responses;
        }
        let Some(sess) = self.sessions.get_mut(&session_id) else {
            return responses;
        };

        let mut filtered_topics = Vec::with_capacity(responses.len());
        for mut tresp in responses {
            let tkey = FetchTopicKey::from_req(tresp.topic_id, &tresp.topic);
            let mut kept_parts: Vec<PartitionData> = Vec::with_capacity(tresp.partitions.len());
            for pdata in tresp.partitions {
                let has_records = pdata.records.as_ref().is_some_and(|b| !b.is_empty());
                let has_error = pdata.error_code != ErrorCode::None.code();
                let include = if let Some(cached) = sess
                    .partitions
                    .get_mut(&(tkey.clone(), pdata.partition_index))
                {
                    let changed = !cached.has_returned
                        || has_records
                        || has_error
                        || pdata.high_watermark != cached.last_hw
                        || pdata.last_stable_offset != cached.last_lso
                        || pdata.log_start_offset != cached.last_log_start
                        || pdata.error_code != cached.last_error
                        || pdata.diverging_epoch.epoch >= 0;
                    cached.last_hw = pdata.high_watermark;
                    cached.last_lso = pdata.last_stable_offset;
                    cached.last_log_start = pdata.log_start_offset;
                    cached.last_error = pdata.error_code;
                    cached.has_returned = true;
                    !is_incremental || changed
                } else {
                    true
                };
                if include {
                    kept_parts.push(pdata);
                }
            }
            if !is_incremental || !kept_parts.is_empty() {
                tresp.partitions = kept_parts;
                filtered_topics.push(tresp);
            }
        }
        filtered_topics
    }

    pub fn evict_expired(&mut self, now_ms: TimestampMs) -> usize {
        let before = self.sessions.len();
        self.sessions
            .retain(|_, s| now_ms.saturating_sub(s.last_used_ms) <= FETCH_SESSION_IDLE_EVICT_MS);
        before.saturating_sub(self.sessions.len())
    }

    fn evict_oldest(&mut self) {
        if let Some((&oldest_id, _)) = self.sessions.iter().min_by_key(|(_, s)| s.last_used_ms) {
            self.sessions.remove(&oldest_id);
        }
    }

    fn allocate_id(&mut self) -> i32 {
        for _ in 0..=MAX_FETCH_SESSIONS {
            let id = self.next_session_id;
            self.next_session_id = next_positive_i32(self.next_session_id);
            if !self.sessions.contains_key(&id) {
                return id;
            }
        }
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_topic(name: &str, part: i32, offset: i64) -> FetchTopic {
        FetchTopic {
            topic: name.to_string(),
            partitions: vec![FetchPartition {
                partition: part,
                fetch_offset: offset,
                partition_max_bytes: 1024,
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn sessionless_full_incremental_forget_and_delta_suppression() {
        let mut cache = FetchSessionCache::new();
        // Sessionless fetch (-1) never allocates a session
        let p0 = cache
            .prepare_fetch(0, -1, vec![mk_topic("t", 0, 0)], &[], 1000)
            .unwrap();
        assert_eq!(p0.session_id, 0);
        assert!(!p0.is_incremental);

        // Full fetch (epoch=0) opens session with id=1, next expected epoch=1
        let p1 = cache
            .prepare_fetch(
                0,
                0,
                vec![mk_topic("t", 0, 0), mk_topic("t", 1, 0)],
                &[],
                1000,
            )
            .unwrap();
        assert_eq!(p1.session_id, 1);
        assert!(!p1.is_incremental);

        // Record baseline metadata for both partitions
        let base_resp = vec![FetchableTopicResponse {
            topic: "t".into(),
            partitions: vec![
                PartitionData {
                    partition_index: 0,
                    high_watermark: 10,
                    last_stable_offset: 10,
                    log_start_offset: 0,
                    ..Default::default()
                },
                PartitionData {
                    partition_index: 1,
                    high_watermark: 5,
                    last_stable_offset: 5,
                    log_start_offset: 0,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }];
        let out1 = cache.record_and_filter_responses(p1.session_id, false, base_resp.clone());
        assert_eq!(out1[0].partitions.len(), 2);

        // Incremental fetch forgetting partition 1, keeping partition 0 unchanged -> filtered to empty
        let p2 = cache
            .prepare_fetch(
                p1.session_id,
                1,
                vec![],
                &[ForgottenTopic {
                    topic: "t".into(),
                    partitions: vec![1],
                    ..Default::default()
                }],
                2000,
            )
            .unwrap();
        assert!(p2.is_incremental);
        assert_eq!(p2.topics.len(), 1);
        assert_eq!(p2.topics[0].partitions.len(), 1);
        let unchanged = vec![FetchableTopicResponse {
            topic: "t".into(),
            partitions: vec![PartitionData {
                partition_index: 0,
                high_watermark: 10,
                last_stable_offset: 10,
                log_start_offset: 0,
                ..Default::default()
            }],
            ..Default::default()
        }];
        assert!(
            cache
                .record_and_filter_responses(p1.session_id, true, unchanged)
                .is_empty()
        );

        // Wrong epoch rejected; idle eviction removes stale sessions
        assert_eq!(
            cache
                .prepare_fetch(p1.session_id, 99, vec![], &[], 2100)
                .unwrap_err(),
            ErrorCode::InvalidFetchSessionEpoch
        );
        assert_eq!(
            cache.evict_expired(2000 + FETCH_SESSION_IDLE_EVICT_MS + 1),
            1
        );
        assert_eq!(
            cache
                .prepare_fetch(p1.session_id, 2, vec![], &[], 200_000)
                .unwrap_err(),
            ErrorCode::FetchSessionIdNotFound
        );
    }

    #[test]
    fn next_positive_i32_wraps_safely_at_max() {
        assert_eq!(next_positive_i32(i32::MAX), 1);
        assert_eq!(next_positive_i32(-5), 1);
        assert_eq!(next_positive_i32(41), 42);
    }
}
