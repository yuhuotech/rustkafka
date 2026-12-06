use std::collections::{BTreeMap, VecDeque};

use rk_common::{
    ErrorCode, NO_PRODUCER_ID, Offset, ProducerEpoch, ProducerId, RkError, RkResult, TimestampMs,
};

const MAX_SEQUENCE_WINDOW: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchSeqEntry {
    pub base_sequence: i32,
    pub last_sequence: i32,
    pub first_offset: Offset,
    pub last_offset: Offset,
    pub timestamp: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct ProducerEntry {
    pub producer_epoch: ProducerEpoch,
    pub recent_batches: VecDeque<BatchSeqEntry>,
    pub current_txn_first_offset: Option<Offset>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequenceCheckResult {
    Accept,
    Duplicate { existing_base_offset: Offset },
}

/// Per-partition Idempotent Producer state manager implementing Kafka's exact
/// 5-batch sliding sequence window and Last Stable Offset (LSO) calculation.
#[derive(Debug, Default)]
pub struct ProducerStateManager {
    producers: BTreeMap<ProducerId, ProducerEntry>,
}

impl ProducerStateManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn validate_batch(
        &self,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        base_sequence: i32,
        last_offset_delta: i32,
    ) -> RkResult<SequenceCheckResult> {
        if producer_id == NO_PRODUCER_ID {
            return Ok(SequenceCheckResult::Accept);
        }
        let last_sequence = wrap_add_seq(base_sequence, last_offset_delta);
        let Some(entry) = self.producers.get(&producer_id) else {
            return Ok(SequenceCheckResult::Accept);
        };
        if producer_epoch < entry.producer_epoch {
            return Err(RkError::kafka(
                ErrorCode::InvalidProducerEpoch,
                format!(
                    "stale producer epoch {producer_epoch} < {} for pid {producer_id}",
                    entry.producer_epoch
                ),
            ));
        }
        if producer_epoch > entry.producer_epoch {
            // Epoch bump resets sequence window
            return Ok(SequenceCheckResult::Accept);
        }
        // Check 5-entry deduplication window
        for b in &entry.recent_batches {
            if b.base_sequence == base_sequence && b.last_sequence == last_sequence {
                return Ok(SequenceCheckResult::Duplicate {
                    existing_base_offset: b.first_offset,
                });
            }
        }
        if let Some(last) = entry.recent_batches.back() {
            let expected = wrap_add_seq(last.last_sequence, 1);
            if base_sequence != expected {
                return Err(RkError::kafka(
                    ErrorCode::OutOfOrderSequenceNumber,
                    format!(
                        "out-of-order sequence for pid {producer_id}: got {base_sequence}, expected {expected}"
                    ),
                ));
            }
        }
        Ok(SequenceCheckResult::Accept)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_batch(
        &mut self,
        producer_id: ProducerId,
        producer_epoch: ProducerEpoch,
        base_sequence: i32,
        first_offset: Offset,
        last_offset: Offset,
        timestamp: TimestampMs,
        is_transactional: bool,
    ) {
        if producer_id == NO_PRODUCER_ID {
            return;
        }
        let delta = (last_offset - first_offset) as i32;
        let last_sequence = wrap_add_seq(base_sequence, delta);
        let entry = self.producers.entry(producer_id).or_insert_with(|| ProducerEntry {
            producer_epoch,
            recent_batches: VecDeque::with_capacity(MAX_SEQUENCE_WINDOW),
            current_txn_first_offset: None,
        });
        if producer_epoch > entry.producer_epoch {
            entry.producer_epoch = producer_epoch;
            entry.recent_batches.clear();
            // Do NOT clear `current_txn_first_offset` here: an open transaction from an older
            // epoch must only be closed by an explicit Commit/Abort control marker (`complete_txn`)
            // so uncommitted data can never leak across producer epoch bumps.
        }
        if entry.recent_batches.len() >= MAX_SEQUENCE_WINDOW {
            entry.recent_batches.pop_front();
        }
        entry.recent_batches.push_back(BatchSeqEntry {
            base_sequence,
            last_sequence,
            first_offset,
            last_offset,
            timestamp,
        });
        if is_transactional && entry.current_txn_first_offset.is_none() {
            entry.current_txn_first_offset = Some(first_offset);
        }
    }

    /// Marks an open transaction complete (Commit or Abort) and returns its `first_offset`.
    pub fn complete_txn(&mut self, producer_id: ProducerId) -> Option<Offset> {
        self.producers
            .get_mut(&producer_id)
            .and_then(|e| e.current_txn_first_offset.take())
    }

    /// Marks an open transaction complete AND updates the tracked `producer_epoch` to at least
    /// `marker_epoch` (clearing stale sequence entries when the epoch advances) so any late
    /// in-flight writes from a fenced zombie producer are rejected immediately.
    pub fn complete_txn_with_epoch(
        &mut self,
        producer_id: ProducerId,
        marker_epoch: ProducerEpoch,
    ) -> Option<Offset> {
        let entry = self.producers.entry(producer_id).or_insert_with(|| ProducerEntry {
            producer_epoch: marker_epoch,
            recent_batches: VecDeque::with_capacity(MAX_SEQUENCE_WINDOW),
            current_txn_first_offset: None,
        });
        if marker_epoch > entry.producer_epoch {
            entry.producer_epoch = marker_epoch;
            entry.recent_batches.clear();
        }
        entry.current_txn_first_offset.take()
    }

    /// Computes Last Stable Offset (LSO) = `min(high_watermark, min(ongoing txn first_offsets))`.
    pub fn compute_lso(&self, high_watermark: Offset) -> Offset {
        let mut lso = high_watermark;
        for entry in self.producers.values() {
            if let Some(first) = entry.current_txn_first_offset {
                lso = lso.min(first);
            }
        }
        lso
    }

    pub fn active_producers(&self) -> Vec<(ProducerId, ProducerEpoch, i32, Offset, Option<Offset>)> {
        self.producers
            .iter()
            .map(|(&pid, e)| {
                let (last_seq, last_off) = e
                    .recent_batches
                    .back()
                    .map(|b| (b.last_sequence, b.last_offset))
                    .unwrap_or((-1, -1));
                (
                    pid,
                    e.producer_epoch,
                    last_seq,
                    last_off,
                    e.current_txn_first_offset,
                )
            })
            .collect()
    }
}

fn wrap_add_seq(base: i32, delta: i32) -> i32 {
    let sum = i64::from(base) + i64::from(delta);
    let modulus = i64::from(i32::MAX) + 1;
    (sum.rem_euclid(modulus)) as i32
}
