use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub type NodeId = i32;
pub type PartitionId = i32;
pub type Offset = i64;
pub type LeaderEpoch = i32;
pub type ProducerId = i64;
pub type ProducerEpoch = i16;
pub type TimestampMs = i64;
pub type TopicId = Uuid;

pub const NO_PRODUCER_ID: ProducerId = -1;
pub const NO_PRODUCER_EPOCH: ProducerEpoch = -1;
pub const NO_SEQUENCE: i32 = -1;
pub const NO_LEADER: NodeId = -1;
pub const NO_EPOCH: LeaderEpoch = -1;

pub const INTERNAL_CONSUMER_OFFSETS_TOPIC: &str = "__consumer_offsets";
pub const INTERNAL_TRANSACTION_STATE_TOPIC: &str = "__transaction_state";
pub const INTERNAL_CLUSTER_METADATA_TOPIC: &str = "__cluster_metadata";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TopicPartition {
    pub topic: String,
    pub partition: PartitionId,
}

impl TopicPartition {
    pub fn new(topic: impl Into<String>, partition: PartitionId) -> Self {
        Self {
            topic: topic.into(),
            partition,
        }
    }
}

impl fmt::Display for TopicPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.topic, self.partition)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IsolationLevel {
    ReadUncommitted = 0,
    ReadCommitted = 1,
}

impl IsolationLevel {
    /// Parses a Kafka wire `isolation_level` byte (`0` = ReadUncommitted, `1` = ReadCommitted).
    pub const fn try_from_i8(v: i8) -> Option<Self> {
        match v {
            0 => Some(Self::ReadUncommitted),
            1 => Some(Self::ReadCommitted),
            _ => None,
        }
    }
}

impl TryFrom<i8> for IsolationLevel {
    type Error = i8;

    fn try_from(v: i8) -> Result<Self, Self::Error> {
        Self::try_from_i8(v).ok_or(v)
    }
}

impl From<IsolationLevel> for i8 {
    fn from(level: IsolationLevel) -> Self {
        level as i8
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Acks {
    None,
    Leader,
    All,
}

impl Acks {
    pub const fn from_i16(v: i16) -> Option<Self> {
        match v {
            0 => Some(Self::None),
            1 => Some(Self::Leader),
            -1 => Some(Self::All),
            _ => None,
        }
    }

    pub const fn to_i16(self) -> i16 {
        match self {
            Self::None => 0,
            Self::Leader => 1,
            Self::All => -1,
        }
    }
}

impl TryFrom<i16> for Acks {
    type Error = i16;

    fn try_from(v: i16) -> Result<Self, Self::Error> {
        Self::from_i16(v).ok_or(v)
    }
}

impl From<Acks> for i16 {
    fn from(acks: Acks) -> Self {
        acks.to_i16()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_partition_display_and_ordering() {
        let a = TopicPartition::new("orders", 0);
        let b = TopicPartition::new("orders", 1);
        assert_eq!(a.to_string(), "orders-0");
        assert!(a < b);
    }

    #[test]
    fn acks_and_isolation_round_trip() {
        for (raw, expected) in [(0, Acks::None), (1, Acks::Leader), (-1, Acks::All)] {
            let parsed = Acks::from_i16(raw).expect("valid acks");
            assert_eq!(parsed, expected);
            assert_eq!(parsed.to_i16(), raw);
            assert_eq!(Acks::try_from(raw), Ok(expected));
            assert_eq!(i16::from(expected), raw);
        }
        assert!(Acks::from_i16(2).is_none());
        assert_eq!(Acks::try_from(2), Err(2));

        assert_eq!(
            IsolationLevel::try_from_i8(0),
            Some(IsolationLevel::ReadUncommitted)
        );
        assert_eq!(
            IsolationLevel::try_from_i8(1),
            Some(IsolationLevel::ReadCommitted)
        );
        assert_eq!(IsolationLevel::try_from_i8(99), None);
        assert_eq!(
            IsolationLevel::try_from(1),
            Ok(IsolationLevel::ReadCommitted)
        );
        assert_eq!(IsolationLevel::try_from(99), Err(99));
        assert_eq!(i8::from(IsolationLevel::ReadCommitted), 1);
    }
}
