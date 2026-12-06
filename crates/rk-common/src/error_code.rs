//! Complete Apache Kafka wire protocol error codes (aligned with Kafka 3.9–4.4).

use std::fmt;

use serde::{Deserialize, Serialize};

macro_rules! define_error_codes {
    (
        $(#[$meta:meta])*
        pub enum $name:ident {
            $($variant:ident = $code:expr),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[repr(i16)]
        pub enum $name {
            $($variant = $code,)*
        }

        impl $name {
            /// Returns the signed 16-bit Kafka protocol error code.
            pub const fn code(self) -> i16 {
                self as i16
            }

            /// Maps a raw wire error code to [`ErrorCode`], defaulting unknown codes to
            /// [`ErrorCode::UnknownServerError`].
            pub const fn from_code(code: i16) -> Self {
                match code {
                    $($code => Self::$variant,)*
                    _ => Self::UnknownServerError,
                }
            }
        }
    };
}

define_error_codes! {
    /// Complete Apache Kafka wire protocol error codes (aligned with Kafka 3.9–4.4).
    pub enum ErrorCode {
        UnknownServerError = -1,
        None = 0,
        OffsetOutOfRange = 1,
        CorruptMessage = 2,
        UnknownTopicOrPartition = 3,
        InvalidFetchSize = 4,
        LeaderNotAvailable = 5,
        NotLeaderOrFollower = 6,
        RequestTimedOut = 7,
        BrokerNotAvailable = 8,
        ReplicaNotAvailable = 9,
        MessageTooLarge = 10,
        StaleControllerEpoch = 11,
        OffsetMetadataTooLarge = 12,
        NetworkException = 13,
        CoordinatorLoadInProgress = 14,
        CoordinatorNotAvailable = 15,
        NotCoordinator = 16,
        InvalidTopicException = 17,
        RecordListTooLarge = 18,
        NotEnoughReplicas = 19,
        NotEnoughReplicasAfterAppend = 20,
        InvalidRequiredAcks = 21,
        IllegalGeneration = 22,
        InconsistentGroupProtocol = 23,
        InvalidGroupId = 24,
        UnknownMemberId = 25,
        InvalidSessionTimeout = 26,
        RebalanceInProgress = 27,
        InvalidCommitOffsetSize = 28,
        TopicAuthorizationFailed = 29,
        GroupAuthorizationFailed = 30,
        ClusterAuthorizationFailed = 31,
        InvalidTimestamp = 32,
        UnsupportedSaslMechanism = 33,
        IllegalSaslState = 34,
        UnsupportedVersion = 35,
        TopicAlreadyExists = 36,
        InvalidPartitions = 37,
        InvalidReplicationFactor = 38,
        InvalidReplicaAssignment = 39,
        InvalidConfig = 40,
        NotController = 41,
        InvalidRequest = 42,
        UnsupportedForMessageFormat = 43,
        PolicyViolation = 44,
        OutOfOrderSequenceNumber = 45,
        DuplicateSequenceNumber = 46,
        InvalidProducerEpoch = 47,
        InvalidTxnState = 48,
        InvalidProducerIdMapping = 49,
        InvalidTransactionTimeout = 50,
        ConcurrentTransactions = 51,
        TransactionCoordinatorFenced = 52,
        TransactionalIdAuthorizationFailed = 53,
        SecurityDisabled = 54,
        OperationNotAttempted = 55,
        KafkaStorageError = 56,
        LogDirNotFound = 57,
        SaslAuthenticationFailed = 58,
        UnknownProducerId = 59,
        ReassignmentInProgress = 60,
        DelegationTokenAuthDisabled = 61,
        DelegationTokenNotFound = 62,
        DelegationTokenOwnerMismatch = 63,
        DelegationTokenRequestNotAllowed = 64,
        DelegationTokenAuthorizationFailed = 65,
        DelegationTokenExpired = 66,
        InvalidPrincipalType = 67,
        NonEmptyGroup = 68,
        GroupIdNotFound = 69,
        FetchSessionIdNotFound = 70,
        InvalidFetchSessionEpoch = 71,
        ListenerNotFound = 72,
        TopicDeletionDisabled = 73,
        FencedLeaderEpoch = 74,
        UnknownLeaderEpoch = 75,
        UnsupportedCompressionType = 76,
        StaleBrokerEpoch = 77,
        OffsetNotAvailable = 78,
        MemberIdRequired = 79,
        PreferredLeaderNotAvailable = 80,
        GroupMaxSizeReached = 81,
        FencedInstanceId = 82,
        EligibleLeadersNotAvailable = 83,
        ElectionNotNeeded = 84,
        NoReassignmentInProgress = 85,
        GroupSubscribedToTopic = 86,
        InvalidRecord = 87,
        UnstableOffsetCommit = 88,
        ThrottlingQuotaExceeded = 89,
        ProducerFenced = 90,
        ResourceNotFound = 91,
        DuplicateResource = 92,
        UnacceptableCredential = 93,
        InconsistentVoterSet = 94,
        InvalidUpdateVersion = 95,
        FeatureUpdateFailed = 96,
        PrincipalDeserializationFailure = 97,
        SnapshotNotFound = 98,
        PositionOutOfRange = 99,
        UnknownTopicId = 100,
        DuplicateBrokerRegistration = 101,
        BrokerIdNotRegistered = 102,
        InconsistentTopicId = 103,
        InconsistentClusterId = 104,
        TransactionalIdNotFound = 105,
        FetchSessionTopicIdError = 106,
        IneligibleReplica = 107,
        NewLeaderElected = 108,
        OffsetMovedToTieredStorage = 109,
        FencedMemberEpoch = 110,
        UnreleasedInstanceId = 111,
        UnsupportedAssignor = 112,
        StaleMemberEpoch = 113,
        MismatchedEndpointType = 114,
        UnsupportedEndpointType = 115,
        UnknownControllerId = 116,
        UnknownSubscriptionId = 117,
        TelemetryTooLarge = 118,
        InvalidRegistration = 119,
        TransactionAbortable = 120,
        InvalidRecordState = 121,
        ShareSessionNotFound = 122,
        InvalidShareSessionEpoch = 123,
        FencedStateEpoch = 124,
        InvalidVoterKey = 125,
        DuplicateVoter = 126,
        VoterNotFound = 127,
        InvalidRegularExpression = 128,
        RebootstrapRequired = 129,
        StreamsInvalidTopology = 130,
        StreamsInvalidTopologyEpoch = 131,
        StreamsTopologyFenced = 132,
        ShareSessionLimitReached = 133,
        GroupDeletionFailed = 134,
        StreamsTopologyDescriptionUpdateFailed = 135,
        ControllerIdNotRegistered = 136,
    }
}

impl ErrorCode {
    /// Returns `true` if Kafka clients may safely retry the operation on this error.
    pub const fn is_retriable(self) -> bool {
        matches!(
            self,
            Self::CorruptMessage
                | Self::UnknownTopicOrPartition
                | Self::LeaderNotAvailable
                | Self::NotLeaderOrFollower
                | Self::RequestTimedOut
                | Self::ReplicaNotAvailable
                | Self::NetworkException
                | Self::CoordinatorLoadInProgress
                | Self::CoordinatorNotAvailable
                | Self::NotCoordinator
                | Self::NotEnoughReplicas
                | Self::NotEnoughReplicasAfterAppend
                | Self::NotController
                | Self::ConcurrentTransactions
                | Self::KafkaStorageError
                | Self::FetchSessionIdNotFound
                | Self::InvalidFetchSessionEpoch
                | Self::ListenerNotFound
                | Self::FencedLeaderEpoch
                | Self::UnknownLeaderEpoch
                | Self::OffsetNotAvailable
                | Self::PreferredLeaderNotAvailable
                | Self::EligibleLeadersNotAvailable
                | Self::ElectionNotNeeded
                | Self::UnstableOffsetCommit
                | Self::ThrottlingQuotaExceeded
                | Self::UnknownTopicId
                | Self::InconsistentTopicId
                | Self::FetchSessionTopicIdError
                | Self::ShareSessionNotFound
                | Self::InvalidShareSessionEpoch
                | Self::RebootstrapRequired
                | Self::ShareSessionLimitReached
        )
    }
}

impl From<i16> for ErrorCode {
    fn from(code: i16) -> Self {
        Self::from_code(code)
    }
}

impl From<ErrorCode> for i16 {
    fn from(err: ErrorCode) -> Self {
        err.code()
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}({})", self.code())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_codes_round_trip() {
        assert_eq!(ErrorCode::from_code(-1), ErrorCode::UnknownServerError);
        assert_eq!(ErrorCode::from_code(-999), ErrorCode::UnknownServerError);
        assert_eq!(ErrorCode::from_code(999), ErrorCode::UnknownServerError);
        for code in 0..=136 {
            let err = ErrorCode::from_code(code);
            assert_eq!(err.code(), code);
            assert_eq!(ErrorCode::from(code), err);
            assert_eq!(i16::from(err), code);
            assert!(!err.to_string().is_empty());
        }
    }

    #[test]
    fn retriable_classification() {
        assert!(ErrorCode::NotLeaderOrFollower.is_retriable());
        assert!(ErrorCode::RequestTimedOut.is_retriable());
        assert!(ErrorCode::NotEnoughReplicas.is_retriable());
        assert!(!ErrorCode::None.is_retriable());
        assert!(!ErrorCode::TopicAuthorizationFailed.is_retriable());
        assert!(!ErrorCode::MessageTooLarge.is_retriable());
    }
}
