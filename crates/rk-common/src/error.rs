use thiserror::Error;

use crate::ErrorCode;

pub type RkResult<T> = Result<T, RkError>;

#[derive(Debug, Error)]
pub enum RkError {
    #[error("kafka error {code}: {message}")]
    Kafka { code: ErrorCode, message: String },

    #[error("protocol decode error: {0}")]
    Protocol(String),

    #[error("storage I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("storage corruption: {0}")]
    CorruptData(String),

    #[error("configuration error: {0}")]
    Config(String),

    #[error("consensus error: {0}")]
    Consensus(String),

    #[error("authentication/authorization error: {0}")]
    Security(String),

    #[error("timeout: {0}")]
    Timeout(String),

    #[error("resource exhausted: {0}")]
    ResourceExhausted(String),

    #[error("internal error: {0}")]
    Internal(String),
}

impl RkError {
    pub fn kafka(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::Kafka {
            code,
            message: message.into(),
        }
    }

    pub fn to_error_code(&self) -> ErrorCode {
        match self {
            Self::Kafka { code, .. } => *code,
            Self::Protocol(_) => ErrorCode::InvalidRequest,
            Self::Io(_) => ErrorCode::KafkaStorageError,
            Self::CorruptData(_) => ErrorCode::CorruptMessage,
            Self::Config(_) => ErrorCode::InvalidConfig,
            Self::Consensus(_) => ErrorCode::NotController,
            Self::Security(_) => ErrorCode::SaslAuthenticationFailed,
            Self::Timeout(_) => ErrorCode::RequestTimedOut,
            Self::ResourceExhausted(_) => ErrorCode::ThrottlingQuotaExceeded,
            Self::Internal(_) => ErrorCode::UnknownServerError,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_code_mapping() {
        assert_eq!(
            RkError::kafka(ErrorCode::UnknownTopicOrPartition, "missing").to_error_code(),
            ErrorCode::UnknownTopicOrPartition
        );
        assert_eq!(
            RkError::Protocol("bad".into()).to_error_code(),
            ErrorCode::InvalidRequest
        );
        assert_eq!(
            RkError::Io(std::io::Error::other("disk")).to_error_code(),
            ErrorCode::KafkaStorageError
        );
        assert_eq!(
            RkError::CorruptData("crc".into()).to_error_code(),
            ErrorCode::CorruptMessage
        );
        assert_eq!(
            RkError::Config("bad".into()).to_error_code(),
            ErrorCode::InvalidConfig
        );
        assert_eq!(
            RkError::Consensus("raft".into()).to_error_code(),
            ErrorCode::NotController
        );
        assert_eq!(
            RkError::Security("denied".into()).to_error_code(),
            ErrorCode::SaslAuthenticationFailed
        );
        assert_eq!(
            RkError::Timeout("slow".into()).to_error_code(),
            ErrorCode::RequestTimedOut
        );
        assert_eq!(
            RkError::ResourceExhausted("mem".into()).to_error_code(),
            ErrorCode::ThrottlingQuotaExceeded
        );
        assert_eq!(
            RkError::Internal("oops".into()).to_error_code(),
            ErrorCode::UnknownServerError
        );
    }
}
