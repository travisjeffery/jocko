use kafka_protocol::error::ResponseError;
use thiserror::Error;

/// Storage engine error types with direct mapping to Apache Kafka protocol errors.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("offset {requested} out of range [{earliest}, {latest}]")]
    OffsetOutOfRange {
        requested: i64,
        earliest: i64,
        latest: i64,
    },

    #[error("corrupt record batch: {0}")]
    CorruptMessage(String),

    #[error("message batch size {size} exceeds max.message.bytes ({max})")]
    MessageTooLarge { size: usize, max: usize },

    #[error("out of order sequence number: expected {expected}, got {actual}")]
    OutOfOrderSequenceNumber { expected: i32, actual: i32 },

    #[error("duplicate sequence number at base_offset {base_offset}")]
    DuplicateSequenceNumber {
        base_offset: i64,
        last_offset: i64,
        timestamp: i64,
    },

    #[error("invalid producer epoch: current {current}, received {received}")]
    InvalidProducerEpoch { current: i16, received: i16 },

    #[error("invalid record batch: {0}")]
    InvalidRecord(String),

    #[error("invalid configuration value for {key}: {reason}")]
    InvalidConfig { key: String, reason: String },

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl StorageError {
    pub fn to_kafka_error(&self) -> ResponseError {
        match self {
            StorageError::OffsetOutOfRange { .. } => ResponseError::OffsetOutOfRange,
            StorageError::CorruptMessage(_) => ResponseError::CorruptMessage,
            StorageError::MessageTooLarge { .. } => ResponseError::MessageTooLarge,
            StorageError::OutOfOrderSequenceNumber { .. } => {
                ResponseError::OutOfOrderSequenceNumber
            }
            StorageError::DuplicateSequenceNumber { .. } => ResponseError::DuplicateSequenceNumber,
            StorageError::InvalidProducerEpoch { .. } => ResponseError::InvalidProducerEpoch,
            StorageError::InvalidRecord(_) => ResponseError::InvalidRecord,
            StorageError::InvalidConfig { .. } => ResponseError::InvalidConfig,
            StorageError::Io(_) => ResponseError::KafkaStorageError,
        }
    }
}

pub type Result<T> = std::result::Result<T, StorageError>;
