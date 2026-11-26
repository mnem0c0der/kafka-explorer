use std::path::PathBuf;
use std::time::Duration;

use rdkafka::error::{KafkaError, RDKafkaErrorCode};

/// Таймаут любой операции с Kafka.
pub const OP_TIMEOUT: Duration = Duration::from_secs(10);

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Error {
    #[error("Не удалось подключиться к брокеру: {detail}")]
    Connect { detail: String },
    #[error("Ошибка аутентификации: {detail}")]
    Auth { detail: String },
    #[error("Превышено время ожидания: {detail}")]
    Timeout { detail: String },
    #[error("Не найдено: {what}")]
    NotFound { what: String },
    #[error("Ошибка схемы: {detail}")]
    Schema {
        file: Option<PathBuf>,
        line: Option<u32>,
        detail: String,
    },
    #[error("Ошибка настроек: {detail}")]
    Config { detail: String },
    #[error("Ошибка: {detail}")]
    Other { detail: String },
}

impl From<KafkaError> for Error {
    fn from(err: KafkaError) -> Self {
        let detail = err.to_string();
        match err.rdkafka_error_code() {
            Some(RDKafkaErrorCode::BrokerTransportFailure | RDKafkaErrorCode::AllBrokersDown) => {
                Error::Connect { detail }
            }
            Some(RDKafkaErrorCode::Authentication | RDKafkaErrorCode::SaslAuthenticationFailed) => {
                Error::Auth { detail }
            }
            Some(RDKafkaErrorCode::OperationTimedOut) => Error::Timeout { detail },
            Some(RDKafkaErrorCode::UnknownTopicOrPartition) => Error::NotFound { what: detail },
            _ => Error::Other { detail },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode as C};

    #[test]
    fn maps_kafka_errors_to_categories() {
        let e = |c| Error::from(KafkaError::MetadataFetch(c));
        assert!(matches!(
            e(C::BrokerTransportFailure),
            Error::Connect { .. }
        ));
        assert!(matches!(e(C::AllBrokersDown), Error::Connect { .. }));
        assert!(matches!(e(C::Authentication), Error::Auth { .. }));
        assert!(matches!(e(C::SaslAuthenticationFailed), Error::Auth { .. }));
        assert!(matches!(e(C::OperationTimedOut), Error::Timeout { .. }));
        assert!(matches!(
            e(C::UnknownTopicOrPartition),
            Error::NotFound { .. }
        ));
        assert!(matches!(e(C::InvalidMessage), Error::Other { .. }));
    }
}
