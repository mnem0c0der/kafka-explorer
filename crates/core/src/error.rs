use std::path::PathBuf;
use std::time::Duration;

use rdkafka::error::{KafkaError, RDKafkaErrorCode};

use crate::text;

/// Таймаут любой операции с Kafka.
pub const OP_TIMEOUT: Duration = Duration::from_secs(10);

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Error {
    Connect {
        detail: String,
    },
    Auth {
        detail: String,
    },
    Timeout {
        detail: String,
    },
    NotFound {
        what: String,
    },
    Schema {
        file: Option<PathBuf>,
        line: Option<u32>,
        detail: String,
    },
    Config {
        detail: String,
    },
    Other {
        detail: String,
    },
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (category, detail) = match self {
            Error::Connect { detail } => (text::ERR_CONNECT, detail),
            Error::Auth { detail } => (text::ERR_AUTH, detail),
            Error::Timeout { detail } => (text::ERR_TIMEOUT, detail),
            Error::NotFound { what } => (text::ERR_NOT_FOUND, what),
            Error::Schema { detail, .. } => (text::ERR_SCHEMA, detail),
            Error::Config { detail } => (text::ERR_CONFIG, detail),
            Error::Other { detail } => (text::ERR_OTHER, detail),
        };
        f.write_str(&text::categorized(category, detail))
    }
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

    #[test]
    fn display_text_is_stable() {
        let d = || "x".to_string();
        let cases = [
            (
                Error::Connect { detail: d() },
                "Не удалось подключиться к брокеру: x",
            ),
            (Error::Auth { detail: d() }, "Ошибка аутентификации: x"),
            (
                Error::Timeout { detail: d() },
                "Превышено время ожидания: x",
            ),
            (Error::NotFound { what: d() }, "Не найдено: x"),
            (
                Error::Schema {
                    file: None,
                    line: Some(3),
                    detail: d(),
                },
                "Ошибка схемы: x",
            ),
            (Error::Config { detail: d() }, "Ошибка настроек: x"),
            (Error::Other { detail: d() }, "Ошибка: x"),
        ];
        for (err, text) in cases {
            assert_eq!(err.to_string(), text);
        }
    }
}
