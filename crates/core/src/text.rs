//! Every user-facing text of the core. Cyrillic string literals are allowed in this
//! file only (the `text_location` test enforces it); a phrase with placeholders is a
//! function that does the formatting.

use std::fmt::Display;
use std::path::Path;

// Error categories: shown as "<category>: <detail>".
pub(crate) const ERR_CONNECT: &str = "Не удалось подключиться к брокеру";
pub(crate) const ERR_AUTH: &str = "Ошибка аутентификации";
pub(crate) const ERR_TIMEOUT: &str = "Превышено время ожидания";
pub(crate) const ERR_NOT_FOUND: &str = "Не найдено";
pub(crate) const ERR_SCHEMA: &str = "Ошибка схемы";
pub(crate) const ERR_CONFIG: &str = "Ошибка настроек";
pub(crate) const ERR_OTHER: &str = "Ошибка";

/// "<category>: <detail>".
pub(crate) fn categorized(category: &str, detail: &str) -> String {
    format!("{category}: {detail}")
}

// Names of the operations that share a deadline.
pub(crate) const OP_METADATA: &str = "метаданные";
pub(crate) const OP_COMMITTED_OFFSETS: &str = "зафиксированные смещения";
pub(crate) const OP_GROUP_LAG: &str = "отставание группы";
pub(crate) const OP_PARTITION_BOUNDS: &str = "границы партиций";
pub(crate) const OP_OFFSETS_FOR_TIME: &str = "поиск смещений по времени";

pub(crate) const METADATA_CLIENT_TAKEN: &str = "клиент метаданных уже передан на уничтожение";

pub(crate) fn deadline_expired(what: &str, secs: u64) -> String {
    format!("{what}: время ожидания {secs} с истекло")
}

pub(crate) fn topic_named(topic: &str) -> String {
    format!("топик {topic}")
}

pub(crate) fn partition_of_topic(partition: impl Display, topic: &str) -> String {
    format!("партиция {partition} топика {topic}")
}

pub(crate) fn no_messages_for(secs: u64) -> String {
    format!("нет сообщений {secs} с")
}

pub(crate) fn last_error_suffix(err: impl Display) -> String {
    format!("; последняя ошибка: {err}")
}

// Settings file.
pub(crate) const SETTINGS_DIR_UNKNOWN: &str = "не удалось определить каталог настроек";
pub(crate) const SETTINGS_PATH_INVALID: &str = "некорректный путь к файлу настроек";
pub(crate) const PROFILE_NAME_EMPTY: &str = "имя профиля не задано";
pub(crate) const PROFILE_BROKERS_EMPTY: &str = "адреса брокеров не заданы";
pub(crate) const PROFILE_SASL_MECHANISM_MISSING: &str = "не выбран механизм SASL";
pub(crate) const PROFILE_USERNAME_MISSING: &str = "не задано имя пользователя";
pub(crate) const PROFILE_PASSWORD_MISSING: &str = "не задан пароль";

pub(crate) fn settings_read_failed(path: &Path, err: impl Display) -> String {
    format!("не удалось прочитать {}: {err}", path.display())
}

pub(crate) fn settings_corrupt(path: &Path, err: impl Display) -> String {
    format!("файл {} повреждён: {err}", path.display())
}

pub(crate) fn settings_serialize_failed(err: impl Display) -> String {
    format!("не удалось сериализовать настройки: {err}")
}

pub(crate) fn settings_write_failed(path: &Path, err: impl Display) -> String {
    format!("не удалось записать {}: {err}", path.display())
}

pub(crate) fn extra_key_forbidden(key: &str) -> String {
    format!("параметр {key} нельзя задавать в дополнительных настройках")
}

// Secret store.
pub(crate) const KEYRING_BAD_ENCODING: &str = "значение в связке ключей не является UTF-8";
pub(crate) const KEYRING_AMBIGUOUS: &str = "найдено несколько подходящих записей";
pub(crate) const KEYRING_PROBE_MISMATCH: &str = "связка ключей не вернула записанное значение";

pub(crate) fn keyring_failed(detail: &str) -> String {
    format!("связка ключей: {detail}")
}

// Decoding and schemas.
pub(crate) const BAD_PROTOBUF_WIRE: &str = "Некорректные данные Protobuf";

pub(crate) fn dir_not_found(dir: &Path) -> String {
    format!("Папка не найдена: {}", dir.display())
}

pub(crate) fn dir_read_failed(err: impl Display) -> String {
    format!("Не удалось прочитать папку: {err}")
}

pub(crate) fn message_type_named(message_type: &str) -> String {
    format!("тип сообщения {message_type}")
}

pub(crate) fn decode_as_failed(type_name: &str, cause: &dyn Display) -> String {
    format!("Не удалось декодировать как {type_name}: {cause}")
}
