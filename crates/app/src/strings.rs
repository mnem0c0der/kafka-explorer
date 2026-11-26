//! User-visible UI strings (Russian). Constants are added by tasks 13-16.

pub const APP_TITLE: &str = "Kafka Explorer";
pub const NOTHING_SELECTED: &str = "Выберите топик или группу слева";
pub const NO_PROFILES: &str = "Профилей нет";

pub const TOPICS: &str = "Топики";
pub const GROUPS: &str = "Группы";
pub const CONNECT: &str = "Подключить";
pub const DISCONNECT: &str = "Отключить";
pub const CANCEL: &str = "Отмена";
pub const REFRESH: &str = "Обновить";
pub const RETRY: &str = "Повторить";
pub const CONNECTING: &str = "Подключение…";
pub const LOADING: &str = "Загрузка…";
pub const EMPTY_LIST: &str = "Пусто";

pub const PASSWORD: &str = "Пароль";
pub const SEARCH_TOPICS: &str = "Поиск по имени";
pub const SHOW_INTERNAL: &str = "Служебные топики";

/// Suffix after a topic's partition count, e.g. "3 парт.".
pub const PARTITIONS_SHORT: &str = "парт.";
/// Suffix after a group's member count, e.g. "2 участ.".
pub const MEMBERS_SHORT: &str = "участ.";

pub const NEW_PROFILE_BUTTON: &str = "+ профиль";
pub const EDIT_PROFILE_BUTTON: &str = "Изменить";
pub const NEW_PROFILE_TITLE: &str = "Новый профиль";
pub const EDIT_PROFILE_TITLE: &str = "Профиль";
pub const FIELD_NAME: &str = "Имя";
pub const FIELD_SERVERS: &str = "Адреса брокеров";
pub const FIELD_SERVERS_HINT: &str = "host:port, через запятую";
pub const FIELD_SECURITY: &str = "Защита";
pub const FIELD_MECHANISM: &str = "Механизм SASL";
pub const FIELD_USERNAME: &str = "Пользователь";
/// Placeholder of the password field while editing a profile.
pub const PASSWORD_KEEP: &str = "не менять";
pub const FIELD_CA_FILE: &str = "Файл сертификата CA";
pub const FIELD_CA_FILE_HINT: &str = "путь к .pem; пусто — системные сертификаты";
pub const FIELD_EXTRA: &str = "Дополнительные параметры librdkafka";
pub const FIELD_EXTRA_HINT: &str = "ключ=значение, по одному в строке";
pub const PASSWORD_NOT_STORED: &str =
    "Связка ключей недоступна: пароль хранится только до закрытия приложения.";
pub const TEST_CONNECTION: &str = "Проверить подключение";
pub const TESTING: &str = "Проверка…";
pub const TEST_OK: &str = "Подключение успешно";
pub const SAVE: &str = "Сохранить";
pub const DELETE_PROFILE: &str = "Удалить профиль";
pub const DELETE_CONFIRM: &str = "Удалить без возврата?";

pub const SECURITY_PLAINTEXT: &str = "Без защиты";
pub const SECURITY_SSL: &str = "SSL";
pub const SECURITY_SASL_PLAINTEXT: &str = "SASL без шифрования";
pub const SECURITY_SASL_SSL: &str = "SASL через SSL";

pub const NAME_TAKEN: &str = "Профиль с таким именем уже есть:";
pub const EXTRA_LINE: &str = "Дополнительные параметры, строка";
pub const EXTRA_EXPECTED: &str = "ожидается ключ=значение";
pub const EXTRA_PASSWORD: &str = "пароль не задаётся в дополнительных параметрах (он попал бы в файл открытым текстом); укажите его в поле «Пароль»";
pub const SETTINGS_READ_ONLY: &str =
    "Изменения не сохранены: файл настроек не удалось прочитать, поэтому он не перезаписывается.";
pub const PASSWORD_SAVE_FAILED: &str = "Пароль не сохранён в связке ключей:";

pub const SCHEMAS: &str = "Схемы Protobuf";
pub const NO_PROTO_DIRS: &str = "Папки не выбраны";
pub const ADD_PROTO_DIR: &str = "Добавить папку";
pub const PICK_PROTO_DIR: &str = "Папка со схемами .proto";
pub const RELOAD_SCHEMAS: &str = "Перечитать схемы";
pub const REMOVE: &str = "×";
/// Followed by the number of message types, e.g. "найдено типов: 2".
pub const TYPES_FOUND: &str = "найдено типов:";
