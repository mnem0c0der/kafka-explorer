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
/// A load that was cancelled; the refresh button next to it starts it again.
pub const NOT_LOADED: &str = "Не загружено";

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
pub const PASSWORD_DELETE_FAILED: &str = "Пароль не удалён из связки ключей:";

pub const SCHEMAS: &str = "Схемы Protobuf";
pub const NO_PROTO_DIRS: &str = "Папки не выбраны";
pub const ADD_PROTO_DIR: &str = "Добавить папку";
pub const PICK_PROTO_DIR: &str = "Папка со схемами .proto";
pub const RELOAD_SCHEMAS: &str = "Перечитать схемы";
pub const REMOVE: &str = "×";
/// Followed by the number of message types, e.g. "найдено типов: 2".
pub const TYPES_FOUND: &str = "найдено типов:";
/// After the first schema failure: "и ещё N" more files failed.
pub const AND_MORE: &str = "и ещё";
pub const SCHEMAS_LOADING: &str = "Схемы: загрузка…";
pub const SCHEMAS_LOADING_WAIT: &str =
    "Схемы ещё загружаются: начните чтение, когда загрузка закончится.";

pub const START_BEGINNING: &str = "С начала";
pub const START_LAST_N: &str = "Последние N";
pub const START_OFFSET: &str = "Со смещения";
pub const START_TIMESTAMP: &str = "С момента времени";
pub const LAST_N_HINT: &str = "сколько";
pub const OFFSET_HINT: &str = "смещение";
/// Placeholder of the time field: the format `format::parse_timestamp` reads, local time.
pub const TIMESTAMP_HINT: &str = "ГГГГ-ММ-ДД ЧЧ:ММ[:СС]";
pub const PARTITION: &str = "Партиция";
pub const PARTITION_ALL: &str = "Все";
pub const FILTER_HINT: &str = "Фильтр: подстрока ключа или значения";
pub const FOLLOW: &str = "Следить";
pub const DECODER: &str = "Декодер";
pub const DECODER_AUTO: &str = "Авто";
pub const DECODER_RAW: &str = "Protobuf без схемы";
pub const DECODER_SEARCH: &str = "Поиск типа";
pub const READ: &str = "Читать";
pub const MORE: &str = "Ещё";
pub const STOP: &str = "Стоп";

pub const LAST_N_INVALID: &str = "«Последние N»: нужно целое число больше нуля";
pub const OFFSET_NEEDS_PARTITION: &str = "Чтобы читать со смещения, выберите партицию";
pub const OFFSET_INVALID: &str = "Смещение: нужно целое неотрицательное число";
pub const TIMESTAMP_INVALID: &str =
    "Время: ожидается ГГГГ-ММ-ДД ЧЧ:ММ или ГГГГ-ММ-ДД ЧЧ:ММ:СС (местное время)";
pub const NOT_CONNECTED: &str = "Профиль не подключён";

pub const STATUS_IDLE: &str = "Не читается";
pub const STATUS_RUNNING: &str = "Чтение…";
pub const STATUS_PAGE_END: &str = "Страница прочитана";
pub const STATUS_FOLLOWING: &str = "Слежение за новыми сообщениями";
pub const STATUS_FINISHED: &str = "Прочитано до конца";
pub const STATUS_FAILED: &str = "Ошибка чтения";
/// Followed by counts, e.g. "просмотрено 9 / найдено 1".
pub const SCANNED: &str = "просмотрено";
pub const MATCHED: &str = "найдено";
pub const ROWS_IN_WINDOW: &str = "строк в окне:";
pub const EVICTED: &str = "вытеснено";
/// The heading of the partitions block: the partition count and the
/// messages between their first and last offsets.
/// The partitions line of a topic whose bounds are not loaded yet.
pub const PARTITIONS_SUMMARY_PENDING: &str = "Партиций: …  ·  сообщений: …";

pub fn partitions_summary(count: usize, messages: u64) -> String {
    format!(
        "Партиций: {}  ·  сообщений: {}",
        crate::format::thousands_unsigned(u64::try_from(count).unwrap_or(u64::MAX)),
        crate::format::thousands_unsigned(messages)
    )
}
/// Columns of the partitions table.
pub const COL_FIRST_OFFSET: &str = "Начало";
pub const COL_LAST_OFFSET: &str = "Конец";
pub const COL_MESSAGES: &str = "Сообщений";

pub const COL_PARTITION: &str = "Парт.";
pub const COL_OFFSET: &str = "Смещение";
pub const COL_TIME: &str = "Время";
pub const COL_KEY: &str = "Ключ";
pub const COL_VALUE: &str = "Значение";
pub const COL_SIZE: &str = "Размер";
pub const NO_MESSAGES: &str = "Сообщений нет";
pub const PRESS_READ: &str = "Нажмите «Читать»";
/// Size units of the table's size column.
pub const BYTES: &str = "Б";
pub const KIB: &str = "КиБ";
pub const MIB: &str = "МиБ";

pub const TAB_VALUE: &str = "Значение";
pub const TAB_KEY: &str = "Ключ";
pub const TAB_HEADERS: &str = "Заголовки";
pub const COPY_ALL: &str = "Копировать целиком";
pub const HEADER_NAME: &str = "Имя";
pub const HEADER_VALUE: &str = "Значение";
pub const NO_HEADERS: &str = "Заголовков нет";
pub const NO_RECORD_SELECTED: &str = "Выберите сообщение в таблице";
/// The two views of a JSON-shaped value (a decoded Protobuf message or JSON).
pub const MODE_TREE: &str = "Дерево";
pub const MODE_TEXT: &str = "Текст";
pub const EXPAND_ALL: &str = "Развернуть всё";
pub const COLLAPSE_ALL: &str = "Свернуть всё";
/// The pager under a detail text longer than one page.
pub const PAGE_PREV: &str = "‹ Назад";
pub const PAGE_NEXT: &str = "Дальше ›";

/// The page number under a paged detail text, counted from 1.
pub fn page_number(n: usize) -> String {
    format!("Страница {n}")
}

/// The button in place of the children of a tree node not shown yet.
pub fn tree_more(hidden: usize) -> String {
    format!(
        "Показать ещё · не показано {}",
        crate::format::thousands(i64::try_from(hidden).unwrap_or(i64::MAX))
    )
}

pub const GROUP_STATE: &str = "Состояние:";
pub const GROUP_MEMBERS: &str = "участников:";
pub const TOTAL_LAG: &str = "Суммарное отставание";
pub const GROUP_NO_OFFSETS: &str = "У группы нет зафиксированных смещений";
pub const COL_TOPIC: &str = "Топик";
pub const COL_COMMITTED: &str = "Зафиксировано";
pub const COL_END: &str = "Конец";
pub const COL_LAG: &str = "Отставание";

/// A JSON/Protobuf null value and a missing key.
pub const NULL_VALUE: &str = "null";
/// Shown where a value is absent or out of range (timestamp, group state).
pub const NO_VALUE: &str = "—";
/// Prefix of a preview of a value that failed to decode.
pub const DECODE_FAILED_MARK: &str = "⚠";
