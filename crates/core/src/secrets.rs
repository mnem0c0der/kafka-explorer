use std::collections::HashMap;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::error::{Error, Result};

const SERVICE: &str = "kafka-explorer";
const PROBE_ACCOUNT: &str = "__probe__";
/// Максимальное время ожидания проверки связки ключей (диалог доступа может зависнуть).
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Хранилище паролей профилей. Пароли никогда не попадают в файл настроек.
pub trait SecretStore: Send + Sync {
    fn get(&self, profile: &str) -> Result<Option<String>>;
    fn set(&self, profile: &str, password: &str) -> Result<()>;
    /// Отсутствие записи — не ошибка.
    fn delete(&self, profile: &str) -> Result<()>;
    /// `true`, если пароли переживают перезапуск приложения.
    fn persistent(&self) -> bool;
}

/// Связка ключей ОС: service = "kafka-explorer", account = имя профиля.
pub struct KeyringStore;

impl KeyringStore {
    fn entry(profile: &str) -> Result<keyring::Entry> {
        keyring::Entry::new(SERVICE, profile).map_err(keyring_error)
    }
}

/// Текст берётся только из `Display` (без `Debug`, который у `BadEncoding`
/// раскрыл бы байты пароля).
fn keyring_error(err: keyring::Error) -> Error {
    let detail = match err {
        keyring::Error::BadEncoding(_) => "значение в связке ключей не является UTF-8".to_string(),
        keyring::Error::Ambiguous(_) => "найдено несколько подходящих записей".to_string(),
        other => other.to_string(),
    };
    Error::Other {
        detail: format!("связка ключей: {detail}"),
    }
}

impl SecretStore for KeyringStore {
    fn get(&self, profile: &str) -> Result<Option<String>> {
        match Self::entry(profile)?.get_password() {
            Ok(pw) => Ok(Some(pw)),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(e) => Err(keyring_error(e)),
        }
    }

    fn set(&self, profile: &str, password: &str) -> Result<()> {
        Self::entry(profile)?
            .set_password(password)
            .map_err(keyring_error)
    }

    fn delete(&self, profile: &str) -> Result<()> {
        match Self::entry(profile)?.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(e) => Err(keyring_error(e)),
        }
    }

    fn persistent(&self) -> bool {
        true
    }
}

/// Хранилище в памяти: запасной вариант, если связка ключей недоступна.
#[derive(Default)]
pub struct MemoryStore {
    map: Mutex<HashMap<String, String>>,
}

impl MemoryStore {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, String>> {
        self.map.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl SecretStore for MemoryStore {
    fn get(&self, profile: &str) -> Result<Option<String>> {
        Ok(self.lock().get(profile).cloned())
    }

    fn set(&self, profile: &str, password: &str) -> Result<()> {
        self.lock()
            .insert(profile.to_string(), password.to_string());
        Ok(())
    }

    fn delete(&self, profile: &str) -> Result<()> {
        self.lock().remove(profile);
        Ok(())
    }

    fn persistent(&self) -> bool {
        false
    }
}

fn probe(store: &KeyringStore) -> Result<()> {
    store.set(PROBE_ACCOUNT, "probe")?;
    let read = store.get(PROBE_ACCOUNT);
    let deleted = store.delete(PROBE_ACCOUNT);
    match read? {
        Some(v) if v == "probe" => deleted,
        _ => Err(Error::Other {
            detail: "связка ключей не вернула записанное значение".into(),
        }),
    }
}

/// Связка ключей ОС, если она работает (запись, чтение и удаление `__probe__`),
/// иначе хранилище в памяти. Проверка идёт в отдельном потоке с таймаутом, чтобы
/// не зависнуть на системном диалоге.
pub fn default_store() -> Arc<dyn SecretStore> {
    let (tx, rx) = mpsc::channel();
    let spawned = std::thread::Builder::new()
        .name("keyring-probe".into())
        .spawn(move || {
            let _ = tx.send(probe(&KeyringStore));
        });
    match spawned {
        Ok(_) if matches!(rx.recv_timeout(PROBE_TIMEOUT), Ok(Ok(()))) => Arc::new(KeyringStore),
        _ => Arc::new(MemoryStore::default()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_store_roundtrip() {
        let s = MemoryStore::default();
        assert_eq!(s.get("local").unwrap(), None);
        s.set("local", "pw").unwrap();
        assert_eq!(s.get("local").unwrap(), Some("pw".into()));
        s.delete("local").unwrap();
        s.delete("local").unwrap();
        assert_eq!(s.get("local").unwrap(), None);
        assert!(!s.persistent());
    }
}
