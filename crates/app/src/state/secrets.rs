//! Password store operations. A system keychain may block on an access
//! dialog, so `update` never calls the store: it queues a `SecretOp`, which
//! runs on a blocking thread and comes back as `Message::SecretDone`.

use std::collections::BTreeMap;
use std::fmt;

use iced::Task;
use kafka_explorer_core::SecretStore;

use super::{Connection, Masked};
use crate::app::{App, Message};
use crate::strings;

/// `Debug` is written by hand: passwords print as `***`.
#[derive(Clone, PartialEq)]
pub enum SecretOp {
    Get {
        profile: String,
    },
    Set {
        profile: String,
        password: String,
    },
    Delete {
        profile: String,
    },
    /// Moves the password of `from` to `to` (`new_password` replaces it when
    /// given): read the old one, write the new one, and delete the old one
    /// only after the write succeeded. On a failed read or write the old
    /// password stays.
    Rename {
        from: String,
        to: String,
        new_password: Option<String>,
    },
}

impl SecretOp {
    /// The same operation with every password emptied: what the app keeps
    /// while the operation runs and what its result message carries.
    pub fn redacted(&self) -> SecretOp {
        match self {
            SecretOp::Set { profile, .. } => SecretOp::Set {
                profile: profile.clone(),
                password: String::new(),
            },
            SecretOp::Rename {
                from,
                to,
                new_password,
            } => SecretOp::Rename {
                from: from.clone(),
                to: to.clone(),
                new_password: new_password.as_ref().map(|_| String::new()),
            },
            other => other.clone(),
        }
    }

    /// The notice shown when this operation fails with `detail`.
    fn failure(&self, detail: impl fmt::Display) -> SecretOutcome {
        let prefix = match self {
            SecretOp::Delete { .. } => strings::PASSWORD_DELETE_FAILED,
            // A failed read only matters when connecting, which then asks.
            SecretOp::Get { .. } | SecretOp::Set { .. } | SecretOp::Rename { .. } => {
                strings::PASSWORD_SAVE_FAILED
            }
        };
        SecretOutcome::Failed(format!("{prefix} {detail}"))
    }
}

impl fmt::Debug for SecretOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SecretOp::Get { profile } => f.debug_struct("Get").field("profile", profile).finish(),
            SecretOp::Set { profile, .. } => f
                .debug_struct("Set")
                .field("profile", profile)
                .field("password", &Masked)
                .finish(),
            SecretOp::Delete { profile } => {
                f.debug_struct("Delete").field("profile", profile).finish()
            }
            SecretOp::Rename {
                from,
                to,
                new_password,
            } => f
                .debug_struct("Rename")
                .field("from", from)
                .field("to", to)
                .field("new_password", &new_password.as_ref().map(|_| Masked))
                .finish(),
        }
    }
}

/// `Debug` is written by hand: a fetched password prints as `***`.
#[derive(Clone, PartialEq)]
pub enum SecretOutcome {
    /// The result of `Get`.
    Fetched(Option<String>),
    /// `Set`, `Delete` or `Rename` succeeded.
    Done,
    /// The notice text; it never contains a password.
    Failed(String),
}

impl fmt::Debug for SecretOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SecretOutcome::Fetched(p) => f
                .debug_tuple("Fetched")
                .field(&p.as_ref().map(|_| Masked))
                .finish(),
            SecretOutcome::Done => f.write_str("Done"),
            SecretOutcome::Failed(m) => f.debug_tuple("Failed").field(m).finish(),
        }
    }
}

/// Blocking; called only from a background task and from tests.
pub fn run_secret_op(store: &dyn SecretStore, op: &SecretOp) -> SecretOutcome {
    let done = |r: kafka_explorer_core::Result<()>| match r {
        Ok(()) => SecretOutcome::Done,
        Err(e) => op.failure(e),
    };
    match op {
        SecretOp::Get { profile } => match store.get(profile) {
            Ok(p) => SecretOutcome::Fetched(p),
            Err(e) => op.failure(e),
        },
        SecretOp::Set { profile, password } => done(store.set(profile, password)),
        SecretOp::Delete { profile } => done(store.delete(profile)),
        SecretOp::Rename {
            from,
            to,
            new_password,
        } => {
            let password = match new_password {
                Some(p) => Some(p.clone()),
                None => match store.get(from) {
                    Ok(p) => p,
                    // Locked or denied: the old entry stays where it is.
                    Err(e) => return op.failure(e),
                },
            };
            let Some(password) = password else {
                // Nothing was stored under the old name: nothing to move.
                return SecretOutcome::Done;
            };
            if let Err(e) = store.set(to, &password) {
                return op.failure(e);
            }
            match store.delete(from) {
                Ok(()) => SecretOutcome::Done,
                Err(e) => SecretOp::Delete {
                    profile: from.clone(),
                }
                .failure(e),
            }
        }
    }
}

/// The store's operations; `App::update` dispatches to them.
impl App {
    /// Starts `op` on a blocking thread under a new id; its result comes back
    /// as `Message::SecretDone`.
    pub(crate) fn secret_task(&mut self, op: SecretOp) -> Task<Message> {
        let id = self.next_run_id();
        self.secret_task_as(id, op)
    }

    /// Starts `op` under `id`. A connect attempt reads its password under the
    /// attempt's own id, so one id tells whether the read is still wanted.
    pub(crate) fn secret_task_as(&mut self, id: u64, op: SecretOp) -> Task<Message> {
        self.pending_secret_ops.insert(id, &op);
        let store = self.secrets.clone();
        // The password stays inside the blocking closure; the reply carries none.
        let reply = op.redacted();
        let if_lost = op.redacted();
        Task::perform(
            async move {
                tokio::task::spawn_blocking(move || run_secret_op(&*store, &op))
                    .await
                    .unwrap_or_else(|e| if_lost.failure(e))
            },
            move |outcome| Message::SecretDone(id, reply, outcome),
        )
    }

    /// The result of the operation `id`. A result whose operation is no longer
    /// awaited (its connect attempt was cancelled) is dropped.
    pub(crate) fn secret_done(
        &mut self,
        id: u64,
        op: SecretOp,
        outcome: SecretOutcome,
    ) -> Task<Message> {
        if self.pending_secret_ops.remove(id).is_none() {
            return Task::none();
        }
        match (op, outcome) {
            (SecretOp::Get { profile }, outcome) => self.password_fetched(id, profile, outcome),
            (_, SecretOutcome::Failed(notice)) => {
                self.notice = Some(notice);
                Task::none()
            }
            (_, SecretOutcome::Done | SecretOutcome::Fetched(_)) => Task::none(),
        }
    }

    /// A connect attempt's password: found — connect with it; missing or
    /// unreadable — ask for it. Only the attempt still connecting takes it.
    fn password_fetched(
        &mut self,
        attempt: u64,
        profile: String,
        outcome: SecretOutcome,
    ) -> Task<Message> {
        let Some(state) = self.clusters.get_mut(&profile) else {
            return Task::none();
        };
        if !matches!(state.connection, Connection::Connecting) || state.attempt != attempt {
            return Task::none();
        }
        match outcome {
            SecretOutcome::Fetched(Some(password)) => {
                self.start_connect(profile, attempt, Some(password))
            }
            // A store that cannot be read is treated like a missing password.
            SecretOutcome::Fetched(None) | SecretOutcome::Failed(_) | SecretOutcome::Done => {
                state.connection = Connection::NeedsPassword {
                    input: String::new(),
                };
                Task::none()
            }
        }
    }

    /// Forgets the password read of `profile`'s connect attempt, if one runs.
    pub(crate) fn drop_password_fetch(&mut self, profile: &str) {
        self.pending_secret_ops
            .retain(|op| !matches!(op, SecretOp::Get { profile: p } if p == profile));
    }

    /// A future reading `profile`'s stored password on a blocking thread, for
    /// a task that runs outside `update` (the form's connection check). A
    /// store that cannot be read gives `None`.
    pub(crate) fn password_lookup(
        &self,
        profile: String,
    ) -> impl Future<Output = Option<String>> + Send + 'static {
        let store = self.secrets.clone();
        async move {
            let op = SecretOp::Get { profile };
            match tokio::task::spawn_blocking(move || run_secret_op(&*store, &op)).await {
                Ok(SecretOutcome::Fetched(password)) => password,
                _ => None,
            }
        }
    }

    /// Whether stored passwords survive a restart (no system call: the store
    /// was chosen at start).
    pub fn passwords_persist(&self) -> bool {
        self.secrets.persistent()
    }
}

/// The store operations whose results are awaited, by id. Passwords are not
/// kept here: each operation is held `redacted`.
#[derive(Default)]
pub struct PendingSecretOps {
    ops: BTreeMap<u64, SecretOp>,
    /// Test builds only: the operations as queued, for `test_support::settle`,
    /// which runs them in place of the background tasks.
    #[cfg(test)]
    queued: BTreeMap<u64, SecretOp>,
}

impl PendingSecretOps {
    fn insert(&mut self, id: u64, op: &SecretOp) {
        self.ops.insert(id, op.redacted());
        #[cfg(test)]
        self.queued.insert(id, op.clone());
    }

    fn remove(&mut self, id: u64) -> Option<SecretOp> {
        #[cfg(test)]
        self.queued.remove(&id);
        self.ops.remove(&id)
    }

    fn retain(&mut self, keep: impl Fn(&SecretOp) -> bool) {
        self.ops.retain(|_, op| keep(op));
        #[cfg(test)]
        {
            let ops = &self.ops;
            self.queued.retain(|id, _| ops.contains_key(id));
        }
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    /// The awaited operations, without passwords.
    #[cfg(test)]
    pub fn ops(&self) -> impl Iterator<Item = &SecretOp> {
        self.ops.values()
    }

    /// The first queued operation with its id, password included.
    #[cfg(test)]
    pub fn first_queued(&self) -> Option<(u64, SecretOp)> {
        self.queued.iter().next().map(|(id, op)| (*id, op.clone()))
    }

    #[cfg(test)]
    pub fn contains(&self, id: u64) -> bool {
        self.ops.contains_key(&id)
    }
}

#[cfg(test)]
mod tests {
    use kafka_explorer_core::{MemoryStore, SecretStore};

    use super::*;
    use crate::app::test_support::FailingSet;

    #[test]
    fn get_set_delete_roundtrip() {
        let s = MemoryStore::default();
        assert_eq!(
            run_secret_op(
                &s,
                &SecretOp::Get {
                    profile: "p".into()
                }
            ),
            SecretOutcome::Fetched(None)
        );
        assert_eq!(
            run_secret_op(
                &s,
                &SecretOp::Set {
                    profile: "p".into(),
                    password: "pw".into()
                }
            ),
            SecretOutcome::Done
        );
        assert_eq!(
            run_secret_op(
                &s,
                &SecretOp::Get {
                    profile: "p".into()
                }
            ),
            SecretOutcome::Fetched(Some("pw".into()))
        );
        assert_eq!(
            run_secret_op(
                &s,
                &SecretOp::Delete {
                    profile: "p".into()
                }
            ),
            SecretOutcome::Done
        );
        assert_eq!(s.get("p").unwrap(), None);
    }

    #[test]
    fn rename_moves_password_and_keeps_old_on_failure() {
        let s = MemoryStore::default();
        s.set("old", "pw").unwrap();
        assert_eq!(
            run_secret_op(
                &s,
                &SecretOp::Rename {
                    from: "old".into(),
                    to: "new".into(),
                    new_password: None
                }
            ),
            SecretOutcome::Done
        );
        assert_eq!(
            (s.get("old").unwrap(), s.get("new").unwrap()),
            (None, Some("pw".into()))
        );
        let f = FailingSet::with("old", "pw");
        assert!(matches!(
            run_secret_op(
                &f,
                &SecretOp::Rename {
                    from: "old".into(),
                    to: "new".into(),
                    new_password: None
                }
            ),
            SecretOutcome::Failed(_)
        ));
        assert_eq!(f.get("old").unwrap(), Some("pw".into()));
    }

    #[test]
    fn debug_never_prints_password() {
        let op = SecretOp::Set {
            profile: "p".into(),
            password: "s3cret".into(),
        };
        assert!(!format!("{op:?}").contains("s3cret"));
        assert!(!format!("{:?}", SecretOutcome::Fetched(Some("s3cret".into()))).contains("s3cret"));
    }
}
