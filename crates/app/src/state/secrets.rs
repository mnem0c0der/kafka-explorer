//! Password store operations. A system keychain may block on an access
//! dialog, so `update` never calls the store: it queues a `SecretOp`, which
//! runs on the store's own worker thread and comes back as
//! `Message::SecretDone`. The worker runs the operations one at a time in the
//! order queued, so a read sees every write queued before it and two writes
//! to one entry land in the order they were made.

use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, Mutex, mpsc};

use iced::Task;
use iced::futures::channel::oneshot;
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

/// Blocking; called only on the store's worker thread and from tests.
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
    /// Queues `op` for the store's worker thread under a new id; its result
    /// comes back as `Message::SecretDone`.
    pub(crate) fn secret_task(&mut self, op: SecretOp) -> Task<Message> {
        let id = self.next_run_id();
        self.secret_task_as(id, op)
    }

    /// Queues `op` under `id`. A connect attempt reads its password under the
    /// attempt's own id, so one id tells whether the read is still wanted.
    pub(crate) fn secret_task_as(&mut self, id: u64, op: SecretOp) -> Task<Message> {
        // The password travels with the job to the worker; the app keeps
        // the operation without it, and the reply carries none.
        self.pending_secret_ops.insert(id, op.redacted());
        let reply = op.redacted();
        let if_lost = op.redacted();
        let answer = self.secret_queue.submit(&self.secrets, id, op);
        Task::perform(
            async move { answer.await.unwrap_or_else(|e| if_lost.failure(e)) },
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
        if self.pending_secret_ops.remove(&id).is_none() {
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

    /// Forgets the password read of `profile`'s connect attempt: not started,
    /// it is skipped; already running, its result is dropped.
    pub(crate) fn drop_password_fetch(&mut self, profile: &str) {
        let reads: Vec<u64> = self
            .pending_secret_ops
            .iter()
            .filter(|(_, op)| matches!(op, SecretOp::Get { profile: p } if p == profile))
            .map(|(id, _)| *id)
            .collect();
        for id in reads {
            self.pending_secret_ops.remove(&id);
            self.secret_queue.cancel(id);
        }
    }

    /// A future reading `profile`'s stored password through the queue, for a
    /// task that runs outside `update` (the form's connection check), with
    /// the id it was queued under: `cancel` with it skips a read that has not
    /// started. A store that cannot be read gives `None`.
    pub(crate) fn password_lookup(
        &mut self,
        profile: String,
    ) -> (u64, impl Future<Output = Option<String>> + Send + use<>) {
        let id = self.next_run_id();
        let answer = self
            .secret_queue
            .submit(&self.secrets, id, SecretOp::Get { profile });
        let lookup = async move {
            match answer.await {
                Ok(SecretOutcome::Fetched(password)) => password,
                _ => None,
            }
        };
        (id, lookup)
    }

    /// Whether stored passwords survive a restart (no system call: the store
    /// was chosen at start).
    pub fn passwords_persist(&self) -> bool {
        self.secrets.persistent()
    }
}

/// One operation for the store's worker; `reply` receives its outcome.
pub struct SecretJob {
    pub(crate) id: u64,
    pub(crate) op: SecretOp,
    pub(crate) reply: oneshot::Sender<SecretOutcome>,
}

/// The store's worker thread and its queue: operations run one at a time, in
/// the order submitted. The thread starts with the first operation.
#[derive(Default)]
pub struct SecretQueue {
    /// Where jobs go; the worker owns the other end. (Tests put their own
    /// channel here and run the jobs with `test_support::settle`.)
    pub(crate) sender: Option<mpsc::Sender<SecretJob>>,
    /// Operations cancelled before they ran: the worker skips them.
    pub(crate) cancelled: Cancelled,
}

/// Ids of cancelled operations, shared by the queue and its worker.
#[derive(Clone, Default)]
pub struct Cancelled(Arc<Mutex<HashSet<u64>>>);

impl Cancelled {
    fn set(&self) -> std::sync::MutexGuard<'_, HashSet<u64>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn add(&self, id: u64) {
        self.set().insert(id);
    }

    /// Whether no cancelled id is waiting to be skipped.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.set().is_empty()
    }

    /// Whether `id` was cancelled, forgetting it.
    pub(crate) fn take(&self, id: u64) -> bool {
        self.set().remove(&id)
    }
}

impl SecretQueue {
    /// Queues `op` behind every operation submitted before it.
    pub fn submit(
        &mut self,
        store: &Arc<dyn SecretStore>,
        id: u64,
        op: SecretOp,
    ) -> oneshot::Receiver<SecretOutcome> {
        let (reply, answer) = oneshot::channel();
        let job = SecretJob { id, op, reply };
        let sender = match &self.sender {
            Some(sender) => sender.clone(),
            None => match spawn_worker(store.clone(), self.cancelled.clone()) {
                Ok(sender) => self.sender.insert(sender).clone(),
                Err(e) => {
                    let _ = job.reply.send(job.op.failure(e));
                    return answer;
                }
            },
        };
        if let Err(mpsc::SendError(job)) = sender.send(job) {
            // The worker is gone; the next operation starts a new one.
            self.sender = None;
            let _ = job.reply.send(job.op.failure(mpsc::SendError(())));
        }
        answer
    }

    /// The operation `id` is no longer wanted: skipped if it has not started.
    /// One already running finishes; its result is dropped by the app.
    pub fn cancel(&self, id: u64) {
        self.cancelled.add(id);
    }
}

/// Starts the worker: it runs each job in turn and answers it, skipping the
/// cancelled ones, until the app drops the queue. A panicking store call
/// drops that job's reply (its task reports a failure); the worker goes on.
fn spawn_worker(
    store: Arc<dyn SecretStore>,
    cancelled: Cancelled,
) -> std::io::Result<mpsc::Sender<SecretJob>> {
    let (sender, jobs) = mpsc::channel::<SecretJob>();
    std::thread::Builder::new()
        .name("secret-store".into())
        .spawn(move || {
            for job in jobs {
                if cancelled.take(job.id) {
                    continue;
                }
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    run_secret_op(&*store, &job.op)
                }));
                // A cancel that came while it ran is no longer needed.
                cancelled.take(job.id);
                if let Ok(outcome) = outcome {
                    let _ = job.reply.send(outcome);
                }
            }
        })?;
    Ok(sender)
}

#[cfg(test)]
mod tests {
    use kafka_explorer_core::{MemoryStore, SecretStore};

    use super::*;
    use crate::app::test_support::FailingSet;

    /// A `MemoryStore` whose `delete` takes a while, as a keychain behind an
    /// access dialog would.
    #[derive(Default)]
    struct SlowDelete(MemoryStore);

    impl SecretStore for SlowDelete {
        fn get(&self, profile: &str) -> kafka_explorer_core::Result<Option<String>> {
            self.0.get(profile)
        }
        fn set(&self, profile: &str, password: &str) -> kafka_explorer_core::Result<()> {
            self.0.set(profile, password)
        }
        fn delete(&self, profile: &str) -> kafka_explorer_core::Result<()> {
            std::thread::sleep(std::time::Duration::from_millis(200));
            self.0.delete(profile)
        }
        fn persistent(&self) -> bool {
            false
        }
    }

    const WAIT: std::time::Duration = std::time::Duration::from_secs(5);

    #[tokio::test]
    async fn operations_run_in_the_order_queued() {
        let store = std::sync::Arc::new(SlowDelete::default());
        let shared: std::sync::Arc<dyn SecretStore> = store.clone();
        let mut queue = SecretQueue::default();
        let delete = queue.submit(
            &shared,
            1,
            SecretOp::Delete {
                profile: "p".into(),
            },
        );
        let set = queue.submit(
            &shared,
            2,
            SecretOp::Set {
                profile: "p".into(),
                password: "pw".into(),
            },
        );
        assert_eq!(
            tokio::time::timeout(WAIT, delete).await.unwrap(),
            Ok(SecretOutcome::Done)
        );
        assert_eq!(
            tokio::time::timeout(WAIT, set).await.unwrap(),
            Ok(SecretOutcome::Done)
        );
        // The slow delete ran first: the password written after it survives.
        assert_eq!(store.get("p").unwrap(), Some("pw".into()));
    }

    #[tokio::test]
    async fn a_cancelled_queued_operation_is_skipped_and_does_not_block_the_queue() {
        let store = std::sync::Arc::new(SlowDelete::default());
        store.set("p", "old").unwrap();
        let shared: std::sync::Arc<dyn SecretStore> = store.clone();
        let mut queue = SecretQueue::default();
        // Keeps the worker busy while the read behind it is cancelled.
        let busy = queue.submit(
            &shared,
            1,
            SecretOp::Delete {
                profile: "x".into(),
            },
        );
        let get = queue.submit(
            &shared,
            2,
            SecretOp::Get {
                profile: "p".into(),
            },
        );
        queue.cancel(2);
        let set = queue.submit(
            &shared,
            3,
            SecretOp::Set {
                profile: "p".into(),
                password: "new".into(),
            },
        );
        assert_eq!(
            tokio::time::timeout(WAIT, busy).await.unwrap(),
            Ok(SecretOutcome::Done)
        );
        // Skipped: its reply is dropped unanswered.
        assert!(tokio::time::timeout(WAIT, get).await.unwrap().is_err());
        assert_eq!(
            tokio::time::timeout(WAIT, set).await.unwrap(),
            Ok(SecretOutcome::Done)
        );
        assert_eq!(store.get("p").unwrap(), Some("new".into()));
    }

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
