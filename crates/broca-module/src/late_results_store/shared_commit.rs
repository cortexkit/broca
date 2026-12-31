//! The writes of running turns, which share their commits.
//!
//! Every tool batch of every turn registers its calls here before it sends them, and forgets them
//! once their results are stored. A commit flushes the drive several times and takes tens of
//! milliseconds, and the store has one connection. With a commit for each write, a hundred turns
//! would wait for each other, and because a wait for the connection doesn't yield, so would
//! everything else on those threads. So one job off the async threads commits whatever has
//! gathered while the commit before it ran.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use broca_core::tool_plane::LateResultRegistration;
use broca_store::older_copy::CopyNumber;
use rusqlite::{Connection, TransactionBehavior};
use tokio::sync::oneshot;

use super::{
    advance_unsent, delete_calls, delete_spent_calls, insert_calls, mark_registered,
    owe_after_scope_end,
};

/// `(module, call_key)` of each call.
type Calls = Vec<(String, String)>;

pub(super) enum Change {
    Register(Vec<LateResultRegistration>),
    AdvanceUnsent(Box<LateResultRegistration>, u64),
    Forget(Calls),
    ForgetSpent(Calls),
    /// The withdrawal of this call is owed, because its run's scope ended.
    OweAfterScopeEnd {
        module: String,
        call_key: String,
    },
}

struct Waiting {
    change: Change,
    done: oneshot::Sender<Result<(), String>>,
}

#[derive(Default)]
struct Queue {
    waiting: Vec<Waiting>,
    /// A job is committing, and takes what gathers meanwhile when it is done.
    committing: bool,
}

pub(super) struct SharedCommits {
    connection: Arc<Mutex<Connection>>,
    root: std::path::PathBuf,
    /// This process has kept the evidence that a call was registered (see [`mark_registered`]).
    marked: AtomicBool,
    copy_number: CopyNumber,
    /// This process has given the store a new number (see [`Self::renew_copy_number`]).
    renewed: AtomicBool,
    queue: Mutex<Queue>,
    #[cfg(test)]
    commits: std::sync::atomic::AtomicUsize,
}

impl SharedCommits {
    pub(super) fn new(
        connection: Arc<Mutex<Connection>>,
        root: std::path::PathBuf,
        copy_number: CopyNumber,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection,
            root,
            marked: AtomicBool::new(false),
            copy_number,
            renewed: AtomicBool::new(false),
            queue: Mutex::default(),
            #[cfg(test)]
            commits: Default::default(),
        })
    }

    /// Gives the store, whose locked `connection` this is, a new copy number before this process
    /// registers its first call, so that a copy made before now is known to lack that call. A start
    /// that registers nothing writes nothing.
    pub(super) fn renew_copy_number(&self, connection: &Connection) -> Result<(), String> {
        if !self.renewed.load(Ordering::Acquire) {
            self.copy_number.renew(connection)?;
            self.renewed.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Returns once `change` is committed and synced, or refused. A caller that stops waiting
    /// doesn't take the change back.
    pub(super) async fn commit(self: &Arc<Self>, change: Change) -> Result<(), String> {
        let (done, answer) = oneshot::channel();
        let starts = {
            let mut queue = self.queue.lock().map_err(|error| error.to_string())?;
            queue.waiting.push(Waiting { change, done });
            !std::mem::replace(&mut queue.committing, true)
        };
        if starts {
            let job = Job {
                shared: Arc::clone(self),
                finished: false,
            };
            broca_diagnostics::spawn_blocking(broca_diagnostics::JobKind::StoreWrite, move || {
                job.run()
            });
        }
        answer
            .await
            .map_err(|_| "the late-results store stopped before it could write".to_owned())?
    }

    fn write(&self, waiting: Vec<Waiting>) {
        #[cfg(test)]
        self.commits.fetch_add(1, Ordering::SeqCst);
        match self.write_all(&waiting) {
            Ok(results) => {
                for (waiting, result) in waiting.into_iter().zip(results) {
                    let _ = waiting.done.send(result);
                }
            }
            Err(error) => {
                for waiting in waiting {
                    let _ = waiting.done.send(Err(error.clone()));
                }
            }
        }
    }

    /// Writes all changes in one transaction. A change that is refused leaves out only itself.
    fn write_all(&self, waiting: &[Waiting]) -> Result<Vec<Result<(), String>>, String> {
        let registers = |waiting: &Waiting| matches!(waiting.change, Change::Register(_));
        let registers = waiting.iter().any(registers);
        if !self.marked.load(Ordering::Acquire) && registers {
            mark_registered(&self.root)?;
            self.marked.store(true, Ordering::Release);
        }
        let mut connection = self.connection.lock().map_err(|error| error.to_string())?;
        if registers {
            self.renew_copy_number(&connection)?;
        }
        let mut transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        let mut results = Vec::with_capacity(waiting.len());
        for waiting in waiting {
            let own = transaction.savepoint().map_err(|error| error.to_string())?;
            let result = match &waiting.change {
                Change::Register(calls) => insert_calls(&own, calls, super::Origin::Dispatch),
                Change::AdvanceUnsent(call, epoch) => advance_unsent(&own, call, *epoch),
                Change::Forget(calls) => delete_calls(&own, calls),
                Change::ForgetSpent(calls) => delete_spent_calls(&own, calls).map(|_| ()),
                Change::OweAfterScopeEnd { module, call_key } => {
                    owe_after_scope_end(&own, module, call_key)
                }
            };
            // Dropping a savepoint undoes what was written since.
            if result.is_ok() {
                own.commit().map_err(|error| error.to_string())?;
            }
            results.push(result);
        }
        transaction.commit().map_err(|error| error.to_string())?;
        Ok(results)
    }
}

/// The one job that commits. Dropped before it finished (the runtime stops, or a write panics),
/// it lets go of everybody who waits, and the next change starts a new one.
struct Job {
    shared: Arc<SharedCommits>,
    finished: bool,
}

impl Job {
    fn run(mut self) {
        loop {
            let waiting = {
                let Ok(mut queue) = self.shared.queue.lock() else {
                    return;
                };
                if queue.waiting.is_empty() {
                    queue.committing = false;
                    self.finished = true;
                    return;
                }
                std::mem::take(&mut queue.waiting)
            };
            self.shared.write(waiting);
        }
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Ok(mut queue) = self.shared.queue.lock() {
            *queue = Queue::default();
        }
    }
}

#[cfg(test)]
mod tests {
    use broca_core::tool_plane::LateResultsIntake;
    use futures::FutureExt;

    use super::super::LateResultsStore;
    use super::*;

    fn call(key: &str, session: &str) -> LateResultRegistration {
        serde_json::from_value(serde_json::json!({
            "lineage": "lineage", "call_key": key, "module": "provider",
            "bind": {"project_root": "/project", "harness": "broca", "session": session},
            "scope": null
        }))
        .unwrap()
    }

    fn store(name: &str) -> LateResultsStore {
        let root = broca_test_support::scratch_root().join(name);
        let _ = std::fs::remove_dir_all(&root);
        broca_owner_only::create_dir_all(&root).unwrap();
        LateResultsStore::open(&root.join("late-results.db")).unwrap()
    }

    #[tokio::test]
    async fn a_changed_watch_rolls_back_the_unsent_calls_epoch() {
        let store = store("unsent-watch");
        let mut first = call("lineage:1", "restored");
        first.scope = Some(
            serde_json::from_value(serde_json::json!({
                "owner": {"kind":"reserved", "module_id":"prefrontal"}, "ref":"ref", "scope_epoch":3
            }))
            .unwrap(),
        );
        store
            .register_group(std::slice::from_ref(&first))
            .await
            .unwrap();
        let mut other = first.clone();
        other.scope.as_mut().unwrap().scope_ref = "other".into();
        assert!(store.advance_unsent(&other, 4).await.is_err());
        assert!(store.advance_unsent(&first, 2).await.is_err());
        store
            .record_withdrawal(&first, "pending", 1, &serde_json::json!({}))
            .unwrap();
        assert!(store.advance_unsent(&first, 4).await.is_err());
        assert_eq!(
            store
                .registration("provider", "lineage:1")
                .unwrap()
                .unwrap()
                .call,
            first
        );
        assert_eq!(
            store.withdrawal_call("provider", "lineage:1").unwrap(),
            Some(first)
        );
    }

    /// While a commit runs, the turns that want to write go on with other work, and what gathered
    /// meanwhile takes one more commit.
    #[tokio::test]
    async fn turns_that_write_at_the_same_time_share_a_commit_and_block_no_thread() {
        let store = store("late-results-shared");
        let calls: Vec<_> = (0..100)
            .map(|n| call(&format!("lineage:{n:03}"), "session"))
            .collect();
        let mut writes: Vec<_> = calls
            .iter()
            .map(|call| Box::pin(store.register_group(std::slice::from_ref(call))))
            .collect();
        {
            // A commit under way holds the connection.
            let _committing = store.lock().unwrap();
            for write in &mut writes {
                assert_eq!(write.as_mut().now_or_never(), None);
            }
        }
        for write in writes {
            write.await.unwrap();
        }
        assert_eq!(store.registrations().unwrap(), calls);
        let commits = store.shared.commits.load(Ordering::SeqCst);
        assert!(commits <= 2, "{commits} commits for a hundred turns");

        let spent: Vec<_> = calls
            .iter()
            .map(|call| [(call.module.clone(), call.call_key.clone())])
            .collect();
        futures::future::try_join_all(spent.iter().map(|call| store.prune_inline(call)))
            .await
            .unwrap();
        assert!(store.registrations().unwrap().is_empty());
        assert!(store.withdrawal_rows().unwrap().is_empty());
    }

    /// A refused registration writes nothing of its group, and the ones it shared the commit with
    /// are written.
    #[tokio::test]
    async fn a_refused_change_leaves_the_others_of_its_commit_alone() {
        let store = store("late-results-shared-refusal");
        let issued = call("lineage:1", "session");
        store.register_calls(std::slice::from_ref(&issued)).unwrap();
        let retargeted = [
            call("lineage:2", "session"),
            call("lineage:1", "another-session"),
        ];
        let before = [call("lineage:3", "session")];
        let after = [call("lineage:4", "session")];
        let mut writes: Vec<_> = [&before[..], &retargeted[..], &after[..]]
            .map(|group| Box::pin(store.register_group(group)))
            .into();
        {
            let _committing = store.lock().unwrap();
            for write in &mut writes {
                assert_eq!(write.as_mut().now_or_never(), None);
            }
        }
        let results = futures::future::join_all(writes).await;
        assert_eq!(
            results.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, false, true],
            "{results:?}"
        );
        let [third] = before;
        let [fourth] = after;
        assert_eq!(store.registrations().unwrap(), [issued, third, fourth]);
    }

    /// A job that never ran (its runtime stopped) tells everybody who waited, and the next change
    /// is committed.
    #[tokio::test]
    async fn a_job_that_never_ran_leaves_nobody_waiting() {
        let store = store("late-results-shared-dropped");
        let (done, answer) = oneshot::channel();
        {
            let mut queue = store.shared.queue.lock().unwrap();
            queue.committing = true;
            let change = Change::Register(vec![call("lineage:1", "session")]);
            queue.waiting.push(Waiting { change, done });
        }
        drop(Job {
            shared: Arc::clone(&store.shared),
            finished: false,
        });
        assert!(answer.await.is_err());

        let next = [call("lineage:2", "session")];
        store.register_group(&next).await.unwrap();
        assert_eq!(store.registrations().unwrap(), next);
    }
}
