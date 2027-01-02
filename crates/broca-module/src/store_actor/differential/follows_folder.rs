use super::*;
use broca_fetch_plan::{FolderObservation, FolderStamp, PlanAdmitter};
use broca_protocol::SendScope;
use broca_session_store::keys::Cipher;
use std::{
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
};

mod steady_starts;
mod waiting;

struct Owner {
    observation: Mutex<FolderObservation>,
    questions: AtomicUsize,
}

#[async_trait::async_trait]
impl PlanAdmitter for Owner {
    async fn admit(
        &self,
        _: &broca_fetch_plan::Plan,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        panic!("the send has no fetch plan")
    }

    async fn observe_folder(&self, _: &broca_protocol::SessionScope) -> FolderObservation {
        let observation = self.observation.lock().unwrap().clone();
        self.questions.fetch_add(1, Ordering::Relaxed);
        observation
    }
}

fn live(path: &Path, epoch: u64) -> FolderObservation {
    FolderObservation::Live(FolderStamp {
        epoch,
        head: true,
        workdir: Some(path.to_owned()),
    })
}

fn sender(text: &str, epoch: u64) -> SubmissionRequest {
    let mut request = request(text);
    scoped_by_core(&mut request);
    let SendScope::Stamped(stamp) = &mut request.scope else {
        unreachable!()
    };
    stamp.scope.scope_epoch = epoch;
    request
}

async fn followed(c: Cipher) {
    let probes = Arc::new(AtomicUsize::new(0));
    let store = module_over_with(
        executor(
            vec![
                text_step("a1", "first answer"),
                text_step("a2", "second answer"),
            ],
            None,
        ),
        Some(c),
        None,
        IDLE,
        |runtime| runtime.with_folder_observation_for_test(probes.clone()),
    )
    .await;
    let old = store.dir.join("original");
    let new = store.dir.join("destination");
    std::fs::create_dir(&old).unwrap();
    std::fs::create_dir(&new).unwrap();
    let owner = Arc::new(Owner {
        observation: Mutex::new(live(&old, 1)),
        questions: AtomicUsize::new(0),
    });
    store.registry.set_plan_admitter(owner.clone());
    assert!(matches!(
        store.send_request("first", sender("first", 1), None).await,
        SendOutcome::Active { .. }
    ));
    store.closed().await;

    let active = sender("never sent", 2);
    let runtime = store.registry.store_runtime().unwrap();
    let acknowledged = crate::store_head::owner_folder::serve(
        &store.registry,
        &runtime,
        &store.key,
        active.principal.as_ref(),
        &active.scope,
        Some(&new),
    )
    .await
    .unwrap();
    assert_eq!(acknowledged.last_run_state.unwrap().run_id, "first");
    assert_eq!(
        owner.questions.load(Ordering::Relaxed),
        1,
        "head uses the route stamp"
    );
    *owner.observation.lock().unwrap() = FolderObservation::Unavailable { ended_epoch: None };
    assert!(matches!(
        store
            .send_request("second", sender("old route", 1), None)
            .await,
        SendOutcome::Active { .. }
    ));
    store.closed().await;
    assert_eq!(owner.questions.load(Ordering::Relaxed), 2);
    assert_eq!(probes.load(Ordering::Relaxed), 2);

    let absent = store.dir.join("missing");
    *owner.observation.lock().unwrap() = live(&absent, 3);
    let refused = store
        .send_request("third", sender("unopened", 3), None)
        .await;
    let SendOutcome::PlanRefused(broca_fetch_plan::Refusal::InvalidParams { detail }) = refused
    else {
        panic!(
            "the new directory must be usable even though the old one still exists: {refused:?}"
        );
    };
    assert_eq!(
        detail,
        serde_json::json!({"field":"scope", "problem":"workdir_missing", "path":absent})
    );
    store.closed().await;
    assert_eq!(owner.questions.load(Ordering::Relaxed), 3);
    assert_eq!(probes.load(Ordering::Relaxed), 3);
    assert!(old.is_dir());
}

#[tokio::test]
async fn follows_folder_owner_head_handover_is_used_by_plain_and_encrypted_actors() {
    followed(Cipher::None).await;
    followed(Cipher::XChaCha20Poly1305).await;
}

/// After a restart of the service a linked chat's own scope can be live before its parent is
/// known. A start then works in the folder of that scope: how long it waits for the parent is
/// another rule's question. While nobody answers, that folder doesn't count.
#[tokio::test]
async fn follows_folder_starts_in_the_scopes_own_folder_before_its_parent_is_known() {
    let probes = Arc::new(AtomicUsize::new(0));
    let store = module_over_with(
        executor(vec![text_step("a1", "first answer")], None),
        Some(Cipher::None),
        None,
        IDLE,
        |runtime| runtime.with_folder_observation_for_test(probes.clone()),
    )
    .await;
    let folder = store.dir.join("project");
    std::fs::create_dir(&folder).unwrap();
    let parent_pending = |path: &Path| match live(path, 1) {
        FolderObservation::Live(stamp) => FolderObservation::ParentPending(stamp),
        _ => unreachable!(),
    };
    let owner = Arc::new(Owner {
        observation: Mutex::new(parent_pending(&folder)),
        questions: AtomicUsize::new(0),
    });
    store.registry.set_plan_admitter(owner.clone());
    assert!(matches!(
        store.send_request("first", sender("first", 1), None).await,
        SendOutcome::Active { .. }
    ));
    store.closed().await;
    assert_eq!(probes.load(Ordering::Relaxed), 1);

    *owner.observation.lock().unwrap() = FolderObservation::Unavailable { ended_epoch: None };
    let unanswered = store
        .send_request("second", sender("unanswered", 1), None)
        .await;
    assert!(
        matches!(unanswered, SendOutcome::Transient(_)),
        "{unanswered:?}"
    );
    *owner.observation.lock().unwrap() = parent_pending(&store.dir.join("missing"));
    let conflicting = store
        .send_request("third", sender("another folder", 1), None)
        .await;
    assert!(
        matches!(conflicting, SendOutcome::Transient(_)),
        "{conflicting:?}"
    );
    store.closed().await;
}

#[tokio::test]
async fn follows_folder_queued_missing_is_in_run_error_but_not_its_message() {
    use crate::serve::ServeHandler;

    let probes = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Notify::new());
    let store = module_over_with(
        executor(vec![text_step("a1", "first answer")], Some(gate.clone())),
        Some(Cipher::None),
        None,
        IDLE,
        |runtime| runtime.with_folder_observation_for_test(probes.clone()),
    )
    .await;
    let current = store.dir.join("original");
    let missing = store.dir.join("missing");
    std::fs::create_dir(&current).unwrap();
    let owner = Arc::new(Owner {
        observation: Mutex::new(live(&current, 1)),
        questions: AtomicUsize::new(0),
    });
    store.registry.set_plan_admitter(owner.clone());
    assert!(matches!(
        store.send_request("first", sender("first", 1), None).await,
        SendOutcome::Active { .. }
    ));
    let SendOutcome::Pending { submission_id, .. } = store
        .send_request("queued", sender("never run", 1), None)
        .await
    else {
        panic!("a running turn should leave this send in the queue");
    };
    assert_eq!(
        owner.questions.load(Ordering::Relaxed),
        1,
        "queue admission did not check a folder"
    );
    *owner.observation.lock().unwrap() = live(&missing, 2);
    head::run_out(&store, &Some(gate)).await;
    let run = crate::actor::run_id_of_queued(&submission_id);
    let status =
        serde_json::to_value(store.registry.run_status(&store.key, run).await.unwrap()).unwrap();
    let error = &status["error"];
    assert_eq!(error["class"], "permanent", "{status}");
    assert_eq!(error["provider_code"], "invalid_params", "{status}");
    assert_eq!(
        error["detail"],
        serde_json::json!({"field":"scope", "problem":"workdir_missing", "path":missing})
    );
    assert!(!error["message"]
        .as_str()
        .unwrap()
        .contains(missing.to_str().unwrap()));
    assert_eq!(probes.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn follows_folder_unscoped_start_never_asks_the_owner() {
    no_folder_questions(request("unscoped"), false).await;
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[tokio::test]
async fn follows_folder_switch_off_never_asks_the_owner() {
    const CHILD: &str = "BROCA_FOLDER_OFF_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        assert!(!crate::store_head::folder_observation::enabled());
        no_folder_questions(sender("switched off", 1), true).await;
        return;
    }
    let (_, test) = concat!(
        module_path!(),
        "::follows_folder_switch_off_never_asks_the_owner"
    )
    .split_once("::")
    .unwrap();
    for mode in ["0", "off"] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, "1")
            .env("BROCA_TEST_HOOKS_FOLLOWS_FOLDER_V1", mode)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("test result: ok. 1 passed;"),
            "{mode}: {stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

async fn no_folder_questions(request: SubmissionRequest, switched_off: bool) {
    let probes = Arc::new(AtomicUsize::new(0));
    let store = module_over_with(
        executor(vec![text_step("a1", "first answer")], None),
        Some(Cipher::None),
        None,
        IDLE,
        |runtime| {
            if switched_off {
                runtime
            } else {
                runtime.with_folder_observation_for_test(probes.clone())
            }
        },
    )
    .await;
    let owner = Arc::new(Owner {
        observation: Mutex::new(FolderObservation::Unavailable { ended_epoch: None }),
        questions: AtomicUsize::new(0),
    });
    store.registry.set_plan_admitter(owner.clone());
    assert!(matches!(
        store.send_request("first", request, None).await,
        SendOutcome::Active { .. }
    ));
    store.closed().await;
    assert_eq!(owner.questions.load(Ordering::Relaxed), 0);
    assert_eq!(probes.load(Ordering::Relaxed), 0);
    assert!(!store
        .floor()
        .contains(broca_records::floor::MODEL_CHANGE_FEATURE));
    if switched_off {
        let path = store.dir.join("run-index.db");
        if path.is_file() {
            use broca_store::session_folder::{FolderIdentity, FolderRead};
            let SendScope::Stamped(stamped) = sender("unchanged", 1).scope else {
                unreachable!()
            };
            let session = store.load().await;
            let head = session.head();
            let identity = FolderIdentity {
                bind: store.key.clone(),
                class: broca_records::session_storage::StorageClass::Ordinary,
                session_id: head.session_id.0,
                incarnation: head.incarnation.0,
                scope: stamped.scope,
            };
            let index = broca_store::SqliteStore::open(&path).unwrap();
            assert!(matches!(
                index.read_folder_observation(&identity),
                Ok(FolderRead::Absent)
            ));
        }
    }
}

#[tokio::test]
async fn follows_folder_first_plan_epoch_mismatch_and_unanswered_owner_write_no_run() {
    let probes = Arc::new(AtomicUsize::new(0));
    let store = module_over_with(
        executor(vec![text_step("a1", "first answer")], None),
        Some(Cipher::None),
        None,
        IDLE,
        |runtime| runtime.with_folder_observation_for_test(probes.clone()),
    )
    .await;
    let current = store.dir.join("original");
    std::fs::create_dir(&current).unwrap();
    let owner = Arc::new(Owner {
        observation: Mutex::new(FolderObservation::Unavailable { ended_epoch: None }),
        questions: AtomicUsize::new(0),
    });
    store.registry.set_plan_admitter(owner.clone());
    assert!(matches!(
        store
            .send_request("offline", sender("no owner answer", 1), None)
            .await,
        SendOutcome::Transient(_)
    ));
    *owner.observation.lock().unwrap() = live(&current, 2);
    let mut stale = sender("first plan was fetched in epoch one", 1);
    stale.first_plan_folder_epoch = Some(1);
    assert!(matches!(
        store.send_request("stale", stale, None).await,
        SendOutcome::Transient(_)
    ));
    assert_eq!(owner.questions.load(Ordering::Relaxed), 2);
    assert_eq!(probes.load(Ordering::Relaxed), 0);
    assert!(matches!(
        store
            .send_request("current", sender("first accepted", 2), None)
            .await,
        SendOutcome::Active { .. }
    ));
    store.closed().await;
    let held = store.load().await;
    assert_eq!(held.operations.owner.episodes, 1);
    assert_eq!(
        held.operations
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .map(|run| run.run_id.as_str()),
        Some("current")
    );
}

/// The actor of a chat whose first message was refused closes without saving a head, so the next
/// message opens a chat of another identity at the same address.
#[tokio::test]
async fn follows_folder_chat_starts_later_although_its_owner_was_silent_at_first() {
    let probes = Arc::new(AtomicUsize::new(0));
    let store = module_over_with(
        executor(vec![text_step("a1", "first answer")], None),
        Some(Cipher::None),
        None,
        IDLE,
        |runtime| runtime.with_folder_observation_for_test(probes.clone()),
    )
    .await;
    let current = store.dir.join("original");
    std::fs::create_dir(&current).unwrap();
    let owner = Arc::new(Owner {
        observation: Mutex::new(FolderObservation::Unavailable { ended_epoch: None }),
        questions: AtomicUsize::new(0),
    });
    store.registry.set_plan_admitter(owner.clone());
    for asked in 1..=2 {
        assert!(matches!(
            store
                .send_request("silent", sender("no owner answer", 1), None)
                .await,
            SendOutcome::Transient(_)
        ));
        assert_eq!(owner.questions.load(Ordering::Relaxed), asked);
        store.closed().await;
        assert!(!store.head().exists());
    }
    *owner.observation.lock().unwrap() = live(&current, 1);
    assert!(matches!(
        store.send_request("later", sender("again", 1), None).await,
        SendOutcome::Active { .. }
    ));
    store.closed().await;
    assert_eq!(store.load().await.operations.owner.episodes, 1);
}

/// A clean-up that was interrupted can leave a record of the chat's earlier identity, and a
/// damaged index one that nobody can read. Neither may stop the chat for good, and neither may
/// stand in for the owner's answer.
#[tokio::test]
async fn follows_folder_chat_needs_only_its_owners_answer_when_its_record_is_not_its_own() {
    for damage in ["incarnation = zeroblob(16)", "owner_json = 'not json'"] {
        let probes = Arc::new(AtomicUsize::new(0));
        let store = module_over_with(
            executor(
                vec![
                    text_step("a1", "first answer"),
                    text_step("a2", "second answer"),
                    text_step("a3", "third answer"),
                    text_step("a4", "fourth answer"),
                ],
                None,
            ),
            Some(Cipher::None),
            None,
            IDLE,
            |runtime| runtime.with_folder_observation_for_test(probes.clone()),
        )
        .await;
        let current = store.dir.join("original");
        std::fs::create_dir(&current).unwrap();
        let owner = Arc::new(Owner {
            observation: Mutex::new(live(&current, 1)),
            questions: AtomicUsize::new(0),
        });
        store.registry.set_plan_admitter(owner.clone());
        let started = |outcome| matches!(outcome, SendOutcome::Active { .. });
        let spoil = || {
            let index = broca_store::open_sqlite_writer(
                &store.dir.join("run-index.db"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
            )
            .unwrap();
            let change = format!("UPDATE session_folder_observations SET {damage}");
            assert_eq!(index.execute(&change, []).unwrap(), 1, "{damage}");
        };
        assert!(started(
            store.send_request("first", sender("first", 1), None).await
        ));
        store.closed().await;
        *owner.observation.lock().unwrap() = FolderObservation::Unavailable { ended_epoch: None };
        assert!(
            started(
                store
                    .send_request("offline", sender("offline", 1), None)
                    .await
            ),
            "{damage}: its own record answers for a silent owner"
        );
        store.closed().await;

        spoil();
        assert!(
            matches!(
                store
                    .send_request("silent", sender("silent", 1), None)
                    .await,
                SendOutcome::Transient(_)
            ),
            "{damage}: nothing stands in for the owner"
        );
        *owner.observation.lock().unwrap() = live(&current, 1);
        assert!(
            started(store.send_request("later", sender("later", 1), None).await),
            "{damage}: the owner's answer starts it"
        );
        store.closed().await;

        // The owner's read of the head, which it needs before it can move the chat's project.
        spoil();
        let moved = store.dir.join("destination");
        std::fs::create_dir(&moved).unwrap();
        let heard = sender("never sent", 2);
        crate::store_head::owner_folder::serve(
            &store.registry,
            &store.registry.store_runtime().unwrap(),
            &store.key,
            heard.principal.as_ref(),
            &heard.scope,
            Some(&moved),
        )
        .await
        .unwrap();
        *owner.observation.lock().unwrap() = FolderObservation::Unavailable { ended_epoch: None };
        assert!(
            started(store.send_request("moved", sender("moved", 1), None).await),
            "{damage}: the head's owner was heard"
        );
        store.closed().await;
    }
}

#[tokio::test]
async fn follows_folder_head_without_directory_keeps_a_queued_send_until_the_next_epoch() {
    let probes = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Notify::new());
    let store = module_over_with(
        executor(
            vec![
                text_step("a1", "first answer"),
                text_step("a2", "later answer"),
            ],
            Some(gate.clone()),
        ),
        Some(Cipher::None),
        None,
        IDLE,
        |runtime| runtime.with_folder_observation_for_test(probes.clone()),
    )
    .await;
    let original = store.dir.join("original");
    let next = store.dir.join("later");
    std::fs::create_dir(&original).unwrap();
    std::fs::create_dir(&next).unwrap();
    let owner = Arc::new(Owner {
        observation: Mutex::new(live(&original, 1)),
        questions: AtomicUsize::new(0),
    });
    store.registry.set_plan_admitter(owner.clone());
    assert!(matches!(
        store.send_request("first", sender("first", 1), None).await,
        SendOutcome::Active { .. }
    ));
    let SendOutcome::Pending { submission_id, .. } =
        store.send_request("queued", sender("later", 1), None).await
    else {
        panic!("a running turn should leave this send in the queue");
    };
    *owner.observation.lock().unwrap() = FolderObservation::Live(FolderStamp {
        epoch: 2,
        head: true,
        workdir: None,
    });
    gate.notify_one();
    broca_test_support::wait_until(
        "the queued folder check asks at the empty epoch",
        || async {
            (owner.questions.load(Ordering::Relaxed) == 2)
                .then_some(())
                .ok_or_else(|| "queued folder check not reached".to_owned())
        },
    )
    .await;
    assert_eq!(probes.load(Ordering::Relaxed), 1);
    *owner.observation.lock().unwrap() = live(&next, 3);
    head::run_out(&store, &Some(gate)).await;
    let session = store.load().await;
    let latest = session
        .operations
        .run
        .as_ref()
        .unwrap()
        .start
        .as_ref()
        .unwrap();
    assert_eq!(
        latest.run_id,
        crate::actor::run_id_of_queued(&submission_id).0
    );
    assert_eq!(latest.scope.as_ref().unwrap()["scope_epoch"], 3);
    assert_eq!(probes.load(Ordering::Relaxed), 2);
}
