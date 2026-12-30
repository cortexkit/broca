use super::*;
use broca_core::SessionRefIndex;
use broca_records::session_storage::StorageClass;
use broca_session_store::expired;
use cortexkit_role_llm_runner::session_retention::{Keep, ReleaseState, RetentionPolicy};

fn root(rig: &Retained) -> std::path::PathBuf {
    StorageClass::Ephemeral.store_root(&rig.module.dir)
}

fn index(rig: &Retained, store: &broca_store::SqliteStore) {
    let key = &rig.module.key;
    store
        .record_session(&broca_core::session_addr(key), key)
        .unwrap();
}

async fn send(rig: &Retained, send_id: &str) -> SendOutcome {
    let send_key = SendKey::SendId(send_id.into());
    let mut submission = request("hello");
    submission.principal = Some(owner());
    submission.retention_policy = Some(RetentionPolicy::new(Keep::forever(), 0, false, false));
    rig.module
        .registry
        .route_submission(
            &rig.module.key,
            crate::session_cmd::ActorSend {
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: None,
                request: Box::new(rig.module.caller.shape("unused", &send_key, submission)),
                kind: RunKind::FreshOrResume,
                key: send_key,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
        .unwrap()
}

fn accepted(outcome: SendOutcome) -> RunId {
    match outcome {
        SendOutcome::Active { run_id, .. } | SendOutcome::Finished { run_id, .. } => run_id,
        other => panic!("expected a run receipt: {other:?}"),
    }
}

#[tokio::test]
async fn forgetting_twice_preserves_spend_and_changes_the_reused_send_keys_run_id() {
    let dir = retention_dir();
    let store = Arc::new(broca_store::SqliteStore::open(dir.join("run-index.db")).unwrap());
    let rig = retained_with(
        dir,
        Cipher::None,
        TTL,
        Arc::new(executor((0..3).flat_map(|_| hello()).collect(), None)),
        Some(crate::store_billing::StoreBilling {
            index: store.clone(),
        }),
    )
    .await;
    index(&rig, &store);
    rig.module.registry.complete_part_names().await;
    let mut runs = std::collections::BTreeSet::new();
    let mut fact_ids = std::collections::BTreeSet::new();
    for (generation, release) in [(0, true), (1, true), (2, false)] {
        assert_eq!(
            expired::forgotten(&root(&rig)).unwrap(),
            (generation != 0).then_some(generation)
        );
        let run = accepted(send(&rig, "same send").await);
        rig.idle().await;
        let view = rig
            .runtime
            .current_view(&rig.module.key)
            .await
            .unwrap()
            .unwrap();
        if generation == 0 {
            assert_eq!(
                run,
                crate::send_fate::legacy_keyed_run_id(view.head(), "same send")
            );
        }
        drop(view);
        assert!(runs.insert(run.0.clone()));
        let page = store.read_export_page(None, 100).unwrap();
        let segments: Vec<_> = page
            .facts
            .iter()
            .filter_map(|fact| fact.segment.as_session())
            .collect();
        let mut for_run = segments.iter().filter(|fact| fact.run_id == run).peekable();
        assert!(
            for_run.peek().is_some(),
            "this incarnation's spend was exported"
        );
        for fact in for_run {
            assert!(fact_ids.insert(fact.fact_id.clone()));
        }
        assert!(fact_ids
            .iter()
            .all(|id| segments.iter().any(|fact| &fact.fact_id == id)));
        if release {
            rig.caught_up();
            assert_eq!(
                rig.release(Some(owner())).await,
                released(ReleaseState::deleted())
            );
            assert!(rig
                .runtime
                .expiry_markers(&rig.module.key)
                .unwrap()
                .is_empty());
        }
    }
    rig.stop().await;
}

#[tokio::test]
async fn forgetting_keeps_a_refused_first_sends_id_after_its_head_is_discarded() {
    use crate::executor::{StoreRunEnd, StoreRunError, StoreRunJob};
    use broca_core::run::RunError;
    use std::sync::Mutex;

    struct RefuseOnce {
        runner: crate::store_actor::tests::LoopExecutor,
        seen: Mutex<Vec<RunId>>,
    }
    #[async_trait::async_trait]
    impl RunExecutor for RefuseOnce {
        async fn execute_on_store(
            &self,
            job: StoreRunJob,
            out: tokio::sync::mpsc::Sender<broca_core::run::OutputEvent>,
        ) -> StoreRunEnd {
            let first = {
                let mut seen = self.seen.lock().unwrap();
                seen.push(job.req.run_id.clone());
                seen.len() == 1
            };
            if first {
                return StoreRunEnd {
                    parts: job.parts,
                    result: Err(StoreRunError::Admission(RunError::Config(
                        "refuse before writing".into(),
                    ))),
                };
            }
            self.runner.execute_on_store(job, out).await
        }
    }
    let executor = Arc::new(RefuseOnce {
        runner: executor(hello(), None),
        seen: Mutex::new(Vec::new()),
    });
    let rig = retained_with(retention_dir(), Cipher::None, TTL, executor.clone(), None).await;
    expired::raise_forgotten(&root(&rig), 4).unwrap();
    let store = broca_store::SqliteStore::open(rig.module.dir.join("run-index.db")).unwrap();
    index(&rig, &store);
    assert!(!matches!(
        send(&rig, "try again").await,
        SendOutcome::Active { .. } | SendOutcome::Finished { .. }
    ));
    rig.deleted().await;
    let retried = accepted(send(&rig, "try again").await);
    rig.idle().await;
    assert_eq!(
        *executor.seen.lock().unwrap(),
        [retried.clone(), retried.clone()]
    );
    let view = rig
        .runtime
        .current_view(&rig.module.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        retried,
        crate::send_fate::generation_keyed_run_id(view.head(), "try again", 4)
    );
    drop(view);
    rig.stop().await;
}

#[tokio::test]
async fn forgetting_elsewhere_keeps_an_empty_send_key_readable() {
    let rig = retained(Cipher::None, Duration::from_millis(20), None).await;
    expired::raise_forgotten(&root(&rig), 5).unwrap();
    let store = broca_store::SqliteStore::open(rig.module.dir.join("run-index.db")).unwrap();
    index(&rig, &store);
    let run = accepted(send(&rig, "").await);
    rig.idle().await;
    let view = rig
        .runtime
        .current_view(&rig.module.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run, crate::send_fate::lineage_keyed_run_id(view.head(), ""));
    drop(view);
    rig.module.closed().await;
    expired::raise_forgotten(&root(&rig), 6).unwrap();
    assert_eq!(accepted(send(&rig, "").await), run);
    rig.stop().await;
}
