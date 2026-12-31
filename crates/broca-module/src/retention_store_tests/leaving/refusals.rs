//! What a session that was left answers and refuses, and that nothing broca does by itself
//! changes a byte of it.

use super::*;
use crate::store_collect::StoreCollectSweep;
use crate::store_open::{recovery, StoreSlot};

fn send_request(text: &str) -> broca_protocol::request::SubmissionRequest {
    let mut request: broca_protocol::request::SubmissionRequest =
        serde_json::from_value(serde_json::json!({
            "model": {"provider_module_id": "p", "model_id": "m"},
            "input": [{"role": "user", "content": [{"type": "text", "text": text}]}],
        }))
        .unwrap();
    request.principal = Some(owner());
    request
}

impl Rig {
    async fn send(&self, key: &BindIdentity) -> Result<crate::actor::SendOutcome, OpenError> {
        self.registry
            .route_submission(
                key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("r2".into())),
                    request: Box::new(send_request("one more")),
                    kind: crate::executor::RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
    }

    pub(super) async fn compaction(&self, key: &BindIdentity, method: &str) -> String {
        self.registry
            .route_compaction_v2(
                key,
                Some("reserved:compaction".into()),
                method.into(),
                serde_json::value::to_raw_value(&serde_json::json!({})).unwrap(),
            )
            .await
            .unwrap_err()
            .code
    }

    /// Asks for everything that a left session refuses.
    async fn ask_for_everything(&self, key: &BindIdentity) {
        let left = |error: &ServeError| matches!(error, ServeError::SessionLeft);
        let registry = &self.registry;
        let gone = |result: Result<(), OpenError>| {
            assert!(matches!(result, Err(OpenError::SessionLeft)), "{result:?}")
        };
        gone(registry.check_move(key, true));
        gone(registry.check_move(key, false));
        gone(self.send(key).await.map(|_| ()));
        gone(registry.route_warm(key, None).await.map(|_| ()));
        gone(registry.route_status(key).await.map(|_| ()));
        gone(
            registry
                .route_cancel(key, RunId("r1".into()))
                .await
                .map(|_| ()),
        );
        gone(
            registry
                .route_retract(key, broca_protocol::SubmissionId("s".into()))
                .await
                .map(|_| ()),
        );
        gone(
            registry
                .route_session_flush_prefix(key, "flush".into())
                .await
                .map(|_| ()),
        );
        let (sink, _deliveries) = tokio::sync::mpsc::channel(4);
        gone(
            registry
                .route_subscribe(key, crate::fanout::FromCursor::Start, sink)
                .await
                .map(|_| ()),
        );
        use crate::store_reads::{PageRequest, StoreReadRequest};
        for request in [
            StoreReadRequest::Head,
            StoreReadRequest::Page(PageRequest {
                history_version: None,
                after_mid: None,
                from_ordinal: None,
                limit: None,
                include_display_facts: false,
                include_tools: false,
                include_rich_ui: false,
                include_sealed: false,
                include_reply_method: false,
                include_turn_end_word: false,
                without_imported_facts: false,
                page_from: None,
            }),
            StoreReadRequest::Entries { from: 1, limit: 4 },
            StoreReadRequest::HistoryHead { mid: None },
            StoreReadRequest::TagLocation(1),
            StoreReadRequest::Baseline,
            StoreReadRequest::PlanView,
            StoreReadRequest::RunAdmission(RunId("r1".into())),
            StoreReadRequest::DurableView("test"),
        ] {
            let refused = self
                .runtime
                .read_raw(registry, key, request.clone())
                .await
                .err()
                .unwrap();
            assert!(left(&refused), "{request:?}: {refused:?}");
        }
        assert!(self.runtime.closed_position(registry, key).await.is_none());
        for method in ["session.entries", "session.apply_view"] {
            assert_eq!(self.compaction(key, method).await, "session_left");
        }
        let fork = ServeHandler::fork_prepare(registry, key, Some(&owner()))
            .await
            .unwrap_err();
        assert_eq!(fork.code(), "session_left");
        // A sign-in, a late answer and the restart resume the session through its actor.
        assert!(registry
            .resume_held_run(key)
            .await
            .unwrap_err()
            .contains("went on in another session"));
        let (opened, failed) = registry
            .open_registered_sessions(vec![key.clone()], 1)
            .await;
        assert_eq!((opened, failed.len()), (0, 0));
        assert!(registry.open_sessions().is_empty(), "an actor was woken");
    }
}

#[tokio::test]
async fn a_left_session_still_says_what_became_of_its_messages_and_runs() {
    let rig = Rig::new("left-answers", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed_chat(&rig, &key, &[freeze()]).await;
    let run = || RunId("r1".into());
    let me = owner();
    let answers = async || {
        let registry = &rig.registry;
        ServeHandler::check_fate_migration(registry, &key)
            .await
            .unwrap();
        (
            serde_json::to_value(
                ServeHandler::run_status_reply(registry, &key, run())
                    .await
                    .unwrap(),
            )
            .unwrap(),
            format!(
                "{:?}",
                ServeHandler::run_result(registry, &key, run()).await
            ),
            format!(
                "{:?}",
                ServeHandler::send_status(registry, &key, "send-r1", Some(&me)).await
            ),
        )
    };
    let before = answers().await;
    assert!(before.2.contains("Ok"), "{before:?}");
    rig.leave(&key).await.unwrap();
    assert_eq!(answers().await, before);
    assert!(rig.registry.open_sessions().is_empty());
}

#[tokio::test]
async fn nothing_changes_a_byte_of_a_left_session() {
    let rig = Rig::new("left-bytes", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let part = seed_chat(&rig, &key, &[freeze()]).await;
    // Registered for recovery, as a session that crashed is, and for retention's passes.
    let root = CLASS.store_root(&rig.root);
    recovery::register_candidate(&root, &addr(&key)).unwrap();
    crate::retention::store::marks::mark(&root, &addr(&key)).unwrap();
    rig.leave(&key).await.unwrap();
    let left = rig.session_files(&key);
    // One whose run a crash had cut off, which a start would otherwise open to end it.
    let crashed = rig.key("crashed");
    rig.seed_in(CLASS, &crashed, &[started("r1", None)], false)
        .await;
    mark_as_left(&rig, &crashed, true);
    let left_crashed = rig.session_files(&crashed);

    let rig = rig.restarted().await;
    // The first pass completes the list of registered sessions; the second drops this one's
    // registration, so that no later start reads it for that.
    for retired in [0, 1, 0] {
        let recovered = rig.registry.recover_store_crash_orphans().await.unwrap();
        assert!(recovered.failed.is_empty(), "{:?}", recovered.failed);
        assert_eq!((recovered.recovered, recovered.retired), (0, retired));
    }
    rig.ask_for_everything(&key).await;
    let much_later = ENDED_MS + 400 * 24 * 60 * 60 * 1_000;
    for startup in [true, false] {
        assert!(rig
            .service
            .sweep_store(&rig.runtime, much_later, startup)
            .await
            .is_empty());
    }
    // The seal replaced files, which are due for collection long before that.
    let backend = LocalBackend::new(&root);
    let (head, _) = backend.read_stored_head(&addr(&key)).unwrap().unwrap();
    assert!(broca_session_store::session::stored_due(&head, much_later).unwrap());
    let sweep = Arc::new(
        StoreCollectSweep::for_registry(
            &rig.root,
            Arc::new(StoreSlot::loaded(rig.runtime.clone())),
            Arc::new(FileLeaseStore::new(rig.root.join("leases"))),
            rig.registry.clone(),
        )
        .with_clock(Arc::new(move || much_later)),
    );
    let pass = tokio::task::spawn_blocking(move || {
        sweep.sweep_once(&tokio_util::sync::CancellationToken::new())
    })
    .await
    .unwrap();
    assert_eq!((pass.collected, pass.skipped, pass.failed), (0, 1, 0));
    assert_eq!(rig.session_files(&key), left);
    assert_eq!(rig.session_files(&crashed), left_crashed);

    let opened = SealedPart::open(backend, &deployment(), &part)
        .await
        .unwrap();
    assert_eq!(opened.entry(3).await.unwrap().unwrap().ordinal, 3);
}

/// Each arrives once while the session is only frozen and once after it was left. Before, it is
/// answered as a freeze answers it; after, it is refused without a trace.
#[tokio::test]
async fn what_arrives_around_the_leave_is_refused_or_answered_before_it() {
    let rig = Rig::new("left-around", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed_chat(&rig, &key, &[freeze()]).await;
    assert!(matches!(
        rig.send(&key).await.unwrap(),
        crate::actor::SendOutcome::HarnessFrozen
    ));
    rig.registry.route_warm(&key, None).await.unwrap();
    assert_ne!(
        rig.compaction(&key, "session.apply_view").await,
        "session_left"
    );
    // The chat's run has ended, so a wake for a held call finds none and starts nothing.
    let before = rig.session_files(&key);
    rig.registry.resume_held_run(&key).await.unwrap();
    assert_eq!(rig.session_files(&key), before);
    assert!(rig.registry.open_sessions().contains(&key));
    // The actor those opened holds the session while it is left.
    rig.leave(&key).await.unwrap();
    let left = rig.files();
    rig.ask_for_everything(&key).await;
    assert_eq!(rig.files(), left);
}

/// Requests that race the leave are each answered as before it or as after it, and none of them
/// is written once the mark is there.
#[tokio::test]
async fn requests_that_race_the_leave_never_write_after_it() {
    let rig = Arc::new(Rig::new("left-race", Duration::from_secs(600)).await);
    for turn in 0..8 {
        let key = rig.key(&format!("chat-{turn}"));
        seed_chat(&rig, &key, &[freeze()]).await;
        if turn % 2 == 0 {
            rig.registry.actor_for(&key).await.unwrap();
        }
        let (sent, warmed, left) = tokio::join!(
            rig.send(&key),
            rig.registry.route_warm(&key, None),
            rig.leave(&key)
        );
        match sent {
            Ok(crate::actor::SendOutcome::HarnessFrozen) | Err(OpenError::SessionLeft) => {}
            Ok(_) => panic!("a frozen session took a send"),
            Err(error) => panic!("{error:?}"),
        }
        assert!(matches!(warmed, Ok(_) | Err(OpenError::SessionLeft)));
        match left {
            Ok(()) => {}
            // It met an actor that was opening; the caller asks again.
            Err("transient") => rig.leave(&key).await.unwrap(),
            Err(code) => panic!("{code}"),
        }
        let marked = rig.session_files(&key);
        rig.ask_for_everything(&key).await;
        assert_eq!(rig.session_files(&key), marked);
    }
}

#[tokio::test]
async fn an_unreadable_mark_refuses_the_session_instead_of_letting_it_run() {
    let rig = Rig::new("left-damaged", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed_chat(&rig, &key, &[freeze()]).await;
    rig.leave(&key).await.unwrap();
    let path = left::left_path(&rig.root, &addr(&key).0);
    let later = std::fs::read_to_string(&path)
        .unwrap()
        .replace("\"version\":1", "\"version\":2");
    std::fs::write(&path, later).unwrap();
    let before = rig.files();
    for write in [false, true] {
        assert!(matches!(
            rig.registry.check_move(&key, write),
            Err(OpenError::Open(_))
        ));
    }
    assert!(matches!(
        rig.registry.actor_for(&key).await,
        Err(OpenError::Open(_))
    ));
    assert_eq!(rig.leave(&key).await, Err("transient"));
    assert!(rig.release(&key).await.is_err());
    assert_eq!(rig.files(), before);
}

/// Whether the mark is this session's is decided by its head. While that can't be read, the
/// session is still taken for the one that was left.
#[tokio::test]
async fn a_left_session_whose_head_is_unreadable_stays_left() {
    let rig = Rig::new("left-damaged-head", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed_chat(&rig, &key, &[freeze()]).await;
    rig.leave(&key).await.unwrap();
    let head =
        broca_records::session_storage::session_storage_head(&rig.root, CLASS, &addr(&key).0);
    std::fs::write(&head, b"not a head").unwrap();
    let before = rig.files();
    for write in [false, true] {
        assert!(matches!(
            rig.registry.check_move(&key, write),
            Err(OpenError::SessionLeft)
        ));
    }
    assert!(matches!(
        rig.registry.actor_for(&key).await,
        Err(OpenError::SessionLeft)
    ));
    assert_eq!(rig.files(), before);
}

/// Once the session was left, its move can't be given up and it can't be frozen again, whatever
/// move asks and also after a restart. Whether it was left is told only to its owner.
#[tokio::test]
async fn a_left_session_is_neither_frozen_again_nor_released_from_its_freeze() {
    use crate::harness_move::{AbortRequest, MoveCaller, MoveRefusal, MoveRequest};
    use cortexkit_role_llm_runner::sealed::FreezeRequest;
    let rig = Rig::new("left-freeze", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed_chat(&rig, &key, &[freeze()]).await;
    // An actor that is open when the session is left closes.
    rig.registry.actor_for(&key).await.unwrap();
    rig.leave(&key).await.unwrap();
    let before = rig.files();
    for rig in [&rig, &rig.restarted().await] {
        for (principal, refusal) in [
            (Some(owner()), MoveRefusal::Left),
            (Some(module("somebody-else")), MoveRefusal::NotPermitted),
            (None, MoveRefusal::NotPermitted),
        ] {
            for (move_id, request_key) in [(MOVE, "freeze-one"), (MOVE, "k"), ("move-two", "k")] {
                let abort = AbortRequest {
                    move_id: move_id.into(),
                    request_key: request_key.into(),
                };
                for request in [
                    MoveRequest::Freeze(FreezeRequest::new(move_id, request_key)),
                    MoveRequest::Abort(abort),
                ] {
                    let caller = MoveCaller {
                        principal: principal.clone(),
                        scope: SendScope::Internal,
                    };
                    assert_eq!(
                        rig.registry.route_harness_move(&key, caller, request).await,
                        Err(refusal.clone())
                    );
                }
            }
        }
    }
    assert_eq!(rig.files(), before);
}
