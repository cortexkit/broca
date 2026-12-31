use super::*;
use broca_core::provider::StubProvider;
use broca_module::executor::{RunExecutor, StoreRunEnd, StoreRunError, StoreRunJob, StoreRunMode};
use broca_module::late_results_puller::{NoticeOutcome, YieldedCall};
use broca_module::store_open::{StoreRuntimeSetup, StoreSlot};
use broca_module::{LineageRegistry, ServeHandler};
use broca_protocol::{NormalizedEvent, ProviderControl, RunId};
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::*;
use broca_session_store::session::Session;

struct NoRuns;

#[async_trait::async_trait]
impl broca_module::executor::RunExecutor for NoRuns {}

struct NoticeRun(StubProvider);

#[async_trait::async_trait]
impl RunExecutor for NoticeRun {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: tokio::sync::mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        let StoreRunJob {
            mut req,
            control,
            mut writer,
            mut parts,
            mode,
            ..
        } = job;
        assert_eq!(
            mode,
            StoreRunMode::Fresh,
            "the acknowledged notice must not revive the old run"
        );
        let tools = broca_core::StubToolPlane::new();
        let seams = broca_session_loop::Seams {
            ordered: control.ordered_display.as_deref(),
            steer_yields: None,
            provider: &self.0,
            tools: &tools,
            bind: req.session.clone(),
            out: Some(&out),
            cancel: control.cancel.clone().unwrap_or_default(),
            stop: control.stop_requested.clone().unwrap_or_default(),
            held: None,
            approval: &broca_core::AllowAll,
            hook_plane: None,
            now_ms: &|| broca_core::clock::epoch_millis().unwrap(),
            session_address: None,
            compaction_plane: None,
            compaction_session: None,
            compaction_changes: false,
            keep_warm: None,
            account_reports: None,
            max_same_account_wait: Default::default(),
            auth_selection: None,
            step_progress: None,
            accepting_drain: control.accepting_drain.clone(),
            model_call_ready: None,
            shutdown_seal: None,
            pause_for_auth_at_start: None,
            account_continue: None,
        };
        let result = match broca_session_loop::admit::admission(
            &mut req,
            &control,
            &self.0,
            writer.operations(),
            Some(1),
        ) {
            Ok(admission) => {
                broca_session_loop::run(&mut writer, parts.as_mut(), admission, &seams)
                    .await
                    .map_err(StoreRunError::Loop)
            }
            Err(error) => Err(StoreRunError::Admission(error)),
        };
        StoreRunEnd { parts, result }
    }
}

const RUN: &str = "run-yielded";
const BATCH: &str = "batch-yielded";
const PROVIDER: &str = "test-tools";
const KEY: &str = "yielded:1";

fn handed_back_records() -> Vec<Record> {
    let id = ToolCallId("ask-1".into());
    vec![
        Record::RunStart(Box::new(RunStart {
            run_id: RUN.into(),
            model: broca_protocol::ModelHandle::new("stub", "model"),
            setup: vec![],
            renderer_version: 1,
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: None,
            written_at_ms: None,
            session_class: None,
            retention_secs: None,
            title: None,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: None,
            run_choices: Some(json!({"config": {
                "tools": [],
                "tool_choice": {"type": "auto"},
                "generation": {},
                "response_format": {"type": "text"},
                "context_epoch": 0,
            }})),
            origin: None,
            principal: Some(
                serde_json::to_value(broca_protocol::BindPrincipal::Reserved {
                    module_id: "owner".into(),
                })
                .unwrap(),
            ),
            scope: None,
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
            imported_ids: None,
            render_identity: None,
            model_follow: None,
            refuse_spend_limit: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        })),
        Record::BatchStart(BatchStart {
            run_id: RUN.into(),
            batch_id: BATCH.into(),
            step_id: 1,
            planned: vec![id.clone()],
            mid: None,
            shown_tags: vec![],
        }),
        Record::ToolIntent(ToolIntent {
            run_id: RUN.into(),
            batch_id: BATCH.into(),
            tool_call_id: id.clone(),
            tool_name: Some("ask".into()),
            module_id: Some(PROVIDER.into()),
            args_digest: broca_session_store::codec::Digest([0; 32]),
            args: None,
            call_key: Some(KEY.into()),
            approval_digest: None,
            dispatched_at_ms: None,
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
        Record::ToolOutcome(ToolOutcome {
            run_id: RUN.into(),
            batch_id: BATCH.into(),
            tool_call_id: id,
            yielded_by: Some(PROVIDER.into()),
            display_fact: None,
            activity_watermark_ms: None,
            unsent_intent_key: None,
            outcome: CallOutcome::Completed,
            result_digest: broca_session_store::codec::Digest([0; 32]),
            is_error: false,
            reason: None,
            finished_at_ms: None,
            detail: None,
            hooks: None,
            call_key: None,
        }),
        Record::BatchEnd(BatchEnd {
            run_id: RUN.into(),
            batch_id: BATCH.into(),
        }),
        Record::RunEnd(RunEnd {
            run_id: RUN.into(),
            reason: broca_protocol::RunFinishReason::Completed,
            usage: None,
            ts_ms: None,
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }),
    ]
}

#[derive(Default)]
struct NoticeFeed {
    acknowledged: AtomicBool,
    ack: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl LateResultsFeed for NoticeFeed {
    async fn pull(
        &self,
        _: &str,
        since: Option<&Cursor>,
        _: Option<u32>,
    ) -> Result<FeedReply, FeedError> {
        Ok(FeedReply {
            entries: if since.is_none() {
                vec![LateEntry::new(
                    "result",
                    "reserved:broca",
                    "ref",
                    1,
                    "reserved:broca",
                    KEY,
                    "late-result",
                    1,
                )
                .with_result(json!({"content":[{"type":"text","text":"late answer"}]}))]
            } else {
                vec![]
            },
            cursor: Cursor {
                provider_incarnation: "inc".into(),
                seq: 1,
            },
            more: false,
        })
    }

    async fn ack(&self, _: &str, through: &Cursor) -> Result<(), FeedError> {
        assert_eq!(through.seq, 1);
        self.acknowledged.store(true, Ordering::SeqCst);
        self.ack.notify_one();
        Ok(())
    }
}

struct NoticeDelivery {
    inner: SlotDelivery,
    attempted: tokio::sync::mpsc::UnboundedSender<Result<NoticeOutcome, String>>,
}

#[async_trait::async_trait]
impl HeldDelivery for NoticeDelivery {
    async fn deliver_outcome(
        &self,
        _: &LateResultRegistration,
        _: &ToolCallId,
        _: broca_module::late_results_puller::LateAnswer<'_>,
    ) -> Result<broca_module::late_results_puller::HeldDeliveryOutcome, String> {
        panic!("a handed-back result must be delivered as a notice")
    }

    async fn notice(
        &self,
        registration: &LateResultRegistration,
        call: &YieldedCall,
        entry: broca_module::late_results_puller::LateAnswer<'_>,
    ) -> Result<NoticeOutcome, String> {
        let result = self.inner.notice(registration, call, entry).await;
        let _ = self.attempted.send(result.clone());
        result
    }
}

#[tokio::test]
async fn late_notice_intake_does_not_ack_a_failed_order_commit() {
    late_notice_with_failed_commit(false, false).await;
}

#[tokio::test]
async fn harness_freeze_late_notice_intake_does_not_ack_a_failed_order_commit() {
    late_notice_with_failed_commit(true, false).await;
}

#[tokio::test]
async fn late_notice_for_another_chat_gives_only_an_unknown_outcome_after_reopen() {
    late_notice_with_failed_commit(false, true).await;
}

/// The call of an ended run was handed back, and its result comes after the coordinator heard that
/// the frozen chat is idle, in a process that started after the first one was killed. The result is
/// stored and acknowledged, no run starts, and the chat is still idle. After the abort it goes the
/// way of any such notice: the next turn takes it.
#[tokio::test]
async fn harness_freeze_late_result_after_the_idle_answer_and_a_kill_starts_nothing() {
    use broca_module::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRequest};
    use cortexkit_role_llm_runner::sealed::{FreezeAnswer, FreezeRequest};

    async fn ask(
        registry: &LineageRegistry,
        bind: &BindIdentity,
        request: MoveRequest,
    ) -> MoveAnswer {
        let caller = MoveCaller {
            principal: Some(broca_protocol::BindPrincipal::Reserved {
                module_id: "owner".into(),
            }),
            scope: broca_protocol::SendScope::Unstamped,
        };
        let answer = registry.route_harness_move(bind, caller, request);
        answer.await.unwrap()
    }
    async fn frozen(registry: &LineageRegistry, bind: &BindIdentity) -> FreezeAnswer {
        let request = FreezeRequest::new("move-one", "freeze-one");
        match ask(registry, bind, MoveRequest::Freeze(request)).await {
            MoveAnswer::Freeze(answer) => answer,
            _ => panic!("a freeze is answered as one"),
        }
    }
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }

    let scratch = |name: &str| {
        broca_test_support::scratch_root().join(format!("late-idle-{}-{name}", std::process::id()))
    };
    let (before, root) = (scratch("before"), scratch("after"));
    let store_root = broca_records::session_storage::StorageClass::Ordinary.store_root(&before);
    let bind = BindIdentity::new(before.join("project"), "runner", "yielded");
    let triple = SessionTriple {
        project_root: bind.project_root.display().to_string(),
        harness: bind.harness.clone(),
        session: bind.session.clone(),
    };
    let mut session = Session::create(
        LocalBackend::for_state_root(&store_root, &before),
        SessionAddr(broca_core::session_addr(&bind)),
        triple,
        &DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    session.append(&handed_back_records(), true).await.unwrap();
    session.close().await.unwrap();
    let killed = registry(&before, Arc::new(NoRuns)).await;
    let answer = frozen(&killed, &bind).await;
    assert!(answer.idle, "{answer:?}");
    assert_eq!(answer.queued, 0);
    // What a kill right after the answer leaves on the disk.
    copy(
        &before.join(broca_records::SESSION_STORAGE_DIR),
        &root.join(broca_records::SESSION_STORAGE_DIR),
    );
    assert!(killed.stop_and_seal().await);

    let registry = self::registry(&root, Arc::new(NoRuns)).await;
    let resumer = Arc::new(LateBoundResumer::default());
    resumer.bind(registry.clone());
    let store = Arc::new(LateResultsStore::open(&root.join("late-results.db")).unwrap());
    let mut registration = registration(KEY.into(), &bind);
    registration.module = PROVIDER.into();
    store.register_calls(&[registration]).unwrap();
    let feed = Arc::new(NoticeFeed::default());
    let delivery = Arc::new(SlotDelivery::new(
        HeldSlots::new(),
        resumer,
        Arc::new(broca_subc::late_entry_tool_result),
    ));
    let intake = LateResultsIntake::new(store, "broca", delivery, feed.clone());
    intake.set_session_store(registry.store_runtime().unwrap());
    intake.set_registry(registry.clone());
    intake.wake_puller(PROVIDER);
    broca_test_support::wait_for("the stored result's ack", feed.ack.notified(), || {
        format!("not delivered: {:?}", intake.stuck_deliveries())
    })
    .await;

    let after = frozen(&registry, &bind).await;
    assert!(after.idle, "{after:?}");
    assert_eq!((after.queued, &after.paused), (1, &None));
    let runtime = registry.store_runtime().unwrap();
    let view = runtime.current_view(&bind).await.unwrap().unwrap();
    assert_eq!(view.operations.owner.episodes, 1, "no run started");
    let submission = view.operations.queue[0].submission_id.clone();
    drop(view);

    let abort = MoveRequest::Abort(AbortRequest {
        move_id: "move-one".into(),
        request_key: "abort-one".into(),
    });
    assert_eq!(ask(&registry, &bind, abort).await, MoveAnswer::Aborted);
    assert!(registry.stop_and_seal().await);
    drop(intake);
    drop(registry);
    take_notice_on_next_turn(&root, &bind, &submission, false).await;
    let _ = std::fs::remove_dir_all(&before);
    let _ = std::fs::remove_dir_all(&root);
}

/// An opener for sessions that are there but can't be opened at the moment.
struct CannotOpenNow(Arc<StoreSlot>);

#[async_trait::async_trait]
impl broca_module::registry::LineageOpener for CannotOpenNow {
    fn store_slot(&self) -> &Arc<StoreSlot> {
        &self.0
    }

    async fn open(
        &self,
        _: &BindIdentity,
        _: u64,
        _: broca_module::registry::RegistryHandle,
    ) -> Result<broca_module::registry::ActorHandle, broca_module::registry::OpenError> {
        Err(broca_module::registry::OpenError::Open(
            "the storage is busy".into(),
        ))
    }
}

/// A handed-back call's result arrives while its chat can't be opened, and the error doesn't say
/// whether that is temporary. The delivery is reported as failed, so the result stays in the feed,
/// and it is taken once the chat opens again.
#[tokio::test]
async fn a_late_notice_is_kept_while_its_session_cannot_be_opened() {
    use broca_module::held_slots::LateNotice;

    let root =
        broca_test_support::scratch_root().join(format!("late-unopened-{}", std::process::id()));
    let store_root = broca_records::session_storage::StorageClass::Ordinary.store_root(&root);
    let bind = BindIdentity::new(root.join("project"), "runner", "yielded");
    let triple = SessionTriple {
        project_root: bind.project_root.display().to_string(),
        harness: bind.harness.clone(),
        session: bind.session.clone(),
    };
    let mut session = Session::create(
        LocalBackend::for_state_root(&store_root, &root),
        SessionAddr(broca_core::session_addr(&bind)),
        triple,
        &DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    session.append(&handed_back_records(), true).await.unwrap();
    session.close().await.unwrap();

    let notice = || LateNotice {
        carrier: PROVIDER.into(),
        call_key: KEY.into(),
        text: "late answer".into(),
    };
    let slot = store_slot(&root, Arc::new(NoRuns)).await;
    let resumer = LateBoundResumer::default();
    resumer.bind(Arc::new(LineageRegistry::new(Arc::new(CannotOpenNow(
        slot.clone(),
    )))));
    let refused = resumer
        .deliver_late_notice(&bind, notice())
        .await
        .expect_err("a failure that may pass is tried again");
    assert!(refused.contains("the storage is busy"), "{refused}");

    let registry = registry_over(&root, Arc::new(NoRuns), slot);
    let resumer = LateBoundResumer::default();
    resumer.bind(registry.clone());
    assert_eq!(
        resumer.deliver_late_notice(&bind, notice()).await,
        Ok(NoticeOutcome::Delivered)
    );
    assert!(registry.stop_and_seal().await);
    let _ = std::fs::remove_dir_all(&root);
}

async fn registry(root: &std::path::Path, executor: Arc<dyn RunExecutor>) -> Arc<LineageRegistry> {
    let slot = store_slot(root, executor.clone()).await;
    registry_over(root, executor, slot)
}

async fn store_slot(root: &std::path::Path, executor: Arc<dyn RunExecutor>) -> Arc<StoreSlot> {
    let slot = Arc::new(StoreSlot::awaiting_key(root, None).creating(Cipher::None));
    slot.open_without_key(&StoreRuntimeSetup {
        outgoing_receipts: None,
        state_root: root.to_path_buf(),
        run_index: None,
        executor,
        idle_ttl: std::time::Duration::from_secs(600),
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing: None,
        run_events: None,
        send_states: None,
        part_folders: Vec::new(),
    })
    .await
    .unwrap();
    slot
}

fn registry_over(
    root: &std::path::Path,
    executor: Arc<dyn RunExecutor>,
    slot: Arc<StoreSlot>,
) -> Arc<LineageRegistry> {
    Arc::new(LineageRegistry::new(Arc::new(
        broca_module::DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            executor,
            slot,
        ),
    )))
}

async fn late_notice_with_failed_commit(frozen: bool, mismatch: bool) {
    let root = broca_test_support::scratch_root().join(format!(
        "late-notice-{}-{frozen}-{mismatch}",
        std::process::id()
    ));
    let store_root = broca_records::session_storage::StorageClass::Ordinary.store_root(&root);
    let bind = BindIdentity::new(root.join("project"), "runner", "yielded");
    let addr = SessionAddr(broca_core::session_addr(&bind));
    let triple = SessionTriple {
        project_root: bind.project_root.display().to_string(),
        harness: bind.harness.clone(),
        session: bind.session.clone(),
    };
    let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let (backend, address) = (
        LocalBackend::for_state_root(&store_root, &root),
        addr.clone(),
    );
    let mut session = Session::create(backend, address, triple.clone(), &deployment, false)
        .await
        .unwrap();
    let mut records = handed_back_records();
    if frozen {
        records.push(Record::HarnessFrozen(HarnessFrozen {
            move_id: "move-one".into(),
            request_key: "freeze-one".into(),
        }));
    }
    session.append(&records, true).await.unwrap();
    drop(session);

    let registry = registry(&root, Arc::new(NoRuns)).await;
    registry.actor_for(&bind).await.unwrap();
    let resumer = Arc::new(LateBoundResumer::default());
    resumer.bind(registry.clone());
    let store = Arc::new(LateResultsStore::open(&root.join("late-results.db")).unwrap());
    let mut registration = registration(KEY.into(), &bind);
    registration.module = PROVIDER.into();
    if mismatch {
        registration.scope = Some(
            serde_json::from_value(json!({
                "owner": { "kind": "reserved", "module_id": "other" },
                "ref": "ref", "scope_epoch": 1,
            }))
            .unwrap(),
        );
    }
    store.register_calls(&[registration]).unwrap();
    let feed = Arc::new(NoticeFeed::default());
    let (attempted, mut attempts) = tokio::sync::mpsc::unbounded_channel();
    let delivery = Arc::new(NoticeDelivery {
        inner: SlotDelivery::new(
            HeldSlots::new(),
            resumer,
            Arc::new(broca_subc::late_entry_tool_result),
        ),
        attempted,
    });
    let intake = LateResultsIntake::new(store.clone(), "broca", delivery, feed.clone());
    intake.set_session_store(registry.store_runtime().unwrap());
    intake.set_registry(registry.clone());

    // The ordered-send commit syncs the recovery marker before it can append the queue batch.
    // A directory in the marker's place fails that write without changing the existing WAL.
    let marker = store_root.join("recovery-candidates").join(&addr.0);
    std::fs::create_dir_all(&marker).unwrap();
    intake.wake_puller(PROVIDER);
    for _ in 0..3 {
        let failed = broca_test_support::wait_for("the notice attempt", attempts.recv(), || {
            format!("acknowledged: {}", feed.acknowledged.load(Ordering::SeqCst))
        })
        .await
        .unwrap();
        if let Ok(NoticeOutcome::Refused(reason)) = &failed {
            assert!(reason.contains("could not save your message"), "{reason}");
            // A permanent refusal settles the feed entry without a notice. Observe whether
            // intake actually acknowledges this failure, rather than only testing its label.
            broca_test_support::wait_for("the refused notice's ack", feed.ack.notified(), || {
                format!("notice attempt: {failed:?}")
            })
            .await;
        }
        assert!(
            !feed.acknowledged.load(Ordering::SeqCst),
            "intake acknowledged the result after the failed notice commit: {failed:?}"
        );
        assert!(
            failed.is_err(),
            "the failed commit must pin the result: {failed:?}"
        );
        intake.wake_puller(PROVIDER);
    }
    broca_test_support::wait_until("the late result is pinned", || async {
        if intake.stuck_deliveries().is_empty() {
            Err("awaiting failed commit".into())
        } else {
            Ok(())
        }
    })
    .await;
    assert!(!feed.acknowledged.load(Ordering::SeqCst));
    assert!(store
        .feed(PROVIDER)
        .unwrap()
        .is_none_or(|row| row.position.is_none()));
    std::fs::remove_dir(&marker).unwrap();
    intake.wake_puller(PROVIDER);
    broca_test_support::wait_for("the committed notice's ack", feed.ack.notified(), || {
        format!(
            "remaining delivery failures: {:?}",
            intake.stuck_deliveries()
        )
    })
    .await;
    assert!(registry.stop_and_seal().await);
    drop(intake);
    drop(registry);

    // Nothing from the original puller or actor supplies the notice on reopen.
    let reopened = self::registry(&root, Arc::new(NoRuns)).await;
    reopened.actor_for(&bind).await.unwrap();
    let runtime = reopened.store_runtime().unwrap();
    let view = runtime.current_view(&bind).await.unwrap().unwrap();
    assert_eq!(view.operations.harness_freeze.is_some(), frozen);
    assert_eq!(
        view.operations.owner.episodes, 1,
        "a notice is not a new run"
    );
    assert_eq!(view.operations.queue.len(), 1);
    let queued = &view.operations.queue[0];
    assert_eq!(queued.waits_for_run, Some(true));
    assert_eq!(
        queued.send_id.as_deref(),
        Some(broca_module::late_results_puller::notice_send_id(KEY).as_str())
    );
    let submission_id = queued.submission_id.clone();
    assert!(reopened.stop_and_seal().await);
    drop(reopened);
    if frozen {
        let mut session = Session::load(
            LocalBackend::for_state_root(&store_root, &root),
            addr,
            &triple,
            &deployment,
        )
        .await
        .unwrap();
        session
            .append(
                &[Record::HarnessThawed(HarnessThawed {
                    move_id: "move-one".into(),
                    request_key: "abort-one".into(),
                })],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();
    }
    take_notice_on_next_turn(&root, &bind, &submission_id, mismatch).await;
    // Windows keeps the folder while a puller of this process still has its database open.
    let _ = std::fs::remove_dir_all(&root);
}

async fn take_notice_on_next_turn(
    root: &std::path::Path,
    bind: &BindIdentity,
    submission: &str,
    mismatch: bool,
) {
    use broca_protocol::{AssistantMessage, FinishReason, MessageId, Usage};
    let executor = Arc::new(NoticeRun(StubProvider::new(vec![vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId("follow-up-answer".into()),
                content: vec![broca_protocol::content::ContentBlock::Text {
                    text: "done".into(),
                }],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage::default(),
            finish_reason: FinishReason::Stop,
            retries_used: 0,
        }),
    ]])));
    let registry = registry(root, executor.clone()).await;
    registry.actor_for(bind).await.unwrap();
    assert!(
        executor.0.calls().is_empty(),
        "the notice alone cannot start a turn"
    );
    let run = RunId("owner-follow-up".into());
    let params: broca_wire::SendParams = serde_json::from_value(json!({
        "prompt":"read the pending notice",
        "model":{"provider":"stub", "model":"model"},
    }))
    .unwrap();
    let mut send =
        crate::wire::SendParamsExt::into_send_request(params, bind.clone(), run.clone()).unwrap();
    send.request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "owner".into(),
    });
    registry.send(send).await.unwrap();
    broca_test_support::wait_until("the owner turn has consumed the notice", || async {
        let status = registry.run_status(bind, run.clone()).await.unwrap();
        let status = serde_json::to_value(status).unwrap();
        if status["state"] == "completed" {
            Ok(())
        } else {
            Err(status.to_string())
        }
    })
    .await;
    assert!(registry.stop_and_seal().await);
    let runtime = registry.store_runtime().unwrap();
    let view = runtime.current_view(bind).await.unwrap().unwrap();
    assert!(view.operations.harness_freeze.is_none());
    assert_eq!(view.operations.owner.episodes, 2);
    assert!(view.operations.queue.is_empty());
    let records = view.records_from(0).await.unwrap();
    assert_eq!(records.iter().filter(|(_, record)| matches!(record,
        Record::Delivery(delivery) if delivery.submission_id == submission && delivery.run_id == run.0
    )).count(), 1);
    let calls = executor.0.calls();
    assert_eq!(calls.len(), 1);
    let prompt = serde_json::to_string(&calls[0].prompt).unwrap();
    assert_eq!(
        prompt.matches("late answer").count(),
        usize::from(!mismatch)
    );
    // Error rendering includes both the warning and a separate code line.
    for field in [
        "outcome_unknown: this tool call was sent and may have run",
        "code: outcome_unknown",
    ] {
        assert_eq!(
            prompt.matches(field).count(),
            usize::from(mismatch),
            "{prompt}"
        );
    }
    if mismatch {
        assert!(!prompt.contains("has now failed"));
    }
}

mod saved_result {
    use super::*;
    use broca_core::provider::StubProvider;
    use broca_core::tool_plane::{
        BatchCtx, DispatchKey, DispatchResult, ProviderHeldReply, ToolPlane, ToolPlaneError,
    };
    use broca_module::executor::{
        RunExecutor, StoreRunEnd, StoreRunError, StoreRunJob, StoreRunMode,
    };
    use broca_module::store_open::StoreRuntime;
    use broca_module::ServeHandler;
    use broca_protocol::provider::ProviderControl;
    use broca_protocol::{
        AssistantMessage, ContentBlock, FinishReason, MessageId, NormalizedEvent, RunId, ToolResult,
    };
    use std::sync::atomic::AtomicUsize;

    const SENTINEL: &str = "fixture-provider-reason-49d54d0c-plain";
    const CIPHER: Cipher = Cipher::XChaCha20Poly1305;

    #[derive(Default)]
    struct HoldingTool(AtomicUsize);

    #[async_trait::async_trait]
    impl ToolPlane for HoldingTool {
        async fn batch_started(
            &self,
            _: &BatchCtx,
            _: &[broca_protocol::ToolCall],
            _: &broca_core::ToolManifest,
        ) -> Result<(), ToolPlaneError> {
            Ok(())
        }

        async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
            Ok(())
        }

        fn dispatch_target(&self, _: &BatchCtx, _: &ToolCallId) -> Option<String> {
            Some(PROVIDER.into())
        }

        async fn dispatch(&self, _: &BatchCtx, _: &broca_protocol::ToolCall) -> DispatchResult {
            panic!("a held call must have a durable key")
        }

        async fn dispatch_keyed(
            &self,
            _: &BatchCtx,
            call: &broca_protocol::ToolCall,
            key: DispatchKey<'_>,
        ) -> DispatchResult {
            self.0.fetch_add(1, Ordering::SeqCst);
            key.held_recorder
                .unwrap()
                .sync_held(&ProviderHeldReply {
                    tool_call_id: call.tool_call_id.clone(),
                    call_key: key.call_key.into(),
                    module: PROVIDER.into(),
                    // A person's call, so that the freeze keeps its result until the thaw.
                    reason: "consent".into(),
                    detail_digest: None,
                })
                .await
                .unwrap();
            std::future::pending().await
        }
    }

    struct LoopFixture {
        provider: StubProvider,
        tool: HoldingTool,
        slots: Arc<HeldSlots>,
    }

    #[async_trait::async_trait]
    impl RunExecutor for LoopFixture {
        fn provider_held_lifecycle(
            &self,
        ) -> Option<Arc<dyn broca_core::tool_plane::ProviderHeldLifecycle>> {
            Some(self.slots.clone())
        }

        async fn execute_on_store(
            &self,
            mut job: StoreRunJob,
            out: tokio::sync::mpsc::Sender<broca_core::OutputEvent>,
        ) -> StoreRunEnd {
            let result = async {
                use broca_session_loop::run;
                let control = &job.control;
                let seams = run::Seams {
                    ordered: None,
                    steer_yields: None,
                    provider: &self.provider,
                    tools: &self.tool,
                    bind: job.req.session.clone(),
                    out: Some(&out),
                    cancel: control.cancel.clone().unwrap_or_default(),
                    stop: control.stop_requested.clone().unwrap_or_default(),
                    held: Some(self.slots.as_ref()),
                    approval: &broca_core::AllowAll,
                    hook_plane: None,
                    now_ms: &|| 1,
                    session_address: None,
                    compaction_plane: None,
                    compaction_session: None,
                    compaction_changes: true,
                    keep_warm: None,
                    account_reports: None,
                    max_same_account_wait: Default::default(),
                    auth_selection: None,
                    step_progress: None,
                    accepting_drain: control.accepting_drain.clone(),
                    model_call_ready: None,
                    shutdown_seal: None,
                    pause_for_auth_at_start: None,
                    account_continue: None,
                };
                match job.mode {
                    StoreRunMode::Fresh => {
                        let admission = broca_session_loop::admit::admission(
                            &mut job.req,
                            control,
                            &self.provider,
                            job.writer.operations(),
                            Some(1),
                        )
                        .map_err(StoreRunError::Admission)?;
                        run::run(&mut job.writer, job.parts.as_mut(), admission, &seams).await
                    }
                    StoreRunMode::Resume => {
                        run::resume(&mut job.writer, job.parts.as_ref(), &seams).await
                    }
                    mode => panic!("unexpected mode: {mode:?}"),
                }
                .map_err(StoreRunError::Loop)
            }
            .await;
            StoreRunEnd {
                parts: job.parts,
                result,
            }
        }
    }

    fn step(id: &str, content: ContentBlock, finish_reason: FinishReason) -> Vec<NormalizedEvent> {
        vec![
            NormalizedEvent::Control(ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: MessageId(id.into()),
                    content: vec![content],
                },
            }),
            NormalizedEvent::Control(ProviderControl::Finished {
                usage: Default::default(),
                finish_reason,
                retries_used: 0,
            }),
        ]
    }

    struct Chat {
        root: PathBuf,
        bind: BindIdentity,
        addr: SessionAddr,
        triple: SessionTriple,
        deployment: DeploymentKey,
    }

    impl Drop for Chat {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    impl Chat {
        fn new(tag: &str) -> Self {
            let root = broca_test_support::scratch_root()
                .join(format!("saved-feed-{tag}-{}", std::process::id()));
            let bind = BindIdentity::new(root.join("project"), "runner", tag);
            Self {
                root,
                addr: SessionAddr(broca_core::session_addr(&bind)),
                triple: SessionTriple {
                    project_root: bind.project_root.display().to_string(),
                    harness: bind.harness.clone(),
                    session: bind.session.clone(),
                },
                bind,
                deployment: DeploymentKey::new(1, &[7; 32]).creating(CIPHER),
            }
        }

        /// The chat as a later process finds it without the late-results database: a copy of its
        /// folder. A puller of the earlier boot still has the file open, and Windows deletes no
        /// open file.
        fn after_losing_its_database(&self) -> Self {
            fn copy(from: &Path, to: &Path) {
                std::fs::create_dir_all(to).unwrap();
                for entry in std::fs::read_dir(from).unwrap() {
                    let entry = entry.unwrap();
                    let name = entry.file_name();
                    let name = name.to_str().unwrap();
                    if name.starts_with(LATE_RESULTS_DB) || name == "leases" {
                        continue;
                    }
                    if entry.file_type().unwrap().is_dir() {
                        copy(&entry.path(), &to.join(name));
                    } else {
                        std::fs::copy(entry.path(), to.join(name)).unwrap();
                    }
                }
            }
            let root = self.root.with_extension("lost");
            copy(&self.root, &root);
            Self {
                root,
                bind: self.bind.clone(),
                addr: self.addr.clone(),
                triple: self.triple.clone(),
                deployment: self.deployment.duplicate_for_worker(),
            }
        }

        async fn open(
            &self,
            slots: Arc<HeldSlots>,
            steps: Vec<Vec<NormalizedEvent>>,
        ) -> (Arc<broca_module::LineageRegistry>, Arc<LoopFixture>) {
            let executor = Arc::new(LoopFixture {
                provider: StubProvider::new(steps),
                tool: HoldingTool::default(),
                slots,
            });
            let runtime = StoreRuntime::open(
                &self.root,
                self.deployment.duplicate_for_worker(),
                executor.clone(),
                Duration::from_secs(600),
            )
            .await
            .unwrap();
            let registry = Arc::new(broca_module::LineageRegistry::new(Arc::new(
                broca_module::DefaultOpener::new(
                    Arc::new(broca_core::FileLeaseStore::new(self.root.join("leases"))),
                    executor.clone(),
                    Arc::new(StoreSlot::loaded(Arc::new(runtime))),
                ),
            )));
            registry.enable_restart_resumes();
            (registry, executor)
        }

        fn backend(&self) -> LocalBackend {
            LocalBackend::for_state_root(
                broca_records::session_storage::StorageClass::Ordinary.store_root(&self.root),
                &self.root,
            )
        }

        async fn load(&self) -> Session<LocalBackend> {
            Session::load(
                self.backend(),
                self.addr.clone(),
                &self.triple,
                &self.deployment,
            )
            .await
            .unwrap()
        }

        async fn make_hold(&self, frozen: bool) -> LateResultRegistration {
            use broca_module::actor::{SendKey, SendOutcome};
            let read = ContentBlock::ToolCall(broca_protocol::ToolCall {
                tool_call_id: ToolCallId("c1".into()),
                tool_name: "read".into(),
                input: json!({}).into(),
                thought_signature: None,
                provider_state: None,
            });
            let (registry, executor) = self
                .open(
                    HeldSlots::new(),
                    vec![step("m1", read, FinishReason::ToolCalls)],
                )
                .await;
            let req = serde_json::from_value(json!({
                "model": {"provider_module_id": "stub", "model_id": "m"},
                "input": [{"role": "user", "content": [{"type": "text", "text": "fixture"}]}],
                "tools": [{"name": "read", "description": "reads a file", "input_schema": {"type": "object"}}],
                "policy_allowed": ["read"],
                "stop_when": [{"type": "step_count", "n": 3}],
            })).unwrap();
            assert!(matches!(
                registry
                    .route_submission(
                        &self.bind,
                        broca_module::session_cmd::ActorSend {
                            opening_agent_id: None,
                            list_wait: Default::default(),
                            session_class: None,
                            retention: None,
                            stop_sequences_named: false,
                            conversation_key: None,
                            title: None,
                            run_id: Some(RunId(RUN.into())),
                            request: Box::new(req),
                            kind: broca_module::RunKind::FreshOrResume,
                            key: SendKey::Minted,
                            skip_materialization: false,
                            delivery: broca_protocol::Delivery::Queue,
                            plan: None,
                            order: None,
                        },
                    )
                    .await
                    .unwrap(),
                SendOutcome::Active { .. }
            ));
            broca_test_support::wait_until("fixture parks on its provider hold", || async {
                let status = serde_json::to_value(
                    registry
                        .run_status(&self.bind, RunId(RUN.into()))
                        .await
                        .unwrap(),
                )
                .unwrap();
                if status["held_calls"][0]["call_key"].is_string() {
                    Ok(())
                } else {
                    Err(status["state"].to_string())
                }
            })
            .await;
            assert!(registry.stop_and_seal().await);
            assert_eq!(executor.tool.0.load(Ordering::SeqCst), 1);
            let mut session = self.load().await;
            let held = session
                .operations()
                .run
                .as_ref()
                .unwrap()
                .open_batch
                .as_ref()
                .unwrap()
                .calls[0]
                .held_reply
                .as_ref()
                .unwrap();
            let mut row = registration(held.call_key.clone(), &self.bind);
            row.module = PROVIDER.into();
            row.routed = true;
            if frozen {
                session
                    .append(
                        &[Record::HarnessFrozen(HarnessFrozen {
                            move_id: "move-one".into(),
                            request_key: "freeze-one".into(),
                        })],
                        true,
                    )
                    .await
                    .unwrap();
            }
            session.close().await.unwrap();
            let store = LateResultsStore::open(&self.root.join(LATE_RESULTS_DB)).unwrap();
            store.register_calls(&[row.clone()]).unwrap();
            store.finish_rebuild().unwrap();
            row
        }
    }

    #[derive(Default)]
    struct MappedFeed {
        entries: Vec<LateEntry>,
        pulled: tokio::sync::Notify,
        acked: tokio::sync::Notify,
        acks: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LateResultsFeed for MappedFeed {
        async fn pull(
            &self,
            _: &str,
            since: Option<&Cursor>,
            _: Option<u32>,
        ) -> Result<FeedReply, FeedError> {
            self.pulled.notify_one();
            Ok(FeedReply {
                entries: if since.is_none() {
                    self.entries.clone()
                } else {
                    Vec::new()
                },
                cursor: Cursor {
                    provider_incarnation: "inc".into(),
                    seq: self.entries.len() as u64,
                },
                more: false,
            })
        }

        async fn ack(&self, _: &str, cursor: &Cursor) -> Result<(), FeedError> {
            assert!(!self.entries.is_empty());
            assert_eq!(cursor.seq, self.entries.len() as u64);
            self.acks.fetch_add(1, Ordering::SeqCst);
            self.acked.notify_one();
            Ok(())
        }
    }

    struct Boot {
        held: Arc<HeldRuntime>,
        registry: Arc<broca_module::LineageRegistry>,
        executor: Arc<LoopFixture>,
        recovery: tokio::task::JoinHandle<()>,
    }

    impl Boot {
        async fn start(chat: &Chat, feed: Arc<MappedFeed>, expect_rebuild: bool) -> Self {
            let resumer = Arc::new(LateBoundResumer::default());
            let held = HeldRuntime::build(
                &chat.root,
                "broca",
                feed,
                Arc::new(NoWithdraw),
                resumer.clone(),
            )
            .unwrap();
            assert_eq!(held.needs_rebuild, expect_rebuild);
            let (registry, executor) = chat
                .open(
                    held.slots.clone(),
                    vec![step(
                        "m2",
                        ContentBlock::Text {
                            text: "done".into(),
                        },
                        FinishReason::Stop,
                    )],
                )
                .await;
            resumer.bind(registry.clone());
            held.intake.set_registry(registry.clone());
            let recovery = tokio::spawn(held.clone().recover(registry.clone()));
            Self {
                held,
                registry,
                executor,
                recovery,
            }
        }

        async fn stop(self, expected_steps: usize) {
            assert!(self.registry.stop_and_seal().await);
            broca_test_support::wait_for("held recovery shuts down", self.recovery, || {
                "recovery stayed active".into()
            })
            .await
            .unwrap();
            assert_eq!(self.executor.provider.calls().len(), expected_steps);
            assert_eq!(self.executor.tool.0.load(Ordering::SeqCst), 0);
            assert!(self.held.slots.is_empty());
        }
    }

    fn assert_not_plaintext(path: &Path) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                assert_not_plaintext(&entry.path());
            } else if entry.file_type().unwrap().is_file() {
                let bytes = std::fs::read(entry.path()).unwrap();
                assert!(
                    !bytes
                        .windows(SENTINEL.len())
                        .any(|part| part == SENTINEL.as_bytes()),
                    "the provider reason was written in plaintext to {}",
                    entry.path().display()
                );
            }
        }
    }

    async fn terminal_result(chat: &Chat, boot: Boot) -> (ToolResult, CallOutcome, bool) {
        broca_test_support::wait_until("the mapped result finishes its run", || async {
            let result = serde_json::to_value(
                boot.registry
                    .run_result(&chat.bind, RunId(RUN.into()))
                    .await
                    .unwrap(),
            )
            .unwrap();
            if result["state"] == "completed" {
                Ok(())
            } else {
                Err(result["state"].to_string())
            }
        })
        .await;
        boot.stop(1).await;
        let session = chat.load().await;
        let ledger = session.records_from(0).await.unwrap();
        let replies: Vec<_> = ledger
            .iter()
            .filter_map(|(_, r)| match r {
                Record::ToolReply(reply) => Some(reply.result.clone()),
                _ => None,
            })
            .collect();
        let outcomes: Vec<_> = ledger
            .iter()
            .filter_map(|(_, r)| match r {
                Record::ToolOutcome(outcome) => Some((outcome.outcome, outcome.is_error)),
                _ => None,
            })
            .collect();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(replies.len(), 1);
        assert_eq!(
            ledger
                .iter()
                .filter(|(_, r)| matches!(r, Record::RunEnd(_)))
                .count(),
            1
        );
        session.close().await.unwrap();
        (replies[0].clone(), outcomes[0].0, outcomes[0].1)
    }

    fn mapped_entries(row: &LateResultRegistration) -> Vec<LateEntry> {
        ["winning-event", "different-event"]
            .into_iter()
            .map(|event| {
                let mut entry = LateEntry::new(
                    "not_started",
                    "reserved:broca",
                    "ref",
                    1,
                    "reserved:broca",
                    &row.call_key,
                    event,
                    1,
                );
                entry.reason = Some(
                    if event == "winning-event" {
                        SENTINEL
                    } else {
                        "denied"
                    }
                    .into(),
                );
                entry
            })
            .collect()
    }

    #[tokio::test]
    async fn mapped_frozen_result_survives_the_real_intake_rebuild_and_matches_ordinary_terminal() {
        let ordinary = Chat::new("ordinary");
        let row = ordinary.make_hold(false).await;
        let feed = Arc::new(MappedFeed {
            entries: mapped_entries(&row),
            ..Default::default()
        });
        let boot = Boot::start(&ordinary, feed.clone(), false).await;
        broca_test_support::wait_for("ordinary result ack", feed.acked.notified(), || {
            "no feed ack".into()
        })
        .await;
        let ordinary_terminal = terminal_result(&ordinary, boot).await;
        assert!(ordinary_terminal.2);

        let frozen = Chat::new("frozen");
        let row = frozen.make_hold(true).await;
        let call_key = row.call_key.clone();
        let logs = broca_test_support::LogCapture::observe(move |event| {
            event.fields.get("call_key") == Some(&call_key)
                || event.fields.values().any(|value| value.contains(SENTINEL))
        });
        let feed = Arc::new(MappedFeed {
            entries: mapped_entries(&row),
            ..Default::default()
        });
        let writer = Boot::start(&frozen, feed.clone(), false).await;
        broca_test_support::wait_for("frozen mapped result ack", feed.acked.notified(), || {
            "no feed ack".into()
        })
        .await;
        assert_eq!(feed.acks.load(Ordering::SeqCst), 1);
        writer.stop(0).await;
        let mut session = frozen.load().await;
        let saved = session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .open_batch
            .as_ref()
            .unwrap()
            .calls[0]
            .saved_held_result
            .as_ref()
            .unwrap();
        assert_eq!(saved.event_id, "winning-event");
        assert_eq!(saved.result, ordinary_terminal.0);
        assert!(
            matches!(&saved.result.output, broca_protocol::ToolOutput::Error { code: Some(code), message, .. }
            // The other entry's reason would be told: it's a word this build knows.
            if code == "not_started" && message == "This call never ran.")
        );
        assert!(session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .open_batch
            .as_ref()
            .unwrap()
            .calls[0]
            .terminal
            .is_none());
        session.seal(None, 1_000).await.unwrap();
        assert!(session
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .all(|(_, r)| !matches!(r, Record::HarnessHeldResult(_))));
        session.close().await.unwrap();
        assert_not_plaintext(&frozen.root);

        let frozen = frozen.after_losing_its_database();
        let empty = Arc::new(MappedFeed::default());
        let rebuilt = Boot::start(&frozen, empty.clone(), true).await;
        broca_test_support::wait_for(
            "rebuilt intake polls the empty provider feed",
            empty.pulled.notified(),
            || format!("recovery: {:?}", rebuilt.held.progress.lock().unwrap()),
        )
        .await;
        assert_eq!(
            rebuilt
                .held
                .store
                .registrations()
                .unwrap()
                .iter()
                .map(|row| row.call_key.as_str())
                .collect::<Vec<_>>(),
            [row.call_key.as_str()]
        );
        assert_eq!(rebuilt.held.progress.lock().unwrap().registered, 1);
        assert!(!frozen
            .root
            .join(broca_module::late_results_store::REBUILD_REQUIRED_MARKER)
            .exists());
        rebuilt.stop(0).await;

        let mut session = frozen.load().await;
        let pending = &session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .open_batch
            .as_ref()
            .unwrap()
            .calls[0];
        assert_eq!(
            pending.saved_held_result.as_ref().unwrap().result,
            ordinary_terminal.0
        );
        assert!(pending.terminal.is_none());
        session
            .append(
                &[Record::HarnessThawed(HarnessThawed {
                    move_id: "move-one".into(),
                    request_key: "thaw-one".into(),
                })],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();
        let thawed = Boot::start(&frozen, empty.clone(), false).await;
        assert_eq!(terminal_result(&frozen, thawed).await, ordinary_terminal);
        assert_eq!(empty.acks.load(Ordering::SeqCst), 0);
        assert_not_plaintext(&frozen.root);
        let events = logs.events();
        assert!(events.iter().any(|event| event
            .fields
            .values()
            .any(|value| value.contains("another_event_was_saved"))));
        assert!(events
            .iter()
            .all(|event| event.fields.values().all(|value| !value.contains(SENTINEL))));
    }
}
