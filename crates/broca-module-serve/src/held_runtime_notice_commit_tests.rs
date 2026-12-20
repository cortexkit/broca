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
    async fn deliver(
        &self,
        _: &LateResultRegistration,
        _: &ToolCallId,
        _: &LateEntry,
    ) -> Result<(), String> {
        panic!("a handed-back result must be delivered as a notice")
    }

    async fn notice(
        &self,
        registration: &LateResultRegistration,
        call: &YieldedCall,
        entry: &LateEntry,
    ) -> Result<NoticeOutcome, String> {
        let result = self.inner.notice(registration, call, entry).await;
        let _ = self.attempted.send(result.clone());
        result
    }
}

#[tokio::test]
async fn late_notice_intake_does_not_ack_a_failed_order_commit() {
    late_notice_with_failed_commit(false).await;
}

#[tokio::test]
async fn harness_freeze_late_notice_intake_does_not_ack_a_failed_order_commit() {
    late_notice_with_failed_commit(true).await;
}

async fn registry(root: &std::path::Path, executor: Arc<dyn RunExecutor>) -> Arc<LineageRegistry> {
    let slot = Arc::new(StoreSlot::awaiting_key(root, None).creating(Cipher::None));
    slot.open_without_key(&StoreRuntimeSetup {
        state_root: root.to_path_buf(),
        executor: executor.clone(),
        idle_ttl: std::time::Duration::from_secs(600),
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing: None,
        run_events: None,
        send_states: None,
    })
    .await
    .unwrap();
    Arc::new(LineageRegistry::new(Arc::new(
        broca_module::DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            executor,
            slot,
        ),
    )))
}

async fn late_notice_with_failed_commit(frozen: bool) {
    let root = broca_test_support::scratch_root()
        .join(format!("late-notice-{}-{frozen}", std::process::id()));
    let store_root = broca_records::session_storage::StorageClass::Ordinary.store_root(&root);
    let bind = BindIdentity::new(root.join("project"), "runner", "yielded");
    let addr = SessionAddr(broca_core::session_addr(&bind));
    let triple = SessionTriple {
        project_root: bind.project_root.display().to_string(),
        harness: bind.harness.clone(),
        session: bind.session.clone(),
    };
    let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let (backend, address) = (LocalBackend::new(&store_root), addr.clone());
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
        let mut session = Session::load(LocalBackend::new(&store_root), addr, &triple, &deployment)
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
    take_notice_on_next_turn(&root, &bind, &submission_id).await;
    std::fs::remove_dir_all(&root).unwrap();
}

async fn take_notice_on_next_turn(root: &std::path::Path, bind: &BindIdentity, submission: &str) {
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
    assert_eq!(
        serde_json::to_string(&calls[0].prompt)
            .unwrap()
            .matches("late answer")
            .count(),
        1
    );
}
