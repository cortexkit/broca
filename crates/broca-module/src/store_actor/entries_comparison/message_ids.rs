use super::*;
use crate::serve::{ServeHandler, SessionReadRequest};
use crate::step_events::{StepEventPublisher, StepEvents};
use cortexkit_role_llm_runner::step_events::{decode_step_finished, StepFinished};

type Inbox = mpsc::UnboundedReceiver<(String, Vec<u8>)>;

struct Capture(mpsc::UnboundedSender<(String, Vec<u8>)>);

#[async_trait]
impl StepEventPublisher for Capture {
    async fn live_subject(&self, runner: &str) -> Result<String, String> {
        Ok(format!(
            "ck.synthetic-account.live.{runner}.step.finished.v1"
        ))
    }

    async fn publish(&self, subject: &str, body: Vec<u8>) -> Result<(), String> {
        self.0.send((subject.into(), body)).unwrap();
        Ok(())
    }
}

fn attempt(number: u32, outcome: &str) -> NormalizedEvent {
    NormalizedEvent::Control(ProviderControl::AttemptFinished {
        attempt: serde_json::from_value(json!({
            "attempt": number, "request_body_len": 10, "request_body_sha256": "0".repeat(64),
            "http_status": if outcome == "http_error" { 503 } else { 200 },
            "response_body_len": 20, "response_body_sha256": "1".repeat(64),
            "outcome": outcome, "ts_ms": 1100 + number * 100, "sent_at_ms": 1000 + number * 100,
        }))
        .unwrap(),
    })
}

fn measured(mut reply: Vec<NormalizedEvent>) -> Vec<NormalizedEvent> {
    reply.insert(0, attempt(0, "complete"));
    reply
}

async fn event_side(steps: Vec<Vec<NormalizedEvent>>) -> (Side, Inbox) {
    let (tx, inbox) = mpsc::unbounded_channel();
    let events = Arc::new(StepEvents::start_on_bus(Arc::new(Capture(tx))));
    let side = side_with_events(
        Build {
            gated: false,
            compaction: true,
            hooks: false,
            idle: Duration::from_secs(30),
        },
        steps,
        broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        Some(events),
    )
    .await;
    (side, inbox)
}

async fn publication(inbox: &mut Inbox) -> (StepFinished, Vec<u8>) {
    let (subject, body) =
        broca_test_support::wait_for("scripted step publication", inbox.recv(), || {
            "synthetic step event".into()
        })
        .await
        .unwrap();
    assert_eq!(subject, "ck.synthetic-account.live.broca.step.finished.v1");
    let event = decode_step_finished(&subject, &body).unwrap();
    event.check().unwrap();
    (event, body)
}

fn sample(name: &str, body: &[u8]) {
    if let Some(dir) = std::env::var_os("BROCA_STEP_MESSAGE_ID_SAMPLES_DIR") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), body).unwrap();
    }
}

async fn start_planned(side: &Side, run: &str, first: bool) {
    let outcome = side
        .send_request(
            run,
            untooled("synthetic question"),
            Some(planned("plan-1", first.then(|| compacting_manifest(false)))),
        )
        .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
}

async fn send_planned(side: &Side, run: &str, first: bool) {
    start_planned(side, run, first).await;
    side.settled(run).await;
    side.assert_completed(run).await;
}

async fn assert_served_ids(side: &Side, run: &str, events: &[StepFinished]) {
    let read = side
        .registry
        .read(SessionReadRequest::new(
            side.key.clone(),
            Some(1),
            Some(100),
        ))
        .await
        .unwrap();
    let assistants: Vec<_> = read
        .messages
        .iter()
        .filter(|message| {
            message.message.role == broca_protocol::content::Role::Assistant
                && message.run.as_ref().is_some_and(|at| at.run_id == run)
        })
        .collect();
    assert_eq!(assistants.len(), events.len());
    let entries = entry_mids(side).await;
    for (index, (message, event)) in assistants.iter().zip(events).enumerate() {
        assert_eq!(event.run_id, run);
        assert_eq!(event.step_id, (index + 1).to_string());
        assert_eq!(event.message_id.as_deref(), Some(message.mid.as_str()));
        assert_eq!(entries.get(&message.ordinal), Some(&message.mid));
        assert_ne!(event.message_id, event.attempt_id);
    }
}

#[tokio::test]
async fn message_ids_join_two_tool_separated_steps_to_read_and_entries() {
    let (side, mut inbox) = event_side(vec![
        measured(tool_step("provider-first")),
        measured(text_step("provider-second", "synthetic answer")),
    ])
    .await;
    send_planned(&side, "synthetic-two-step", true).await;
    let (first, body) = publication(&mut inbox).await;
    let (second, _) = publication(&mut inbox).await;
    assert_ne!(first.message_id, second.message_id);
    assert_served_ids(&side, "synthetic-two-step", &[first, second]).await;
    sample("with-message-id.json", &body);
    assert!(side.registry.stop_and_seal().await);
    assert!(inbox.try_recv().is_err());
}

#[tokio::test]
async fn step_events_publish_the_applied_view_for_tool_and_text_steps() {
    let (side, mut inbox) = event_side(vec![
        measured(text_step("provider-before", "synthetic before")),
        measured(tool_step("provider-tool")),
        measured(text_step("provider-after", "synthetic after")),
    ])
    .await;
    send_planned(&side, "synthetic-before-view", true).await;
    let (before, _) = publication(&mut inbox).await;
    assert_served_ids(
        &side,
        "synthetic-before-view",
        std::slice::from_ref(&before),
    )
    .await;

    let version = install_view(&side, &before).await;

    send_planned(&side, "synthetic-under-view", false).await;
    let (tool, _) = publication(&mut inbox).await;
    let (text, _) = publication(&mut inbox).await;
    let after = [tool, text];
    assert_served_ids(&side, "synthetic-under-view", &after).await;
    let applied = side
        .compaction(Some("ck-mc"), "session.applied_view", json!({}))
        .await
        .unwrap();
    assert_eq!(applied["view"]["version"], version);
    assert_eq!(
        (
            before.view_version,
            after[0].view_version,
            after[1].view_version
        ),
        (Some(0), Some(version), Some(version)),
        "view versions for the pre-view, tool-call, and final text steps"
    );
    assert!(side.registry.stop_and_seal().await);
}

async fn install_view(side: &Side, preceding: &StepFinished) -> u64 {
    use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};

    let view = View::seal_with_policy(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: entry_mids(side).await[&1].clone(),
                part: None,
            },
        )],
        preceding.message_id.clone(),
        Some("strip".into()),
    );
    assert_eq!(
        side.compaction(Some("ck-mc"), "session.apply_view", json!({"view": view}))
            .await,
        Ok(json!({"answer": "accepted"}))
    );
    view.version
}

fn unfinished_sample(name: &str, event: &StepFinished) {
    // The test uses invented content and identities. Normalize the randomly assigned identifiers
    // so the same scripted request can be compared before and after a projection change.
    let mut event = event.clone();
    event.session_ref = broca_core::agent_session_ref(&BindIdentity::new(
        "/synthetic",
        &event.harness,
        &event.session,
    ));
    event.log_incarnation = "11".repeat(16);
    event.attempt_id = Some("0123456789abcdef0123456789abcdef".into());
    event.check().unwrap();
    sample(name, &serde_json::to_vec_pretty(&event).unwrap());
}

#[tokio::test]
async fn refused_step_event_carries_the_sent_view() {
    let NormalizedEvent::Control(ProviderControl::AttemptFinished { mut attempt }) =
        attempt(0, "http_error")
    else {
        unreachable!()
    };
    attempt.http_status = Some(400);
    let mut refused = vec![NormalizedEvent::Control(ProviderControl::AttemptFinished {
        attempt,
    })];
    refused.extend(failing_step());
    let (side, mut inbox) = event_side(vec![
        measured(text_step("provider-before", "synthetic before")),
        refused,
    ])
    .await;
    send_planned(&side, "synthetic-before-view", true).await;
    let (before, _) = publication(&mut inbox).await;
    let version = install_view(&side, &before).await;
    start_planned(&side, "synthetic-refused", false).await;
    side.settled("synthetic-refused").await;
    let (event, _) = publication(&mut inbox).await;
    assert_eq!(event.run_id, "synthetic-refused");
    assert_eq!(event.terminal_status, "failed");
    assert!(event.tools_digest.is_some() && event.system_digest.is_some());
    unfinished_sample("refused.json", &event);
    assert!(side.registry.stop_and_seal().await);
    assert_eq!(event.view_version, Some(version));
}

#[tokio::test]
async fn message_ids_only_the_successful_retry_places_a_message() {
    let mut reply = vec![attempt(0, "http_error"), attempt(1, "complete")];
    let mut response = text_step("provider-retry", "synthetic retry answer");
    for event in &mut response {
        if let NormalizedEvent::Control(ProviderControl::Finished { retries_used, .. }) = event {
            *retries_used = 1;
        }
    }
    reply.extend(response);
    let (side, mut inbox) = event_side(vec![reply]).await;
    send_planned(&side, "synthetic-retry", true).await;
    let (failed, body) = publication(&mut inbox).await;
    let (completed, _) = publication(&mut inbox).await;
    assert_eq!(failed.terminal_status, "failed");
    assert_eq!(failed.attempt.get(), 1);
    assert_eq!(failed.message_id, None);
    assert!(serde_json::from_slice::<Value>(&body)
        .unwrap()
        .get("message_id")
        .is_none());
    assert_eq!(completed.terminal_status, "completed");
    assert_eq!(completed.attempt.get(), 2);
    assert_served_ids(&side, "synthetic-retry", &[completed]).await;
    sample("failed-attempt.json", &body);
    assert!(side.registry.stop_and_seal().await);
    assert_eq!(
        failed.view_version,
        Some(0),
        "no view applied to the failed try"
    );
}

#[tokio::test]
async fn message_ids_attempt_without_a_placed_reply_omits_the_member() {
    let mut reply = vec![attempt(0, "complete")];
    reply.extend(failing_step());
    let (side, mut inbox) = event_side(vec![reply]).await;
    assert!(matches!(
        side.send("synthetic-no-reply", "synthetic input").await,
        SendOutcome::Active { .. }
    ));
    side.settled("synthetic-no-reply").await;
    let (event, body) = publication(&mut inbox).await;
    assert_eq!(event.terminal_status, "interrupted");
    assert_eq!(event.message_id, None);
    assert!(serde_json::from_slice::<Value>(&body)
        .unwrap()
        .get("message_id")
        .is_none());
    assert!(side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn message_ids_argument_cut_keeps_its_early_failed_hint_without_an_id() {
    let mut reply = tool_step("provider-cut");
    let terminal = reply.pop().unwrap();
    reply.insert(0, attempt(0, "tool_args_trailing_garbage"));
    reply.push(NormalizedEvent::Control(
        ProviderControl::ToolArgsTrailingGarbage {
            cut: broca_protocol::provider::ToolArgsTrailingGarbage {
                tool_call_id: broca_protocol::ToolCallId("c1".into()),
                tool_name: "read".into(),
                json_bytes: 12,
                whitespace_bytes: 4096,
                omitted_tool_calls: 0,
            },
        },
    ));
    reply.push(terminal);
    let (side, mut inbox) = event_side(vec![
        reply,
        measured(text_step("provider-after-cut", "synthetic answer")),
    ])
    .await;
    send_planned(&side, "synthetic-cut", true).await;
    let (cut, body) = publication(&mut inbox).await;
    let (completed, _) = publication(&mut inbox).await;
    assert_eq!(cut.terminal_status, "failed");
    assert_eq!(cut.message_id, None);
    assert!(serde_json::from_slice::<Value>(&body)
        .unwrap()
        .get("message_id")
        .is_none());
    assert_eq!(completed.terminal_status, "completed");
    let read = side
        .registry
        .read(SessionReadRequest::new(
            side.key.clone(),
            Some(1),
            Some(100),
        ))
        .await
        .unwrap();
    let assistants: Vec<_> = read
        .messages
        .iter()
        .filter(|message| message.message.role == broca_protocol::content::Role::Assistant)
        .collect();
    assert_eq!(
        assistants.len(),
        2,
        "the cut reply still placed an assistant message"
    );
    assert_ne!(Some(&assistants[0].mid), completed.message_id.as_ref());
    assert_eq!(Some(&assistants[1].mid), completed.message_id.as_ref());
    assert!(side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn message_ids_use_served_facts_after_compaction_enrolment() {
    let (side, mut inbox) = event_side(vec![
        measured(text_step("provider-before", "synthetic before")),
        measured(text_step("provider-after", "synthetic after")),
    ])
    .await;
    let composition = json!({"providers": [], "step_transform_items": []});
    let mut plan = json!({
        "tool_items": [], "system_text_items": [], "step_transform_items": [],
        "composition_digest": cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
    });
    let mut initial = compacting_manifest(false);
    initial.plan = broca_records::record::OpaqueJson::from_json_text(plan.to_string()).unwrap();
    initial.composition_digest = plan["composition_digest"].as_str().unwrap().into();
    initial.tools = Arc::new(Vec::new());
    initial.system_text.clear();
    initial.plan_identity = "synthetic-plan".into();
    assert!(matches!(
        side.send_request(
            "synthetic-before",
            untooled("synthetic input"),
            Some(planned("synthetic-plan", Some(initial)))
        )
        .await,
        SendOutcome::Active { .. }
    ));
    side.settled("synthetic-before").await;
    let (before, _) = publication(&mut inbox).await;
    broca_test_support::wait_until("the pre-enrollment actor is idle", || async {
        match side.registry.route_status(&side.key).await {
            Ok(crate::actor::LineageStatus::Idle) => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    plan["compaction_item"] = json!({"provider": "ck-mc", "preset": "default", "params": {}});
    plan["composition"]["compaction"] = json!({"provider": "ck-mc"});
    plan["composition"]["providers"] = json!([{"provider": "ck-mc", "tools": []}]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    let mut refreshed = compacting_manifest(false);
    refreshed.plan = broca_records::record::OpaqueJson::from_json_text(plan.to_string()).unwrap();
    refreshed.composition_digest = plan["composition_digest"].as_str().unwrap().into();
    refreshed.tools = Arc::new(Vec::new());
    refreshed.system_text.clear();
    refreshed.plan_identity = "synthetic-enrolled-plan".into();
    let answer = side
        .registry
        .route_session_refresh(
            &side.key,
            1,
            "immediately".into(),
            Box::new(refreshed),
            Vec::new(),
            None,
        )
        .await
        .unwrap();
    assert!(
        format!("{answer:?}").contains("applies_from_next_run: true"),
        "{answer:?}"
    );
    let outcome = side
        .send_request(
            "synthetic-enrolled",
            untooled("synthetic question"),
            Some(planned("synthetic-enrolled-plan", None)),
        )
        .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    side.settled("synthetic-enrolled").await;
    side.assert_completed("synthetic-enrolled").await;
    let (after, _) = publication(&mut inbox).await;
    assert_served_ids(&side, "synthetic-enrolled", &[after]).await;
    let read = side
        .registry
        .read(SessionReadRequest::new(
            side.key.clone(),
            Some(1),
            Some(100),
        ))
        .await
        .unwrap();
    assert!(read
        .messages
        .iter()
        .any(|message| Some(&message.mid) == before.message_id.as_ref()));
    let view = side
        .registry
        .store_runtime()
        .unwrap()
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap();
    assert!(crate::store_entries::on_contract(&view));
    assert!(view.operations.enrolled.is_some());
    assert!(side.registry.stop_and_seal().await);
}

struct StreamingCut {
    first: std::sync::atomic::AtomicBool,
    prefix: broca_core::provider::StubProvider,
    shutdown: Option<Arc<Notify>>,
}

#[async_trait]
impl broca_core::provider::Provider for StreamingCut {
    fn reports_attempt_evidence(&self) -> bool {
        true
    }

    async fn step(
        &self,
        _: broca_protocol::StepId,
        _: &broca_protocol::request::CallOptions,
    ) -> mpsc::Receiver<NormalizedEvent> {
        panic!("streaming fixture requires the run's step runtime")
    }

    async fn step_with_runtime(
        &self,
        step_id: broca_protocol::StepId,
        opts: Arc<broca_protocol::request::CallOptions>,
        runtime: broca_core::provider::StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        if self.first.swap(false, std::sync::atomic::Ordering::Relaxed) {
            return broca_core::provider::Provider::step(&self.prefix, step_id, &opts).await;
        }
        let (tx, rx) = mpsc::channel(1);
        let shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            for delta in ["synthetic", "partial"] {
                tx.send(NormalizedEvent::Display(
                    broca_protocol::DisplayEvent::TextDelta {
                        mid: None,
                        part: None,
                        message_id: MessageId("synthetic-partial".into()),
                        tool_call_id: None,
                        delta: delta.into(),
                    },
                ))
                .await
                .unwrap();
            }
            // With a one-slot channel the run has consumed the first chunk before this cut.
            if let Some(streaming) = shutdown {
                let seal = runtime.seal.unwrap();
                assert!(seal.begin_attempt());
                streaming.notify_one();
                seal.tripped().await;
                let NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) =
                    attempt(runtime.first_attempt, "sealed_in_flight")
                else {
                    unreachable!()
                };
                seal.hand_over(step_id, attempt);
                tx.closed().await;
            } else {
                runtime.cancel.cancel();
                tx.send(attempt(runtime.first_attempt, "cancelled"))
                    .await
                    .unwrap();
            }
        });
        rx
    }
}

async fn streaming_side(shutdown: Option<Arc<Notify>>) -> (Side, Inbox, u64) {
    let (tx, mut inbox) = mpsc::unbounded_channel();
    let events = Arc::new(StepEvents::start_on_bus(Arc::new(Capture(tx))));
    let label = if shutdown.is_some() {
        "shutdown"
    } else {
        "cancel"
    };
    let dir = broca_test_support::scratch_root()
        .join(format!("synthetic-step-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let provider = broca_core::provider::StubProvider::new(Vec::new());
    let executor: Arc<dyn RunExecutor> = Arc::new(Loops {
        store: StreamingCut {
            first: std::sync::atomic::AtomicBool::new(true),
            prefix: broca_core::provider::StubProvider::new(vec![measured(text_step(
                "provider-before",
                "synthetic before",
            ))]),
            shutdown,
        },
        compaction: Some(Arc::new(ReadyProvider)),
        hooks: None,
    });
    let runtime = crate::store_open::StoreRuntime::open(
        &dir,
        broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        executor.clone(),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    let opener = crate::opener::DefaultOpener::new(
        Arc::new(FileLeaseStore::new(dir.join("leases"))),
        executor,
        std::sync::Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
    )
    .with_step_events(events);
    let side = Side {
        key: BindIdentity::new(
            dir.join("synthetic-project"),
            "synthetic-harness",
            format!("synthetic-{label}"),
        ),
        dir,
        keep_storage: false,
        registry: LineageRegistry::new(Arc::new(opener)),
        gate: None,
        provider,
        caller: Default::default(),
    };
    send_planned(&side, "synthetic-before-view", true).await;
    let (before, _) = publication(&mut inbox).await;
    let version = install_view(&side, &before).await;
    (side, inbox, version)
}

#[tokio::test]
async fn cancelled_stream_step_event_carries_the_sent_view_without_a_message_id() {
    let (side, mut inbox, version) = streaming_side(None).await;
    start_planned(&side, "synthetic-cancelled-run", false).await;
    side.settled("synthetic-cancelled-run").await;
    let read = side
        .registry
        .read(SessionReadRequest::new(
            side.key.clone(),
            Some(1),
            Some(100),
        ))
        .await
        .unwrap();
    assert_eq!(read.lineage_state.state, "cancelled");
    assert!(!read.messages.iter().any(|message| message.message.role
        == broca_protocol::content::Role::Assistant
        && message
            .run
            .as_ref()
            .is_some_and(|at| at.run_id == "synthetic-cancelled-run")));
    let (event, body) = publication(&mut inbox).await;
    assert_eq!(event.terminal_status, "cancelled");
    assert_eq!(event.message_id, None);
    assert!(serde_json::from_slice::<Value>(&body)
        .unwrap()
        .get("message_id")
        .is_none());
    assert!(side.registry.stop_and_seal().await);
    assert_eq!(event.view_version, Some(version));
}

#[tokio::test]
async fn shutdown_cut_step_event_carries_the_sent_view_and_digests() {
    let streaming = Arc::new(Notify::new());
    let (side, mut inbox, version) = streaming_side(Some(streaming.clone())).await;
    start_planned(&side, "synthetic-shutdown-run", false).await;
    broca_test_support::wait_for(
        "scripted model stream in flight",
        streaming.notified(),
        || "synthetic shutdown step".into(),
    )
    .await;
    assert!(
        side.registry
            .stop_and_seal_with_budget(Duration::ZERO, Duration::from_secs(20))
            .await
    );
    let (event, _) = publication(&mut inbox).await;
    assert_eq!(event.run_id, "synthetic-shutdown-run");
    assert_eq!(event.terminal_status, "interrupted");
    unfinished_sample("shutdown.json", &event);
    assert_eq!(event.view_version, Some(version));
    assert!(event.tools_digest.is_some() && event.system_digest.is_some());
}
