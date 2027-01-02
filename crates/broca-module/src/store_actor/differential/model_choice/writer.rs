use super::*;
use crate::store_actor::{tests, StoreActor};
use async_trait::async_trait;
use broca_protocol::{content::ContentBlock, ControlUnit, DisplayEvent, NormalizedEvent};
use broca_records::record::AuthSelection;
use broca_session_loop::{
    account_move::{AccountContinue, Answer, Wall},
    model_change::{Choice, Granted, Quote, Service},
    run::Admission,
};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    codec::{Raw, Value as _},
    keys::Cipher,
    record::{AccountQuestion, ModelChangePhase},
    session::Session,
};
use cortexkit_role_llm_runner::live::LiveEvent;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

mod billing_export;
mod invocation;
mod restart;
mod routing_readiness;
mod staged_plan;

struct Routes {
    grants: bool,
    provider: tests::Gated,
    asked: Mutex<Vec<String>>,
    released: Mutex<Vec<String>>,
    proposed: AtomicU64,
    unavailable_at_step: Option<u64>,
    wait: Mutex<Option<(Arc<Notify>, Arc<Notify>)>>,
}

impl Routes {
    fn make_question(&self, run_id: &str, model: &str) -> AccountQuestion {
        let sequence = self.proposed.fetch_add(1, Ordering::Relaxed);
        let id = broca_records::admission_id::second_admission_id(run_id, sequence + 23);
        let bytes = include_str!("../../../../../broca-session-store/src/record/account_question/account_question.golden.json");
        let mut question: Value = serde_json::from_str(bytes).unwrap();
        question["model"] = json!(model);
        question["provider"] = json!("stub");
        question["admission"]["params"]["run_id"] = json!(run_id);
        question["admission"]["params"]["request_input_tokens"] = json!(100);
        question["admission"]["params"]["admission_id"] = json!(id);
        question.as_object_mut().unwrap().remove("scope");
        AccountQuestion::read(Raw::Len(question.to_string().as_bytes())).unwrap()
    }
}

#[async_trait]
impl AccountContinue<tests::Gated> for Routes {
    fn model_changes(&self) -> Option<&dyn Service<tests::Gated>> {
        Some(self)
    }
    async fn ask(&self, _: &Wall<'_>) -> Answer<tests::Gated> {
        panic!("the provider had no account wall")
    }

    fn adopted(&self, _: &AuthSelection) {}
}

#[async_trait]
impl Service<tests::Gated> for Routes {
    async fn ready_to_ask(&self, choice: &Choice) -> bool {
        self.unavailable_at_step != Some(choice.step_id)
    }

    async fn question(
        &self,
        choice: &Choice,
        _: &Admission,
        _: Quote<'_>,
    ) -> Result<AccountQuestion, Vec<Value>> {
        Ok(self.make_question(&choice.run_id, &choice.selected.model))
    }

    async fn return_question(
        &self,
        running: &Admission,
        _: Quote<'_>,
    ) -> Result<AccountQuestion, Vec<Value>> {
        Ok(self.make_question(&running.run_id, &running.model.model_id))
    }

    async fn replay(
        &self,
        choice: &Choice,
        question: &AccountQuestion,
        running: &Admission,
    ) -> Result<Granted<tests::Gated>, Vec<Value>> {
        let saved = question
            .validated(&format!("sub-{}", choice.run_id), true)
            .unwrap();
        assert!(saved.admission.params.card_never());
        assert_eq!(saved.model, choice.selected.model);
        let id = saved.admission.params.admission_id;
        self.asked.lock().unwrap().push(id.clone());
        let wait = self.wait.lock().unwrap().take();
        if let Some((reached, release)) = wait {
            reached.notify_one();
            release.notified().await;
        }
        if !self.grants {
            return Err(vec![
                json!({"module":"fixture-routing", "group":"admission", "code":"no_slot", "values":{}}),
            ]);
        }
        let mut admission = running.clone();
        admission.model = ModelHandle::new("stub", &choice.selected.model);
        admission.render_config =
            Arc::new(json!({"render_config":"stateless", "model": choice.selected.model}));
        let selection: AuthSelection = serde_json::from_value(json!({
            "credential_id": "fixture-key", "account_ref": "fixture-account",
            "account_decision": {"path":"routed", "admission_id":id, "decision_id":"fixture-decision"},
        })).unwrap();
        admission.auth_selection = Some(selection);
        Ok(Granted {
            admission,
            provider: self.provider.clone(),
            valid_until_ms: None,
            budget: None,
        })
    }

    async fn release(&self, question: &AccountQuestion) {
        let saved = question.validated("sub-r1", true).unwrap();
        self.released
            .lock()
            .unwrap()
            .push(saved.admission.params.admission_id);
    }
}

async fn run_trial(cipher: Cipher, grants: bool, revert: bool) {
    let changes = grants && !revert;
    let mut reply = text_step("m4", "new answer");
    reply.insert(
        0,
        NormalizedEvent::Display(DisplayEvent::TextDelta {
            mid: None,
            part: None,
            message_id: broca_protocol::MessageId("m4".into()),
            tool_call_id: None,
            delta: "new answer".into(),
        }),
    );
    let mut trial = Vec::new();
    if changes {
        trial.push(tool_step("m3"));
    }
    trial.push(reply);
    let b = executor(trial, None).provider;
    let routes = Arc::new(Routes {
        grants,
        provider: b.clone(),
        asked: Mutex::default(),
        released: Mutex::default(),
        proposed: AtomicU64::default(),
        unavailable_at_step: None,
        wait: Mutex::default(),
    });
    let before_tool_result = Arc::new(Notify::new());
    let release_tool_result = Arc::new(Notify::new());
    let mut original = vec![tests::read_step("m1")];
    original.push(if changes {
        tool_step("m2")
    } else {
        text_step("m2", "old answer")
    });
    let mut script = executor(original, None);
    script.batch_close_gate = Some((before_tool_result.clone(), release_tool_result.clone()));
    script.model_trial = Some(routes.clone());
    let a = script.provider.clone();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let session = Session::create(
        backend,
        SessionAddr(tests::ADDR.into()),
        tests::triple(),
        &tests::deployment().creating(cipher),
        false,
    )
    .await
    .unwrap();
    let actor = StoreActor::new(
        tests::bind(),
        session,
        Arc::new(script),
        Box::new(parts.clone()),
    )
    .with_readers(Arc::new(move || backend));
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    let commands = Commands::over(commands, backend);
    start_run_with_limit(&commands, true, if changes { 4 } else { 3 }).await;
    wait_for(&before_tool_result).await;
    if changes {
        release_tool_result.notify_one();
        wait_for(&before_tool_result).await;
    }
    for (generation, model) in [(1, "other"), (2, "m")]
        .into_iter()
        .take(if revert { 2 } else { 1 })
    {
        select_at_step(&commands, backend, &parts, cipher, generation, model).await;
    }
    let mut live = subscribe(&commands, true).await;
    release_tool_result.notify_one();
    if changes {
        // The second permit lets the new model close its own tool batch after the choice is stored.
        release_tool_result.notify_one();
    }
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, idle(&commands))
        .await
        .unwrap();
    if !revert {
        let live_seq = outcome(&mut live, grants).await;
        if grants {
            tokio::time::timeout(
                broca_test_support::EVENT_HANG_GUARD,
                displayed_answer(&mut live),
            )
            .await
            .unwrap();
        }
        let mut replay = subscribe(&commands, false).await;
        assert_eq!(outcome(&mut replay, grants).await, live_seq);
    }
    drop(commands);
    let session = served.await.unwrap();
    let phases = phases(&session).await;
    if revert {
        assert!(phases.is_empty());
        assert!(routes.asked.lock().unwrap().is_empty());
    } else if grants {
        assert_eq!(
            phases,
            [
                ModelChangePhase::Asked,
                ModelChangePhase::Sending,
                ModelChangePhase::Done
            ]
        );
        assert_eq!(a.inner.calls().len(), 2);
        let calls = b.inner.calls();
        assert_eq!(calls.len(), 2);
        let boundary = serde_json::to_string(&calls[0].prompt).unwrap();
        assert!(boundary.contains("file contents"));
        assert!(boundary.contains("tool-for-m2"));
        let rows: Vec<_> = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| match record {
                Record::Assistant(answer) => Some((
                    answer.step_id,
                    answer.message.origin.as_ref().unwrap().model_id.clone(),
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            rows,
            [
                (1, String::from("m")),
                (2, String::from("m")),
                (3, String::from("other")),
                (4, String::from("other"))
            ]
        );
    } else {
        assert_eq!(phases, [ModelChangePhase::Asked, ModelChangePhase::Failed]);
        assert_eq!(
            *routes.released.lock().unwrap(),
            *routes.asked.lock().unwrap()
        );
    }
    if !grants || revert {
        assert_eq!(a.inner.calls().len(), 2);
        assert!(b.inner.calls().is_empty());
    }
}

fn tool_step(mid: &str) -> Vec<NormalizedEvent> {
    let mut response = tests::read_step(mid);
    let NormalizedEvent::Control(broca_protocol::ProviderControl::AssistantMessage { message }) =
        &mut response[0]
    else {
        panic!("a fixture tool response opens with its call")
    };
    let ContentBlock::ToolCall(call) = &mut message.content[0] else {
        panic!("a fixture tool response supplies a call")
    };
    call.tool_call_id = broca_protocol::ToolCallId(format!("tool-for-{mid}"));
    response
}

async fn start_following(commands: &Commands) {
    start_run(commands, true).await;
}

async fn start_run(commands: &Commands, follow: bool) {
    start_run_with_limit(commands, follow, 3).await;
}

async fn start_run_with_limit(commands: &Commands, follow: bool, steps: u64) {
    let mut request = tests::untooled("hello");
    request.stop_when = vec![broca_protocol::StopCondition::StepCount { n: steps }];
    if follow {
        request.model = ModelHandle::new("", "");
        request.inherit_frozen.insert(InheritedParam::Model);
    }
    let sent = send_planned(
        commands,
        "r1",
        request,
        "m",
        Some(manifest(
            &plan(
                "write an answer",
                &["read"],
                None,
                Some(json!({"provider":"stub", "model":"m"})),
            ),
            "m",
        )),
    )
    .await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
}

async fn wait_for(point: &Notify) {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, point.notified())
        .await
        .unwrap();
}

async fn select_at_step(
    commands: &Commands,
    backend: &MemoryBackend,
    parts: &dyn broca_session_loop::parts::Parts,
    cipher: Cipher,
    generation: u64,
    model: &str,
) {
    let basis = cost_basis(commands, backend, parts, cipher, model).await;
    assert!(matches!(
        change(
            commands,
            generation,
            model,
            RefreshChoice {
                from: Some(ModelMoment::NextStep),
                basis
            }
        )
        .await,
        SessionRefreshOutcome::Accepted { .. }
    ));
}

async fn cost_basis(
    commands: &Commands,
    backend: &MemoryBackend,
    parts: &dyn broca_session_loop::parts::Parts,
    cipher: Cipher,
    model: &str,
) -> Option<String> {
    let request = StoreReadRequest::ModelChangeCosts(
        Box::new(PlanModel::new("stub", model)),
        Some(broca_protocol::BindPrincipal::Direct),
    );
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::StoreRead {
            request: Box::new(request.clone()),
            reply,
        })
        .unwrap();
    let reply = match answer.await.unwrap() {
        StoreReadOutcome::Served(reply) => *reply,
        StoreReadOutcome::Stored {
            position,
            deletion_generation,
            live_step,
            entry_speaks_for,
            stream_head,
            ..
        } => {
            let view = Session::view_at(
                backend,
                SessionAddr(tests::ADDR.into()),
                &tests::triple(),
                &tests::deployment().creating(cipher),
                &position,
            )
            .await
            .unwrap();
            let context = crate::store_reads::ReadContext {
                labels: Default::default(),
                cache: None,
                token_counts: None,
                parts,
                deletion_generation,
                held: true,
                open: true,
                settled: None,
                heads: None,
                session_name: "s1",
                live_step: live_step.as_deref(),
                entry_speaks_for,
                stream_head,
                class: None,
                store: None,
            };
            crate::store_reads::execute(&view, &context, &request).await
        }
        StoreReadOutcome::Refused(error) => panic!("model costs refused: {error:?}"),
        StoreReadOutcome::Reopen => panic!("model costs could not read the open actor"),
    };
    let StoreReadReply::ModelChangeCosts(preview) = reply else {
        panic!("not a model costs reply");
    };
    serde_json::to_value(preview.unwrap()).unwrap()["basis"]
        .as_str()
        .map(str::to_owned)
}

async fn phases(session: &Session<&MemoryBackend>) -> Vec<ModelChangePhase> {
    session
        .ledger_tail_until(|_| false)
        .await
        .unwrap()
        .iter()
        .rev()
        .filter_map(|(_, record)| match record {
            Record::ModelChange(change) => Some(change.phase),
            _ => None,
        })
        .collect()
}

async fn subscribe(commands: &Commands, live: bool) -> mpsc::Receiver<Delivery> {
    let (sink, deliveries) = mpsc::channel(128);
    let (reply, attached) = oneshot::channel();
    commands
        .send(LineageCmd::Subscribe {
            from: FromCursor::Start,
            live,
            mode: crate::fanout::SubscribeMode::Both,
            sink,
            reply,
        })
        .unwrap();
    assert_eq!(attached.await.unwrap(), SubscribeOutcome::Attached);
    deliveries
}

async fn outcome(deliveries: &mut mpsc::Receiver<Delivery>, grants: bool) -> u64 {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            let Some(delivery) = deliveries.recv().await else {
                panic!("the durable outcome did not arrive");
            };
            let event = match delivery {
                Delivery::Control(event) => event,
                Delivery::Display(display) => {
                    assert!(!matches!(display.as_ref(), DisplayEvent::TextDelta { delta, .. } if delta == "new answer"), "the new model's text arrived before the outcome");
                    continue;
                }
                _ => continue,
            };
            if let Some(ControlUnit::AssistantMessage { message }) = &event.1 {
                assert!(message.content.iter().all(|block| !matches!(block, ContentBlock::Text { .. })), "the answer was stored before the model outcome");
            }
            if matches!(
                event.2.as_ref(),
                Some(LiveEvent::ModelChanged(_) | LiveEvent::ModelChangeFailed(_))
            ) {
                assert_eq!(
                    matches!(event.2.as_ref(), Some(LiveEvent::ModelChanged(_))),
                    grants
                );
                return event.0.wal_seq;
            }
        }
    })
    .await
    .unwrap()
}

async fn displayed_answer(deliveries: &mut mpsc::Receiver<Delivery>) {
    while let Some(delivery) = deliveries.recv().await {
        if let Delivery::Display(display) = delivery {
            if matches!(display.as_ref(), DisplayEvent::TextDelta { delta, .. } if delta == "new answer")
            {
                return;
            }
        }
    }
    panic!("the new model's text did not arrive");
}

#[tokio::test]
async fn mid_run_model_the_next_step_changes_provider_and_keeps_the_tool_result() {
    if crate::model_change::changes_model_in_a_run() {
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            run_trial(cipher, true, false).await;
        }
    }
}

#[tokio::test]
async fn mid_run_model_refused_admission_leaves_the_step_on_the_old_provider() {
    if crate::model_change::changes_model_in_a_run() {
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            run_trial(cipher, false, false).await;
        }
    }
}

#[tokio::test]
async fn mid_run_model_returning_to_the_current_selection_before_asking_does_not_route() {
    if crate::model_change::changes_model_in_a_run() {
        run_trial(Cipher::None, true, true).await;
    }
}

#[tokio::test]
async fn mid_run_model_a_grant_overtaken_while_routing_is_released_without_sending() {
    if crate::model_change::changes_model_in_a_run() {
        late_grant(LateGrant::Withdraw).await;
    }
}

#[tokio::test]
async fn mid_run_model_a_pinned_turn_does_not_use_the_session_choice() {
    if crate::model_change::changes_model_in_a_run() {
        late_grant(LateGrant::Pinned).await;
    }
}

#[tokio::test]
async fn mid_run_model_stop_while_asking_releases_the_grant_without_an_outcome() {
    if crate::model_change::changes_model_in_a_run() {
        late_grant(LateGrant::Stop).await;
    }
}

#[derive(Clone, Copy)]
enum LateGrant {
    Pinned,
    Withdraw,
    Stop,
}

async fn late_grant(case: LateGrant) {
    let follow = !matches!(case, LateGrant::Pinned);
    let b = executor(vec![text_step("m2", "unused answer")], None).provider;
    let reached = Arc::new(Notify::new());
    let reply = Arc::new(Notify::new());
    let tool = Arc::new(Notify::new());
    let tool_result = Arc::new(Notify::new());
    let routes = Arc::new(Routes {
        grants: true,
        provider: b.clone(),
        asked: Mutex::default(),
        released: Mutex::default(),
        proposed: AtomicU64::default(),
        unavailable_at_step: None,
        wait: Mutex::new(Some((reached.clone(), reply.clone()))),
    });
    let mut original = vec![tests::read_step("m1")];
    if !follow {
        original.push(tool_step("m2"));
    }
    original.push(text_step("m3", "old answer"));
    let mut script = executor(original, None);
    script.batch_close_gate = Some((tool.clone(), tool_result.clone()));
    script.model_trial = Some(routes.clone());
    let a = script.provider.clone();
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let (commands, served, backend) = tests::actor_with(script, parts.clone()).await;
    start_run(&commands, follow).await;
    wait_for(&tool).await;
    select_at_step(&commands, backend, &parts, Cipher::None, 1, "other").await;
    tool_result.notify_one();
    match case {
        LateGrant::Pinned => {
            wait_for(&tool).await;
            tool_result.notify_one();
        }
        LateGrant::Withdraw => {
            wait_for(&reached).await;
            select_at_step(&commands, backend, &parts, Cipher::None, 2, "m").await;
        }
        LateGrant::Stop => {
            wait_for(&reached).await;
            let (reply, stopped) = oneshot::channel();
            commands
                .send(LineageCmd::Cancel {
                    run_id: broca_protocol::RunId("r1".into()),
                    at: broca_records::record::RunCancelAt::StepBoundary,
                    reply,
                })
                .unwrap();
            assert_eq!(stopped.await.unwrap(), crate::actor::CancelOutcome::Ack);
        }
    }
    reply.notify_one();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, idle(&commands))
        .await
        .unwrap();
    drop(commands);
    let session = served.await.unwrap();
    let phases = phases(&session).await;
    if follow {
        assert_eq!(phases, [ModelChangePhase::Asked, ModelChangePhase::Dropped]);
        assert_eq!(routes.proposed.load(Ordering::Relaxed), 1);
        assert_eq!(
            *routes.released.lock().unwrap(),
            *routes.asked.lock().unwrap()
        );
    } else {
        assert!(phases.is_empty());
        assert!(routes.asked.lock().unwrap().is_empty());
    }
    if matches!(case, LateGrant::Stop) {
        assert_eq!(
            session.operations.run.as_ref().unwrap().finished,
            Some(broca_protocol::RunFinishReason::Cancelled)
        );
        assert_eq!(a.inner.calls().len(), 1);
    } else {
        assert_eq!(a.inner.calls().len(), if follow { 2 } else { 3 });
    }
    assert!(b.inner.calls().is_empty());
}
