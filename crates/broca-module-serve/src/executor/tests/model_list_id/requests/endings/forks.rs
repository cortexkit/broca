//! Forks against the production executor and session store, with a loopback model.

use super::*;
use broca_module::fork_answer::{fork_session, ForkError, ForkManager};
use broca_module::session_cmd::SendPlan;
use broca_module::step_events::{StepEventPublisher, StepEvents};
use broca_protocol::BindPrincipal;
use broca_session_store::record::{Fork, ForkEvent};
use cortexkit_role_llm_runner::fork_answer::{ForkAskReply, ForkAskRequest};

const ASKER: &str = "test-fork-asker";

fn principal(module_id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module_id.into(),
    }
}

async fn serve_head(broca: &Broca, model: &mut Model, run: &str, output: u64) {
    let plan = SendPlan {
        identity: "fork-plan".into(),
        model_check: None,
        manifest: Some(Arc::new(broca_records::record::PlanManifest {
            plan: broca_records::record::OpaqueJson::from_json_text(
                json!({"fork_callers": [ASKER]}).to_string(),
            )
            .unwrap(),
            plan_identity: "fork-plan".into(),
            composition_digest: "composition".into(),
            system_text: "test instruction".into(),
            system_digest: "system".into(),
            tools: Arc::new(Vec::new()),
            route_providers: Vec::new(),
            rich_ui: None,
            join_version: 1,
            role_versions: Default::default(),
            fetches: Vec::new(),
            declarations: Vec::new(),
        })),
    };
    let req = serde_json::from_value(json!({
        "model": {"provider_module_id": "deepseek", "model_id": "listed"},
        "input": [{"role": "user", "content": [{"type": "text", "text": run}]}],
        "auth": {"method": "apikey"},
    }))
    .unwrap();
    let outcome = broca
        .registry
        .route_submission(
            &session(),
            broca_module::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run.into())),
                request: Box::new(req),
                kind: broca_module::executor::RunKind::FreshOrResume,
                key: SendKey::SendId(run.into()),
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: Some(Box::new(plan)),
                order: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    let request = model.next().await;
    assert_eq!(request.body["max_tokens"], output);
    request.answering().await.finish().await;
    assert_eq!(broca.ended(run).await["state"], "completed");
}

async fn prepare(broca: &Broca) -> String {
    broca
        .registry
        .fork_manager()
        .unwrap()
        .prepare(&session(), Some(&principal(ASKER)))
        .await
        .unwrap()
        .fork_id
}

async fn ask_as(
    broca: &Broca,
    fork: &str,
    id: &str,
    question: &str,
    caller: &str,
) -> Result<ForkAskReply, ForkError> {
    let manager = broca.registry.fork_manager().unwrap();
    ask_through(&manager, fork, id, question, caller).await
}

async fn ask_through(
    manager: &ForkManager,
    fork: &str,
    id: &str,
    question: &str,
    caller: &str,
) -> Result<ForkAskReply, ForkError> {
    let request: ForkAskRequest = serde_json::from_value(json!({
        "fork_id": fork, "ask_id": id, "question": question,
    }))
    .unwrap();
    manager
        .ask(&session(), Some(&principal(caller)), request)
        .await
}

async fn ask(
    broca: &Broca,
    fork: &str,
    id: &str,
    question: &str,
) -> Result<ForkAskReply, ForkError> {
    ask_as(broca, fork, id, question, ASKER).await
}

async fn answer_ask(
    broca: &Broca,
    model: &mut Model,
    fork: &str,
    id: &str,
    output: u64,
) -> ForkAskReply {
    let (reply, ()) = tokio::join!(ask(broca, fork, id, "question"), async {
        let request = model.next().await;
        assert_eq!(request.body["max_tokens"], output);
        request.answering().await.finish().await;
    });
    let reply = reply.unwrap();
    assert_eq!(reply.answer, "done");
    reply
}

async fn fork_records(broca: &Broca, fork: &str) -> Vec<Fork> {
    let key = fork_session(&session(), fork);
    let view = broca.runtime.current_view(&key).await.unwrap().unwrap();
    view.open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::Fork(record) => Some(record),
            _ => None,
        })
        .collect()
}

fn assert_block(error: ForkError, cause: Option<&str>) {
    assert_eq!(error.code(), "catalog_withdrawn");
    assert_eq!(
        error.detail(),
        Some(cause.map_or(json!({}), |cause| json!({"cause": cause})))
    );
    if cause == Some("trust_record_unreadable") {
        assert!(error.message().contains("could not be checked"));
        assert!(!error.message().contains("withdrawn"));
    }
}

fn capture_fork_refusal(name: &str, error: &ForkError) {
    let mut body = subc_protocol::ErrorBody::new(error.code(), error.message());
    if let Some(detail) = error.detail() {
        body = body.with_detail(detail);
    }
    capture_sample(name, &serde_json::to_value(body).unwrap());
}

#[tokio::test]
async fn a_fork_refuses_a_new_question_while_the_withdrawal_write_is_stalled() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::forks::a_fork_refuses_a_new_question_while_the_withdrawal_write_is_stalled",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("withdrawal-write-stalled-fork").await;
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    serve_head(&broca, &mut model, "head-a", 1111).await;
    let head = broca.records().await;
    let fork = prepare(&broca).await;
    let (staged, release) = hold_withdrawal(&broca.trust);
    broca.trust.hold_clock();
    reread(&broca.trust, withdrawn());
    let mut asked = Box::pin(ask(&broca, &fork, "free", "nothing sent"));
    tokio::select! {
        biased;
        reply = &mut asked => panic!("the fork answered before the withdrawal write stalled: {reply:?}"),
        () = broca_test_support::wait_for("the stalled withdrawal write", staged.notified(), String::new) => {},
    }
    assert!(futures::poll!(asked.as_mut()).is_pending());
    broca.trust.advance_past_save_budget();
    let reply =
        broca_test_support::wait_for("the fork refusal at its save budget", asked, String::new)
            .await;
    assert_block(reply.unwrap_err(), None);
    assert_eq!(broca.records().await, head);
    model.assert_no_request();
    broca.trust.release_clock();
    release.send(()).unwrap();
    broca.trust.before_save(|_| Ok(()));
    reread(&broca.trust, verified(A));
    answer_ask(&broca, &mut model, &fork, "free", 1111).await;
    broca.stop().await;
}

#[tokio::test]
async fn pending_refuses_new_fork_asks_but_keeps_answers_and_ask_keys() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::forks::pending_refuses_new_fork_asks_but_keeps_answers_and_ask_keys",
    ) {
        return;
    }
    for remembered in [false, true] {
        for id in [Some(A), None] {
            let _list = install_catalog(list(id, 1111));
            let label = format!("pending-fork-{remembered}-{}", id.is_some());
            let computer = Computer::new(&label).await;
            let mut model = Model::start().await;
            let broca = computer
                .start(&model.url, record(CatalogTrustState::Verified, A, 0))
                .await;
            serve_head(&broca, &mut model, "head-a", 1111).await;
            let head = broca.records().await;
            let answered = prepare(&broca).await;
            let saved = answer_ask(&broca, &mut model, &answered, "answered", 1111).await;
            let saved = serde_json::to_value(saved).unwrap();
            let unused = prepare(&broca).await;
            if remembered {
                remember_withdrawal(&broca.trust).await;
            }
            turn(&broca.trust, Some(pending_after_reset()));
            let reads = broca.trust.reads();
            let replay = ask(&broca, &answered, "answered", "question")
                .await
                .unwrap();
            assert_eq!(serde_json::to_value(replay).unwrap(), saved);
            assert_eq!(broca.trust.reads(), reads);

            for question in ["first", "different content"] {
                let error = ask(&broca, &unused, "free", question).await.unwrap_err();
                if id.is_some() {
                    assert!(error.message().contains("Prepare a new base"));
                    if !remembered && question == "first" {
                        capture_fork_refusal("pending-fork-ask", &error);
                    }
                    assert_block(error, Some("model_list_replaced"));
                } else {
                    assert_eq!(error.code(), "transient");
                    assert_eq!(error.detail(), None);
                }
            }
            let records = fork_records(&broca, &unused).await;
            assert_eq!(
                records
                    .iter()
                    .filter(|r| r.event == ForkEvent::AskRefused)
                    .count(),
                2
            );
            assert!(records
                .iter()
                .all(|r| r.answer.is_none() && r.usage.is_none()));
            assert_eq!(broca.records().await, head);
            model.assert_no_request();

            assert_downgrade_after_reset(&broca.trust, remembered).await;
            if remembered {
                assert_block(
                    ask(&broca, &unused, "free", "legacy").await.unwrap_err(),
                    None,
                );
                turn(
                    &broca.trust,
                    Some(record(CatalogTrustState::Verified, B, 0)),
                );
            }
            if id.is_some() {
                assert_block(
                    ask(&broca, &unused, "free", "use old base")
                        .await
                        .unwrap_err(),
                    Some("model_list_replaced"),
                );
                model.assert_no_request();
            } else {
                answer_ask(&broca, &mut model, &unused, "free", 1111).await;
            }
            broca.stop().await;
        }
    }
}

#[tokio::test]
async fn fork_trust_replays_answers_but_new_asks_need_a_current_served_base() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::forks::fork_trust_replays_answers_but_new_asks_need_a_current_served_base",
    ) {
        return;
    }
    let _a = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("fork-trust-replay").await;
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    serve_head(&broca, &mut model, "head-a", 1111).await;
    let head_before = broca.records().await;
    let fork = prepare(&broca).await;
    model.assert_no_request();
    let answer = answer_ask(&broca, &mut model, &fork, "answered", 1111).await;
    let answered = serde_json::to_value(answer).unwrap();

    turn(&broca.trust, Some(withdrawn()));
    let before = fork_records(&broca, &fork).await;
    let reads = broca.trust.reads();
    assert_eq!(
        serde_json::to_value(ask(&broca, &fork, "answered", "question").await.unwrap()).unwrap(),
        answered
    );
    assert_eq!(
        ask(&broca, &fork, "answered", "changed").await.unwrap_err(),
        ForkError::AskIdReuse
    );
    assert_eq!(
        ask_as(&broca, &fork, "answered", "question", "stranger")
            .await
            .unwrap_err(),
        ForkError::UnknownFork
    );
    assert_eq!(
        broca.trust.reads(),
        reads,
        "replay and identity refusals need no trust read"
    );
    assert_eq!(fork_records(&broca, &fork).await, before);

    assert_block(
        ask(&broca, &fork, "retry", "refused question")
            .await
            .unwrap_err(),
        None,
    );
    turn(&broca.trust, None);
    assert_block(
        ask(&broca, &fork, "retry", "refused again")
            .await
            .unwrap_err(),
        Some("trust_record_unreadable"),
    );
    model.assert_no_request();
    assert_eq!(broca.records().await, head_before);
    broca.stop().await;

    let _b = install_catalog(list(Some(B), 2222));
    let broca = computer.start(&model.url, verified(B)).await;
    assert_eq!(
        serde_json::to_value(ask(&broca, &fork, "answered", "question").await.unwrap()).unwrap(),
        answered
    );
    let replaced = Some("model_list_replaced");
    let refusal = ask(&broca, &fork, "retry", "after restart")
        .await
        .unwrap_err();
    capture_fork_refusal("replaced-fork-ask", &refusal);
    assert_block(refusal, replaced);
    let records = fork_records(&broca, &fork).await;
    let starts: Vec<_> = records
        .iter()
        .filter(|r| r.event == ForkEvent::AskStarted && r.ask_id.as_deref() == Some("retry"))
        .collect();
    assert_eq!(
        starts
            .iter()
            .map(|r| r.attempt.unwrap())
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    for (i, start) in starts.into_iter().enumerate() {
        let admission = broca_module::executor::fork_admission_id(&fork, "retry", i as u64 + 1);
        assert_eq!(start.admission_id.as_deref(), Some(admission.as_str()));
        assert!(records
            .iter()
            .any(|r| r.event == ForkEvent::Released && r.admission_id == start.admission_id));
    }
    assert!(records
        .iter()
        .filter(|r| r.ask_id.as_deref() == Some("retry"))
        .all(
            |r| matches!(r.event, ForkEvent::AskStarted | ForkEvent::AskRefused)
                && r.answer.is_none()
                && r.usage.is_none()
        ));

    let prepared_again = prepare(&broca).await;
    assert_block(
        ask(&broca, &prepared_again, "unused", "still stale")
            .await
            .unwrap_err(),
        replaced,
    );
    model.assert_no_request();
    assert_eq!(broca.records().await, head_before);

    serve_head(&broca, &mut model, "head-b", 2222).await;
    let refreshed = prepare(&broca).await;
    model.assert_no_request();
    answer_ask(&broca, &mut model, &refreshed, "current", 2222).await;
    assert_block(
        ask(&broca, &fork, "retry", "still stale")
            .await
            .unwrap_err(),
        replaced,
    );
    model.assert_no_request();
    broca.stop().await;
}

#[tokio::test]
async fn fork_trust_downgrade_after_reboot_does_not_use_legacy_settings() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::forks::fork_trust_downgrade_after_reboot_does_not_use_legacy_settings",
    ) {
        return;
    }
    let _a = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("fork-trust-downgrade").await;
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    serve_head(&broca, &mut model, "head-a", 1111).await;
    let fork = prepare(&broca).await;
    broca.stop().await;

    let _older = install_catalog(list(None, 2222));
    let broca = computer.start(&model.url, verified(A)).await;
    broca.trust.answer_legacy();
    assert_block(
        ask(&broca, &fork, "unused", "question").await.unwrap_err(),
        Some("model_list_replaced"),
    );
    model.assert_no_request();
    broca.stop().await;
}

struct StepSink(mpsc::UnboundedSender<Value>);

#[async_trait]
impl StepEventPublisher for StepSink {
    async fn publish(&self, _subject: &str, body: Vec<u8>) -> Result<(), String> {
        self.0
            .send(serde_json::from_slice(&body).unwrap())
            .map_err(|error| error.to_string())
    }
}

#[tokio::test]
async fn fork_trust_block_after_a_sent_attempt_stores_its_usage_and_replays() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::forks::fork_trust_block_after_a_sent_attempt_stores_its_usage_and_replays",
    ) {
        return;
    }
    let _a = install_catalog(list(Some(A), 1111));
    let mut computer = Computer::new("fork-trust-spent").await;
    let export = Arc::new(broca_store::SqliteStore::open(computer.root.join("export.db")).unwrap());
    computer.spending = Some(export.clone());
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    serve_head(&broca, &mut model, "head-a", 1111).await;
    let head_before = broca.records().await;
    let fork = prepare(&broca).await;
    let (tx, mut events) = mpsc::unbounded_channel();
    let publisher = Arc::new(StepEvents::start("test", "broca", Arc::new(StepSink(tx))).unwrap());
    let manager = ForkManager::new(broca.runtime.clone(), broca_core::Clock::default())
        .with_step_events(Some(publisher));
    let (reply, ()) = tokio::join!(
        ask_through(&manager, &fork, "spent", "question", ASKER),
        async {
            let chunk = json!({"id": "cut", "choices": [], "usage": {"prompt_tokens": 9, "completion_tokens": 0}});
            let response = model.next().await.open(format!("data: {chunk}\n\n")).await;
            turn(&broca.trust, Some(withdrawn()));
            // Close before the completion marker. The retry must not send, but the provider's
            // reported usage from the cut stream is real.
            drop(response);
        }
    );
    let reply = serde_json::to_value(reply.unwrap()).unwrap();
    assert_eq!(reply["answer"], "");
    assert_eq!(reply["finish"], "model_error");
    assert_eq!(reply["usage"]["input_tokens"], 9);
    assert_eq!(
        serde_json::to_value(
            ask_through(&manager, &fork, "spent", "question", ASKER)
                .await
                .unwrap()
        )
        .unwrap(),
        reply
    );
    let records = fork_records(&broca, &fork).await;
    assert_eq!(
        records
            .iter()
            .filter(|r| r.event == ForkEvent::AskStarted)
            .count(),
        1
    );
    let stored = records
        .iter()
        .find(|r| r.event == ForkEvent::AskFinished)
        .unwrap();
    assert_eq!(stored.usage.as_ref(), Some(&reply["usage"]));
    assert_eq!(
        stored.detail.as_ref().unwrap()["error"],
        "The model list was withdrawn. The next request was not sent."
    );
    use broca_core::ExportIndex as _;
    let fork_key = fork_session(&session(), &fork);
    let spend: Vec<_> = export
        .read_page(None, 1000)
        .unwrap()
        .facts
        .into_iter()
        .filter_map(|fact| fact.segment.as_session().cloned())
        .filter(|segment| segment.session == fork_key)
        .collect();
    assert_eq!(spend.len(), 1);
    assert_eq!(spend[0].usage.input_tokens, Some(9));
    assert_eq!(broca.records().await, head_before);
    model.assert_no_request();

    let _b = install_catalog(list(Some(B), 2222));
    turn(&broca.trust, Some(verified(B)));
    serve_head(&broca, &mut model, "head-b", 2222).await;
    let fork = prepare(&broca).await;
    let (reply, ()) = tokio::join!(
        ask_through(&manager, &fork, "paid", "question", ASKER),
        async {
            model.next().await.answering().await.finish().await;
        }
    );
    assert_eq!(reply.unwrap().answer, "done");
    let event =
        broca_test_support::wait_for("the completed fork's step event", events.recv(), || {
            "no step event".into()
        })
        .await
        .unwrap();
    // Both asks use the same publisher, which drains in order. Only the completed step emits.
    assert_eq!(
        event["run_id"],
        broca_module::executor::fork_admission_id(&fork, "paid", 1)
    );
    broca.stop().await;
}

/// A cut stream is tried again. The provider bills what it had read and written until then, so the
/// fork reports it whether the retry fails or answers.
#[tokio::test]
async fn a_fork_reports_what_its_cut_attempts_cost() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::forks::a_fork_reports_what_its_cut_attempts_cost",
    ) {
        return;
    }
    let _a = install_catalog(list(Some(A), 1111));
    let mut computer = Computer::new("fork-cut-attempts").await;
    let export = Arc::new(broca_store::SqliteStore::open(computer.root.join("export.db")).unwrap());
    computer.spending = Some(export.clone());
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    serve_head(&broca, &mut model, "head", 1111).await;
    let fork = prepare(&broca).await;
    let manager = ForkManager::new(broca.runtime.clone(), broca_core::Clock::default());
    let usage = json!({"prompt_tokens": 9, "completion_tokens": 0});

    // The provider counts, then sends half an answer and closes the stream, and then refuses the
    // retry. Only Broca could estimate the lost text, and an estimate isn't reported as measured.
    let counted = json!({"id": "cut", "choices": [], "usage": usage});
    let half =
        json!({"id": "cut", "choices": [{"index": 0, "delta": {"content": "half an answer"}}]});
    let (reply, ()) = tokio::join!(
        ask_through(&manager, &fork, "half", "question", ASKER),
        async {
            let stream = format!("data: {counted}\n\ndata: {half}\n\n");
            model.next().await.open(stream).await.finish().await;
            let refusal = json!({"error": {"message": "no", "type": "invalid_request_error"}});
            model.next().await.answer_json(400, refusal).await;
        }
    );
    let failed = serde_json::to_value(reply.unwrap()).unwrap();
    assert_eq!(failed["finish"], "model_error");
    assert_eq!(failed["usage"]["input_tokens"], 9, "{failed}");
    assert_eq!(failed["usage"]["output_tokens"].as_u64().unwrap_or(0), 0);
    model.assert_no_request();

    // The second try is answered.
    let second = prepare(&broca).await;
    let (reply, ()) = tokio::join!(
        ask_through(&manager, &second, "retried", "question", ASKER),
        async {
            drop(
                model
                    .next()
                    .await
                    .open(format!("data: {counted}\n\n"))
                    .await,
            );
            model.next().await.answering().await.finish().await;
        }
    );
    let answered = serde_json::to_value(reply.unwrap()).unwrap();
    assert_eq!(answered["answer"], "done");

    use broca_core::ExportIndex as _;
    let facts = export.read_page(None, 1000).unwrap().facts;
    let billed = |fork: &str| -> Vec<_> {
        let session = fork_session(&session(), fork);
        facts
            .iter()
            .filter_map(|fact| fact.segment.as_session())
            .filter(|segment| segment.session == session)
            .map(|segment| segment.usage.input_tokens)
            .collect()
    };
    // The answer itself reads one token.
    assert_eq!(answered["usage"]["input_tokens"], 10, "{answered}");
    assert_eq!(billed(&fork), [Some(9)]);
    assert_eq!(billed(&second), [Some(10)]);
    broca.stop().await;
}
