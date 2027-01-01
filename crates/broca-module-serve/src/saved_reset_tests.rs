/// Routing's own answers, recorded at [`RECORDED_MS`]: each says to ask again five seconds later.
macro_rules! recorded {
    ($name:literal) => {
        include_bytes!(concat!(
            "../tests/fixtures/route-saved-reset-wait-v1/",
            $name,
            ".reply.json"
        ))
        .to_vec()
    };
}

const RECORDED_MS: u64 = 1_798_000_000_000;

/// The real executor and actor, with stand-ins for routing, the vault and ChatGPT, on a clock
/// that the test moves. It starts when routing's answers were recorded.
struct SavedResetRun {
    rig: SignedOutRig,
    clock: broca_core::Clock,
    began: u64,
}

impl SavedResetRun {
    /// `answers` are routing's to the run's continuation, and `admissions` its first answers to
    /// the choice of an account. Each names its time by seconds after the start.
    async fn new(label: &str) -> Self {
        let rig = SignedOutRig::new(label, false, None, vec![]).await;
        rig.script_a(vec![token(A, false); 4]);
        let began = RECORDED_MS;
        std::fs::write(
            rig.root.join("test-clock"),
            json!({"now_ms": began}).to_string(),
        )
        .unwrap();
        Self {
            clock: broca_core::Clock::for_state_root(&rig.root).unwrap(),
            rig,
            began,
        }
    }

    fn after(&self, secs: u64) -> u64 {
        self.began + secs * 1_000
    }

    fn set_clock(&self, secs: u64) {
        std::fs::write(
            self.rig.root.join("test-clock"),
            json!({"now_ms": self.after(secs)}).to_string(),
        )
        .unwrap();
        self.clock.refresh().unwrap();
    }

    fn actor(&self, session: StoreSession) -> (Commands, tokio::task::JoinHandle<StoreSession>) {
        let actor = broca_module::store_actor::StoreActor::new(
            BindIdentity::new(&self.rig.root, "test", "session"),
            session,
            self.rig.executor.clone(),
            Box::new(self.rig.parts.clone()),
        )
        .with_test_clock(self.clock.clone());
        let (commands, receiver) = mpsc::unbounded_channel();
        (commands, tokio::spawn(actor.serve(receiver)))
    }

    /// The questions routing got to choose an account for a fresh run.
    fn admissions(&self) -> Vec<Value> {
        let requests = self.rig.routing.requests.lock().unwrap();
        requests
            .iter()
            .map(|(_, request)| request)
            .filter(|request| {
                request["method"] == "route.account_for" && request["params"]["mode"] != "continue"
            })
            .cloned()
            .collect()
    }
}

/// What `run.status` answers for the rig's run.
async fn run_status(commands: &Commands) -> Value {
    use broca_module::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};
    let (reply, answer) = tokio::sync::oneshot::channel();
    let run = broca_protocol::RunId("signed-out-run".into());
    commands
        .send(LineageCmd::StoreRead {
            request: Box::new(StoreReadRequest::RunStatus(run)),
            reply,
        })
        .unwrap();
    let StoreReadOutcome::Served(reply) = answer.await.unwrap() else {
        panic!("the actor holds the whole session");
    };
    let StoreReadReply::RunStatus(status) = *reply else {
        panic!("another read was answered");
    };
    serde_json::to_value(status.unwrap()).unwrap()
}

/// Waits until the step has taken an answer, so that `left` of routing's scripted ones remain, and
/// `run.status` shows that it waits for a saved reset.
///
/// The step works out when to ask again as it takes the answer. A clock moved between the question
/// and its answer would put the next question a second after the new time, which a clock that
/// stands still never reaches.
async fn wait_shown(run: &SavedResetRun, commands: &Commands, left: usize) {
    broca_test_support::wait_until("run.status shows the wait", || async {
        let unread = run.rig.routing.replies.lock().unwrap().len();
        if unread > left {
            return Err(format!("{unread} answers are left, want {left}"));
        }
        let status = run_status(commands).await;
        if status["state"] == "active"
            && status["awaits"]["reason"] == "rate_limited"
            && status["awaits"]["since_ms"] == RECORDED_MS
            && status["step"]["phase"] == "retrying"
        {
            Ok(())
        } else {
            Err(status.to_string())
        }
    })
    .await;
}

/// Each question to routing has a time limit of its own. A wait longer than the first
/// question's limit doesn't leave the next one without time.
#[tokio::test]
async fn a_question_after_a_long_wait_still_has_time_to_be_answered() {
    let run = SavedResetRun::new("saved-reset-budget").await;
    let hold = |secs| {
        answer(
            json!({"kind":"hold", "routing_code":"account_pool_exhausted",
            "detail":{"waiting_for":"saved_reset"}, "until_ms":run.after(secs)}),
        )
    };
    run.rig.routing.replies.lock().unwrap().extend([
        hold(5),
        hold(10),
        answer(json!({"kind":"offer", "credential_id":CRED_A, "account":A,
            "decision_id":"decision-again", "valid_until_ms":run.after(70)})),
    ]);
    run.rig.status_a.store(429, Ordering::SeqCst);
    let (_, session) = run.rig.session().await;
    let (commands, task) = run.actor(session);
    send_signed_out(&commands).await;
    for (asked, secs) in [(1, 5), (2, 10)] {
        wait_questions(&run.rig, asked).await;
        wait_shown(&run, &commands, 3 - asked).await;
        // The question was answered and the step waits. Now its time limit passes, by the
        // clock that measures it.
        tokio::time::pause();
        tokio::time::advance(
            broca_module_serve::account_routing::CONTINUE_BUDGET + Duration::from_secs(1),
        )
        .await;
        tokio::time::resume();
        run.rig.status_a.store(200, Ordering::SeqCst);
        run.set_clock(secs);
    }
    wait_questions(&run.rig, 3).await;
    actor_idle(&commands).await;
    assert!(run_status(&commands).await["awaits"].is_null());
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(
        session.operations().run.as_ref().unwrap().finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
}

/// A run's only account reaches its weekly limit. Routing says to wait twice, then offers the
/// same account, and the reply arrives in the same step.
#[tokio::test]
async fn a_run_waits_for_a_saved_reset_and_goes_on_with_its_own_account() {
    let run = SavedResetRun::new("saved-reset-run").await;
    let hold = |secs| {
        answer(
            json!({"kind":"hold", "routing_code":"account_pool_exhausted",
            "detail":{"waiting_for":"saved_reset"}, "until_ms":run.after(secs)}),
        )
    };
    run.rig.routing.replies.lock().unwrap().extend([
        Ok(Ok(recorded!("account-continue"))),
        hold(10),
        answer(credit_offer(A, CRED_A)),
    ]);
    run.rig.status_a.store(429, Ordering::SeqCst);
    let (_, session) = run.rig.session().await;
    let (commands, task) = run.actor(session);
    assert!(matches!(
        send_signed_out(&commands).await,
        broca_module::actor::SendOutcome::Active { .. }
    ));
    wait_questions(&run.rig, 1).await;
    wait_shown(&run, &commands, 2).await;
    run.set_clock(5);
    wait_questions(&run.rig, 2).await;
    wait_shown(&run, &commands, 1).await;
    // The saved reset was used: the account takes requests again.
    run.rig.status_a.store(200, Ordering::SeqCst);
    run.set_clock(10);
    wait_questions(&run.rig, 3).await;
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(
        session.operations().run.as_ref().unwrap().finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
    assert_eq!(*run.rig.sent.lock().unwrap(), [A, A]);
    let questions = run.rig.routing.questions();
    let ids: std::collections::BTreeSet<_> = questions
        .iter()
        .map(|(_, question)| question["params"]["selection_id"].to_string())
        .collect();
    assert_eq!(ids.len(), 3, "each question is a new one: {questions:#?}");
    let records = records(&session).await;
    let moves: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::AuthRefrozen(refrozen) => Some(&refrozen.auth_selection),
            _ => None,
        })
        .collect();
    assert_eq!(moves.len(), 1);
    assert_eq!(moves[0]["account_ref"], A);
    assert_eq!(moves[0]["account_decision"]["paid_credits"], true);
    wait_for_choice_routing_finishes(&run.rig, 1).await;
    let requests = run.rig.routing.requests.lock().unwrap();
    let started: Vec<_> = requests
        .iter()
        .filter(|(_, request)| {
            request["method"] == "route.account_observe"
                && request["params"]["kind"] == "admission_started"
        })
        .collect();
    assert_eq!(
        started.len(),
        2,
        "the same-account offer is reported as used"
    );
    assert_eq!(started[1].1["params"]["served_account_id"], A);
    assert!(started[1].1["params"].get("paid_credits").is_none());
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::Pause(_))));
}

#[tokio::test]
async fn spending_placement_refusal_ends_a_saved_reset_without_another_request() {
    let run = SavedResetRun::new("saved-reset-placement").await;
    run.rig.routing.replies.lock().unwrap().extend([
        Ok(Ok(recorded!("account-continue"))),
        Ok(Err(serde_json::to_vec(&json!({"code":"account_unservable", "detail":{
            "reason":"spending_placement_changed", "waiting_for":"saved_reset", "reset_at_ms":run.after(10)
        }})).unwrap())),
    ]);
    run.rig.status_a.store(429, Ordering::SeqCst);
    let (_, session) = run.rig.session().await;
    let (commands, task) = run.actor(session);
    assert!(matches!(
        send_signed_out(&commands).await,
        broca_module::actor::SendOutcome::Active { .. }
    ));
    wait_questions(&run.rig, 1).await;
    wait_shown(&run, &commands, 1).await;
    let sent = run.rig.sent.lock().unwrap().clone();
    run.set_clock(5);
    wait_questions(&run.rig, 2).await;
    actor_idle(&commands).await;
    let status = run_status(&commands).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "account_selection_final");
    assert_eq!(status["error"]["cause"], "spending_placement_changed");
    assert_eq!(*run.rig.sent.lock().unwrap(), sent);
    assert_eq!(run.rig.routing.questions().len(), 2);
    drop(commands);
    task.await.unwrap().close().await.unwrap();
}

/// A Stop during the wait ends the run at once, without another question.
#[tokio::test]
async fn a_stop_ends_a_run_that_waits_for_a_saved_reset() {
    let run = SavedResetRun::new("saved-reset-stop").await;
    run.rig
        .routing
        .replies
        .lock()
        .unwrap()
        .push_back(answer(json!({
        "kind":"hold", "routing_code":"account_pool_exhausted",
        "detail":{"waiting_for":"saved_reset"}, "until_ms":run.after(5)})));
    run.rig.status_a.store(429, Ordering::SeqCst);
    let (_, session) = run.rig.session().await;
    let (commands, task) = run.actor(session);
    send_signed_out(&commands).await;
    wait_questions(&run.rig, 1).await;
    let (reply, answered) = tokio::sync::oneshot::channel();
    commands
        .send(LineageCmd::Cancel {
            run_id: broca_protocol::RunId("signed-out-run".into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(
        answered.await.unwrap(),
        broca_module::session_cmd::CancelOutcome::Ack
    );
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(
        session.operations().run.as_ref().unwrap().finished,
        Some(broca_protocol::RunFinishReason::Cancelled)
    );
    assert_eq!(run.rig.routing.questions().len(), 1);
}

/// An agent's message finds every account at its limit. Routing refuses it twice while a saved
/// reset is used and then names an account: the message stays queued, and its turn runs once.
#[tokio::test]
async fn a_queued_message_waits_for_a_saved_reset_and_its_turn_runs_once() {
    let run = SavedResetRun::new("saved-reset-queued").await;
    let refusal = |secs| {
        Ok(Err(serde_json::to_vec(&json!({
            "code":"no_route", "message":"every account is at its limit",
            "detail":{"reason":"concurrency_full", "reset_at_ms":run.after(secs),
                "waiting_for":"saved_reset"}}))
        .unwrap()))
    };
    run.rig
        .routing
        .admissions
        .lock()
        .unwrap()
        .extend([Ok(Err(recorded!("account-for"))), refusal(10)]);
    run.rig.status_a.store(200, Ordering::SeqCst);
    let (_, session) = run.rig.session().await;
    let (commands, task) = run.actor(session);
    let (reply, answered) = tokio::sync::oneshot::channel();
    commands
        .send(LineageCmd::Send {
            send: broca_module::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: Some("broca-session:signed-out".into()),
                title: None,
                run_id: Some(broca_protocol::RunId("queued-run".into())),
                request: Box::new(
                    serde_json::from_value(json!({
                        "model":{"provider_module_id":"openai","model_id":"gpt-5"},
                        "input":[{"role":"user","content":[{"type":"text","text":"hello"}]}],
                        "tools":[], "stop_when":[{"type":"step_count","n":1}]
                    }))
                    .unwrap(),
                ),
                kind: broca_module::executor::RunKind::FreshOrResume,
                key: SendKey::RunId,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: Some(Box::new(
                    serde_json::from_value(json!({"modes":["idle_start"]})).unwrap(),
                )),
            },
            reply,
        })
        .unwrap();
    let outcome = answered.await.unwrap();
    assert!(
        matches!(outcome, broca_module::actor::SendOutcome::Pending { .. }),
        "{outcome:?}"
    );
    let mut began = 0;
    for (asked, secs) in [(1, 5), (2, 10), (3, 13)] {
        // Nothing shows when the queued message has taken an answer. A clock moved before that
        // puts the next question a second after the new time, so a late one is waited for with
        // the clock going on by up to three seconds.
        let polls = std::sync::atomic::AtomicU64::new(0);
        broca_test_support::wait_until("the account is asked for", || async {
            let admissions = run.admissions().len();
            if admissions == asked {
                return Ok(());
            }
            if asked > 1 {
                run.set_clock(began + polls.fetch_add(1, Ordering::SeqCst).min(3));
            }
            Err(format!("asked {admissions} times"))
        })
        .await;
        run.set_clock(secs);
        began = secs;
    }
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    let admissions = run.admissions();
    assert_eq!(admissions.len(), 3);
    for admission in &admissions {
        assert_eq!(admission["params"]["admission_id"], "queued-run");
    }
    assert_eq!(*run.rig.sent.lock().unwrap(), [A]);
    let records = records(&session).await;
    let starts = records
        .iter()
        .filter(|(_, record)| matches!(record, Record::RunStart(_)))
        .count();
    assert_eq!(starts, 1);
    assert_eq!(
        session.operations().run.as_ref().unwrap().finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
}
