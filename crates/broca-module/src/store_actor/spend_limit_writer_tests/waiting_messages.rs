//! A message that joins a run around a spending pause reaches the model and the conversation once,
//! wherever the process ends. The step that a raised limit starts again keeps such a message
//! waiting; a step that starts over because a restart interrupted it places the message.

use super::*;
use broca_protocol::RunFinishReason;

const MESSAGE: &str = "Use the smaller table.";

fn held() -> BudgetReply {
    BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000))
}

fn refused() -> BudgetReply {
    BudgetReply::answer(Verdict::Refuse { limit: limit(20) })
}

fn paused_for(reason: PauseReason) -> Record {
    let routing = (reason == PauseReason::SpendLimit).then(|| {
        Box::new(SpendLimitPause {
            detail: SpendLimitReached::new(limit(21)),
            request_id: RUN.into(),
            question: SpendLimitQuestion::RoutingAdmission,
        })
    });
    Record::Pause(Pause {
        run_id: RUN.into(),
        reason,
        ts_ms: Some(START),
        error: None,
        account_limit: None,
        spend_limit: routing,
        unsettled: None,
        routing_admission: None,
    })
}

impl Fixture {
    /// Sends [`MESSAGE`] into the run, and checks that its sender hears that it arrived.
    pub(super) async fn steer(&mut self) {
        self.steer_with_spending(false).await;
    }

    pub(super) async fn steer_with_spending(&mut self, refuse_spend_limit: bool) {
        let mut message = request(MESSAGE);
        message.refuse_spend_limit = refuse_spend_limit;
        // The session's first send named its tools; a later one leaves them out.
        message.tools = None;
        let (reply, result) = oneshot::channel();
        self.actor
            .handle(LineageCmd::Send {
                send: crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("message".into())),
                    request: Box::new(message),
                    kind: RunKind::FreshOrResume,
                    key: crate::session_cmd::SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Steer,
                    plan: None,
                    order: None,
                },
                reply,
            })
            .await;
        let outcome = result.await.unwrap();
        assert!(
            matches!(
                &outcome,
                SendOutcome::Active { run_id, .. } | SendOutcome::Paused { run_id, .. }
                    if run_id.0 == RUN
            ),
            "{outcome:?}"
        );
    }

    /// Serves up to `count` of the run's requests, each at most one durable write. False once the
    /// run has none left.
    pub(super) async fn serve(&mut self, count: usize) -> bool {
        for _ in 0..count {
            let active = self.actor.run.as_mut().unwrap();
            let Some(request) = active.link.next().await else {
                return false;
            };
            self.actor.serve_request(request).await;
        }
        true
    }

    /// The process ends where it stands, and the next one opens the session. With `last`, that
    /// record was written before the end.
    pub(super) async fn crash(mut self, last: Option<Record>) -> Self {
        if let Some(active) = self.actor.run.take() {
            active.done.abort();
            drop(active.done.await);
        }
        self.executor.budget.requests.lock().unwrap().clear();
        self.reopen_with(last).await
    }

    /// Starts the unfinished run again. The actor does this itself once its registry says that the
    /// restart's routes are ready, and this fixture has no registry.
    async fn start_again(&mut self) {
        if self.actor.run.is_some() {
            return;
        }
        let Some(run) = self.actor.unfinished_run().cloned() else {
            return;
        };
        let mode = match run.paused {
            Some(PauseReason::SpendLimit) => StoreRunMode::RecheckSpendLimit,
            _ => StoreRunMode::Resume,
        };
        let start = self.actor.recovery_start(&run).unwrap();
        self.actor.start_run(start, None, None, mode).await;
    }

    pub(super) async fn go_on(&mut self) {
        self.start_again().await;
        self.actor.run_current_to_end().await;
    }

    pub(super) async fn copies_in_conversation(&self) -> usize {
        let texts = crate::store_actor::tests::texts(&self.actor.session).await;
        texts.iter().filter(|text| *text == MESSAGE).count()
    }

    /// How many messages each event says that a step took, in all processes so far.
    fn taken(&self) -> Vec<u64> {
        use broca_protocol::run_events::RunEventDetail;
        let events = self.bus.0.lock().unwrap();
        let taken = events.iter().filter_map(|event| match &event.detail {
            RunEventDetail::SteerConsumed { consumed, .. } => Some(*consumed),
            _ => None,
        });
        taken.collect()
    }

    /// The steps the spending service was asked about since the last crash.
    fn steps_asked(&self) -> Vec<String> {
        let requests = self.executor.budget.requests.lock().unwrap();
        let ids = requests.iter().map(|ask| ask.request_id.clone());
        ids.filter(|id| id != RUN).collect()
    }

    /// Checks that the run completed and that the message is in the conversation once. Gives how
    /// often each request sent to the model held it.
    async fn copies_sent(&self, label: &str) -> Vec<usize> {
        let run = self.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.finished, Some(RunFinishReason::Completed), "{label}");
        assert_eq!(self.copies_in_conversation().await, 1, "{label}");
        let requests = self.executor.requests.lock().unwrap();
        let copies = |body: &Vec<u8>| String::from_utf8_lossy(body).matches(MESSAGE).count();
        requests.iter().map(copies).collect()
    }

    /// The run ended after a crash that `sent` requests came before. The first request since then
    /// holds the message, and the spending service was asked about each step once.
    async fn assert_went_on_with_the_message(&self, sent: usize, label: &str) {
        let copies = self.copies_sent(label).await;
        assert_eq!(copies.last(), Some(&1), "{label}: {copies:?}");
        assert!(
            copies[sent..].iter().all(|n| *n == 1),
            "{label}: {copies:?}"
        );
        let mut asked = self.steps_asked();
        assert_eq!(asked.len(), copies.len() - sent, "{label}: {asked:?}");
        asked.dedup();
        assert_eq!(asked.len(), copies.len() - sent, "{label}: {asked:?}");
    }
}

/// A run whose first step met a spending limit that was then raised. The step's second start is
/// written, and nothing after it. `replies` answer the spending questions from here on.
async fn replaying(name: &str, replies: Vec<BudgetReply>) -> Fixture {
    let replies = [held(), refused(), held()].into_iter().chain(replies);
    let mut fixture = Fixture::new(name, Lane::Api, replies.collect()).await;
    fixture.start().await;
    assert_eq!(fixture.count_sends(), 0);
    fixture.set_time(RESET);
    fixture.actor.wake_spend_limit().await;
    while fixture.actor.unfinished_run().unwrap().paused.is_some() {
        assert!(fixture.serve(1).await);
    }
    fixture
}

pub(super) fn enough() -> Vec<BudgetReply> {
    std::iter::repeat_with(held).take(12).collect()
}

/// A person writes while the held step runs again. The step's own request goes out as it was
/// checked, and the message joins at the next step.
#[tokio::test]
async fn a_message_during_a_replayed_spending_step_waits_for_the_next_step() {
    let mut fixture = replaying("message-no-crash", enough()).await;
    fixture.steer().await;
    fixture.actor.run_current_to_end().await;
    assert_eq!(fixture.copies_sent("no crash").await, [0, 1]);
}

/// The same, but the process crashes after each durable write that follows the message.
#[tokio::test]
async fn a_message_during_a_replayed_spending_step_survives_a_crash_after_any_write() {
    for served in 0_usize.. {
        let label = format!("message-crash-{served}");
        let mut fixture = replaying(&label, enough()).await;
        fixture.steer().await;
        if !fixture.serve(served).await {
            assert!(served > 1, "the run wrote at least its answer and its end");
            break;
        }
        let mut fixture = fixture.crash(None).await;
        let sent = fixture.count_sends();
        fixture.go_on().await;
        fixture.assert_went_on_with_the_message(sent, &label).await;
    }
}

/// The process crashes right after the message, and the next one crashes, too, after each durable
/// write of the resumed run.
#[tokio::test]
async fn a_message_during_a_replayed_spending_step_survives_a_second_crash_after_any_write() {
    for served in 0_usize.. {
        let label = format!("message-two-crashes-{served}");
        let mut fixture = replaying(&label, enough()).await;
        fixture.steer().await;
        let mut fixture = fixture.crash(None).await;
        fixture.start_again().await;
        if !fixture.serve(served).await {
            assert!(served > 1, "the run wrote at least its start and its end");
            break;
        }
        let mut fixture = fixture.crash(None).await;
        let sent = fixture.count_sends();
        fixture.go_on().await;
        fixture.assert_went_on_with_the_message(sent, &label).await;
    }
}

/// The process ends while a message waits for the next step. The step that takes it in the next process says so,
/// once, to whoever follows the turn's events.
#[tokio::test]
async fn a_message_that_waits_over_a_restart_is_reported_by_the_step_that_takes_it() {
    let mut fixture = replaying("message-event", enough()).await;
    fixture.steer().await;
    let mut fixture = fixture.crash(None).await;
    assert_eq!(fixture.taken(), [] as [u64; 0], "it still waits");
    fixture.go_on().await;
    assert_eq!(fixture.copies_in_conversation().await, 1);
    assert_eq!(fixture.taken(), [1]);
}

/// The process stops when the limit was raised and the held step is about to start again. The
/// message is sent while the run waits for the next process.
#[tokio::test]
async fn a_message_into_a_restart_pause_after_a_spending_pause_arrives() {
    let replies = [held(), refused()].into_iter().chain(enough());
    let mut fixture = Fixture::new("message-into-restart", Lane::Api, replies.collect()).await;
    fixture.start().await;
    let restart = paused_for(PauseReason::Restart);
    let mut fixture = fixture.crash(Some(restart)).await;
    fixture.steer().await;
    fixture.go_on().await;
    fixture
        .assert_went_on_with_the_message(0, "restart pause")
        .await;
}

/// The replayed step's account turns out to need a sign-in. That pause, too, ends the replay.
#[tokio::test]
async fn a_message_before_a_sign_in_pause_in_a_replayed_spending_step_arrives() {
    let mut fixture = replaying("message-sign-in", enough()).await;
    fixture.steer().await;
    let sign_in = paused_for(PauseReason::AuthRequired);
    let mut fixture = fixture.crash(Some(sign_in)).await;
    let sent = fixture.count_sends();
    fixture.go_on().await;
    fixture
        .assert_went_on_with_the_message(sent, "sign-in pause")
        .await;
}

/// After the restart, the step meets the limit once more. Its start placed the message by then, so
/// the second replay sends it without placing it again.
#[tokio::test]
async fn a_message_between_two_spending_pauses_with_a_restart_arrives_once() {
    let replies = [held(), refused()].into_iter().chain(enough());
    let mut fixture = replaying("message-two-pauses", replies.collect()).await;
    fixture.steer().await;
    let mut fixture = fixture.crash(None).await;
    let sent = fixture.count_sends();
    fixture.go_on().await;
    let run = fixture.actor.unfinished_run().unwrap();
    assert_eq!(run.paused, Some(PauseReason::SpendLimit));
    assert_eq!(fixture.count_sends(), sent);
    assert_eq!(fixture.copies_in_conversation().await, 1);

    fixture.go_on().await;
    let copies = fixture.copies_sent("second spending pause").await;
    assert_eq!(copies[sent..], [1]);
    let step = format!("{RUN}:step-1");
    assert_eq!(fixture.steps_asked(), [step.clone(), step]);
}

/// A crash comes between two steps, right after a message. Routing then refuses the restarted run
/// at a spending limit, so its newest pause is a spending pause although the next step never
/// started. The message still joins once: it waits through that step, as it does through a
/// replayed one.
#[tokio::test]
async fn a_message_before_a_spending_pause_between_two_steps_arrives_once() {
    let mut fixture = Fixture::new("message-between-steps", Lane::Tool, enough()).await;
    let _admission = fixture.begin(RUN, broca_protocol::Delivery::Queue).await;
    let mut in_batch = false;
    loop {
        assert!(fixture.serve(1).await);
        let run = fixture.actor.unfinished_run();
        let open = run.is_some_and(|run| run.open_batch.is_some());
        if in_batch && !open {
            break;
        }
        in_batch = open;
    }
    fixture.steer().await;
    let fixture = fixture.crash(None).await;
    let run = fixture.actor.unfinished_run().unwrap();
    assert_eq!(run.paused, Some(PauseReason::Restart));
    let refused = paused_for(PauseReason::SpendLimit);
    let mut fixture = fixture.crash(Some(refused)).await;
    fixture.go_on().await;
    assert_eq!(fixture.copies_sent("between two steps").await, [0, 0, 1]);
    let steps = [2, 3].map(|step| format!("{RUN}:step-{step}"));
    assert_eq!(fixture.steps_asked(), steps);
}
