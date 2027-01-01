use super::*;
use broca_core::provider::{BeforeAttempt, StepRuntime};
use broca_protocol::spend_budget::VerdictRequest;
use broca_records::record::{OpaqueJson, PlanManifest};
use broca_session_loop::account_move::{AccountContinue, Answer, Wall};
use broca_session_loop::answer_evidence::Query;
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question, RunBudget};
use broca_session_store::keys::Cipher;
use broca_session_store::record::Placement;
use std::cell::RefCell;

#[path = "answer_check/guards.rs"]
mod guards;
pub(super) use guards::{before_held_append, hold_evidence, transport_wait};

const REMINDER: &str = "Answer through read.\nKeep this text exactly.";

tokio::task_local! {
    static CIPHER: Cipher;
    static STOP_DURING_READ: CancellationToken;
    static NO_BUDGET: ();
    static STEER_DURING_REMINDER: Arc<Mutex<Vec<Record>>>;
    static AT_FIRST_SEND: RefCell<Vec<Record>>;
    static STEER_RACE: RefCell<Option<bool>>;
    static CANCEL_AT: CancelAt;
    static STOP_AT: (CancelAt, CancellationToken);
    static PAYER_CHECKS: Arc<std::sync::atomic::AtomicUsize>;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CancelAt {
    BeforeDecision,
    Reading,
    AfterMark,
    DuringReminder,
}

fn interrupt_at(at: CancelAt) {
    if CANCEL_AT.try_with(|point| *point == at).unwrap_or(false) {
        TEST_CANCEL.with(CancellationToken::cancel);
    }
    let _ = STOP_AT.try_with(|(point, stop)| {
        if *point == at {
            stop.cancel();
        }
    });
}

struct Unmetered;

#[async_trait]
impl BudgetOwner for Unmetered {
    fn needs_check(&self, _: &broca_records::record::AuthSelection) -> bool {
        false
    }

    async fn removed(&self) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        panic!("a positively unmetered run need not ask for a card")
    }

    async fn release(&self, _: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        true
    }
}

struct Accounts(RunBudget);

struct ChangedPayer(Arc<std::sync::atomic::AtomicUsize>);

#[async_trait]
impl BeforeAttempt for ChangedPayer {
    async fn check(&self) -> Result<(), broca_protocol::ProviderError> {
        if self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
            return Ok(());
        }
        Err(serde_json::from_value(json!({
            "class": "permanent",
            "message": "The billing owner changed, so this model send was withheld.",
            "provider_code": "billing_owner_changed",
        }))
        .unwrap())
    }
}

pub(super) async fn payer_before_send(
    runtime: &StepRuntime,
) -> Option<mpsc::Receiver<NormalizedEvent>> {
    PAYER_CHECKS.try_with(|_| ()).ok()?;
    let gate = runtime.before_attempt.as_ref()?;
    let error = gate.check().await.err()?;
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(NormalizedEvent::Control(ProviderControl::Error {
        error,
        retries_used: 0,
    }))
    .unwrap();
    Some(rx)
}

#[async_trait]
impl AccountContinue<ScriptedProvider> for Accounts {
    async fn ask(&self, _: &Wall<'_>) -> Answer<ScriptedProvider> {
        panic!("the optional step must not ask for a different account")
    }

    fn adopted(&self, _: &broca_records::record::AuthSelection) {
        panic!("the optional step must not adopt a different account")
    }

    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(&self.0)
    }

    fn before_attempt(
        &self,
        _: &broca_session_loop::account_move::Sending<'_>,
    ) -> Option<Arc<dyn BeforeAttempt>> {
        PAYER_CHECKS
            .try_with(|checks| Arc::new(ChangedPayer(Arc::clone(checks))) as _)
            .ok()
    }
}

pub(super) fn accounts() -> Option<Arc<dyn AccountContinue<ScriptedProvider>>> {
    (NO_BUDGET.try_with(|_| ()).is_err() && CIPHER.try_with(|_| ()).is_ok())
        .then(|| Arc::new(Accounts(RunBudget::new(Arc::new(Unmetered), bind()))) as _)
}

pub(super) fn cipher() -> Cipher {
    CIPHER
        .try_with(|cipher| *cipher)
        .unwrap_or(Cipher::XChaCha20Poly1305)
}

pub(super) fn stop() -> CancellationToken {
    STOP_DURING_READ
        .try_with(Clone::clone)
        .or_else(|_| STOP_AT.try_with(|(_, stop)| stop.clone()))
        .unwrap_or_default()
}

pub(super) fn at_evidence_read(query: &Query) {
    if matches!(query, Query::Page { .. }) {
        let _ = STOP_DURING_READ.try_with(CancellationToken::cancel);
        interrupt_at(CancelAt::Reading);
        if take_race(false) {
            STEER_DURING_REMINDER.with(|injected| injected.lock().unwrap().push(steer()));
        }
    }
}

fn take_race(during_read: bool) -> bool {
    STEER_RACE
        .try_with(|race| {
            if *race.borrow() == Some(during_read) {
                race.take();
                true
            } else {
                false
            }
        })
        .unwrap_or(false)
}

pub(super) fn at_read_request(injected: &Mutex<Vec<Record>>) -> bool {
    if take_race(true) {
        injected.lock().unwrap().push(steer());
        true
    } else {
        false
    }
}

pub(super) fn at_records(records: &[Record]) {
    if CANCEL_AT.try_with(|_| ()).is_err() && STOP_AT.try_with(|_| ()).is_err() {
        return;
    }
    if records
        .iter()
        .any(|record| matches!(record, Record::StepEnd(end) if end.step_id == 1))
    {
        interrupt_at(CancelAt::BeforeDecision);
    }
    if records.iter().any(
        |record| matches!(record, Record::StepStart(start) if start.answer_check == Some(true)),
    ) {
        interrupt_at(CancelAt::AfterMark);
    }
}

pub(super) fn injection() -> Option<Arc<Mutex<Vec<Record>>>> {
    STEER_DURING_REMINDER.try_with(Arc::clone).ok()
}

pub(super) fn at_send(step: StepId) {
    guards::at_send(step);
    if step == StepId(1) {
        let _ = AT_FIRST_SEND.try_with(|records| {
            STEER_DURING_REMINDER.with(|injected| injected.lock().unwrap().extend(records.take()));
        });
        return;
    }
    if step != StepId(2) {
        return;
    }
    interrupt_at(CancelAt::DuringReminder);
    if STEER_RACE.try_with(|_| ()).is_ok() || AT_FIRST_SEND.try_with(|_| ()).is_ok() {
        return;
    }
    let _ = STEER_DURING_REMINDER.try_with(|injected| {
        injected.lock().unwrap().push(steer());
    });
}

fn steer() -> Record {
    Record::Steer(broca_session_store::record::Steer {
        named_speaker: None,
        kept_notice: None,
        media: Vec::new(),
        input: vec![user("accepted follow-up")],
        written_at_ms: None,
        tags_v1: None,
        receipt: None,
        message_marks: None,
    })
}

fn scenario(person: bool, rule: bool) -> Scenario {
    let tools = vec![tool("read", ExecutionMode::Parallel)];
    let mut plan = json!({"senders": [{"module": "prefrontal-core", "person": person}]});
    if rule {
        plan["answer_check"] = json!({"tool": "read", "text": REMINDER});
    }
    Scenario {
        input: vec![user("question")],
        tools: tools.clone(),
        stop_when: Vec::new(),
        manifest: Some(Arc::new(PlanManifest {
            plan: OpaqueJson::from_json_text(plan.to_string()).unwrap(),
            plan_identity: "answer-check-test".into(),
            composition_digest: "composition".into(),
            tools: Arc::new(tools),
            system_text: String::new(),
            system_digest: "system".into(),
            route_providers: Vec::new(),
            rich_ui: None,
            join_version: 1,
            role_versions: Default::default(),
            declarations: Vec::new(),
            fetches: Vec::new(),
        })),
        steps: vec![text_step("m1", "work note"), text_step("m2", "answer")],
    }
}

fn reminders(
    records: &[Record],
) -> impl Iterator<Item = (usize, &broca_session_store::record::Input)> {
    records
        .iter()
        .enumerate()
        .filter_map(|(i, record)| match record {
            Record::Input(input) if input.placement == Placement::AnswerCheck => Some((i, input)),
            _ => None,
        })
}

fn assert_completed(source: &Source) {
    let records = &source.records;
    let [(at, input)] = reminders(records)
        .collect::<Vec<_>>()
        .try_into()
        .expect("one reminder");
    let [Record::StepStart(start), Record::EntryFacts(facts)] = &records[at + 1..at + 3] else {
        panic!("the reminder is followed by its marked start and entry facts");
    };
    assert_eq!(input.run_id, "r1");
    assert_eq!(start.run_id, "r1");
    assert_eq!(start.answer_check, Some(true));
    assert_eq!(start.step_id, 2);
    assert_eq!(
        facts.notice.as_ref().and_then(|notice| notice.answer_check),
        Some(true)
    );
    assert_eq!(text_of(&input.message), REMINDER);
    let ends: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::RunEnd(end) => Some((end.run_id.as_str(), end.reason)),
            _ => None,
        })
        .collect();
    assert_eq!(ends, [("r1", RunFinishReason::Completed)]);
    let replies: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::Assistant(assistant) => Some((assistant.step_id, text_of(&assistant.message))),
            _ => None,
        })
        .collect();
    assert_eq!(replies, [(1, "work note".into()), (2, "answer".into())]);
}

fn assert_reminder_batch(source: &Source) {
    let at = reminders(&source.records).next().unwrap().0;
    assert!(source.batch_ends.contains(&(at + 3)));
    assert!(!source.batch_ends.contains(&(at + 1)));
    assert!(!source.batch_ends.contains(&(at + 2)));
}

#[tokio::test]
async fn answer_check_reminds_once_in_the_same_run_and_recovers_the_idle_end() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            let scenario = scenario(true, true);
            let source = new_source(&scenario, None, scenario.steps.clone()).await;
            assert_completed(&source);
            assert_reminder_batch(&source);
            assert_eq!(source.outcome.requests.len(), 2);
            let next = &source.outcome.requests[1];
            assert_eq!(next.prompt.iter().map(text_of).collect::<Vec<_>>(), ["question", "work note", REMINDER]);
            let first_end = source.records.iter().position(|record| matches!(record, Record::StepEnd(step) if step.step_id == 1)).unwrap() + 1;
            let resumed = new_source(&scenario, Some(source.cut(first_end)), scenario.steps[1..].to_vec()).await;
            assert_completed(&resumed);
            assert_reminder_batch(&resumed);
            assert_eq!(resumed.outcome.requests.len(), 1);
            assert_eq!(resumed.outcome.requests[0].prompt, next.prompt);
        }))).await;
    }
}

#[tokio::test]
async fn answer_check_reuses_the_requested_fallback_without_advancing_its_schedule() {
    for cipher in Cipher::ALL {
        CIPHER
            .scope(
                cipher,
                RECORDED_MARKS.scope(
                    (None, false),
                    ACTOR.scope(
                        true,
                        compare_with_fallback(Some(200_000), async {
                            let scenario = scenario(true, true);
                            let source = new_source(
                                &scenario,
                                None,
                                vec![
                                    refusal("m1"),
                                    scenario.steps[0].clone(),
                                    scenario.steps[1].clone(),
                                ],
                            )
                            .await;
                            assert_completed(&source);
                            let [source_request, fallback_request, reminder_request] =
                                source.outcome.requests.as_slice()
                            else {
                                panic!("expected a refusal, its fallback, and the reminder")
                            };
                            assert_ne!(
                                source_request.provider_options,
                                fallback_request.provider_options
                            );
                            assert_eq!(
                                reminder_request.provider_options,
                                fallback_request.provider_options
                            );
                            let ends: Vec<_> = source
                                .records
                                .iter()
                                .filter_map(|record| match record {
                                    Record::StepEnd(end) => {
                                        end.fallback.as_ref().map(broca_protocol::json::Json::parse)
                                    }
                                    _ => None,
                                })
                                .collect();
                            assert_eq!(ends.len(), 2);
                            assert_eq!(ends[0]["route"]["model"], ends[1]["route"]["model"]);
                            assert!(ends[0].get("refusal_fallback").is_some());
                            assert!(ends[1].get("refusal_fallback").is_none());
                            let at = reminders(&source.records).next().unwrap().0 + 3;
                            let replay = new_source(
                                &scenario,
                                Some(source.cut(at)),
                                scenario.steps[1..].to_vec(),
                            )
                            .await;
                            assert_completed(&replay);
                            assert_eq!(
                                broca_core::render::canonical_request_bytes(
                                    &replay.outcome.requests[0]
                                ),
                                broca_core::render::canonical_request_bytes(reminder_request)
                            );
                        }),
                    ),
                ),
            )
            .await;
    }
}

#[tokio::test]
async fn answer_check_visible_refusal_uses_configured_fallback_and_records_its_schedule() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true,
            compare_with_fallback(Some(200_000), async {
                let scenario = scenario(true, true);
                let source = new_source(&scenario, None, vec![scenario.steps[0].clone(), refusal("m2"), scenario.steps[1].clone()]).await;
                assert_completed(&source);
                let [ordinary, sent, retried] = source.outcome.requests.as_slice() else { panic!("expected the visible refusal to be retried") };
                assert_eq!(sent.provider_options, ordinary.provider_options);
                assert_ne!(retried.provider_options, sent.provider_options);
                for request in [sent, retried] {
                    assert_eq!(request.prompt.iter().filter(|message| text_of(message) == REMINDER).count(), 1);
                }
                assert!(source.records.iter().any(|record| matches!(record, Record::StepRefused(refused) if refused.step_id == 2)));
                assert!(source.records.iter().any(|record| matches!(record, Record::StepEnd(end) if end.step_id == 2 && end.fallback.as_ref().is_some_and(|facts| facts.parse().get("refusal_fallback").is_some()))));
            })
        ))).await;
    }
}

#[tokio::test]
async fn answer_check_uses_the_same_natural_finish_live_and_after_restart() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            let scenario = scenario(true, true);
            for (reason, token, remind) in [
                (FinishReason::Other, None, true),
                (FinishReason::Other, Some("gateway_finished"), true),
                (FinishReason::Other, Some("failed"), false),
                (FinishReason::Other, Some("cancelled"), false),
                (FinishReason::Other, Some("IMAGE_SAFETY"), false),
                (FinishReason::Other, Some("IMAGE_PROHIBITED_CONTENT"), false),
                (FinishReason::Other, Some("IMAGE_RECITATION"), false),
                (FinishReason::Length, Some("length"), false),
                (FinishReason::ContentFilter, Some("content_filter"), false),
                (FinishReason::Error, None, false),
                (FinishReason::ToolCalls, Some("tool_calls"), false),
            ] {
                let first = served(
                    answer("m1", vec![ContentBlock::Text { text: "work note".into() }], reason),
                    usage(100, 1), json!({"raw_finish_reason": token}),
                );
                let source = new_source(&scenario, None, vec![first, scenario.steps[1].clone()]).await;
                let expected = usize::from(remind);
                assert_eq!(reminders(&source.records).count(), expected, "live: {reason:?} {token:?}");
                assert_eq!(source.outcome.requests.len(), 1 + expected, "live: {reason:?} {token:?}");

                let end = source.records.iter().position(|record| matches!(record, Record::StepEnd(step) if step.step_id == 1)).unwrap() + 1;
                let resumed = new_source(&scenario, Some(source.cut(end)), scenario.steps[1..].to_vec()).await;
                assert_eq!(reminders(&resumed.records).count(), expected, "resumed: {reason:?} {token:?}");
                assert_eq!(resumed.outcome.requests.len(), expected, "resumed: {reason:?} {token:?}");
                if remind {
                    assert_completed(&source);
                    assert_completed(&resumed);
                }
            }
        }))).await;
    }
}

#[tokio::test]
async fn answer_check_non_extendable_ends_write_the_same_tail_as_plans_without_the_rule() {
    for cipher in Cipher::ALL {
        CIPHER
            .scope(
                cipher,
                RECORDED_MARKS.scope(
                    (None, false),
                    ACTOR.scope(true, async {
                        for (reason, token, cap) in [
                            (FinishReason::Length, None, false),
                            (FinishReason::Other, Some("failed"), false),
                            (FinishReason::ContentFilter, None, false),
                            (FinishReason::Stop, None, true),
                        ] {
                            let mut with = scenario(true, true);
                            let mut without = scenario(true, false);
                            if cap {
                                with.stop_when = vec![StopCondition::StepCount { n: 1 }];
                                without.stop_when = with.stop_when.clone();
                            }
                            let steps = vec![served(
                                answer(
                                    "m1",
                                    vec![ContentBlock::Text {
                                        text: "work note".into(),
                                    }],
                                    reason,
                                ),
                                usage(100, 1),
                                json!({"raw_finish_reason": token}),
                            )];
                            let with = new_source(&with, None, steps.clone()).await;
                            let without = new_source(&without, None, steps).await;
                            let tail = |records: &[Record]| {
                                let at = records
                                    .iter()
                                    .position(|record| matches!(record, Record::StepEnd(_)))
                                    .unwrap();
                                let mut tail = records[at..].to_vec();
                                // Independent sessions mint different generation prefixes.
                                // Keep the entry's record position and compare everything else.
                                for record in &mut tail {
                                    if let Record::EntryFacts(facts) = record {
                                        let facts = Arc::make_mut(facts);
                                        facts.mid = facts.mid.rsplit_once('.').unwrap().1.into();
                                    }
                                }
                                serde_json::to_vec(&tail).unwrap()
                            };
                            assert_eq!(tail(&with.records), tail(&without.records));
                            assert_eq!(with.outcome.requests.len(), 1);
                        }
                    }),
                ),
            )
            .await;
    }
}

#[tokio::test]
async fn answer_check_program_stop_during_decision_pauses_only_a_due_reminder() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            for due in [false, true] {
                let scenario = scenario(due, true);
                let stop = CancellationToken::new();
                let source = STOP_DURING_READ.scope(stop.clone(), new_source(&scenario, None, scenario.steps[..1].to_vec())).await;
                assert!(stop.is_cancelled());
                assert_eq!(source.outcome.requests.len(), 1);
                assert_eq!(reminders(&source.records).count(), usize::from(due));
                if due {
                    assert!(matches!(source.records.last(), Some(Record::Pause(pause)) if pause.reason == PauseReason::Restart));
                } else {
                    assert!(matches!(source.records.last(), Some(Record::RunEnd(end)) if end.reason == RunFinishReason::Completed));
                }
            }
        }))).await;
    }
}

#[tokio::test]
async fn answer_check_program_stop_keeps_a_due_reminder_for_the_restart() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            let scenario = scenario(true, true);
            for point in [CancelAt::BeforeDecision, CancelAt::AfterMark, CancelAt::DuringReminder] {
                let source = STOP_AT.scope((point, CancellationToken::new()), new_source(&scenario, None, vec![scenario.steps[0].clone(), Vec::new()])).await;
                assert_eq!(reminders(&source.records).count(), 1);
                assert!(matches!(source.records.last(), Some(Record::Pause(pause)) if pause.reason == PauseReason::Restart));
                assert_eq!(source.outcome.requests.len(), if point == CancelAt::DuringReminder { 2 } else { 1 });
                let replay = new_source(&scenario, Some(source.cut(source.records.len())), scenario.steps[1..].to_vec()).await;
                assert_completed(&replay);
                if point == CancelAt::DuringReminder {
                    assert_eq!(broca_core::render::canonical_request_bytes(&replay.outcome.requests[0]), broca_core::render::canonical_request_bytes(&source.outcome.requests[1]));
                }
            }
        }))).await;
    }
}

#[tokio::test]
async fn answer_check_restart_accepts_a_refreshed_token_of_the_same_account() {
    for cipher in Cipher::ALL {
        CIPHER
            .scope(
                cipher,
                RECORDED_MARKS.scope(
                    (None, false),
                    ACTOR.scope(true, async {
                        let scenario = scenario(true, true);
                        let old = routed("account-a");
                        let mut refreshed = old.clone();
                        refreshed.credential_id = "test-refresh".into();
                        let source = ACCOUNT
                            .scope(
                                account_for_reminder(old),
                                stopped_reminder(&scenario, false),
                            )
                            .await;
                        let request = broca_core::render::canonical_request_bytes(
                            &source.outcome.requests[1],
                        );
                        let replay = ACCOUNT
                            .scope(
                                account_for_reminder(refreshed),
                                new_source(
                                    &scenario,
                                    Some(source.cut(source.records.len())),
                                    scenario.steps[1..].to_vec(),
                                ),
                            )
                            .await;
                        assert_completed(&replay);
                        assert_eq!(replay.outcome.requests.len(), 1);
                        assert_eq!(
                            broca_core::render::canonical_request_bytes(
                                &replay.outcome.requests[0]
                            ),
                            request
                        );
                        assert!(!replay
                            .records
                            .iter()
                            .any(|record| matches!(record, Record::AuthRefrozen(_))));
                    }),
                ),
            )
            .await;
    }
}

fn account_for_reminder(selection: broca_records::record::AuthSelection) -> Option<AccountScript> {
    Some(AccountScript {
        selection,
        wait: broca_core::SameAccountWait::default(),
        wait_for_reset: false,
    })
}

async fn stopped_reminder(scenario: &Scenario, steer: bool) -> Source {
    let stop = STOP_AT.scope(
        (CancelAt::DuringReminder, CancellationToken::new()),
        new_source(scenario, None, vec![scenario.steps[0].clone(), Vec::new()]),
    );
    let source = if steer {
        STEER_DURING_REMINDER.scope(Default::default(), stop).await
    } else {
        stop.await
    };
    assert!(
        matches!(source.records.last(), Some(Record::Pause(pause)) if pause.reason == PauseReason::Restart)
    );
    source
}

#[tokio::test]
async fn answer_check_restart_quietly_skips_an_account_or_render_change_without_a_steer() {
    restart_changed(false).await;
}

#[tokio::test]
async fn answer_check_restart_uses_a_changed_account_or_render_only_for_a_waiting_steer() {
    restart_changed(true).await;
}

async fn restart_changed(steer: bool) {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            let scenario = scenario(true, true);
            for changed_account in [false, true] {
                let source = ACCOUNT.scope(account_for_reminder(routed("account-a")), stopped_reminder(&scenario, steer)).await;
                let start = source.records.len();
                let steps = if steer { vec![text_step("m3", "follow-up answer")] } else { Vec::new() };
                let replay = ACCOUNT.scope(account_for_reminder(routed(if changed_account { "account-b" } else { "account-a" })), DRIFT.scope(!changed_account, new_source(&scenario, Some(source.cut(start)), steps))).await;
                assert_eq!(replay.outcome.requests.len(), usize::from(steer));
                let tail = &replay.records[start..];
                if steer {
                    assert_once_with_steer(&replay);
                    assert_eq!(replay.outcome.requests[0].step_context.as_ref().unwrap().step_index, 3);
                    if changed_account {
                        assert!(tail.iter().any(|record| matches!(record, Record::AuthRefrozen(_))));
                        assert_eq!(replay.outcome.requests[0].step_context.as_ref().unwrap().account_ref.as_deref(), Some("account-b"));
                    } else {
                        assert!(tail.iter().any(|record| matches!(record, Record::ConfigRefrozen(_))));
                    }
                } else {
                    assert_quiet_end_without_pause_in(&replay, tail);
                    assert!(matches!(tail, [Record::Resumed(resumed), Record::RunEnd(_)] if resumed.redone.is_empty()));
                }
            }
        }))).await;
    }
}

fn assert_quiet_end_without_pause_in(source: &Source, tail: &[Record]) {
    assert_eq!(reminders(&source.records).count(), 1);
    assert!(
        matches!(tail.last(), Some(Record::RunEnd(end)) if end.reason == RunFinishReason::Completed)
    );
    assert!(!tail
        .iter()
        .any(|record| matches!(record, Record::Pause(_) | Record::Assistant(_))));
}

#[tokio::test]
async fn answer_check_person_can_cancel_before_during_or_after_the_reminder_append() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            let scenario = scenario(true, true);
            for point in [CancelAt::BeforeDecision, CancelAt::Reading, CancelAt::AfterMark, CancelAt::DuringReminder] {
                let source = TEST_CANCEL.scope(CancellationToken::new(), CANCEL_AT.scope(point, new_source(&scenario, None, scenario.steps.clone()))).await;
                assert!(matches!(source.records.last(), Some(Record::RunEnd(end)) if end.reason == RunFinishReason::Cancelled));
                assert_eq!(reminders(&source.records).count(), usize::from(matches!(point, CancelAt::AfterMark | CancelAt::DuringReminder)));
                assert_eq!(source.outcome.requests.len(), if point == CancelAt::DuringReminder { 2 } else { 1 });
            }
        }))).await;
    }
}

#[tokio::test]
async fn answer_check_steers_win_during_evidence_and_when_the_append_starts() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            let scenario = scenario(true, true);
            for during_read in [false, true] {
                let mut steps = scenario.steps.clone();
                steps.push(text_step("m3", "another reply"));
                let source = STEER_DURING_REMINDER.scope(Default::default(), STEER_RACE.scope(RefCell::new(Some(during_read)), new_source(&scenario, None, steps))).await;
                let request = &source.outcome.requests[1];
                assert_eq!(request.prompt.iter().map(text_of).collect::<Vec<_>>(), ["question", "work note", "accepted follow-up"]);
                assert!(!source.records.iter().any(|record| matches!(record, Record::StepStart(start) if start.step_id == 2 && start.answer_check == Some(true))));
            }
        }))).await;
    }
}

#[tokio::test]
async fn answer_check_only_a_due_reminder_opens_a_boundary_for_an_ordered_send() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            for person in [false, true] {
                let Action::Ordered { records, .. } = ordered("ordered-follow-up", &["steer"], "ordered follow-up", None) else { unreachable!() };
                let scenario = scenario(person, true);
                let mut steps = scenario.steps.clone();
                steps.push(text_step("m3", "another reply"));
                let source = STEER_DURING_REMINDER.scope(Default::default(), AT_FIRST_SEND.scope(RefCell::new(records), new_source(&scenario, None, steps))).await;
                if person {
                    assert_eq!(source.outcome.requests[1].prompt.iter().map(text_of).collect::<Vec<_>>(), ["question", "work note", "ordered follow-up"]);
                } else {
                    assert_eq!(source.outcome.requests.len(), 1);
                    assert!(!source.records.iter().any(|record| matches!(record, Record::Input(input) if text_of(&input.message) == "ordered follow-up")));
                }
            }
        }))).await;
    }
}

fn failure(class: &str) -> NormalizedEvent {
    NormalizedEvent::Control(ProviderControl::Error {
        error: serde_json::from_value(json!({"class": class, "message": "scripted failure"}))
            .unwrap(),
        retries_used: 0,
    })
}

#[tokio::test]
async fn answer_check_reconfirms_the_payer_and_a_change_ends_the_turn_quietly() {
    for cipher in Cipher::ALL {
        let checks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let scenario = scenario(true, true);
        let source = CIPHER
            .scope(
                cipher,
                RECORDED_MARKS.scope(
                    (None, false),
                    ACTOR.scope(
                        true,
                        PAYER_CHECKS.scope(
                            checks.clone(),
                            new_source(&scenario, None, scenario.steps.clone()),
                        ),
                    ),
                ),
            )
            .await;
        assert_eq!(checks.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(source.outcome.requests.len(), 1);
        assert_quiet_end(&source);
    }
}

#[tokio::test]
async fn answer_check_no_budget_or_provider_failure_before_output_keeps_the_last_reply() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            let scenario = scenario(true, true);
            let original = scenario.steps[0].clone();
            let unspent = NO_BUDGET.scope((), new_source(&scenario, None, vec![original.clone()])).await;
            assert_eq!(unspent.outcome.requests.len(), 1);
            assert_quiet_end(&unspent);
            let withdrawn = READY.scope(Some(ReadyScript::ListGoneAfterFirstStep), new_source(&scenario, None, vec![original.clone()])).await;
            assert_eq!(withdrawn.outcome.requests.len(), 1);
            assert_quiet_end(&withdrawn);
            for class in ["transient", "auth_required", "context_overflow", "permanent", "provider_unavailable"] {
                let source = new_source(&scenario, None, vec![original.clone(), vec![failure(class)]]).await;
                assert_eq!(source.outcome.requests.len(), 2);
                assert_quiet_end(&source);
            }
            let refusal = new_source(&scenario, None, vec![original.clone(), answer("m2", Vec::new(), FinishReason::ContentFilter)]).await;
            assert_quiet_end(&refusal);
            assert!(refusal.records.iter().any(|record| matches!(record, Record::StepEnd(end) if end.step_id == 2 && end.finish_reason == Some(FinishReason::ContentFilter) && end.usage.and_then(|usage| usage.input_tokens) == Some(100))));
            let lost = new_source(&scenario, None, vec![original.clone(), Vec::new()]).await;
            assert_eq!(lost.outcome.requests.len(), 2);
            assert_quiet_end(&lost);
            let visible = new_source(&scenario, None, vec![original.clone(), answer("m2", vec![ContentBlock::Text { text: "refused".into() }], FinishReason::ContentFilter)]).await;
            assert!(visible.records.iter().any(|record| matches!(record, Record::Assistant(assistant) if text_of(&assistant.message) == "refused")));
            let interrupted = new_source(&scenario, None, vec![original.clone(), vec![text_delta("m2", "partial"), failure("transient")]]).await;
            assert!(matches!(interrupted.records.last(), Some(Record::RunEnd(end)) if end.reason == RunFinishReason::Error));
            let lost = new_source(&scenario, None, vec![original, vec![text_delta("m2", "partial")]]).await;
            assert!(matches!(lost.records.last(), Some(Record::RunEnd(end)) if end.reason == RunFinishReason::Error));
        }))).await;
    }
}

fn assert_quiet_end(source: &Source) {
    assert_eq!(reminders(&source.records).count(), 1);
    assert!(
        matches!(source.records.last(), Some(Record::RunEnd(end)) if end.reason == RunFinishReason::Completed)
    );
    let replies: Vec<_> = source
        .records
        .iter()
        .filter_map(|record| match record {
            Record::Assistant(assistant) => Some(text_of(&assistant.message)),
            _ => None,
        })
        .collect();
    assert_eq!(replies, ["work note"]);
    assert!(!source
        .records
        .iter()
        .any(|record| matches!(record, Record::Pause(_))));
}

#[tokio::test]
async fn answer_check_replay_does_not_send_a_stored_failure_or_place_a_waiting_steer_early() {
    for cipher in Cipher::ALL {
        CIPHER.scope(cipher, RECORDED_MARKS.scope((None, false), ACTOR.scope(true, async {
            for fails in [false, true] {
                let scenario = scenario(true, true);
                let step = if fails {
                    let mut recorded = attempt(0, 503, "http_error");
                    if let NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) = &mut recorded {
                        attempt.content_progress.first_content_at_ms = None;
                        attempt.content_progress.last_content_at_ms = None;
                    }
                    vec![recorded, failure("transient")]
                } else {
                    scenario.steps[1].clone()
                };
                let next = text_step("m3", "follow-up answer");
                let source = STEER_DURING_REMINDER.scope(Default::default(), new_source(&scenario, None, vec![scenario.steps[0].clone(), step.clone(), next.clone()])).await;
                assert_once_with_steer(&source);
                let reminder = reminders(&source.records).next().unwrap().0;
                let request = broca_core::render::canonical_request_bytes(&source.outcome.requests[1]);
                for &cut in source.batch_ends.iter().filter(|&&cut| cut > reminder) {
                    let prefix = &source.records[..cut];
                    let step_closed = prefix.iter().any(|record| matches!(record, Record::StepEnd(end) if end.step_id == 2));
                    let failed_attempt = fails && prefix.iter().any(|record| matches!(record, Record::Attempt(attempt) if attempt.step_id == 2));
                    let next_started = prefix.iter().any(|record| matches!(record, Record::StepEnd(end) if end.step_id == 3));
                    let repeat = !step_closed && !failed_attempt;
                    let steps = match (repeat, next_started) {
                        (true, _) => vec![step.clone(), next.clone()],
                        (false, false) => vec![next.clone()],
                        (false, true) => Vec::new(),
                    };
                    let resumed = if prefix.iter().any(|record| matches!(record, Record::Steer(_))) {
                        new_source(&scenario, Some(source.cut(cut)), steps).await
                    } else {
                        STEER_DURING_REMINDER.scope(Default::default(), new_source(&scenario, Some(source.cut(cut)), steps)).await
                    };
                    assert_once_with_steer(&resumed);
                    if repeat {
                        assert_eq!(broca_core::render::canonical_request_bytes(&resumed.outcome.requests[0]), request, "cut at {cut}");
                    } else if !next_started {
                        assert_eq!(resumed.outcome.requests.len(), 1, "cut at {cut}");
                    }
                }
            }
        }))).await;
    }
}

fn assert_once_with_steer(source: &Source) {
    assert_eq!(reminders(&source.records).count(), 1);
    assert!(
        matches!(source.records.last(), Some(Record::RunEnd(end)) if end.reason == RunFinishReason::Completed)
    );
    let copies = source.records.iter().filter(|record| matches!(record, Record::Input(input) if text_of(&input.message) == "accepted follow-up")).count();
    assert_eq!(copies, 1);
    if let Some(last) = source.outcome.requests.last() {
        let texts: Vec<_> = last.prompt.iter().map(text_of).collect();
        assert_eq!(
            texts
                .iter()
                .filter(|text| text.as_str() == "accepted follow-up")
                .count(),
            1
        );
        assert_eq!(texts[2], REMINDER);
    }
}
