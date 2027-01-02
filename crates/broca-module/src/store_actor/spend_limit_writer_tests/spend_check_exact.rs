use super::*;
use broca_session_loop::spend_limit::{SpendCheckOwner, SpendCheckReply, TrackerDamage};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::StepSpendPhase;

#[path = "spend_check_exact/declined.rs"]
pub(super) mod declined;
#[path = "spend_check_exact/key_search.rs"]
mod key_search;
#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[path = "spend_check_exact/refuses_limit.rs"]
mod refuses_limit;
#[path = "spend_check_exact/renewed_placement.rs"]
mod renewed_placement;
#[path = "spend_check_exact/waiting_repeat.rs"]
mod waiting_repeat;

#[derive(Default)]
pub(super) struct Tracker {
    pub enabled: bool,
    pub owner: Option<SpendCheckOwner>,
    pub price: f64,
    pub unpriced: bool,
    pub asked: Vec<Value>,
    pub replies: VecDeque<SpendCheckReply>,
    pub cut: Option<Arc<tokio::sync::Notify>>,
    pub reply_gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    pub restart_signals: Option<(CancellationToken, Option<CancellationToken>)>,
    pub deduplicate_openings: bool,
    pub opened: std::collections::BTreeMap<String, Verdict>,
}

fn owner(issuer: &str, instance: &str) -> SpendCheckOwner {
    SpendCheckOwner {
        issuer: issuer.into(),
        instance: Some(instance.into()),
        running: true,
        accepts_unpriced: true,
        extends_unpriced: true,
        reports_limits: true,
        approves_runs: false,
        releases_unused: false,
        approves_at_placement: false,
    }
}

fn allow(hold: Option<&str>) -> SpendCheckReply {
    SpendCheckReply::Answer(Box::new(hold.map_or_else(Verdict::allow, |hold| {
        Verdict::allow_with_hold(hold, START + 100_000)
    })))
}

async fn fixture(name: &str, lane: Lane, cipher: Cipher, replies: Vec<SpendCheckReply>) -> Fixture {
    let f = Fixture::with_deployment(
        RUN,
        name,
        lane,
        vec![],
        DeploymentKey::new(1, &[7; 32]).creating(cipher),
    )
    .await;
    install_tracker(&f, true, replies);
    f
}

pub(super) fn configure(f: &Fixture, replies: Vec<SpendCheckReply>) {
    install_tracker(f, true, replies);
}

fn install_tracker(f: &Fixture, require_answer: bool, replies: Vec<SpendCheckReply>) {
    f.executor
        .budget
        .require_answer
        .store(require_answer, Ordering::SeqCst);
    *f.executor.budget.exact.lock().unwrap() = Tracker {
        enabled: true,
        owner: Some(owner("tracker", "first")),
        price: 1.0,
        replies: replies.into(),
        ..Tracker::default()
    };
}

fn asked(f: &Fixture) -> Vec<Value> {
    f.executor.budget.exact.lock().unwrap().asked.clone()
}

#[tokio::test]
async fn ordinary_exact_spending_omits_the_payer_gate_and_preserves_record_bytes() {
    async fn evidence(with_fence: bool) -> (Vec<u8>, Vec<(&'static str, Vec<u8>)>) {
        let mut f = fixture(
            "ordinary-exact",
            Lane::Api,
            Cipher::None,
            vec![SpendCheckReply::Unanswered],
        )
        .await;
        f.actor.payer_fence = with_fence.then(broca_session_loop::payer_fence::PayerFence::default);
        f.start().await;
        assert_eq!(f.count_sends(), 0);
        let records = f
            .actor
            .session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| match record {
                Record::StepSpendQuestion(_) | Record::Pause(_) | Record::BillingBinding(_) => {
                    Some((record.name(), record.encode_body()))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            records.len(),
            2,
            "only the question and its pause are written"
        );
        (serde_json::to_vec(&asked(&f)).unwrap(), records)
    }
    assert_eq!(evidence(false).await, evidence(true).await);
}

async fn sealed_wait(mut f: Fixture, phase: StepSpendPhase, sent: usize) -> Fixture {
    f.start().await;
    assert_eq!(f.count_sends(), sent);
    let run = f.actor.unfinished_run().unwrap();
    assert_eq!(run.paused, Some(PauseReason::SpendCheck));
    let question = run.step_spend_question().unwrap().clone();
    assert_eq!(question.phase(), phase);
    assert_eq!(question.started_at_ms(), START);
    let head = f.head_sample(&format!("exact-spending-check-{sent}")).await;
    assert_eq!(head["last_run_state"]["reason"], "spend_check");
    let wait = &head["last_run_state"]["awaits"];
    assert_eq!(wait["party"], "runner");
    assert_eq!(wait["reason"], "spend_check");
    assert_eq!(wait["since_ms"], START);
    assert_eq!(
        wait["deadline_ms"].as_u64(),
        (sent == 0).then_some(START + 60_000)
    );
    let (seq, _) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    assert_eq!(
        f.actor.session.ledger_record(seq - 1).await.unwrap(),
        Some(Record::StepSpendQuestion(Box::new(question)))
    );
    f.actor.session.seal(None, START).await.unwrap();
    f.executor.budget.exact.lock().unwrap().price = 2.0;
    f.reopen().await
}

#[tokio::test]
async fn exact_spend_check_replays_a_lost_opening_with_the_original_price() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let f = fixture(
            name,
            Lane::Api,
            cipher,
            vec![SpendCheckReply::Unanswered, allow(Some("first-hold"))],
        )
        .await;
        let mut f = sealed_wait(f, StepSpendPhase::Placement, 0).await;
        assert_eq!(f.actor.spend_deadline(), Some(START + 1_000));
        f.tick(START + 1_000).await;
        let asks = asked(&f);
        assert_eq!(asks.len(), 2);
        assert_eq!(asks[0], asks[1]);
        assert!(asks[1]["est_cost_nanos"].as_u64().unwrap() > 0);
        assert!(asks[1].get("hold_id").is_none());
        assert_eq!(f.count_sends(), 1);
        assert_eq!(
            *f.executor.budget.released.lock().unwrap(),
            vec![(RUN.into(), "first-hold".into())]
        );
        assert!(f.executor.budget.withdrawals.lock().unwrap().is_empty());
    }
}

async fn lost_extension(name: &str, cipher: Cipher, recovered: Option<&str>) {
    let f = fixture(
        name,
        Lane::Tool,
        cipher,
        vec![
            allow(Some("first-hold")),
            SpendCheckReply::Unanswered,
            allow(recovered),
            allow(recovered),
        ],
    )
    .await;
    let mut f = sealed_wait(f, StepSpendPhase::Extension, 1).await;
    let before = asked(&f);
    assert_eq!(before.len(), 2);
    assert_eq!(before[1]["hold_id"], "first-hold");
    f.tick(START + 1_000).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 4);
    assert_eq!(
        asks[2],
        json!({"request_id":RUN,"kind":"model","est_cost_nanos":0,"card":"never"})
    );
    assert_eq!(asks[3]["est_cost_nanos"], asks[1]["est_cost_nanos"]);
    assert_eq!(asks[3]["credential_id"], asks[1]["credential_id"]);
    match recovered {
        Some("first-hold") => assert_eq!(asks[1], asks[3]),
        Some(hold) => {
            assert_ne!(asks[1]["request_id"], asks[3]["request_id"]);
            assert_eq!(asks[3]["hold_id"], hold);
        }
        None => {
            assert!(asks[3].get("hold_id").is_none());
            assert_eq!(asks[3]["request_id"], RUN);
        }
    }
    assert_eq!(f.count_sends(), 2);
    let releases = f.executor.budget.released.lock().unwrap();
    if let Some(hold) = recovered {
        assert_eq!(*releases, vec![(RUN.into(), hold.into())]);
    } else {
        assert!(releases.is_empty());
    }
}

#[tokio::test]
async fn exact_spend_check_recovers_the_extension_target_without_repricing() {
    for (cipher, suffix) in [
        (Cipher::None, "plain"),
        (Cipher::XChaCha20Poly1305, "encrypted"),
    ] {
        for (case, expected) in [
            ("same", Some("first-hold")),
            ("successor", Some("replacement-hold")),
            ("gone", None),
        ] {
            lost_extension(&format!("{case}-{suffix}"), cipher, expected).await;
        }
    }
}

/// The key belongs to a plan by the time the turn goes on, so its step asks nothing and no answer
/// names the hold that the turn had placed. Only the saved question still does.
#[tokio::test]
async fn exact_spend_check_returns_the_hold_of_a_turn_that_goes_on_covered() {
    for (name, cipher) in [
        ("covered-plain", Cipher::None),
        ("covered-encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let f = fixture(
            name,
            Lane::Tool,
            cipher,
            vec![allow(Some("first-hold")), SpendCheckReply::Unanswered],
        )
        .await;
        let mut f = sealed_wait(f, StepSpendPhase::Extension, 1).await;
        f.executor.budget.plan_covered.store(true, Ordering::SeqCst);
        let before = asked(&f);
        f.tick(START + 1_000).await;
        assert_eq!(asked(&f), before, "a covered step asks nothing");
        assert_eq!(f.count_sends(), 2);
        assert_eq!(
            *f.executor.budget.released.lock().unwrap(),
            vec![(RUN.into(), "first-hold".into())]
        );
    }
}

/// The same when a restart cut the turn instead of the question's own pause: the saved question
/// is not asked again, and its hold still goes back.
#[tokio::test]
async fn exact_spend_check_is_not_repeated_after_a_restart_when_the_plan_pays() {
    let f = fixture(
        "covered-restart",
        Lane::Tool,
        Cipher::None,
        vec![allow(Some("first-hold")), SpendCheckReply::Unanswered],
    )
    .await;
    let f = sealed_wait(f, StepSpendPhase::Extension, 1).await;
    f.executor.budget.plan_covered.store(true, Ordering::SeqCst);
    let before = asked(&f);
    let mut f = f
        .reopen_with(Some(Record::Pause(broca_session_store::record::Pause {
            run_id: RUN.into(),
            reason: PauseReason::Restart,
            ts_ms: Some(START),
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        })))
        .await;
    if f.actor.run.is_none() {
        let start = f
            .actor
            .recovery_start(f.actor.unfinished_run().unwrap())
            .unwrap();
        f.actor
            .start_run(start, None, None, StoreRunMode::Resume)
            .await;
    }
    f.actor.run_current_to_end().await;
    assert_eq!(asked(&f), before, "a covered step asks nothing");
    assert_eq!(f.count_sends(), 2);
    assert_eq!(
        *f.executor.budget.released.lock().unwrap(),
        vec![(RUN.into(), "first-hold".into())]
    );
}

#[tokio::test]
async fn exact_spend_check_persists_a_lost_placement_after_an_extension_lookup() {
    let f = fixture(
        "lost-placement",
        Lane::Tool,
        Cipher::None,
        vec![
            allow(Some("original")),
            SpendCheckReply::Unanswered,
            allow(None),
            SpendCheckReply::Unanswered,
            allow(Some("replacement")),
        ],
    )
    .await;
    let mut f = sealed_wait(f, StepSpendPhase::Extension, 1).await;
    f.tick(START + 1_000).await;
    let run = f.actor.unfinished_run().unwrap();
    let question = run.step_spend_question().unwrap();
    assert_eq!(question.phase(), StepSpendPhase::Placement);
    assert_eq!(question.started_at_ms(), START);
    f.actor.session.seal(None, START + 1_000).await.unwrap();
    let mut f = f.reopen().await;
    f.tick(START + 3_000).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 5);
    assert_eq!(asks[3], asks[4]);
    assert_eq!(f.count_sends(), 2);
}

#[tokio::test]
async fn exact_spend_check_uses_the_same_clock_after_reopening_at_second_59() {
    let f = fixture(
        "exact-deadline",
        Lane::Api,
        Cipher::XChaCha20Poly1305,
        vec![SpendCheckReply::Unanswered],
    )
    .await;
    let f = sealed_wait(f, StepSpendPhase::Placement, 0).await;
    f.set_time(START + 59_000);
    let mut f = f.reopen().await;
    assert_eq!(f.actor.spend_deadline(), Some(START + 60_000));
    f.tick(START + 60_000).await;
    let terminal = f
        .actor
        .session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .end_error
        .as_ref()
        .unwrap();
    assert_eq!(terminal["provider_code"], "spend_check_unavailable");
    assert!(terminal.get("cause").is_none());
    assert_eq!(asked(&f).len(), 1);
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test]
async fn exact_spend_check_waits_through_drain_and_resumes_afterward() {
    let f = fixture(
        "exact-drain",
        Lane::Api,
        Cipher::None,
        vec![SpendCheckReply::Unanswered, allow(None)],
    )
    .await;
    let mut f = sealed_wait(f, StepSpendPhase::Placement, 0).await;
    let pause = f.actor.session.newest_pause(RUN).await.unwrap();
    let deadline = f.actor.spend_deadline().unwrap();
    let held = f.actor.stop_alls.hold_for_test();
    f.tick(deadline).await;
    assert_eq!(asked(&f).len(), 1);
    assert_eq!(f.actor.session.newest_pause(RUN).await.unwrap(), pause);
    f.actor.release_for_test(held).await;
    f.wake().await;
    assert_eq!(asked(&f).len(), 2);
    assert_eq!(f.count_sends(), 1);
}

#[tokio::test]
async fn exact_spend_check_interrupt_never_rechecks_or_sends_the_old_turn() {
    let f = fixture(
        "exact-interrupt",
        Lane::Api,
        Cipher::XChaCha20Poly1305,
        vec![SpendCheckReply::Unanswered, allow(None)],
    )
    .await;
    let mut f = sealed_wait(f, StepSpendPhase::Placement, 0).await;
    let next = f
        .begin("replacement", broca_protocol::Delivery::Interrupt)
        .await;
    assert!(matches!(next.await.unwrap(), SendOutcome::Pending { .. }));
    f.actor.run_current_to_end().await;
    f.actor.run_current_to_end().await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 2);
    assert_eq!(asks[1]["request_id"], "replacement");
    assert_eq!(f.count_sends(), 1);
}

#[tokio::test]
async fn exact_spend_check_opens_on_replacement_but_never_extends_another_owners_hold() {
    let f = fixture(
        "exact-new-owner",
        Lane::Api,
        Cipher::None,
        vec![SpendCheckReply::Unanswered, allow(None)],
    )
    .await;
    let mut f = sealed_wait(f, StepSpendPhase::Placement, 0).await;
    f.executor.budget.exact.lock().unwrap().owner = Some(owner("successor", "second"));
    f.tick(START + 1_000).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 2);
    assert_eq!(asks[0], asks[1]);
    assert_eq!(f.count_sends(), 1);

    let f = fixture(
        "exact-foreign-hold",
        Lane::Tool,
        Cipher::None,
        vec![allow(Some("original")), SpendCheckReply::Unanswered],
    )
    .await;
    let mut f = sealed_wait(f, StepSpendPhase::Extension, 1).await;
    f.executor.budget.exact.lock().unwrap().owner = Some(owner("successor", "second"));
    f.tick(START + 1_000).await;
    let terminal = f
        .actor
        .session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .end_error
        .as_ref()
        .unwrap();
    assert_eq!(terminal["provider_code"], "spend_check_unavailable");
    assert_eq!(asked(&f).len(), 2);
    assert_eq!(f.count_sends(), 1);
}

#[tokio::test]
async fn exact_spend_check_never_dispatches_a_questionless_pause() {
    let mut f = Fixture::new("exact-questionless", Lane::SpendCheck, vec![]).await;
    f.start().await;
    f.executor.budget.exact.lock().unwrap().enabled = true;
    let mut f = f.reopen().await;
    f.tick(START + 1_000).await;
    assert!(f.actor.unfinished_run().is_some());
    f.tick(START + 60_000).await;
    assert!(f.actor.unfinished_run().is_none());
    assert_eq!(f.count_sends(), 0);
    assert!(asked(&f).is_empty());
}

#[tokio::test]
async fn exact_spend_check_uses_none_without_creating_a_question_or_a_wait() {
    let mut f = fixture(
        "exact-none",
        Lane::Api,
        Cipher::None,
        vec![SpendCheckReply::Unanswered],
    )
    .await;
    f.executor
        .budget
        .require_answer
        .store(false, Ordering::SeqCst);
    f.start().await;
    assert_eq!(f.count_sends(), 1);
    assert!(f.actor.unfinished_run().is_none());
    let log = f.actor.session.records_between(1, u64::MAX).await.unwrap();
    assert!(!log
        .iter()
        .any(|(_, record)| matches!(record, Record::StepSpendQuestion(_) | Record::Pause(_))));
}

#[tokio::test]
async fn exact_spend_check_records_the_first_owner_and_wakes_before_the_next_tick() {
    let mut f = fixture(
        "exact-owner-return",
        Lane::Api,
        Cipher::None,
        vec![allow(None)],
    )
    .await;
    f.executor.budget.exact.lock().unwrap().owner = None;
    f.start().await;
    let run = f.actor.unfinished_run().unwrap();
    assert_eq!(run.step_spend_question().unwrap().issuer(), "");
    assert_eq!(f.actor.spend_deadline(), Some(START + 1_000));
    assert!(asked(&f).is_empty());

    f.executor.budget.exact.lock().unwrap().owner = Some(owner("tracker", "first"));
    f.actor.spend_roster_changed().await;
    assert_eq!(f.actor.spend_deadline(), Some(START));
    f.wake().await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0]["request_id"], RUN);
    assert_eq!(f.count_sends(), 1);
    let records = f.actor.session.open_log_records().await.unwrap();
    let issuers: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::StepSpendQuestion(question) => {
                Some((question.issuer(), question.started_at_ms()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(issuers, [("", START), ("tracker", START)]);
}

fn damaged() -> TrackerDamage {
    TrackerDamage {
        message: "The spending records can't be opened, because their database is damaged. New spending isn't recorded, and spending limits can't be checked.".into(),
        causes: Some(json!([{"code":"database_damaged","group":"disk","module":"cortexkit-store","values":{"module":{"id":"astrocyte"}}}])),
    }
}

#[tokio::test]
async fn exact_spend_check_relays_damage_for_a_new_turn_but_waits_on_a_later_step() {
    let mut f = fixture(
        "exact-damaged-first",
        Lane::Api,
        Cipher::None,
        vec![SpendCheckReply::Damaged(damaged())],
    )
    .await;
    f.start().await;
    let terminal = f
        .actor
        .session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .end_error
        .as_ref()
        .unwrap();
    assert_eq!(terminal["provider_code"], "spend_check_unavailable");
    assert_eq!(terminal["message"], damaged().message);
    assert_eq!(terminal["detail"]["causes"], damaged().causes.unwrap());
    assert_eq!(f.count_sends(), 0);

    let f = fixture(
        "exact-damaged-later",
        Lane::Tool,
        Cipher::None,
        vec![
            allow(Some("first-hold")),
            SpendCheckReply::Damaged(damaged()),
            allow(Some("first-hold")),
            allow(None),
        ],
    )
    .await;
    let mut f = sealed_wait(f, StepSpendPhase::Extension, 1).await;
    f.executor.budget.exact.lock().unwrap().owner = Some(owner("tracker", "second"));
    f.tick(START + 1_000).await;
    assert_eq!(f.count_sends(), 2);
}

#[tokio::test]
async fn exact_spend_check_missing_answer_does_not_replace_the_card_or_its_pause() {
    let pending = SpendCheckReply::Answer(Box::new(Verdict::Pending {
        limit: limit(21),
        card_id: "original-card".into(),
    }));
    let mut f = fixture(
        "exact-card",
        Lane::Api,
        Cipher::None,
        vec![pending, SpendCheckReply::Unanswered, allow(None)],
    )
    .await;
    f.start().await;
    let original = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    assert_eq!(original.1.reason, PauseReason::SpendLimit);
    assert!(f
        .actor
        .unfinished_run()
        .unwrap()
        .step_spend_question()
        .is_some());
    f.tick(f.actor.spend_deadline().unwrap()).await;
    assert_eq!(
        f.actor.session.newest_pause(RUN).await.unwrap().unwrap(),
        original
    );
    assert_eq!(f.count_sends(), 0);
    assert!(f
        .actor
        .unfinished_run()
        .unwrap()
        .step_spend_question()
        .is_some());
    f.actor.session.seal(None, START).await.unwrap();
    let mut f = f.reopen().await;
    f.tick(f.actor.spend_deadline().unwrap()).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 3);
    assert_eq!(asks[0], asks[1]);
    assert_eq!(asks[1], asks[2]);
    assert_eq!(f.count_sends(), 1);
}

#[tokio::test]
async fn exact_spend_check_stops_without_another_verdict() {
    let f = fixture(
        "exact-stop",
        Lane::Tool,
        Cipher::XChaCha20Poly1305,
        vec![allow(Some("first-hold")), SpendCheckReply::Unanswered],
    )
    .await;
    let mut f = sealed_wait(f, StepSpendPhase::Extension, 1).await;
    let cancelled = f
        .actor
        .cancel(&RunId(RUN.into()), broca_records::record::RunCancelAt::Now)
        .await;
    assert_eq!(cancelled, CancelOutcome::Ack);
    f.actor.run_current_to_end().await;
    assert!(f.actor.unfinished_run().is_none());
    assert_eq!(asked(&f).len(), 2);
    assert_eq!(f.count_sends(), 1);
    assert_eq!(
        *f.executor.budget.released.lock().unwrap(),
        vec![(RUN.into(), "first-hold".into())]
    );
}

#[tokio::test]
async fn exact_spend_check_dispatch_cut_before_the_question_record_reuses_the_original_id() {
    for (name, first_reply) in [
        ("cut-answered", allow(Some("first-hold"))),
        ("cut-unanswered", SpendCheckReply::Unanswered),
    ] {
        let mut f = fixture(
            name,
            Lane::Api,
            Cipher::None,
            vec![first_reply, allow(Some("first-hold"))],
        )
        .await;
        let cut = Arc::new(tokio::sync::Notify::new());
        {
            let mut tracker = f.executor.budget.exact.lock().unwrap();
            tracker.cut = Some(cut.clone());
            tracker.deduplicate_openings = true;
        }
        let receipt = f.begin(RUN, broca_protocol::Delivery::Queue).await;
        broca_test_support::wait_for(
            "the first budget request reached the Tracker",
            async {
                tokio::select! {
                    () = cut.notified() => {},
                    () = f.actor.run_current_to_end() => panic!("the run got through the cut"),
                }
            },
            || "the executor has not reached the budget check".into(),
        )
        .await;
        assert!(matches!(receipt.await.unwrap(), SendOutcome::Active { .. }));
        let active = f.actor.run.take().unwrap();
        active.done.abort();
        assert!(matches!(active.done.await, Err(error) if error.is_cancelled()));
        assert_eq!(f.count_sends(), 0);
        assert!(f
            .actor
            .unfinished_run()
            .unwrap()
            .step_spend_question()
            .is_none());
        let mut f = f
            .reopen_with(Some(Record::Pause(broca_session_store::record::Pause {
                run_id: RUN.into(),
                reason: PauseReason::Restart,
                ts_ms: Some(START),
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            })))
            .await;
        if f.actor.run.is_none() {
            let start = f
                .actor
                .recovery_start(f.actor.unfinished_run().unwrap())
                .unwrap();
            f.actor
                .start_run(start, None, None, StoreRunMode::Resume)
                .await;
        }
        f.actor.run_current_to_end().await;
        let asks = asked(&f);
        assert_eq!(asks.len(), 2);
        assert_eq!(asks[0]["request_id"], asks[1]["request_id"]);
        assert_eq!(f.executor.budget.exact.lock().unwrap().opened.len(), 1);
        assert_eq!(f.count_sends(), 1);
        assert_eq!(
            *f.executor.budget.released.lock().unwrap(),
            vec![(RUN.into(), "first-hold".into())]
        );
    }
}

async fn marked_placement_wait(name: &str, answer: SpendCheckReply) -> (Fixture, String) {
    use broca_session_store::record::{
        AuthRefrozen, ConfigRefrozen, Pause, Resumed, StepSpendQuestion, StepSpendQuestionInput,
        StepStart,
    };

    let (mut f, placement) = withdrawal::marked_fixture(name).await;
    install_tracker(&f, false, vec![answer]);
    let selection = f.executor.selection("first-sign-in");
    let credential_id = selection.credential_id.clone();
    let mut auth = serde_json::to_value(selection).unwrap();
    auth["account_decision"]["admission_id"] = json!(placement);
    let question = StepSpendQuestion::new(
        StepSpendQuestionInput {
            run_id: RUN.into(),
            step_id: 1,
            placement_id: placement.clone(),
            issuer: "tracker".into(),
            started_at_ms: START,
            credential_id,
            phase: StepSpendPhase::Placement,
        },
        r#"{"est_cost_nanos":42,"kind":"model"}"#,
    )
    .unwrap();
    let (pause_seq, _) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    let provider = Model {
        requests: f.executor.requests.clone(),
        quota_wall: false,
        first_tool: false,
    };
    f.actor
        .session
        .append(
            &[
                Record::AuthRefrozen(AuthRefrozen {
                    replaces: None,
                    run_id: RUN.into(),
                    ts_ms: Some(START),
                    auth_selection: auth,
                }),
                Record::ConfigRefrozen(ConfigRefrozen {
                    run_id: RUN.into(),
                    ts_ms: Some(START),
                    renderer_version: provider.renderer_version(),
                    render_config: provider.render_config_blob(),
                    context_limit: None,
                }),
                Record::Resumed(Resumed {
                    run_id: RUN.into(),
                    resumed_from_seq: pause_seq,
                    messages: 0,
                    model_steps: 0,
                    tool_results: 0,
                    redone: vec![],
                    indeterminate: vec![],
                    terminal_batch: None,
                }),
                Record::StepStart(StepStart {
                    run_id: RUN.into(),
                    step_id: 1,
                    answer_check: None,
                    mid: None,
                    started_at_ms: Some(START),
                    account_ref: None,
                    steers: vec![],
                }),
            ],
            true,
        )
        .await
        .unwrap();
    f.actor
        .session
        .append(&[Record::StepSpendQuestion(Box::new(question))], true)
        .await
        .unwrap();
    f.actor
        .session
        .append(
            &[Record::Pause(Pause {
                run_id: RUN.into(),
                reason: PauseReason::SpendCheck,
                ts_ms: Some(START),
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            })],
            true,
        )
        .await
        .unwrap();
    (f.reopen().await, placement)
}

/// The question carried the step's whole price, so a yes without a reservation answers it. The usual
/// reason is that the person removed the limit instead of allowing the amount.
#[tokio::test]
async fn exact_spend_check_marked_placement_goes_on_after_allow_without_a_hold() {
    let (mut f, placement) = marked_placement_wait("marked-allow-without-hold", allow(None)).await;
    f.tick(START + 1_000).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0]["request_id"], placement);
    assert_eq!(asks[0]["est_cost_nanos"], 42);
    assert_eq!(f.count_sends(), 1);
    assert!(f.actor.unfinished_run().is_none());
    let run = f.actor.session.operations().run.as_ref().unwrap();
    assert!(run.end_error.is_none());
    assert!(f.executor.budget.released.lock().unwrap().is_empty());
}

#[tokio::test]
async fn exact_spend_check_marked_placement_waits_for_an_answer_even_with_no_limits() {
    let (mut f, placement) =
        marked_placement_wait("marked-missing-without-limits", SpendCheckReply::Unanswered).await;
    let pause = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    f.tick(START + 1_000).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0]["request_id"], placement);
    assert_eq!(
        f.actor.session.newest_pause(RUN).await.unwrap().unwrap(),
        pause
    );
    assert_eq!(
        f.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::SpendCheck)
    );
    assert_eq!(f.count_sends(), 0);
    f.executor
        .budget
        .exact
        .lock()
        .unwrap()
        .replies
        .push_back(allow(Some("marked-hold")));
    f.tick(START + 3_000).await;
    assert_eq!(asked(&f), [asks[0].clone(), asks[0].clone()]);
    assert_eq!(
        f.count_sends(),
        1,
        "a real hold can authorize this same step; end: {:?}",
        f.actor.session.operations().run.as_ref().unwrap().end_error
    );
}

#[tokio::test]
async fn exact_spend_check_cardless_refusal_keeps_the_original_card_pause() {
    let pending = SpendCheckReply::Answer(Box::new(Verdict::Pending {
        limit: limit(21),
        card_id: "original-card".into(),
    }));
    let refusal = SpendCheckReply::Answer(Box::new(Verdict::Refuse { limit: limit(22) }));
    let mut f = fixture(
        "cardless-refusal",
        Lane::Api,
        Cipher::None,
        vec![pending, refusal],
    )
    .await;
    f.start().await;
    let original = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    assert_eq!(
        original
            .1
            .spend_limit
            .as_ref()
            .unwrap()
            .detail
            .card_id
            .as_deref(),
        Some("original-card")
    );
    f.tick(f.actor.spend_deadline().unwrap()).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 2);
    assert_eq!(asks[0], asks[1]);
    assert_eq!(
        f.actor.session.newest_pause(RUN).await.unwrap().unwrap(),
        original
    );
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test]
async fn exact_spend_check_granted_during_shutdown_pauses_before_the_model_call() {
    for (name, drain) in [("stop-during-grant", false), ("drain-during-grant", true)] {
        let mut f = fixture(
            name,
            Lane::Api,
            Cipher::None,
            vec![allow(Some("original-hold")), allow(Some("original-hold"))],
        )
        .await;
        let stop = CancellationToken::new();
        let accepting_drain = CancellationToken::new();
        let (arrived, at_tracker) = oneshot::channel();
        let (send_reply, release_tracker) = oneshot::channel();
        {
            let mut tracker = f.executor.budget.exact.lock().unwrap();
            tracker.restart_signals = Some((stop.clone(), Some(accepting_drain.clone())));
            tracker.reply_gate = Some((arrived, release_tracker));
        }
        let receipt = f.begin(RUN, broca_protocol::Delivery::Queue).await;
        broca_test_support::wait_for("the Tracker received the model step's spending check", async {
            tokio::select! {
                result = at_tracker => result.unwrap(),
                () = f.actor.run_current_to_end() => panic!("the run ended before the spending check"),
            }
        }, || name.into()).await;
        assert!(matches!(receipt.await.unwrap(), SendOutcome::Active { .. }));
        assert_eq!(asked(&f).len(), 1);
        if drain {
            accepting_drain.cancel();
        } else {
            stop.cancel();
        }
        send_reply.send(()).unwrap();
        f.actor.run_current_to_end().await;

        assert_eq!(f.count_sends(), 0, "{name}");
        assert_eq!(
            f.actor.unfinished_run().unwrap().paused,
            Some(PauseReason::Restart)
        );
        assert_eq!(
            asked(&f).len(),
            1,
            "the Tracker answered the original check"
        );
        let mut f = f.reopen().await;
        if f.actor.run.is_none() {
            let start = f
                .actor
                .recovery_start(f.actor.unfinished_run().unwrap())
                .unwrap();
            f.actor
                .start_run(start, None, None, StoreRunMode::Resume)
                .await;
        }
        f.actor.run_current_to_end().await;
        assert_eq!(f.count_sends(), 1, "only the restarted turn may send");
    }
}

#[tokio::test]
async fn exact_spend_check_does_not_lookup_a_hold_when_the_owner_cannot_extend_it_unpriced() {
    for (name, accepts_unpriced) in [("no-unpriced", false), ("no-unpriced-extension", true)] {
        let f = fixture(
            name,
            Lane::Tool,
            Cipher::None,
            vec![
                allow(None),
                SpendCheckReply::Unanswered,
                allow(Some("would-open-a-hold")),
            ],
        )
        .await;
        f.executor.budget.exact.lock().unwrap().unpriced = true;
        let mut f = sealed_wait(f, StepSpendPhase::Lookup, 1).await;
        let question = f
            .actor
            .unfinished_run()
            .unwrap()
            .step_spend_question()
            .unwrap();
        assert_eq!(question.terms().est_cost_nanos(), None);
        let initial = asked(&f);
        assert_eq!(initial.len(), 2);
        assert_eq!(initial[1]["est_cost_nanos"], 0);
        assert_eq!(initial[1]["card"], "never");
        {
            let mut tracker = f.executor.budget.exact.lock().unwrap();
            let owner = tracker.owner.as_mut().unwrap();
            owner.accepts_unpriced = accepts_unpriced;
            owner.extends_unpriced = false;
        }
        f.tick(START + 1_000).await;
        assert_eq!(asked(&f), initial, "no reservation lookup at {name}");
        assert_eq!(f.count_sends(), 1);
        assert_eq!(
            f.actor.unfinished_run().unwrap().paused,
            Some(PauseReason::SpendCheck)
        );
    }
}
