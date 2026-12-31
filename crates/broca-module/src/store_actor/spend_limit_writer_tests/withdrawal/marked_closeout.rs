use super::*;
use broca_records::floor::PREPAID_REFUSAL_FEATURE;
use broca_session_store::codec::Digest;
use broca_session_store::record::{Attempt, PrepaidRefusal, Retraction, StepStart};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mark {
    Mode,
    Evidence,
}

async fn card_fixture(name: &str) -> (Fixture, crate::spend_card::Abandoned) {
    let pending = BudgetReply::answer(Verdict::Pending {
        limit: limit(21),
        card_id: "approval-card".into(),
    });
    let mut fixture = Fixture::new(name, Lane::Api, vec![pending]).await;
    fixture.start().await;
    let card = crate::spend_card::current(&fixture.actor.session, RUN)
        .await
        .expect("the owner's open approval card was recorded");
    assert_eq!(card.1.request_id, RUN);
    assert_eq!(card.1.question, SpendLimitQuestion::BudgetOwner);
    assert_eq!(card.1.detail.card_id.as_deref(), Some("approval-card"));
    let run_id = RunId(RUN.into());
    assert!(!fixture
        .actor
        .budget_for(&run_id, StoreRunMode::Resume)
        .unwrap()
        .has_hold());
    assert_eq!(fixture.executor.budget.requests.lock().unwrap().len(), 1);
    assert_eq!(fixture.count_sends(), 0);
    (fixture, card)
}

fn refused_attempt() -> Record {
    Record::Attempt(Box::new(Attempt {
        run_id: RUN.into(),
        step_id: 1,
        attempt: 1,
        attempt_id: None,
        outcome: "http_error".into(),
        http_status: Some(402),
        request_body_len: 0,
        request_body_sha256: Digest([1; 32]),
        response_body_len: 0,
        response_body_sha256: Digest([2; 32]),
        ts_ms: START,
        sent_at_ms: None,
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: None,
        billing: None,
        telemetry: None,
        reached_cache: None,
        requested_cache_ttl_ms: None,
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: vec![],
        stopped_usage: None,
        estimated: vec![],
        stopped_after_start: None,
        prepaid_refusal: Some(Box::new(PrepaidRefusal {
            credential_id: "credential-first-sign-in".into(),
            routed_account: "first-sign-in".into(),
            observed_at_ms: START,
            error: json!({
                "class": "permanent", "status": 402, "message": "balance exhausted",
                "provider_code": "billing_exhausted"
            })
            .into(),
        })),
    }))
}

async fn mark_run(fixture: &mut Fixture, mark: Mark) {
    let mut start = fixture
        .actor
        .unfinished_run()
        .unwrap()
        .start
        .clone()
        .unwrap();
    start.refuse_spend_limit = (mark == Mark::Mode).then_some(true);
    let mut records = vec![Record::RunStart(Box::new(start))];
    if mark == Mark::Evidence {
        let Record::RunStart(start) = &mut records[0] else {
            unreachable!()
        };
        let selection = start.auth_selection.as_mut().unwrap();
        selection["resolved_credential_id"] = selection["credential_id"].clone();
        selection["account_decision"]["routed_ref"] = json!("refused-route");
        records.extend([
            Record::StepStart(StepStart {
                run_id: RUN.into(),
                answer_check: None,
                step_id: 1,
                mid: None,
                started_at_ms: Some(START),
                account_ref: None,
                steers: vec![],
            }),
            refused_attempt(),
        ]);
    }
    // Keep the live budget, including the remembered request from the earlier approval check.
    let budget = fixture.actor.spend_budget.take().unwrap();
    audit::cut_at(
        fixture,
        |record| matches!(record, Record::RunStart(_)),
        records,
    )
    .await;
    fixture.actor.spend_budget = Some(budget);
}

fn names_refusal(fixture: &Fixture) -> bool {
    fixture
        .actor
        .session
        .head()
        .features
        .iter()
        .any(|name| name == PREPAID_REFUSAL_FEATURE)
}

#[tokio::test(start_paused = true)]
async fn cancelled_marked_run_withdraws_its_card_without_looking_up_a_missing_hold() {
    for (mark, checkpoint) in [
        (Mark::Mode, false),
        (Mark::Evidence, false),
        (Mark::Evidence, true),
    ] {
        let (mut fixture, card) =
            card_fixture(&format!("marked-closeout-{mark:?}-{checkpoint}")).await;
        mark_run(&mut fixture, mark).await;
        if checkpoint {
            fixture.actor.session.seal(None, START + 1).await.unwrap();
            fixture = fixture.reopen().await;
            assert!(fixture.actor.spend_budget.is_none());
        }
        let run = fixture.actor.unfinished_run().unwrap();
        assert!(run.is_marked());
        assert_eq!(
            run.start.as_ref().unwrap().refuse_spend_limit,
            (mark == Mark::Mode).then_some(true)
        );
        assert_eq!(
            run.pending_prepaid_admission_id(),
            (mark == Mark::Evidence).then_some(RUN)
        );
        assert!(names_refusal(&fixture));
        assert!(fixture
            .actor
            .session
            .newest_pause(RUN)
            .await
            .unwrap()
            .is_none());

        // The real card was recorded before replaying the marked run. Pass its abandonment to
        // close-out in memory rather than adding a spending pause to the marked history.
        fixture.actor.ended_spend_pause = Some(card.clone());
        let owner = fixture.executor.budget.clone();
        let original_expiry = RESET + 600_000;
        owner.hang_release_lookup.store(true, Ordering::SeqCst);
        owner
            .release_lookups
            .lock()
            .unwrap()
            .push_back(BudgetReply::answer(Verdict::allow_with_hold(
                "late-hold",
                original_expiry,
            )));

        cancel(&mut fixture).await;
        assert_eq!(withdrawn(&fixture).await, card.1);
        let run_id = RunId(RUN.into());
        assert_eq!(
            fixture.actor.spend_release_scheduled.as_ref(),
            Some(&run_id)
        );
        assert!(fixture.actor.spend_budget.is_none());
        fixture.actor.release_finished_budget(&run_id).await;
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            owner.requests.lock().unwrap().len(),
            1,
            "no new verdict or lookup"
        );
        assert!(owner.hang_release_lookup.load(Ordering::SeqCst));
        assert!(owner.released.lock().unwrap().is_empty());
        assert_eq!(owner.withdrawals.lock().unwrap().len(), 1);
        assert_eq!(fixture.count_sends(), 0);

        // The next turn obtains its own hold, not the late answer to the abandoned question.
        owner.replies.lock().unwrap().extend([
            BudgetReply::answer(Verdict::allow_with_hold("next-hold", RESET + 900_000)),
            BudgetReply::answer(Verdict::allow()),
        ]);
        let next = fixture
            .begin("next-run", broca_protocol::Delivery::Queue)
            .await;
        fixture.actor.run_current_to_end().await;
        assert!(matches!(next.await.unwrap(), SendOutcome::Active { .. }));
        assert_eq!(fixture.count_sends(), 1);
        assert_eq!(
            *owner.released.lock().unwrap(),
            [("next-run".into(), "next-hold".into())]
        );
        let replies = owner.release_lookups.lock().unwrap();
        assert_eq!(replies.len(), 1, "the old hold still expires at the owner");
        let BudgetReply::Answer(reply) = &replies[0] else {
            panic!("expected a late approval")
        };
        assert_eq!(
            **reply,
            Verdict::allow_with_hold("late-hold", original_expiry)
        );
        assert!(owner.hang_release_lookup.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn cancelled_ordinary_run_withdraws_its_card_and_asks_nothing_more_even_on_a_v30_head() {
    for v30 in [false, true] {
        let (mut fixture, card) = card_fixture(&format!("ordinary-closeout-v30-{v30}")).await;
        if v30 {
            fixture
                .actor
                .session
                .append(
                    &[
                        Record::QueuedSend(QueuedSend {
                            submission_id: "old-marked-send".into(),
                            replaces_send_id: None,
                            refuse_spend_limit: Some(true),
                            send_id: None,
                            wait_for_account: None,
                            media: vec![],
                            named_speaker: None,
                            kept_notice: None,
                            message_marks: None,
                            input: vec![],
                            setup: vec![],
                            written_at_ms: None,
                            ts_ms: Some(START),
                            request: None,
                            receipt: None,
                            delivery: None,
                        }),
                        Record::Retraction(Retraction {
                            submission_id: "old-marked-send".into(),
                            failure: None,
                            ended: None,
                        }),
                    ],
                    true,
                )
                .await
                .unwrap();
            fixture.actor.session.seal(None, START + 1).await.unwrap();
            fixture = fixture.reopen().await;
        }
        assert_eq!(names_refusal(&fixture), v30);
        assert!(!fixture.actor.unfinished_run().unwrap().is_marked());
        let owner = fixture.executor.budget.clone();
        owner
            .release_lookups
            .lock()
            .unwrap()
            .push_back(BudgetReply::answer(Verdict::allow_with_hold(
                "recovered-hold",
                RESET + 600_000,
            )));
        cancel(&mut fixture).await;
        assert_eq!(withdrawn(&fixture).await, card.1);
        fixture
            .actor
            .release_finished_budget(&RunId(RUN.into()))
            .await;
        // A stopped run asks for no other decision, not even with an estimate of zero, because that
        // could claim an approval given after the Stop. Such a hold ends at its own expiry.
        assert_eq!(owner.requests.lock().unwrap().len(), 1);
        assert_eq!(owner.release_lookups.lock().unwrap().len(), 1);
        assert!(owner.released.lock().unwrap().is_empty());
        assert_eq!(owner.withdrawals.lock().unwrap().len(), 1);
        assert_eq!(fixture.count_sends(), 0);
    }
}
