use super::*;

const CIPHERS: [(&str, Cipher); 2] = [
    ("plain", Cipher::None),
    ("encrypted", Cipher::XChaCha20Poly1305),
];

fn in_enabled_runner(name: &str) -> bool {
    use broca_session_loop::spend_refuse::ends_at_spend_limit;
    const CHILD: &str = "BROCA_SPEND_REFUSAL_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        assert!(ends_at_spend_limit());
        return true;
    }
    let path = module_path!().split_once("::").unwrap().1;
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("{path}::{name}"), "--nocapture"])
        .env(CHILD, "1")
        .env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", "1")
        .env("BROCA_TEST_HOOKS_SPEND_REFUSE_V1", "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

async fn start_refusing(f: &mut Fixture) {
    let mut request = request("Do not wait for a spending approval.");
    request.refuse_spend_limit = true;
    let result = f
        .begin_request(RUN, broca_protocol::Delivery::Queue, request, None)
        .await;
    f.actor.run_current_to_end().await;
    assert!(matches!(result.await.unwrap(), SendOutcome::Active { .. }));
    assert!(f
        .actor
        .session
        .head()
        .names(broca_records::floor::PREPAID_REFUSAL_FEATURE));
}

#[tokio::test]
async fn opted_in_spending_replay_ends_without_a_card_before_and_after_a_model_step() {
    if !in_enabled_runner(
        "opted_in_spending_replay_ends_without_a_card_before_and_after_a_model_step",
    ) {
        return;
    }
    for (name, cipher) in CIPHERS {
        for mid_run in [false, true] {
            let mut replies = Vec::new();
            if mid_run {
                replies.push(allow(Some("original-hold")));
            }
            replies.push(SpendCheckReply::Unanswered);
            if mid_run {
                replies.push(allow(Some("original-hold")));
            }
            replies.push(declined::refused("limit_reached"));
            let mut f = fixture(
                &format!("refuses-limit-{name}-{mid_run}"),
                if mid_run { Lane::Tool } else { Lane::Api },
                cipher,
                replies,
            )
            .await;
            start_refusing(&mut f).await;
            let sent = usize::from(mid_run);
            assert_eq!(f.count_sends(), sent);
            let head = f.head_sample("opted-in-spend-check").await;
            assert_eq!(head["last_run_state"]["reason"], "spend_check");
            assert_eq!(
                head["last_run_state"]["awaits"]["deadline_ms"],
                START + 60_000
            );

            f.actor.session.seal(None, START).await.unwrap();
            let mut f = f.reopen().await;
            f.tick(START + 1_000).await;
            assert_eq!(f.count_sends(), sent);
            let asks = asked(&f);
            assert!(asks.iter().all(|ask| ask["card"] == "never"), "{asks:?}");
            assert_eq!(asks[usize::from(mid_run)], *asks.last().unwrap());
            if mid_run {
                assert_eq!(
                    *f.executor.budget.released.lock().unwrap(),
                    [(RUN.into(), "original-hold".into())]
                );
            }
            assert!(f.executor.budget.withdrawals.lock().unwrap().is_empty());
            let f = f.reopen().await;
            let head = json!(
                crate::store_head::build(&f.actor.session, &f.parts, false)
                    .await
                    .unwrap()
                    .reply
            );
            assert_eq!(
                head["last_run_error"]["provider_code"],
                "spend_limit_reached"
            );
            assert_eq!(
                head["last_run_error"]["spend_limit"]["limit"]["reason"],
                "limit_reached"
            );
            assert_eq!(
                head["last_run_error"]["nothing_ran"]
                    .as_bool()
                    .unwrap_or(false),
                !mid_run
            );
            let reader = crate::store_status::Reader {
                parts: &f.parts,
                live: false,
                labels: Default::default(),
                settled: None,
                session_name: name,
                live_step: None,
            };
            let run = RunId(RUN.into());
            let status = json!(reader.run_status(&f.actor.session, &run).await.unwrap());
            let result = json!(reader.run_result(&f.actor.session, &run).await.unwrap());
            for answer in [&status, &result] {
                assert_eq!(
                    answer["error"]["detail"],
                    head["last_run_error"]["spend_limit"]
                );
                assert_eq!(
                    answer["error"].get("nothing_ran"),
                    (!mid_run).then_some(&json!(true))
                );
            }
            let case = if mid_run {
                "ended-at-the-limit-after-a-step"
            } else {
                "ended-at-the-limit-before-the-first-request"
            };
            for (kind, answer) in [
                ("head", &head),
                ("run_status", &status),
                ("run_result", &result),
            ] {
                save_sample(&format!("{case}.reopened.{kind}"), answer);
            }
            assert_eq!(f.count_sends(), sent);
            assert!(f.actor.session.open_log_records().await.unwrap().iter().all(|(_, record)|
                !matches!(record, Record::Pause(pause) if pause.reason == PauseReason::SpendLimit)));
        }
    }
}

#[tokio::test]
async fn opted_in_middle_step_wait_has_a_deadline_and_stop_still_wins() {
    if !in_enabled_runner("opted_in_middle_step_wait_has_a_deadline_and_stop_still_wins") {
        return;
    }
    for (name, cipher) in CIPHERS {
        for stop in [false, true] {
            let mut f = fixture(
                &format!("refuses-limit-deadline-{name}-{stop}"),
                Lane::Tool,
                cipher,
                vec![allow(Some("original-hold")), SpendCheckReply::Unanswered],
            )
            .await;
            start_refusing(&mut f).await;
            assert_eq!(f.count_sends(), 1);
            f.actor.session.seal(None, START).await.unwrap();
            let mut f = f.reopen().await;
            let head = f.head_sample("opted-in-wait-deadline").await;
            assert_eq!(
                head["last_run_state"]["awaits"]["deadline_ms"],
                START + 60_000
            );

            if stop {
                assert_eq!(
                    f.actor
                        .cancel(&RunId(RUN.into()), broca_records::record::RunCancelAt::Now)
                        .await,
                    CancelOutcome::Ack
                );
                if f.actor.run.is_some() {
                    f.actor.run_current_to_end().await;
                }
            } else {
                f.tick(START + 60_000).await;
            }
            assert_eq!(f.count_sends(), 1);
            assert_eq!(
                asked(&f).len(),
                2,
                "Stop and a spent deadline do not send a new question"
            );
            assert_eq!(
                *f.executor.budget.released.lock().unwrap(),
                [(RUN.into(), "original-hold".into())]
            );

            let mut f = f.reopen().await;
            let head = f.head_sample("opted-in-wait-ending").await;
            if stop {
                assert_eq!(head["last_run_state"]["state"], "cancelled");
            } else {
                assert_eq!(
                    head["last_run_error"]["provider_code"],
                    "spend_check_unavailable"
                );
                assert!(head["last_run_error"].get("cause").is_none());
            }
        }
    }
}

#[tokio::test]
async fn resumed_refusing_run_keeps_its_policy_and_ends_at_the_next_limit() {
    if !in_enabled_runner("resumed_refusing_run_keeps_its_policy_and_ends_at_the_next_limit") {
        return;
    }
    for (name, cipher) in CIPHERS {
        let hold = "first-step-hold";
        let mut f = fixture(
            &format!("resume-refusal-{name}"),
            Lane::Tool,
            cipher,
            vec![
                allow(Some(hold)),
                allow(Some(hold)),
                declined::refused("limit_reached"),
            ],
        )
        .await;
        let mut request = request("Check spending again after the first step.");
        request.refuse_spend_limit = true;
        let reply = f
            .begin_request(RUN, broca_protocol::Delivery::Queue, request, None)
            .await;
        while !f
            .actor
            .unfinished_run()
            .is_some_and(|run| run.completed_steps == 1)
        {
            assert!(f.serve(1).await, "the first step must complete");
        }
        assert!(matches!(reply.await.unwrap(), SendOutcome::Active { .. }));
        assert_eq!(f.count_sends(), 1);
        assert_eq!(asked(&f).len(), 1, "the second check hasn't gone out yet");

        let mut f = f.crash(None).await;
        let run = f.actor.unfinished_run().unwrap();
        assert_eq!(run.completed_steps, 1);
        let start = f.actor.recovery_start(run).unwrap();
        assert!(
            start.request.refuse_spend_limit,
            "the executor needs the recorded policy on the resumed request"
        );
        f.actor
            .start_run(start, None, None, StoreRunMode::Resume)
            .await;
        f.actor.run_current_to_end().await;

        let asks = asked(&f);
        assert!(asks.len() > 1, "the resumed run must check spending again");
        assert_eq!(asks.last().unwrap()["card"], "never");
        assert_eq!(
            f.count_sends(),
            1,
            "the second model request must not be sent"
        );
        let head = f.head_sample("resumed-refusing-run-end").await;
        assert_eq!(head["last_run_state"]["state"], "error");
        assert_eq!(
            head["last_run_error"]["provider_code"],
            "spend_limit_reached"
        );
        assert!(head["last_run_error"]["spend_limit"]
            .get("card_id")
            .is_none());
    }
}

#[tokio::test]
async fn opted_in_spending_queued_send_ends_undelivered_after_reopen() {
    if !in_enabled_runner("opted_in_spending_queued_send_ends_undelivered_after_reopen") {
        return;
    }
    for (name, cipher) in CIPHERS {
        let mut f = fixture(
            &format!("refuses-limit-queued-{name}"),
            Lane::Api,
            cipher,
            vec![SpendCheckReply::Unanswered],
        )
        .await;
        f.start().await;
        let mut request = request("These words must remain out of the transcript.");
        request.refuse_spend_limit = true;
        let reply = f
            .begin_request("next", broca_protocol::Delivery::Queue, request, None)
            .await;
        let SendOutcome::Pending { submission_id, .. } = reply.await.unwrap() else {
            panic!("the first run is still waiting for its own spending answer");
        };
        assert_eq!(
            f.actor.pending(&submission_id).unwrap().refuse_spend_limit,
            Some(true)
        );
        assert!(f
            .actor
            .session
            .head()
            .names(broca_records::floor::PREPAID_REFUSAL_FEATURE));
        f.actor.session.seal(None, START).await.unwrap();
        let mut f = f.reopen().await;
        let detail = super::super::declined::detail();
        let mut detail = json!(detail);
        detail["limit"]["reason"] = json!("limit_reached");
        let error =
            broca_core::RunError::AccountSelectionRefused(broca_core::AccountSelectionRefusal {
                routing_code: "spend_limit_reached".into(),
                retry_after_s: None,
                resets_at_ms: None,
                routing_detail: Some(Box::new(detail.clone())),
                decision_id: None,
                class: broca_protocol::ErrorClass::Permanent,
            });
        f.actor
            .settle_refused_send(&submission_id, &RunId("next".into()), error, None, None)
            .await
            .unwrap();
        assert!(f.actor.pending(&submission_id).is_none());

        let f = f.reopen().await;
        let reader = crate::store_status::Reader {
            parts: &f.parts,
            live: false,
            labels: Default::default(),
            settled: None,
            session_name: name,
            live_step: None,
        };
        let run = RunId("next".into());
        let status = json!(reader.run_result(&f.actor.session, &run).await.unwrap());
        save_sample(
            "ended-at-the-limit-while-waiting.reopened.run_result",
            &status,
        );
        assert_eq!(status["error"]["provider_code"], "spend_limit_reached");
        assert_eq!(status["error"]["nothing_ran"], true);
        assert_eq!(
            status["error"]["detail"]["limit"]["reason"],
            "limit_reached"
        );
        assert!(f.actor.session.open_log_records().await.unwrap().iter().any(|(_, record)|
            matches!(record, Record::Retraction(end) if end.submission_id == submission_id.0
                && end.ended.as_ref().is_some_and(|end| end.reason["kind"] == "spend_limit_reached"))));
        assert_eq!(f.count_sends(), 0);
    }
}

#[tokio::test]
async fn opted_in_spending_steer_cannot_change_the_turns_policy() {
    if !in_enabled_runner("opted_in_spending_steer_cannot_change_the_turns_policy") {
        return;
    }
    for refuse_at_limit in [false, true] {
        let mut f = fixture(
            &format!("spending-steer-{refuse_at_limit}"),
            Lane::Api,
            Cipher::None,
            vec![declined::refused("limit_reached")],
        )
        .await;
        let (arrived, at_tracker) = oneshot::channel();
        let (send_reply, release_tracker) = oneshot::channel();
        f.executor.budget.exact.lock().unwrap().reply_gate = Some((arrived, release_tracker));
        let mut request = request("Check spending before sending.");
        request.refuse_spend_limit = refuse_at_limit;
        let reply = f
            .begin_request(RUN, broca_protocol::Delivery::Queue, request, None)
            .await;
        broca_test_support::wait_for("the step reached the Spending Tracker", async {
            tokio::select! {
                result = at_tracker => result.unwrap(),
                () = f.actor.run_current_to_end() => panic!("the run ended before the spending check"),
            }
        }, || format!("refuses at limit: {refuse_at_limit}")).await;
        assert!(matches!(reply.await.unwrap(), SendOutcome::Active { .. }));
        f.steer_with_spending(!refuse_at_limit).await;
        let run = f.actor.unfinished_run().unwrap();
        assert_eq!(
            broca_session_loop::spend_limit::CheckWait::refuses_at_limit(
                run.start.as_ref().unwrap()
            ),
            refuse_at_limit
        );
        send_reply.send(()).unwrap();
        f.actor.run_current_to_end().await;
        let asks = asked(&f);
        assert_eq!(asks.len(), 1);
        assert_eq!(asks[0]["card"] == "never", refuse_at_limit);
        if refuse_at_limit {
            assert!(f.actor.unfinished_run().is_none());
        } else {
            assert_eq!(
                f.actor.unfinished_run().unwrap().paused,
                Some(PauseReason::SpendLimit)
            );
        }
        assert_eq!(f.count_sends(), 0);
    }
}
