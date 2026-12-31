use super::*;
use broca_session_store::keys::Cipher;

async fn start(fixture: &Fixture, enabled: bool, code: &str, reopen: bool) -> Serving {
    let (executor, mut actor) = fixture
        .actor(
            vec![Some(refused(code, json!({})))],
            &["follower"],
            None,
            reopen,
        )
        .await;
    actor.test_waits_for_spending_checks = enabled;
    let (sender, receiver) = mpsc::unbounded_channel();
    Serving {
        executor,
        commands: Commands::over(sender, fixture.backend),
        served: tokio::spawn(actor.serve(receiver)),
    }
}

fn waits_for_a_spending_check(outcome: SendOutcome) {
    let SendOutcome::Pending {
        submission_id,
        send_awaits: Some(awaits),
    } = outcome
    else {
        panic!("a new spending wait must be a pending send: {outcome:?}");
    };
    assert_eq!(submission_id.0, "sub-first");
    let view = serde_json::to_value(awaits).unwrap();
    assert_eq!(view["reason"], "spend_check");
    assert_eq!(view["since_ms"], START);
    assert_eq!(view["deadline_ms"], START + 60_000);
}

#[tokio::test]
async fn immediate_spending_refusal_queues_once_then_preserves_order_and_deadline_on_restart() {
    for (label, cipher, code) in [
        ("plain", Cipher::None, "spend_check_unavailable"),
        ("encrypted", Cipher::XChaCha20Poly1305, "spending_unsettled"),
    ] {
        let fixture = Fixture {
            cipher,
            ..Fixture::new(label)
        };
        let serving = start(&fixture, true, code, false).await;
        waits_for_a_spending_check(serving.send("first", "first", None).await);
        waits_for_a_spending_check(serving.send("first", "first", None).await);
        assert!(matches!(
            serving.send("later", "second", None).await,
            SendOutcome::Pending { .. }
        ));
        serving.stays_asked(1).await;
        let session = serving.close().await;
        assert_eq!(
            session
                .operations()
                .queue
                .iter()
                .map(|pending| pending.submission_id.as_str())
                .collect::<Vec<_>>(),
            ["sub-first", "sub-later"]
        );
        session.close().await.unwrap();

        fixture.time(START + 59_999);
        let serving = start(&fixture, true, code, true).await;
        serving.until_asked(1).await;
        waits_for_a_spending_check(serving.send("first", "first", None).await);
        fixture.time(START + 60_000);
        serving.until_asked(2).await;
        assert_eq!(serving.asked_runs(), ["first", "later"]);
        let session = serving.close().await;
        let (starts, ends) = started_and_ended(&session).await;
        assert_eq!(starts, ["later"]);
        let [end] = ends.as_slice() else {
            panic!("expected one ending: {ends:?}")
        };
        assert_eq!(
            end.failure.as_ref().unwrap()["error"]["provider_code"],
            "spend_check_unavailable"
        );
        assert_eq!(end.ended.as_ref().unwrap().at_ms, START + 60_000);
    }
}

#[tokio::test]
async fn immediate_spending_refusal_leaves_the_off_path_and_retract_unchanged() {
    let fixture = Fixture::new("direct-spending-off");
    // Once every build waits, there is no other way to test, and the chat starts below.
    let can_be_off = !crate::spend_card::WAITS_FOR_SPENDING_CHECKS;
    if can_be_off {
        let off = start(&fixture, false, "spend_check_unavailable", false).await;
        assert!(matches!(
            off.send("first", "first", None).await,
            SendOutcome::AccountSelectionRefused(_)
        ));
        let session = off.close().await;
        assert!(session.operations().queue.is_empty());
        session.close().await.unwrap();
    }

    let on = start(&fixture, true, "spend_check_unavailable", can_be_off).await;
    waits_for_a_spending_check(on.send("first", "first", None).await);
    let (reply, cancelled) = oneshot::channel();
    on.commands
        .send(LineageCmd::Cancel {
            run_id: RunId("first".into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(
        cancelled.await.unwrap(),
        crate::session_cmd::CancelOutcome::NotActive
    );
    waits_for_a_spending_check(on.send("first", "first", None).await);
    assert!(matches!(
        on.retract("first").await,
        RetractOutcome::Retracted
    ));
    fixture.time(START + 60_000);
    on.stays_asked(1).await;
    let session = on.close().await;
    assert!(session.operations().queue.is_empty());
    assert!(started_and_ended(&session).await.0.is_empty());
}

#[tokio::test]
async fn immediate_spending_refusal_damaged_ledger_ends_without_waiting_or_sending() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let fixture = Fixture {
            cipher,
            ..Fixture::new(name)
        };
        let (executor, mut actor) = fixture
            .actor(
                vec![Some(refused(
                    "spend_check_unavailable",
                    json!({"causes":[{"code":"database_damaged"}]}),
                ))],
                &[],
                None,
                false,
            )
            .await;
        actor.test_waits_for_spending_checks = true;
        let (sender, receiver) = mpsc::unbounded_channel();
        let serving = Serving {
            executor,
            commands: Commands::over(sender, fixture.backend),
            served: tokio::spawn(actor.serve(receiver)),
        };
        let outcome = serving.send("first", "first", None).await;
        assert!(
            matches!(
                outcome,
                SendOutcome::SpendingRefusalEnded {
                    reason: "spend_check_unavailable",
                    cause: Some("database_damaged"),
                    ..
                }
            ),
            "{outcome:?}"
        );
        serving.stays_asked(1).await;
        let session = serving.close().await;
        assert!(session.operations().queue.is_empty());
        let (starts, ends) = started_and_ended(&session).await;
        assert!(starts.is_empty());
        assert_eq!(ends.len(), 1);
        assert_eq!(
            ends[0].failure.as_ref().unwrap()["error"]["cause"],
            "database_damaged"
        );
    }
}
