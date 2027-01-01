use super::*;
use broca_protocol::RunFinishReason;

pub(in super::super) fn refused(reason: &str) -> SpendCheckReply {
    let mut value = serde_json::to_value(limit(21)).unwrap();
    value["held_nanos"] = json!(9);
    value["reason"] = json!(reason);
    SpendCheckReply::Answer(Box::new(Verdict::Refuse {
        limit: serde_json::from_value(value).unwrap(),
    }))
}

fn pending() -> SpendCheckReply {
    SpendCheckReply::Answer(Box::new(Verdict::Pending {
        limit: limit(21),
        card_id: "spending-card".into(),
    }))
}

pub(in super::super) async fn terminal(f: &Fixture, expected_usage: bool) {
    let records = f.actor.session.open_log_records().await.unwrap();
    let ends: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunEnd(end) if end.run_id == RUN => Some(end),
            _ => None,
        })
        .collect();
    assert_eq!(ends.len(), 1);
    let end = ends[0];
    assert_eq!(end.reason, RunFinishReason::Error);
    assert_eq!(end.usage.is_some(), expected_usage);
    let error = end.error.as_ref().unwrap().parse();
    assert_eq!(error["class"], "permanent");
    assert_eq!(error["provider_code"], "spend_limit_reached");
    assert_eq!(error["detail"]["limit"]["reason"], "declined");
    assert!(error["detail"]["limit"].get("held_nanos").is_none());
    assert!(error["detail"].get("causes").is_none());
    assert!(f.executor.budget.withdrawals.lock().unwrap().is_empty());
}

#[tokio::test]
async fn declined_exact_card_ends_the_turn_and_starts_the_next_waiting_send() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let mut f = fixture(
            &format!("declined-card-{name}"),
            Lane::Api,
            cipher,
            vec![pending(), refused("declined"), allow(None)],
        )
        .await;
        f.start().await;
        let queued = f.begin("next", broca_protocol::Delivery::Queue).await;
        assert!(matches!(queued.await.unwrap(), SendOutcome::Pending { .. }));
        f.tick(f.actor.spend_deadline().unwrap()).await;
        terminal(&f, false).await;
        assert!(
            f.actor.run.is_some(),
            "the next send starts when the declined turn ends"
        );
        f.actor.run_current_to_end().await;
        let asks = asked(&f);
        assert_eq!(asks.len(), 3);
        assert_eq!(asks[0], asks[1]);
        assert_ne!(asks[1]["request_id"], asks[2]["request_id"]);
        assert_eq!(f.count_sends(), 1);
    }
}

#[tokio::test]
async fn declined_exact_extension_ends_with_the_completed_step_and_releases_the_hold() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let mut f = fixture(
            &format!("declined-extension-{name}"),
            Lane::Tool,
            cipher,
            vec![allow(Some("original-hold")), refused("declined")],
        )
        .await;
        f.start().await;
        terminal(&f, true).await;
        let asks = asked(&f);
        assert_eq!(asks.len(), 2);
        assert_eq!(asks[1]["hold_id"], "original-hold");
        assert_eq!(f.count_sends(), 1);
        assert_eq!(
            *f.executor.budget.released.lock().unwrap(),
            [(RUN.into(), "original-hold".into())]
        );
    }
}

#[tokio::test]
async fn declined_exact_extension_card_repeats_the_extension_without_a_lookup() {
    let mut f = fixture(
        "declined-extension-card",
        Lane::Tool,
        Cipher::XChaCha20Poly1305,
        vec![allow(Some("original-hold")), pending(), refused("declined")],
    )
    .await;
    f.start().await;
    f.tick(f.actor.spend_deadline().unwrap()).await;
    terminal(&f, true).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 3);
    assert_eq!(asks[1], asks[2]);
    assert_eq!(asks[2]["hold_id"], "original-hold");
    assert_eq!(f.count_sends(), 1);
    assert_eq!(
        *f.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "original-hold".into())]
    );
}

#[tokio::test]
async fn declined_exact_card_after_a_cut_repeats_once_and_ends_or_goes_on_if_allowed() {
    for approved in [false, true] {
        let mut f = fixture(
            &format!("declined-reopen-{approved}"),
            Lane::Api,
            Cipher::XChaCha20Poly1305,
            vec![
                pending(),
                refused("declined"),
                if approved {
                    allow(None)
                } else {
                    refused("declined")
                },
            ],
        )
        .await;
        f.start().await;
        let cut = Arc::new(tokio::sync::Notify::new());
        f.executor.budget.exact.lock().unwrap().cut = Some(cut.clone());
        f.set_time(f.actor.spend_deadline().unwrap());
        f.actor.wake_spend_limit().await;
        broca_test_support::wait_for(
            "the Tracker gave its refusal before the cut",
            async {
                tokio::select! {
                    () = cut.notified() => {},
                    () = f.actor.run_current_to_end() => panic!("the run got through the cut"),
                }
            },
            || "the Tracker has not answered the saved question".into(),
        )
        .await;
        let active = f.actor.run.take().unwrap();
        active.done.abort();
        assert!(matches!(active.done.await, Err(error) if error.is_cancelled()));
        let mut f = f.reopen().await;
        f.tick(f.actor.spend_deadline().unwrap()).await;
        let asks = asked(&f);
        assert_eq!(asks.len(), 3);
        assert_eq!(asks[0], asks[1]);
        assert_eq!(asks[1], asks[2]);
        assert_eq!(f.count_sends(), usize::from(approved));
        if !approved {
            terminal(&f, false).await;
        }
    }
}

#[tokio::test]
async fn declined_exact_card_does_not_change_open_reasons() {
    for reason in ["future_reason", "totals_unsynced"] {
        let mut f = fixture(reason, Lane::Api, Cipher::None, vec![refused(reason)]).await;
        f.start().await;
        assert_eq!(f.count_sends(), 0);
        let (_, pause) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
        assert_eq!(pause.reason, PauseReason::SpendLimit);
        assert_eq!(
            serde_json::to_value(&pause.spend_limit.as_ref().unwrap().detail).unwrap()["limit"]
                ["reason"],
            reason
        );
        assert_eq!(asked(&f).len(), 1);
    }
}

#[tokio::test]
async fn declined_exact_card_does_not_override_a_stored_stop() {
    let mut f = fixture(
        "declined-after-stop",
        Lane::Api,
        Cipher::XChaCha20Poly1305,
        vec![pending(), refused("declined")],
    )
    .await;
    f.start().await;
    let cancelled = f
        .actor
        .cancel(&RunId(RUN.into()), broca_records::record::RunCancelAt::Now)
        .await;
    assert_eq!(cancelled, CancelOutcome::Ack);
    f.actor.run_current_to_end().await;
    f.tick(RESET + 100_000).await;
    let records = f.actor.session.open_log_records().await.unwrap();
    let ends: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunEnd(end) if end.run_id == RUN => Some(end),
            _ => None,
        })
        .collect();
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].reason, RunFinishReason::Cancelled);
    assert_eq!(asked(&f).len(), 1);
    assert_eq!(f.count_sends(), 0);
}
