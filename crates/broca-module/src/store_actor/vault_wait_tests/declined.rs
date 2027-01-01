use super::*;
use broca_protocol::spend_budget::{Period, Scope, SpendLimit};

fn detail(reason: &str) -> Value {
    let mut limit =
        serde_json::to_value(SpendLimit::new(Scope::Overall, Period::Day, 20, 21, START)).unwrap();
    limit["reason"] = json!(reason);
    json!({"limit": limit})
}

async fn assert_receipt(serving: &Serving) {
    let detail = detail("declined");
    assert_eq!(
        send_status(serving, "m1").await,
        json!({
            "state": "not_delivered", "reason": "spend_limit_reached", "detail": detail,
            "run_id": "m1", "submission_id": "sub-m1",
        })
    );
    assert!(matches!(serving.message("m1", "first").await,
        SendOutcome::SpendingRefusalEnded { reason: "spend_limit_reached", cause: None, detail: Some(stored), .. }
        if *stored == detail));
    let status = run_status(serving, "m1").await;
    assert_eq!(status["error"]["provider_code"], "spend_limit_reached");
    assert_eq!(status["error"]["class"], "permanent");
    assert_eq!(status["error"]["detail"], detail);
    assert!(status.get("usage").is_none());
}

async fn waiting_send_is_declined(name: &str) -> (Fixture, Serving) {
    let mut answer = detail("declined");
    answer["limit"]["held_nanos"] = json!(11);
    answer["causes"] = json!([{"code":"not_for_receipts"}]);
    let (fixture, serving) = Fixture::new_session(
        name,
        vec![
            reloads(),
            Some(refused("spend_limit_reached", answer)),
            None,
        ],
        &["yes"],
    )
    .await;
    is_pending(&serving.message("m1", "first").await, "m1");
    is_pending(&serving.message("m2", "second").await, "m2");
    fixture.time(START + 2 * SECOND);
    serving.until_asked(3).await;
    (fixture, serving)
}

#[tokio::test]
async fn declined_waiting_send_has_its_detail_and_the_next_send_runs() {
    let (fixture, serving) = waiting_send_is_declined("declined-live-receipt").await;
    assert_receipt(&serving).await;
    assert_eq!(serving.asked().len(), 3);
    let session = serving.close().await;
    assert_eq!(texts(&session).await, ["second", "yes"]);
    let (started, ended) = started_and_ended(&session).await;
    assert_eq!((started.len(), ended.len()), (1, 1));
    assert_eq!(ended[0].submission_id, "sub-m1");
    assert!(stored(&fixture)
        .await
        .iter()
        .all(|record| !matches!(record, Record::RunStart(start) if start.run_id == "m1")));
}

#[tokio::test]
async fn declined_waiting_send_repeats_its_detail_after_a_sealed_restart() {
    let (fixture, serving) = waiting_send_is_declined("declined-reopened-receipt").await;
    let mut session = serving.close().await;
    session.seal(None, START).await.unwrap();
    session.close().await.unwrap();
    let serving = fixture.serve(vec![], &[], None, true).await;
    assert_receipt(&serving).await;
    assert!(serving.asked().is_empty());
    serving.close().await.close().await.unwrap();
}

/// The sender learns the limit from the receipt whether the person said no or the limit was full.
/// Another error with such a detail says nothing about a limit.
#[test]
fn a_receipt_has_the_detail_of_every_spending_end_and_of_no_other() {
    use broca_records::record::SendEndReason;
    let project = |code: &str, reason: &str| {
        let stored = json!({"run_id":"m1", "error":{
            "provider_code":code, "class":"permanent", "message":"not sent",
            "detail": detail(reason),
        }});
        crate::store_status::spending_end::project(
            &SendEndReason::SpendLimitReached,
            Some(&stored),
            "m1",
        )
    };
    for reason in ["declined", "limit_reached", "totals_unsynced"] {
        let end = project("spend_limit_reached", reason).unwrap();
        assert_eq!((end.reason, end.cause), ("spend_limit_reached", None));
        assert_eq!(*end.detail.unwrap(), detail(reason));
    }
    assert!(project("account_selection_refused", "limit_reached").is_none());
    let expected = r#"{"state":"not_delivered","run_id":"m1","submission_id":"sub-m1","reason":"spend_limit_reached"}"#;
    let reply = broca_wire::ordered_send_ended_reply_with_detail(
        "sub-m1",
        "not_delivered",
        Some("spend_limit_reached"),
        None,
        None,
    );
    assert_eq!(serde_json::to_string(&reply).unwrap(), expected);
}
