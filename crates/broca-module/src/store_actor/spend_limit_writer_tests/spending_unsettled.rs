use super::*;
use crate::store_reads::{ReadContext, StoreReadOutcome, StoreReadReply, StoreReadRequest};
use broca_session_store::record::{Pause, UnsettledWait};

const CHOICE: &str = "private-unsettled-route-token";
const DEADLINE: u64 = START + 30_000;

async fn parked(name: &str) -> Fixture {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let mut step = text_step("saved-answer", "Already finished.");
    step.insert(
        0,
        super::super::super::billing_tests::attempt(1, "complete"),
    );
    let (commands, finished, _) = actor_with(executor(vec![step], None), parts.clone()).await;
    assert!(matches!(
        send(&commands, RUN, "Question").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let source = finished.await.unwrap();
    let mut records: Vec<_> = source
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .take_while(|record| !matches!(record, Record::RunEnd(_)))
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect();
    assert!(records
        .iter()
        .any(|record| matches!(record, Record::StepEnd(_))));
    records.push(Record::Pause(Pause {
        run_id: RUN.into(),
        reason: PauseReason::SpendingUnsettled,
        // A caller must see the start of the wait, not when it was written.
        ts_ms: Some(START + 1),
        error: None,
        account_limit: None,
        spend_limit: None,
        routing_admission: None,
        unsettled: Some(Box::new(
            UnsettledWait::new(START, DEADLINE, START + 1_000, Some(CHOICE.into())).unwrap(),
        )),
    }));

    let mut f = Fixture::new(name, Lane::Api, vec![]).await;
    f.parts = parts.clone();
    f.actor.parts = parts;
    f.actor.session.append(&records, true).await.unwrap();
    f.actor.arm_spend_limit(false).await;
    f
}

fn assert_no_choice(body: &Value) {
    let json = body.to_string();
    assert!(
        !json.contains(CHOICE) && !json.contains("\"choice\""),
        "{json}"
    );
}

fn expected_wait() -> Value {
    json!({"party":"runner", "reason":"spending_unsettled", "since_ms": START, "deadline_ms": DEADLINE})
}

#[tokio::test]
async fn unsettled_pause_projects_identically_open_closed_and_sealed_without_leaking_choice() {
    use broca_core::billing::attempt::compute_attempt_facts;
    use broca_session_loop::billing::{attempt_evidence, billing_records};

    let mut f = parked("unsettled-reads").await;
    let run = RunId(RUN.into());
    let StoreReadOutcome::Served(status) =
        f.actor.store_read(&StoreReadRequest::RunStatus(run)).await
    else {
        panic!("the actor answers status")
    };
    let StoreReadReply::RunStatus(Ok(status)) = *status else {
        panic!("a run status")
    };
    let status = serde_json::to_value(status).unwrap();
    assert_eq!(status["state"], "paused");
    assert_eq!(status["reason"], "spending_unsettled");
    assert_eq!(status["awaits"], expected_wait());
    assert!(status.get("spend_limit").is_none());
    assert_no_choice(&status);
    let head = f.head_sample("unsettled").await;
    assert_eq!(head["last_run_state"]["awaits"], expected_wait());
    assert_no_choice(&head);
    for sealed in [false, true] {
        if sealed {
            f.actor.session.seal(None, START + 1).await.unwrap();
        }
        let view = Session::view(
            f.backend,
            SessionAddr(ADDR.into()),
            &triple(),
            &f.deployment,
        )
        .await
        .unwrap();
        // Pages that need the stored transcript are served from a view, even with an actor open.
        let context = ReadContext {
            labels: Default::default(),
            token_counts: None,
            parts: &f.parts,
            deletion_generation: 0,
            held: false,
            open: false,
            settled: None,
            heads: None,
            session_name: &f.actor.key.session,
            live_step: None,
            stream_head: None,
            entry_speaks_for: crate::store_entries::EntryAttribution::Known(false),
            class: None,
            store: None,
            cache: None,
        };
        let StoreReadReply::Page(Ok(page)) = crate::store_reads::execute(
            &view,
            &context,
            &StoreReadRequest::Page(Default::default()),
        )
        .await
        else {
            panic!("the view serves a session.read page");
        };
        let page = serde_json::to_value(page.response).unwrap();
        assert!(page.to_string().contains("Already finished."));
        assert_no_choice(&page);
        let replies = served(&view, &f.parts, &f.bus).await;
        for reply in [&replies.status, &replies.result] {
            assert_eq!(reply["state"], "paused");
            assert_eq!(reply["reason"], "spending_unsettled");
            assert_eq!(reply["awaits"], expected_wait());
            assert!(reply.get("spend_limit").is_none());
            assert_no_choice(reply);
        }
        let closed_head = crate::store_head::build(&view, &f.parts, false)
            .await
            .unwrap();
        let closed_head = serde_json::to_value(closed_head.reply).unwrap();
        assert_eq!(closed_head["last_run_state"], head["last_run_state"]);
        assert_no_choice(&closed_head);
        if !sealed {
            let unit = &replies.controls[0]["unit"];
            assert_eq!(unit["type"], "paused");
            assert_eq!(unit["reason"], "spending_unsettled");
            assert_eq!(unit["awaits"], expected_wait());
            assert!(unit.get("spend_limit").is_none());
            assert_no_choice(unit);
            assert_no_choice(&replies.role_pause);
        }
        assert!(!replies.events.is_empty());
        assert_no_choice(&json!(replies.events));
        let log = view.records_from(0).await.unwrap();
        let bill = billing_records(&log, RUN, &bind(), &f.parts).unwrap();
        let export = compute_attempt_facts(
            &bill,
            &RunId(RUN.into()),
            &attempt_evidence(&log, RUN),
            "synthetic",
        );
        assert_eq!(export.attempts.len(), 1);
        assert_no_choice(&json!({"segments": export.segments, "attempts": export.attempts}));
    }
}

fn assert_no_new_dispatch(f: &Fixture) {
    assert_eq!(f.count_sends(), 0);
    assert!(f.executor.budget.requests.lock().unwrap().is_empty());
    assert!(f.executor.budget.exact.lock().unwrap().asked.is_empty());
    assert!(f.executor.routing_questions.lock().unwrap().is_empty());
    assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 0);
}

async fn assert_unsettled_end(f: &Fixture) {
    let reply = served(&f.actor.session, &f.parts, &f.bus).await;
    assert_eq!(reply.result["state"], "error");
    assert_eq!(reply.result["error"]["provider_code"], "spending_unsettled");
    assert_eq!(reply.result["error"]["class"], "transient");
    let records = f.actor.session.records_from(0).await.unwrap();
    assert!(records
        .iter()
        .any(|(_, record)| matches!(record, Record::Assistant(_))
            && serde_json::to_string(record)
                .unwrap()
                .contains("Already finished.")));
    assert_no_choice(&reply.result);
    assert_no_new_dispatch(f);
}

#[tokio::test]
async fn unsettled_pause_ends_at_its_saved_deadline_without_asking_again() {
    let mut f = parked("unsettled-deadline").await;
    assert_eq!(f.actor.spend_deadline(), Some(DEADLINE));
    f.tick(DEADLINE - 1).await;
    assert_eq!(
        f.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::SpendingUnsettled)
    );
    assert_no_new_dispatch(&f);
    f.tick(DEADLINE).await;
    assert_unsettled_end(&f).await;
}

#[tokio::test]
async fn unsettled_pause_ends_on_open_before_deadline_without_asking_again() {
    let mut f = parked("unsettled-open").await;
    f.actor.session.seal(None, START + 1).await.unwrap();
    f.set_time(START + 2);
    let (f, logs) = broca_test_support::capture_logs(f.reopen()).await;
    assert_unsettled_end(&f).await;
    assert!(!format!("{logs:?}").contains(CHOICE));
}

#[tokio::test]
async fn unsettled_pause_stops_without_waiting_for_the_deadline() {
    let mut f = parked("unsettled-stop").await;
    let (reply, answer) = oneshot::channel();
    f.actor
        .handle(LineageCmd::Cancel {
            run_id: RunId(RUN.into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .await;
    assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
    f.actor.run_current_to_end().await;
    let reply = served(&f.actor.session, &f.parts, &f.bus).await;
    assert_eq!(reply.result["state"], "cancelled");
    assert_no_new_dispatch(&f);
}
