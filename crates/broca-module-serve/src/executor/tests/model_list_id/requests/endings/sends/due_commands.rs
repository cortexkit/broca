//! What the caller of a queued send whose turn has come can still do before its run is there: take
//! the send back, stop the run, or stop the whole runner. Meanwhile the send's list is being read,
//! or routing and the vault are being asked for its run.

use super::due_turns::{behind_a_run, end_r1, reads, send_status, undelivered};
use super::final_check::{runs_to_its_end, start as start_routed, stop, Router};
use super::*;
use broca_module::serve::{CancelResponse, RetractResponse, StatusResponse};

async fn take_back(broca: &Broca) -> RetractResponse {
    let due = broca_protocol::SubmissionId("sub-due".into());
    broca.registry.retract(&session(), due).await.unwrap()
}

/// `run.cancel` of the due send's run, going on by itself.
fn stopping(broca: &Arc<Broca>) -> tokio::task::JoinHandle<CancelResponse> {
    let broca = broca.clone();
    tokio::spawn(async move {
        let session = session();
        let cancelled = broca.registry.cancel(&session, RunId("due".into()));
        cancelled.await.unwrap()
    })
}

/// Checks that the due send was taken back and nothing else: one retraction without an error, and
/// no run.
async fn assert_taken_back(broca: &Broca) {
    assert_eq!(send_status(broca, "due").await["state"], "retracted");
    let records = broca.records().await;
    let ends = records.iter().filter_map(|record| match record {
        Record::Retraction(retraction) => Some(retraction),
        Record::RunStart(start) if start.run_id == "due" => panic!("{record:?}"),
        _ => None,
    });
    let [end] = &ends.collect::<Vec<_>>()[..] else {
        panic!("{records:?}");
    };
    assert_eq!(end.submission_id, "sub-due");
    assert!(end.failure.is_none() && end.ended.is_none(), "{end:?}");
}

/// What routing was asked and told about the due send's admission.
fn admissions_of_due(router: &Router) -> Vec<String> {
    let log = router.log().into_iter();
    log.filter(|line| line.ends_with(" due")).collect()
}

async fn assert_due_status_before_start(broca: &Broca) {
    let session = session();
    let status = broca_test_support::wait_for(
        "session run.status while the due run is being admitted",
        broca.registry.status(&session),
        || "admission is still held".into(),
    )
    .await
    .unwrap();
    // The session query names the in-process run. The keyed query still sees the queued
    // send because it reads the records, and there is no RunStart for the due run yet.
    assert!(
        matches!(status, StatusResponse::Active { ref run_id, .. } if run_id == "due"),
        "{status:?}"
    );
    let keyed = broca
        .registry
        .run_status_reply(&session, RunId("due".into()));
    assert_eq!(
        serde_json::to_value(keyed.await.unwrap()).unwrap()["state"],
        "pending"
    );
    assert!(!broca
        .records()
        .await
        .iter()
        .any(|record| { matches!(record, Record::RunStart(start) if start.run_id == "due") }));
}

/// While the list is read, the due send is a queued one like any other. Taken back, it never runs,
/// though the list comes, and the next one does. A stop names no run yet, so it changes nothing.
#[tokio::test]
async fn a_due_send_is_taken_back_but_not_stopped_while_its_list_is_read() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_commands::a_due_send_is_taken_back_but_not_stopped_while_its_list_is_read",
    ) {
        return;
    }
    for taken_back in [true, false] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("due-read-{taken_back}")).await;
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, lists) = start_routed(&computer, &model.url, verified(A), &router).await;
        let answer = behind_a_run(&broca, &mut model).await;
        assert!(is_pending(&ask(&broca, "later", "last", QUEUE).await));
        turn(&broca.trust, Some(verified(B)));
        lists.serve(Served::Held);
        end_r1(&broca, answer).await;
        reads(&lists, 1).await;

        if taken_back {
            assert_eq!(take_back(&broca).await, RetractResponse::Retracted);
        } else {
            assert_eq!(stopping(&broca).await.unwrap(), CancelResponse::NotActive);
            assert_eq!(send_status(&broca, "due").await["state"], "pending");
        }
        lists.serve(Served::List(list(Some(B), 2222)));
        if !taken_back {
            assert_eq!(runs_to_its_end(&broca, &mut model, "due").await, 2222);
        }
        assert_eq!(runs_to_its_end(&broca, &mut model, "later").await, 2222);
        if taken_back {
            assert_taken_back(&broca).await;
            assert!(admissions_of_due(&router).is_empty());
        }
        model.assert_no_request();
        router.assert_none_live().await;
        stop(broca).await;
    }
}

/// The due send is taken back while routing or the vault is still asked for its run. That is
/// answered at once, and the run never starts. The account it was given is given back, also when
/// routing's answer comes later, and the next send runs.
#[tokio::test]
async fn a_due_send_taken_back_while_its_run_is_admitted_never_starts() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_commands::a_due_send_taken_back_while_its_run_is_admitted_never_starts",
    ) {
        return;
    }
    for at_routing in [true, false] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("due-back-{at_routing}")).await;
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, lists) = start_routed(&computer, &model.url, verified(A), &router).await;
        let answer = behind_a_run(&broca, &mut model).await;
        assert!(is_pending(&ask(&broca, "later", "last", QUEUE).await));
        let (asked, release) = if at_routing {
            let (asked, release) = router.hold_next_ask();
            (asked, Some(release))
        } else {
            (computer.vault.leave_next_scoped_read_unanswered(), None)
        };
        answer.finish().await;
        asked.await.unwrap();

        assert_eq!(broca.ended("r1").await["state"], "completed");
        assert_eq!(send_status(&broca, "due").await["state"], "pending");
        if !at_routing {
            assert_due_status_before_start(&broca).await;
        }
        assert_eq!(take_back(&broca).await, RetractResponse::Retracted);
        assert_eq!(send_status(&broca, "due").await["state"], "retracted");
        if let Some(release) = release {
            // Routing may have lost its caller by the time the delayed answer is ready.
            let _ = release.send(());
        }
        // The queue goes on even when the due run's vault read gets no answer.
        assert_eq!(runs_to_its_end(&broca, &mut model, "later").await, 1111);
        router.assert_none_live().await;
        let expected = if at_routing {
            &["asked due", "released due", "released due"][..]
        } else {
            &["asked due", "released due"][..]
        };
        broca_test_support::wait_until("the abandoned question is released", || async {
            let log = admissions_of_due(&router);
            (log == expected).then_some(()).ok_or(format!("{log:?}"))
        })
        .await;
        assert_taken_back(&broca).await;
        model.assert_no_request();
        assert_eq!(lists.reads(), 0);
        stop(broca).await;
    }
}

#[tokio::test]
async fn retracting_a_due_send_before_its_first_routing_ask_skips_the_ask() {
    use tokio::sync::Notify;

    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_commands::retracting_a_due_send_before_its_first_routing_ask_skips_the_ask",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("due-before-routing").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (reached, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    // The actor has handed the due run to its task, but the task hasn't asked routing yet.
    let (broca, _) = final_check::start_with(
        &computer,
        &model.url,
        verified(A),
        &router,
        |mut executor| {
            executor.store_admission_hold = Some(crate::executor::StoreAdmissionHold {
                run_id: RunId("due".into()),
                reached: reached.clone(),
                resume: resume.clone(),
            });
            executor
        },
    )
    .await;
    let answer = behind_a_run(&broca, &mut model).await;
    assert!(is_pending(&ask(&broca, "later", "last", QUEUE).await));
    answer.finish().await;
    broca_test_support::wait_for("the due admission task", reached.notified(), String::new).await;

    assert_eq!(take_back(&broca).await, RetractResponse::Retracted);
    assert_eq!(send_status(&broca, "due").await["state"], "retracted");
    resume.notify_one();
    assert_eq!(runs_to_its_end(&broca, &mut model, "later").await, 1111);
    assert!(admissions_of_due(&router).is_empty());
    assert_taken_back(&broca).await;
    model.assert_no_request();
    router.assert_none_live().await;
    stop(broca).await;
}

/// A stop of the due send's run that comes while the run is being admitted waits for the start.
/// The run then ends before its first request. When the start is refused instead, there is no run
/// to stop: the send has ended for its list, or it goes on waiting for a new one and runs later.
#[tokio::test]
async fn a_stop_waits_for_the_start_of_a_due_run_and_ends_it_before_its_first_request() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_commands::a_stop_waits_for_the_start_of_a_due_run_and_ends_it_before_its_first_request",
    ) {
        return;
    }
    for (name, seen, answer) in [
        ("started", None, CancelResponse::Ack),
        ("withdrawn", Some(withdrawn()), CancelResponse::NotActive),
        ("replaced", Some(verified(B)), CancelResponse::NotActive),
    ] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("due-stop-{name}")).await;
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, lists) = start_routed(&computer, &model.url, verified(A), &router).await;
        let open = behind_a_run(&broca, &mut model).await;
        let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
        open.finish().await;
        at_the_vault.await.unwrap();
        let stopped = stopping(&broca);
        // Long enough for the stop to reach the session.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!stopped.is_finished(), "{name}");
        if seen.is_some() {
            lists.serve(Served::Held);
            turn(&broca.trust, seen);
        }
        release.send(()).unwrap();
        assert_eq!(stopped.await.unwrap(), answer, "{name}");
        match name {
            "started" => {
                let status = broca.status_in("due", &["cancelled", "completed"]).await;
                assert_eq!(status["state"], "cancelled", "{status}");
                assert!(journal(&broca.records().await, "due").attempts.is_empty());
                assert!(is_active(
                    &ask(&broca, "later", "last", QUEUE).await,
                    "later"
                ));
                runs_to_its_end(&broca, &mut model, "later").await;
            }
            "withdrawn" => drop(undelivered(&broca, &mut model, None).await),
            _ => {
                assert_eq!(send_status(&broca, "due").await["state"], "pending");
                lists.serve(Served::List(list(Some(B), 2222)));
                assert_eq!(runs_to_its_end(&broca, &mut model, "due").await, 2222);
            }
        }
        model.assert_no_request();
        router.assert_none_live().await;
        stop(broca).await;
    }
}

/// The runner stops while the vault is asked for the due send's run. Nothing was written about the
/// send, so it runs once after the restart, on the account that routing gave it before.
#[tokio::test]
async fn a_due_run_cut_off_by_the_runners_stop_before_its_start_runs_after_the_restart() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_commands::a_due_run_cut_off_by_the_runners_stop_before_its_start_runs_after_the_restart",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("due-runner-stop").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start_routed(&computer, &model.url, verified(A), &router).await;
    let answer = behind_a_run(&broca, &mut model).await;
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    answer.finish().await;
    at_the_vault.await.unwrap();
    let before = log(&broca).await;
    stop(broca).await;
    let _ = release.send(());
    model.assert_no_request();

    let (broca, _lists) = start_routed(&computer, &model.url, verified(A), &router).await;
    assert_eq!(log(&broca).await, before);
    broca.registry.actor_for(&session()).await.unwrap();
    let request = model.next().await;
    assert_eq!(request.texts(), ["hello", "done", "next"]);
    router
        .assert_only_live(&broca, "due", "apikey:deepseek")
        .await;
    request.answering().await.finish().await;
    assert_eq!(broca.ended("due").await["state"], "completed");
    let run = journal(&broca.records().await, "due");
    assert_eq!(run.attempts, [Some(200)]);
    router.assert_none_live().await;
    model.assert_no_request();
    stop(broca).await;
}

/// An interrupt is accepted and stops the running run. Its list is withdrawn before its own run
/// has started, so it ends undelivered in one record, as any other queued send.
#[tokio::test]
async fn an_accepted_interrupt_whose_list_is_withdrawn_when_it_is_due_ends_undelivered() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_commands::an_accepted_interrupt_whose_list_is_withdrawn_when_it_is_due_ends_undelivered",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("due-interrupt").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start_routed(&computer, &model.url, verified(A), &router).await;
    assert!(is_active(&ask(&broca, "r1", "hello", QUEUE).await, "r1"));
    let _open = model.next().await.answering().await;
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    let accepted = ask(&broca, "due", "now", INTERRUPT).await;
    assert!(is_pending(&accepted), "{accepted:?}");
    at_the_vault.await.unwrap();
    broca.status_in("r1", &["cancelled"]).await;
    turn(&broca.trust, Some(withdrawn()));
    release.send(()).unwrap();
    undelivered(&broca, &mut model, None).await;
    router.assert_none_live().await;
    stop(broca).await;
}
