//! Queued sends whose model list was withdrawn or replaced by the time their turn comes: they run
//! once under the list in force, or end undelivered in one record, which every answer about them
//! repeats, also after a restart.

use super::final_check::{runs_to_its_end, start as start_routed, stop, two_keys, Router};
use super::*;

/// r1 is half answered, with `due` queued behind it.
pub(super) async fn behind_a_run(broca: &Broca, model: &mut Model) -> OpenResponse {
    assert!(is_active(&ask(broca, "r1", "hello", QUEUE).await, "r1"));
    let answer = model.next().await.answering().await;
    let queued = ask(broca, "due", "next", QUEUE).await;
    assert!(is_pending(&queued), "{queued:?}");
    answer
}

/// Ends r1, after which the queued send is due.
pub(super) async fn end_r1(broca: &Broca, answer: OpenResponse) {
    answer.finish().await;
    assert_eq!(broca.ended("r1").await["state"], "completed");
}

/// Waits until the list has been asked for `count` times in all.
pub(super) async fn reads(lists: &Lists, count: u64) {
    broca_test_support::wait_until("the list is being read", || async {
        let reads = lists.reads();
        (reads == count).then_some(()).ok_or(format!("{reads}"))
    })
    .await;
}

pub(super) async fn send_status(broca: &Broca, id: &str) -> Value {
    match broca.registry.send_status(&session(), id, None).await {
        Ok(status) => serde_json::to_value(status).unwrap(),
        Err(ServeError::SendEnded {
            submission_id,
            outcome,
            reason,
            cause,
            detail,
        }) => {
            let reply = broca_wire::ordered_send_ended_reply_with_detail(
                &submission_id,
                outcome,
                reason,
                cause,
                detail.as_deref(),
            );
            serde_json::to_value(reply).unwrap()
        }
        Err(ServeError::SendRetracted { submission_id }) => {
            json!({"state": "retracted", "submission_id": submission_id})
        }
        Err(error) => panic!("{error:?}"),
    }
}

/// How the queued send `due` ended without a run: its one retraction, with no other record of an
/// end and no start.
fn only_end(records: &[Record]) -> &broca_session_store::record::Retraction {
    let mut ends = records.iter().filter_map(|record| match record {
        Record::Retraction(retraction) => Some(retraction),
        Record::SendEnded(_) => panic!("{record:?}"),
        Record::RunStart(start) if start.run_id == "due" => panic!("{record:?}"),
        _ => None,
    });
    let end = ends.next().expect("the send has ended");
    assert!(ends.next().is_none(), "one record ends the send");
    assert_eq!(end.submission_id, "sub-due");
    end
}

#[tokio::test]
async fn pending_ends_due_turns_using_only_settings_frozen_before_the_turn() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_turns::pending_ends_due_turns_using_only_settings_frozen_before_the_turn",
    ) {
        return;
    }
    for remembered in [false, true] {
        for (frozen, at_start) in [(true, false), (false, false), (false, true)] {
            let _list = install_catalog(list(Some(A), 1111));
            let label = format!("pending-due-{remembered}-{frozen}-{at_start}");
            let mut computer = Computer::new(&label).await;
            computer.sign_ins = two_keys();
            let mut model = Model::start().await;
            let router = Arc::<Router>::default();
            let lists = Lists::new();
            let routing = Arc::new(RoutingClient::new(router.clone(), Default::default()));
            let broca = computer
                .start_with(&model.url, verified(A), |executor, trust| {
                    assert!(lists.trust.set(trust.clone()).is_ok());
                    let list = SendList::new(trust.reader.clone(), Source(lists.clone()));
                    if frozen {
                        list.test_frozen_due_id(A);
                    }
                    executor.with_routing(routing).with_send_list(list)
                })
                .await;
            let answer = behind_a_run(&broca, &mut model).await;
            let release = if at_start {
                let (at_vault, release) = computer.vault.hold_next_scoped_read();
                end_r1(&broca, answer).await;
                at_vault.await.unwrap();
                router.assert_only_admitted("due", "apikey:key-a").await;
                Some(release)
            } else {
                if remembered {
                    remember_withdrawal(&broca.trust).await;
                }
                turn(&broca.trust, Some(pending_after_reset()));
                end_r1(&broca, answer).await;
                None
            };
            if let Some(release) = release {
                if remembered {
                    remember_withdrawal(&broca.trust).await;
                }
                turn(&broca.trust, Some(pending_after_reset()));
                release.send(()).unwrap();
            }

            let status = broca.ended("due").await;
            let records = broca.records().await;
            let terminal = only_end(&records);
            if frozen {
                let ended = terminal.ended.as_ref().unwrap();
                assert_eq!(ended.reason, json!({"kind": "catalog_withdrawn"}));
                assert_eq!(status["error"]["provider_code"], "catalog_withdrawn");
                assert_eq!(status["error"]["cause"], "model_list_replaced");
                let error = json!({
                    "class": "transient",
                    "message": "The model list changed. Nothing was sent.",
                    "provider_code": "catalog_withdrawn",
                    "cause": "model_list_replaced",
                });
                assert_eq!(
                    terminal.failure,
                    Some(json!({"run_id": "due", "error": error}))
                );
                let send = send_status(&broca, "due").await;
                assert_eq!(send["state"], "not_delivered");
                let answers = broca.answers("due").await;
                assert_ended_without_request(&answers, &error, ended.at_ms);
                if !remembered {
                    capture_sample("pending-frozen-due", &json!({"send": send, "run": answers}));
                }
            } else {
                assert!(terminal.ended.is_none(), "{terminal:?}");
                assert_eq!(status["error"]["provider_code"], "transient", "{status}");
                assert!(status["error"].get("cause").is_none());
                assert_eq!(send_status(&broca, "due").await["state"], "finished");
            }
            assert_one_answers_usage(&broca.ended("r1").await);
            model.assert_no_request();
            router.assert_none_live().await;
            assert_eq!(lists.reads(), 0);
            assert_downgrade_after_reset(&broca.trust, remembered).await;
            assert_eq!(broca.records().await, records);
            broca.stop().await;
        }
    }
}

/// The error of a run that never started for `cause`, as the contract's samples give it. They have
/// none for a list that could not be checked.
fn never_ran(cause: Option<&str>) -> Value {
    let samples: Value = serde_json::from_str(include_str!(
        "../../../../../../../tests/fixtures/catalog-trust/catalog-withdrawn.json"
    ))
    .unwrap();
    let runs = samples["runs"].as_array().unwrap().iter();
    runs.filter(|case| case.get("send_status").is_some())
        .map(|case| case["status"]["error"].clone())
        .find(|error| error["cause"].as_str() == cause)
        .unwrap_or_else(|| {
            assert_eq!(cause, Some("trust_record_unreadable"));
            json!({
                "class": "transient",
                "message": "The model list could not be checked. Nothing was sent.",
                "provider_code": "catalog_withdrawn",
                "cause": cause,
            })
        })
}

/// Checks that `due` ended undelivered for `cause` and that every answer says so, and returns the
/// answers.
pub(super) async fn undelivered(broca: &Broca, model: &mut Model, cause: Option<&str>) -> Value {
    let mut answers = broca.answers("due").await;
    let records = broca.records().await;
    let end = only_end(&records);
    let ended = end.ended.as_ref().unwrap();
    assert_eq!(ended.reason, json!({"kind": "catalog_withdrawn"}));
    let error = never_ran(cause);
    assert_eq!(
        end.failure,
        Some(json!({"run_id": "due", "error": error.clone()}))
    );
    assert_ended_without_request(&answers, &error, ended.at_ms);

    let send = send_status(broca, "due").await;
    assert_eq!(send["state"], "not_delivered", "{send}");
    assert_eq!(send["reason"], "catalog_withdrawn", "{send}");
    assert_eq!(send["submission_id"], "sub-due", "{send}");
    assert_eq!(send["run_id"], "due", "{send}");
    model.assert_no_request();
    answers["send"] = send;
    answers
}

/// [`undelivered`], and the same send, made again, is answered from the record.
async fn ends_undelivered(broca: &Broca, model: &mut Model, cause: Option<&str>) -> Value {
    let answers = undelivered(broca, model, cause).await;
    let before = log(broca).await;
    let again = ask(broca, "due", "next", QUEUE).await;
    let Err(ServeError::SendEnded {
        outcome, reason, ..
    }) = &again
    else {
        panic!("{again:?}");
    };
    assert_eq!(
        (*outcome, *reason),
        ("not_delivered", Some("catalog_withdrawn"))
    );
    assert_eq!(log(broca).await, before);
    model.assert_no_request();
    answers
}

/// A send is queued under one list, which is withdrawn before another one replaces it. When its
/// turn comes it runs once, with settings that are frozen then for the first time, from the new
/// list. It may wait longer for that list than a new send does. A send that comes meanwhile isn't
/// refused for that: it is queued behind.
#[tokio::test]
async fn a_queued_send_runs_once_on_the_list_in_force_when_its_turn_comes() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_turns::a_queued_send_runs_once_on_the_list_in_force_when_its_turn_comes",
    ) {
        return;
    }
    for slow in [false, true] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("due-recovered-{slow}")).await;
        let mut model = Model::start().await;
        let (broca, lists) = start(&computer, &model.url, verified(A)).await;
        let answer = behind_a_run(&broca, &mut model).await;
        let records = broca.records().await;
        let queued = records
            .iter()
            .find(|record| matches!(record, Record::QueuedSend(_)))
            .unwrap();
        let queued = format!("{queued:?}");
        assert!(!queued.contains(A) && !queued.contains("1111"), "{queued}");

        turn(&broca.trust, Some(withdrawn()));
        let refusal = refused(ask(&broca, "new", "stop", QUEUE).await);
        assert_eq!(refusal["code"], "catalog_withdrawn");
        turn(&broca.trust, Some(verified(B)));
        lists.serve(if slow {
            Served::Held
        } else {
            Served::List(list(Some(B), 2222))
        });
        end_r1(&broca, answer).await;
        let mut runs = vec!["due"];
        if slow {
            reads(&lists, 1).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            assert_eq!(send_status(&broca, "due").await["state"], "pending");
            let served = async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                lists.serve(Served::List(list(Some(B), 2222)));
            };
            let (later, ()) = tokio::join!(ask(&broca, "later", "last", QUEUE), served);
            assert!(is_pending(&later), "{later:?}");
            runs.push("later");
        }
        for run in runs {
            assert_eq!(runs_to_its_end(&broca, &mut model, run).await, 2222);
            let journal = journal(&broca.records().await, run);
            assert_eq!(journal.trust_id.as_deref(), Some(B));
            assert_eq!(journal.attempts, [Some(200)]);
        }
        assert_eq!(lists.reads(), 1);
        model.assert_no_request();
        broca.stop().await;
    }
}

/// The new list doesn't serve the send's model. Its turn ends with the error that a new send for
/// the model gets, in the record of any other refused turn.
#[tokio::test]
async fn a_queued_send_whose_model_is_gone_ends_with_a_new_sends_error() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_turns::a_queued_send_whose_model_is_gone_ends_with_a_new_sends_error",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("due-no-model").await;
    let mut model = Model::start().await;
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    let answer = behind_a_run(&broca, &mut model).await;
    lists.serve(Served::List(list_of(
        Some(B),
        "anthropic",
        "@ai-sdk/anthropic",
        2222,
    )));
    turn(&broca.trust, Some(verified(B)));
    end_r1(&broca, answer).await;

    let status = broca.ended("due").await;
    let direct = ask(&broca, "direct", "next", QUEUE).await.unwrap_err();
    let direct = serde_json::to_value(admission_refusal(&direct).unwrap()).unwrap();
    assert_eq!(status["error"]["provider_code"], direct["code"], "{status}");
    assert_eq!(status["error"]["message"], direct["message"], "{status}");
    let message = direct["message"].as_str().unwrap();
    assert!(message.contains("is not in the model catalog"), "{message}");
    assert!(status.get("awaits").is_none(), "{status}");
    let records = broca.records().await;
    assert!(only_end(&records).ended.is_none());
    assert_eq!(send_status(&broca, "due").await["state"], "finished");
    model.assert_no_request();
    broca.stop().await;
}

/// The list may not be used when the turn comes, right after the run before it or at the next
/// start of the runner. The send ends undelivered and never runs, whatever becomes of the list.
#[tokio::test]
async fn a_queued_send_whose_list_may_not_be_used_ends_undelivered_for_good() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_turns::a_queued_send_whose_list_may_not_be_used_ends_undelivered_for_good",
    ) {
        return;
    }
    let refresh_failed = Some("model_list_refresh_failed");
    for (name, seen, served, cause) in [
        ("withdrawn", Some(withdrawn()), Served::Nothing, None),
        ("page", Some(verified(B)), Served::Withdrawn, None),
        ("failed", Some(verified(B)), Served::Nothing, refresh_failed),
        (
            "unreadable",
            None,
            Served::Nothing,
            Some("trust_record_unreadable"),
        ),
    ] {
        for restarted in [false, true] {
            let _list = install_catalog(list(Some(A), 1111));
            let computer = Computer::new(&format!("due-{name}-{restarted}")).await;
            let mut model = Model::start().await;
            let (mut broca, mut lists) = start(&computer, &model.url, verified(A)).await;
            let answer = behind_a_run(&broca, &mut model).await;
            if restarted {
                // The turn is due, and the runner stops before it has a list for it.
                turn(&broca.trust, Some(verified(B)));
                lists.serve(Served::Held);
                end_r1(&broca, answer).await;
                reads(&lists, 1).await;
                assert_eq!(send_status(&broca, "due").await["state"], "pending");
                broca.stop().await;
                (broca, lists) = start(&computer, &model.url, verified(A)).await;
                turn(&broca.trust, seen.clone());
                lists.serve(served.clone());
                broca.registry.actor_for(&session()).await.unwrap();
            } else {
                turn(&broca.trust, seen.clone());
                lists.serve(served.clone());
                end_r1(&broca, answer).await;
            }
            let live = ends_undelivered(&broca, &mut model, cause).await;
            if name == "failed" && restarted {
                capture_sample("queued-refresh-failed", &live);
            }
            broca.stop().await;

            let (broca, _lists) = start(&computer, &model.url, verified(A)).await;
            broca.registry.actor_for(&session()).await.unwrap();
            let read = ends_undelivered(&broca, &mut model, cause).await;
            assert_eq!(read, live, "{name}, {restarted}");
            // The chat goes on, with nothing of the send that was never delivered.
            let later = ask(&broca, "later", "last", QUEUE).await;
            assert!(is_active(&later, "later"), "{later:?}");
            let request = model.next().await;
            assert_eq!(request.texts(), ["hello", "done", "last"]);
            request.answering().await.finish().await;
            broca.ended("later").await;
            assert_eq!(send_status(&broca, "due").await, live["send"]);
            broca.stop().await;
        }
    }
}

/// The runner stops while a due turn waits for its list, and nothing was written about it. The turn
/// runs after the restart, when the list may be used again.
#[tokio::test]
async fn a_due_turn_cut_off_before_its_end_runs_after_the_restart() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_turns::a_due_turn_cut_off_before_its_end_runs_after_the_restart",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("due-cut").await;
    let mut model = Model::start().await;
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    let answer = behind_a_run(&broca, &mut model).await;
    turn(&broca.trust, Some(verified(B)));
    lists.serve(Served::Held);
    end_r1(&broca, answer).await;
    reads(&lists, 1).await;
    broca.stop().await;

    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    broca.registry.actor_for(&session()).await.unwrap();
    assert_eq!(runs_to_its_end(&broca, &mut model, "due").await, 1111);
    let run = journal(&broca.records().await, "due");
    assert_eq!(run.trust_id.as_deref(), Some(A));
    assert_eq!(run.attempts, [Some(200)]);
    assert_eq!(lists.reads(), 0);
    broca.stop().await;
}

/// No list is to be had, though none was proved to be replaced: none is saved, or an older Model
/// Catalog answers and the saved one has an id. The turn sends nothing and goes on waiting, as for
/// any helper that is away, and runs under the list that comes.
#[tokio::test]
async fn a_due_turn_without_any_list_waits_for_one() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_turns::a_due_turn_without_any_list_waits_for_one",
    ) {
        return;
    }
    for (older, has_list) in [(false, false), (true, true)] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("due-none-{older}")).await;
        let mut model = Model::start().await;
        let (broca, lists) = start(&computer, &model.url, verified(A)).await;
        let answer = behind_a_run(&broca, &mut model).await;
        if older {
            broca.trust.answer_legacy();
        }
        if !has_list {
            broca_catalog::install_global_catalog_cache(Arc::new(CatalogCache::empty()));
        }
        broca.trust.expire_permission();
        let waits = broca_test_support::LogCapture::observe(|event| {
            event.message() == "a queued send waits: its run was refused only for the moment"
        });
        end_r1(&broca, answer).await;
        broca_test_support::wait_until("the turn is refused for the moment", || async {
            let lines = waits.events().len();
            (lines == 1).then_some(()).ok_or(format!("{lines} lines"))
        })
        .await;
        assert!(lists.reads() >= 1);
        assert_eq!(send_status(&broca, "due").await["state"], "pending");
        model.assert_no_request();

        let id = if older { None } else { Some(A) };
        lists.serve(Served::List(list(id, 2222)));
        assert_eq!(runs_to_its_end(&broca, &mut model, "due").await, 2222);
        let run = journal(&broca.records().await, "due");
        assert_eq!(run.trust_id.as_deref(), id);
        broca.stop().await;
    }
}

/// The list ends while the due turn waits for its sign-in, after routing gave it an account. The
/// account is given back. The turn ends undelivered in one record without a start, or starts wholly
/// under the list that replaced it.
#[tokio::test]
async fn a_list_that_ends_during_the_sign_in_starts_no_turn_under_it() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_turns::a_list_that_ends_during_the_sign_in_starts_no_turn_under_it",
    ) {
        return;
    }
    let refresh_failed = Some("model_list_refresh_failed");
    for (name, seen, cause) in [
        ("withdrawn", Some(withdrawn()), None),
        ("failed", Some(verified(B)), refresh_failed),
        ("unreadable", None, Some("trust_record_unreadable")),
        ("replaced", Some(verified(B)), None),
    ] {
        let _list = install_catalog(list(Some(A), 1111));
        let mut computer = Computer::new(&format!("due-sign-in-{name}")).await;
        computer.sign_ins = two_keys();
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, lists) = start_routed(&computer, &model.url, verified(A), &router).await;
        let answer = behind_a_run(&broca, &mut model).await;
        // The session answers nothing about r1 while the next run is being admitted.
        let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
        answer.finish().await;
        at_the_vault.await.unwrap();
        router.assert_only_admitted("due", "apikey:key-a").await;
        router.pick(1);
        turn(&broca.trust, seen);
        if name == "replaced" {
            lists.serve(Served::List(list(Some(B), 2222)));
        }
        release.send(()).unwrap();
        if name == "replaced" {
            let request = model.next().await;
            assert_eq!(request.body["max_tokens"], 2222);
            router.assert_only_live(&broca, "due", "apikey:key-b").await;
            request.answering().await.finish().await;
            assert_eq!(broca.ended("due").await["state"], "completed");
            let run = journal(&broca.records().await, "due");
            assert_eq!(run.trust_id.as_deref(), Some(B));
        } else {
            ends_undelivered(&broca, &mut model, cause).await;
        }
        router.assert_none_live().await;
        stop(broca).await;
    }
}

/// An idle-start send is already queued while its sender waits for the run's admission. If the
/// final list check refuses the start, answer the sender and recheck the send without a backoff.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn an_idle_start_whose_list_changes_answers_pending_and_is_rechecked_at_once() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_turns::an_idle_start_whose_list_changes_answers_pending_and_is_rechecked_at_once",
    ) {
        return;
    }
    for replaced in [true, false] {
        let _list = install_catalog(list(Some(A), 1111));
        let mut computer = Computer::new(&format!("due-idle-start-{replaced}")).await;
        computer.sign_ins = two_keys();
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, lists) = start_routed(&computer, &model.url, verified(A), &router).await;
        let state = computer.state();
        std::fs::write(state.join("test-clock"), r#"{"now_ms":1000000}"#).unwrap();
        let leases = Arc::new(broca_core::FileLeaseStore::new(state.join("leases")));
        let retention = broca_module::retention::RetentionService::new(&state, leases).unwrap();
        broca.registry.set_retention_service(Arc::new(retention));
        let waits = broca_test_support::LogCapture::observe(|event| {
            event.message() == "a queued send waits: its run was refused only for the moment"
        });

        let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
        let sender = broca.clone();
        let mut send = tokio::spawn(async move { ask(&sender, "due", "next", IDLE_START).await });
        broca_test_support::wait_for("the due admission to reach the vault", at_the_vault, || {
            "no scoped read was held".into()
        })
        .await
        .unwrap();
        router.assert_only_admitted("due", "apikey:key-a").await;
        if send.is_finished() {
            panic!(
                "the sender was answered while its run was still being admitted: {:?}",
                (&mut send).await
            );
        }
        if replaced {
            lists.serve(Served::Held);
            turn(&broca.trust, Some(verified(B)));
            router.pick(1);
        } else {
            turn(&broca.trust, Some(withdrawn()));
        }
        release.send(()).unwrap();

        let answer = broca_test_support::wait_for("the idle-start sender's reply", send, || {
            format!("{} list reads", lists.reads())
        })
        .await
        .unwrap();
        assert_eq!(
            answer.unwrap(),
            SendResponse::Pending {
                submission_id: "sub-due".into(),
                send_awaits: None
            }
        );

        if replaced {
            reads(&lists, 1).await;
            assert_eq!(send_status(&broca, "due").await["state"], "pending");
            model.assert_no_request();
            lists.serve(Served::List(list(Some(B), 2222)));
            assert_eq!(runs_to_its_end(&broca, &mut model, "due").await, 2222);
            let run = journal(&broca.records().await, "due");
            assert_eq!(run.trust_id.as_deref(), Some(B));
            assert_eq!(run.attempts, [Some(200)]);
        } else {
            undelivered(&broca, &mut model, None).await;
            assert_eq!(lists.reads(), 0);
        }
        assert!(
            waits.events().is_empty(),
            "a list change started a helper wait"
        );
        router.assert_none_live().await;
        stop(broca).await;
    }
}

/// The list is withdrawn after the turn's start was written and before its first request. The run
/// ends for that, and the send stays delivered: it is the run's turn.
#[tokio::test]
async fn a_list_withdrawn_after_the_start_ends_the_run_of_a_delivered_send() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::due_turns::a_list_withdrawn_after_the_start_ends_the_run_of_a_delivered_send",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("due-started").await;
    let mut model = Model::start().await;
    let (broca, _lists) = start(&computer, &model.url, verified(A)).await;
    let answer = behind_a_run(&broca, &mut model).await;
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    answer.finish().await;
    at_the_vault.await.unwrap();
    // The permission has expired, so the first answer is the one before the start.
    broca.trust.expire_permission();
    broca.trust.withdraw_after_answers(1);
    release.send(()).unwrap();

    let answers = broca.answers("due").await;
    model.assert_no_request();
    let records = broca.records().await;
    let run = journal(&records, "due");
    assert_ended_without_request(&answers, &sampled(None), run.ended_at_ms.unwrap());
    assert_eq!(run.trust_id.as_deref(), Some(A));
    assert!(run.attempts.is_empty());
    let ends = |record: &Record| matches!(record, Record::Retraction(_) | Record::SendEnded(_));
    assert!(!records.iter().any(ends));
    let send = send_status(&broca, "due").await;
    assert_eq!(send["state"], "finished", "{send}");
    assert_eq!(send["delivered"]["ref"], "due", "{send}");
    broca.stop().await;
}
