use broca_session_store::record::{HarnessFrozen, HarnessThawed, Retention, RetentionEvent};

use super::*;

const WAITING: &str = "sub-waiting";
const ORDINARY: &str = "sub-ordinary";
// After both the fixture's test time and the wall-clock stamps on the synthetic run's records.
const RELEASE_AT: u64 = 4_000_000_000_000;

async fn release(actor: &mut Actor) {
    actor
        .release(None, &Default::default(), None)
        .await
        .unwrap_or_else(|error| panic!("release refused: {error:?}"));
}

async fn records(actor: &Actor) -> Vec<Record> {
    actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect()
}

fn assert_plain_retraction(end: &Retraction) {
    assert_eq!(end.submission_id, WAITING);
    assert!(end.ended.is_none());
    assert!(end.failure.is_none());
}

async fn reach_deletion_deadline(actor: &mut Actor) {
    let (_sender, receiver) = mpsc::unbounded_channel();
    let mut commands = receiver.into();
    let exit = tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        actor.serve_until_exit(&mut commands, None, None, None, None),
    )
    .await
    .expect("the released session reached its deletion deadline");
    let Exit::Expired(due) = exit else {
        panic!(
            "the released session closed without reaching deletion: {}",
            exit.close_reason()
        );
    };
    assert_eq!(
        due,
        RELEASE_AT.max(actor.session.open_log_activity_ms().unwrap_or(0))
    );
    assert!(actor.session.operations().queue.is_empty());
    assert_no_wait(actor);
}

#[tokio::test]
async fn release_retracts_a_solitary_opt_in_and_an_ambiguous_id_once_in_its_write() {
    for duplicate in [false, true] {
        for capable in [false, true] {
            let fixture = Fixture::new("release-only");
            fixture.time(RELEASE_AT);
            let (executor, mut actor) = fixture.actor(vec![], &[], None, false).await;
            let replay = capable.then(|| enable_replay(&mut actor, executor.clone()));
            if duplicate {
                // This ordinary entry could start a run but shares its ID with a send that
                // opted into waiting for an account.
                enqueue(&mut actor, WAITING, false, None, false).await;
            }
            enqueue(&mut actor, WAITING, true, None, false).await;
            let before = records(&actor).await.len();

            release(&mut actor).await;

            let log = records(&actor).await;
            let [Record::Retention(released), Record::Retraction(retracted)] = &log[before..]
            else {
                panic!("release did not write exactly one retraction for the ID");
            };
            assert_eq!(released.event, RetentionEvent::Released);
            assert_plain_retraction(retracted);
            assert!(!actor.session.unsynced());
            reach_deletion_deadline(&mut actor).await;
            if let Some(replay) = replay {
                assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
                assert!(replay.submissions.lock().unwrap().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn release_keeps_the_ordinary_send_on_either_side_of_an_opt_in() {
    for (opted_in_first, duplicate) in [(false, false), (true, false), (true, true)] {
        for capable in [false, true] {
            let fixture = Fixture::new("release-mixed");
            fixture.time(RELEASE_AT);
            let (executor, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
            let replay = capable.then(|| enable_replay(&mut actor, executor.clone()));
            let order = if opted_in_first {
                [WAITING, ORDINARY]
            } else {
                [ORDINARY, WAITING]
            };
            for id in order {
                if id == WAITING && duplicate {
                    enqueue(&mut actor, WAITING, false, None, false).await;
                }
                enqueue(&mut actor, id, id == WAITING, None, false).await;
            }
            if !duplicate {
                actor
                    .session
                    .append(&[account_wait(WAITING)], true)
                    .await
                    .unwrap();
            }

            release(&mut actor).await;

            assert_eq!(
                actor.session.operations().queue.len(),
                2 + usize::from(duplicate)
            );
            assert!(
                matches!(actor.first_to_drain().await, Ok(crate::store_actor::FirstToDrain::Ready(first, _)) if first == ORDINARY)
            );
            assert!(matches!(
                actor
                    .queued_run_starts(Some(&RunId("ordinary".into())))
                    .await
                    .unwrap(),
                QueueRunStarts::OnlyThisSend
            ));
            reach_deletion_deadline(&mut actor).await;
            let (started, retractions) = started_and_ended(&actor.session).await;
            assert_eq!(started, ["ordinary"]);
            assert_eq!(retractions.len(), 1);
            assert_plain_retraction(&retractions[0]);
            let log = records(&actor).await;
            let finished = log
                .iter()
                .position(
                    |record| matches!(record, Record::RunEnd(end) if end.run_id == "ordinary"),
                )
                .unwrap();
            let retracted = log
                .iter()
                .position(|record| matches!(record, Record::Retraction(_)))
                .unwrap();
            assert!(finished < retracted);
            if let Some(replay) = replay {
                assert_eq!(
                    *replay.submissions.lock().unwrap(),
                    [SubmissionId(ORDINARY.into())]
                );
            }
        }
    }
}

#[tokio::test]
async fn first_drain_retracts_the_opt_in_left_in_a_reopened_released_session() {
    for plain in [false, true] {
        let fixture = Fixture::new("release-reopen");
        fixture.time(RELEASE_AT);
        if plain {
            Session::create(
                fixture.backend,
                SessionAddr(actor_tests::ADDR.into()),
                actor_tests::triple(),
                &DeploymentKey::unloaded(None),
                false,
            )
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        }
        let (_, mut closed) = fixture.actor(vec![], &[], None, plain).await;
        enqueue(&mut closed, WAITING, true, None, false).await;
        // Model the durable state left by an earlier release that could not clean up the queue.
        closed
            .session
            .append(
                &[
                    account_wait(WAITING),
                    Record::Retention(Retention {
                        event: RetentionEvent::Released,
                        at_ms: RELEASE_AT,
                        policy: None,
                    }),
                ],
                true,
            )
            .await
            .unwrap();
        closed.session.close().await.unwrap();

        let (executor, mut reopened) = fixture.actor(vec![], &[], None, true).await;
        let replay = enable_replay(&mut reopened, executor);
        assert!(reopened.is_queued(WAITING));
        assert!(matches!(
            reopened.first_to_drain().await,
            Ok(crate::store_actor::FirstToDrain::Empty)
        ));
        assert!(matches!(
            reopened.queued_run_starts(None).await.unwrap(),
            QueueRunStarts::None
        ));
        reach_deletion_deadline(&mut reopened).await;
        let (started, retractions) = started_and_ended(&reopened.session).await;
        assert!(started.is_empty());
        assert_eq!(retractions.len(), 1);
        assert_plain_retraction(&retractions[0]);
        assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn release_defers_plain_retraction_while_frozen() {
    let fixture = Fixture::new("release-frozen");
    fixture.time(RELEASE_AT);
    let (_, mut actor) = fixture.actor(vec![], &[], None, false).await;
    enqueue(&mut actor, WAITING, true, None, false).await;
    actor
        .append_own(Record::HarnessFrozen(HarnessFrozen {
            move_id: "release-test-move".into(),
            request_key: "release-test-freeze".into(),
        }))
        .await
        .unwrap();

    release(&mut actor).await;
    actor.drain().await;

    assert!(actor.is_queued(WAITING));
    assert_no_wait(&mut actor);
    assert!(started_and_ended(&actor.session).await.1.is_empty());

    actor
        .append_own(Record::HarnessThawed(HarnessThawed {
            move_id: "release-test-move".into(),
            request_key: "release-test-thaw".into(),
        }))
        .await
        .unwrap();
    reach_deletion_deadline(&mut actor).await;
    let (_, retractions) = started_and_ended(&actor.session).await;
    assert_eq!(retractions.len(), 1);
    assert_plain_retraction(&retractions[0]);
}

#[tokio::test]
async fn vault_and_expiry_end_released_opt_ins_at_the_next_drain_not_by_a_wake() {
    let fixture = Fixture::new("release-deadlines");
    fixture.time(RELEASE_AT);
    let (executor, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    let replay = enable_replay(&mut actor, executor);
    let expiry = RELEASE_AT + 60_000;
    enqueue(
        &mut actor,
        "sub-expiry",
        true,
        Some(json!({
            "modes": ["idle_start"], "expires_at_ms": expiry,
        })),
        false,
    )
    .await;
    enqueue(&mut actor, "sub-vault", true, None, false).await;
    actor
        .append_own(vault_wait("sub-vault", RELEASE_AT))
        .await
        .unwrap();
    enqueue(&mut actor, ORDINARY, false, None, false).await;
    let vault_due = RELEASE_AT + cortexkit_role_llm_runner::send::CREDENTIAL_VAULT_WAIT_MS;
    assert_eq!(actor.vault_wait_deadline(), Some(vault_due));

    release(&mut actor).await;
    assert_eq!(actor.vault_wait_deadline(), None);
    assert_eq!(actor.queued_send_deadline(), None);
    assert!(!actor.idle_holds().contains(&"queued_send_wait"));
    assert_eq!(actor.session.operations().queue.len(), 3);

    // Both deadlines pass after release without an event that drains the queue.
    fixture.time(vault_due);
    assert_eq!(actor.vault_wait_deadline(), None);
    assert_eq!(actor.session.operations().queue.len(), 3);
    reach_deletion_deadline(&mut actor).await;

    let log = records(&actor).await;
    let expiry_ends: Vec<_> = log
        .iter()
        .filter_map(|record| match record {
            Record::SendEnded(end) if end.submission_id == "sub-expiry" => Some(&end.reason),
            _ => None,
        })
        .collect();
    assert_eq!(expiry_ends, [&Some(json!({"kind": "expired"}))]);
    let (started, retractions) = started_and_ended(&actor.session).await;
    assert_eq!(started, ["ordinary"]);
    assert_eq!(retractions.len(), 1);
    assert_eq!(retractions[0].submission_id, "sub-vault");
    assert_eq!(
        retractions[0].ended.as_ref().unwrap().reason,
        json!({"kind": "credential_vault_unavailable"})
    );
    assert_eq!(
        *replay.submissions.lock().unwrap(),
        [SubmissionId(ORDINARY.into())]
    );
}
