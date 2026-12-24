//! Queued sends that were moved into the running turn (`session.promote`), through the store actor.

use super::*;
use broca_session_store::record::{PromoteOutcome, SendPromoted};

/// The session's first send, `request` under `plan`, which starts the run `r1`.
async fn started(pair: &Pair, request: SubmissionRequest, plan: Arc<PlanManifest>) {
    let reply = pair.send("r1", request, None, Some(plan), None).await;
    assert!(matches!(reply, SendOutcome::Active { .. }), "{reply:?}");
}

/// The record of an answer that promoted `sub-<run>` into `r1`.
fn promoted(run: &str) -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: format!("ask-{run}"),
        caller: "reserved:aft".into(),
        send_id: run.into(),
        submission_id: Some(format!("sub-{run}")),
        outcome: PromoteOutcome::Promoted,
        reason: None,
        run_id: Some("r1".into()),
        at_ms: 1,
    })
}

/// Stops the process while it runs, writes `records` to its session, and starts it again with
/// `script`. The run it cut waits for the restart.
async fn restarted_with(pair: Pair, records: &[Record], script: Vec<Vec<NormalizedEvent>>) -> Pair {
    drop(pair.commands);
    let mut session = pair.served.await.unwrap();
    session.append(records, true).await.unwrap();
    drop(session);
    let executor = Arc::new(store::executor(script, None));
    let (commands, served) = store::reopen(pair.backend, executor.clone(), &pair.parts).await;
    Pair {
        commands,
        served,
        store: executor,
        parts: pair.parts,
        backend: pair.backend,
        gate: None,
    }
}

async fn cancel(pair: &Pair, run_id: &str) {
    let (reply, answer) = oneshot::channel();
    pair.commands
        .send(LineageCmd::Cancel {
            run_id: RunId(run_id.into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), crate::actor::CancelOutcome::Ack);
}

/// The records of the session as a power loss would leave them now, and the submissions still
/// queued. Reading them opens the copy as a writer, whose own record is left out.
async fn stored(pair: &Pair) -> (Vec<Record>, Vec<String>) {
    let backend = pair.backend.power_loss();
    let session = Session::load(
        &backend,
        SessionAddr(store::ADDR.into()),
        &store::triple(),
        &store::deployment(),
    )
    .await
    .unwrap();
    let records = session.open_log_records().await.unwrap();
    let queue = session.operations.queue.iter();
    (
        records
            .into_iter()
            .map(|(_, record)| record)
            .filter(|record| !matches!(record, Record::WriterOpened(_)))
            .collect(),
        queue.map(|send| send.submission_id.clone()).collect(),
    )
}

fn runs(records: &[Record]) -> Vec<&str> {
    let starts = records.iter().filter_map(|record| match record {
        Record::RunStart(start) => Some(start.run_id.as_str()),
        _ => None,
    });
    starts.collect()
}

/// `run_id` sent again under the key it was sent with, with the list `order`.
async fn aft_send(pair: &Pair, run_id: &str, text: &str, order: &Value) -> SendOutcome {
    let request = from(module(AFT), text);
    pair.send(run_id, request, Some(order.clone()), None, Some(run_id))
        .await
}

fn is_pending(outcome: SendOutcome) {
    assert!(
        matches!(outcome, SendOutcome::Pending { .. }),
        "{outcome:?}"
    );
}

/// A promoted send whose run ends after a restart, before another step, starts a turn of its own,
/// from the place it had in the queue: the turn of the send ahead of it doesn't take it. Its own
/// list would have kept it waiting, and its time has passed. Until then a retry with the list it
/// was sent with is still answered `pending`.
#[tokio::test]
async fn a_promoted_send_starts_the_next_turn_from_its_place() {
    let pair = Pair::new(hello(), true, Cipher::None).await;
    started(&pair, from(core(), "first"), plan()).await;
    let expires = broca_core::clock::epoch_millis().unwrap() + EXPIRY_MS;
    let order = json!({"modes": ["tool_result"], "expires_at_ms": expires});
    is_pending(
        pair.send("ahead", from(core(), "but first"), None, None, None)
            .await,
    );
    is_pending(aft_send(&pair, "early", "read this", &order).await);
    is_pending(aft_send(&pair, "stale", "or this", &order).await);
    is_pending(
        pair.send("late", from(core(), "and later"), None, None, None)
            .await,
    );
    let answers = ["a1", "a2", "a3"].map(|mid| store::text_step(mid, "done"));
    let pair = restarted_with(pair, &[promoted("early")], answers.into()).await;
    past(expires).await;
    is_pending(aft_send(&pair, "early", "read this", &order).await);
    let other = json!({"modes": ["steer", "idle_start"]});
    let changed = aft_send(&pair, "early", "read this", &other).await;
    assert!(
        matches!(
            changed,
            SendOutcome::DeliveryRefused { .. } | SendOutcome::SendIdReuse { .. }
        ),
        "{changed:?}"
    );
    cancel(&pair, "r1").await;
    pair.idle().await;
    let (records, queue) = stored(&pair).await;
    assert_eq!(runs(&records), ["r1", "ahead", "early", "late"]);
    assert!(queue.is_empty(), "{queue:?}");
    let ended = records.iter().filter_map(|record| match record {
        Record::SendEnded(end) => Some(end.submission_id.as_str()),
        _ => None,
    });
    assert_eq!(ended.collect::<Vec<_>>(), ["sub-stale"]);
    assert!(matches!(
        aft_send(&pair, "early", "read this", &order).await,
        SendOutcome::Finished { .. }
    ));
}

/// A promoted send still belongs to its sender: a newer send with its dedupe key replaces it, and
/// its sender can withdraw it.
#[tokio::test]
async fn a_promoted_send_can_be_replaced_and_withdrawn() {
    let pair = Pair::new(hello(), true, Cipher::None).await;
    started(&pair, from(core(), "first"), plan()).await;
    let order = json!({"modes": ["tool_result"], "dedupe_key": "status"});
    let other = json!({"modes": ["tool_result"]});
    is_pending(aft_send(&pair, "old", "3 files", &order).await);
    is_pending(aft_send(&pair, "gone", "never mind", &other).await);
    let answers = [promoted("old"), promoted("gone")];
    let pair = restarted_with(pair, &answers, hello()).await;
    is_pending(aft_send(&pair, "new", "4 files", &order).await);
    assert_eq!(stored(&pair).await.1, ["sub-gone", "sub-new"]);
    assert_eq!(
        store::retract(&pair.commands, "sub-gone").await,
        crate::actor::RetractOutcome::Retracted
    );
    let replaced = aft_send(&pair, "old", "3 files", &order).await;
    assert!(
        matches!(
            &replaced,
            SendOutcome::SendEnded {
                reason: broca_records::record::SendEndReason::Superseded { by },
                ..
            } if by.0 == "sub-new"
        ),
        "{replaced:?}"
    );
    cancel(&pair, "r1").await;
    pair.idle().await;
    let (records, queue) = stored(&pair).await;
    assert_eq!(runs(&records), ["r1"]);
    assert_eq!(
        queue,
        ["sub-new"],
        "it wasn't promoted, so it waits for a run"
    );
}
