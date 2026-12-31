use super::*;
use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};
use crate::store_run_events::{RoutedRunEnd, RunEventSink};
use broca_records::session_storage::StorageClass;
use broca_session_store::record::Retraction;
use std::sync::Mutex;

const RUN: &str = "original";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Original {
    Marked,
    Damaged,
    Missing,
    Ordinary,
    MarkedThenOrdinary,
}

#[derive(Default)]
pub(super) struct Ends(pub(super) Mutex<Vec<RoutedRunEnd>>);

impl RunEventSink for Ends {
    fn durable(
        &self,
        _: &broca_protocol::BindIdentity,
        _: &str,
        _: u64,
        _: Vec<broca_protocol::run_events::RunEvent>,
    ) -> Option<broca_session_store::session::AppendWait> {
        None
    }

    fn routed_ends(
        &self,
        _: &broca_protocol::BindIdentity,
        ends: Vec<RoutedRunEnd>,
    ) -> Option<broca_session_store::session::AppendWait> {
        self.0.lock().unwrap().extend(ends);
        None
    }
}

pub(in crate::store_actor::inert_guard::queue_tests) fn pause(reason: PauseReason) -> Record {
    Record::Pause(Pause {
        run_id: RUN.into(),
        reason,
        ts_ms: broca_core::clock::epoch_millis(),
        error: None,
        account_limit: None,
        spend_limit: None,
        routing_admission: None,
    })
}

pub(super) fn routed() -> Value {
    json!({
        "credential_id": "key", "auth_method": "apikey",
        "account_decision": {"path": "routed", "admission_id": "admission",
            "decision_id": "decision", "conversation_key": "conversation"}
    })
}

fn retract(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

async fn fixture(
    selected_reader: bool,
    marked_run: bool,
    paused: Option<PauseReason>,
    original: Original,
) -> (Rig, Actor, Arc<Ends>) {
    let (rig, mut actor, mut start) = ordinary_start(Cipher::None).await;
    start.refuse_spend_limit = marked_run.then_some(true);
    start.auth_selection = Some(routed());
    let mut records = queued(&mut actor, "sub-mode-seed", true, None);
    records.push(retract("sub-mode-seed"));
    if selected_reader {
        records.extend(mixed::selected(
            &mut actor,
            "sub-selection",
            false,
            "earlier",
        ));
        records.push(retract("sub-selection"));
    }
    append(&mut actor, &records).await;
    if original != Original::Ordinary {
        let marked = matches!(original, Original::Marked | Original::MarkedThenOrdinary);
        let send = interrupt(&mut actor, "marked", marked);
        append(&mut actor, &[send]).await;
        if marked {
            queue_changes::hide_folded_mode(&mut actor, MARKED).await;
        } else if original == Original::Missing {
            let pending = actor.session.operations.queue[0].clone();
            append(&mut actor, &[retract(MARKED)]).await;
            actor.session.operations.queue.push(pending);
        }
    }
    let damaged_segment = if matches!(original, Original::Damaged | Original::Missing) {
        Some(actor.session.seal(None, 2).await.unwrap())
    } else {
        None
    };
    if matches!(original, Original::Ordinary | Original::MarkedThenOrdinary) {
        let ordinary = interrupt(&mut actor, "ordinary", false);
        append(&mut actor, &[ordinary]).await;
    }
    // Keep the run's own history readable even if the original interrupt record in the older
    // segment is damaged.
    let mut records = vec![Record::RunStart(start)];
    records.extend(paused.map(pause));
    append(&mut actor, &records).await;
    let mut actor = rig.reopen(actor).await;
    assert!(actor.reads_refusal_mode());
    assert_eq!(actor.reads_selected_turns(), selected_reader);
    assert_eq!(actor.session.operations.marked_send_count, 0);
    if original == Original::Damaged {
        let change = damaged_segment.unwrap().change;
        let object = format!("{}/l", broca_session_store::codec::hex(&change.0));
        assert!(rig
            .backend
            .object_names(actor.session.address())
            .contains(&object));
        rig.backend
            .set_object(actor.session.address(), &object, Vec::new());
    }
    let ends = Arc::new(Ends::default());
    actor = actor.with_run_events(ends.clone());
    (rig, actor, ends)
}

async fn cold_state(actor: &Actor) -> Value {
    let facts = crate::store_status::run_facts(&actor.session, &actor.parts, RUN, false, None)
        .await
        .unwrap();
    serde_json::to_value(crate::store_status::status_response(facts, RUN, None).unwrap()).unwrap()
        ["state"]
        .clone()
}

async fn assert_open_state(actor: &mut Actor, state: &str) {
    let read = StoreReadRequest::RunStatusReply(RunId(RUN.into()));
    for _ in 0..2 {
        match actor.store_read(&read).await {
            StoreReadOutcome::Served(reply) => {
                let StoreReadReply::RunStatusReply(Ok(reply)) = *reply else {
                    panic!("expected a run status");
                };
                assert_eq!(serde_json::to_value(reply).unwrap()["state"], state);
            }
            StoreReadOutcome::Stored { .. } => assert_eq!(cold_state(actor).await, state),
            StoreReadOutcome::Refused(error) => panic!("open actor refused status: {error:?}"),
            _ => panic!("the actor did not answer the read"),
        }
    }
}

#[tokio::test]
async fn refusal_order_interrupt_original_governs_cold_and_open_run_status() {
    for selected_reader in [false, true] {
        for (marked_run, pause) in [
            (false, Some(PauseReason::AuthRequired)),
            (false, Some(PauseReason::Restart)),
            (true, Some(PauseReason::AuthRequired)),
            (true, None),
        ] {
            for original in [
                Original::Marked,
                Original::Damaged,
                Original::Missing,
                Original::Ordinary,
                Original::MarkedThenOrdinary,
            ] {
                let (rig, mut actor, ends) =
                    fixture(selected_reader, marked_run, pause, original).await;
                let cancels = matches!(original, Original::Ordinary | Original::MarkedThenOrdinary);
                let state = if pause.is_some() { "paused" } else { "active" };
                assert_eq!(
                    cold_state(&actor).await,
                    if marked_run && cancels {
                        "cancelled"
                    } else {
                        state
                    },
                    "cold status: {selected_reader} {marked_run} {pause:?} {original:?}"
                );
                if marked_run {
                    assert_eq!(
                        crate::store_open::recovery::recovery_owed(
                            actor.session.operations(),
                            false,
                            Some((StorageClass::Ordinary, &actor.parts))
                        ),
                        Some("run_cancel")
                    );
                }
                let before = actor.session.position();
                let probe = (!cancels).then(|| CloseOutProbe::attach(&mut actor));
                // A routed sign-in pause can have its own probe. Keep its dependencies unready
                // so the test observes only the work the interrupt can authorize.
                let registry =
                    (!cancels).then(|| registry_over("held-interrupt", actor.executor.clone()));
                actor.registry = registry.as_ref().map(|registry| registry.handle());
                actor.recover().await;
                if cancels {
                    finish(&mut actor, RUN, RunFinishReason::Cancelled).await;
                    let ends = ends.0.lock().unwrap();
                    assert_eq!(ends.len(), 1);
                    assert_eq!(ends[0].reason, RunFinishReason::Cancelled);
                    assert_eq!(ends[0].admission_id, "admission");
                    if original == Original::Ordinary {
                        assert!(queue_ids(&actor).is_empty());
                        assert_eq!(rig.calls(), 1);
                        assert_eq!(
                            actor.session.operations.run.as_ref().unwrap().run_id,
                            "ordinary"
                        );
                    } else {
                        assert_eq!(queue_ids(&actor), [MARKED, "sub-ordinary"]);
                        assert_eq!(rig.calls(), 0);
                    }
                } else {
                    assert_open_state(&mut actor, state).await;
                    assert_eq!(actor.session.position(), before, "recovery wrote a record");
                    assert!(actor.unfinished_run().unwrap().cancel.is_none());
                    assert!(
                        actor.run.is_none(),
                        "{selected_reader} {marked_run} {pause:?} {original:?}"
                    );
                    assert_eq!(queue_ids(&actor), [MARKED]);
                    assert!(actor.queued_send_deadline().is_none());
                    assert!(ends.0.lock().unwrap().is_empty());
                    assert_eq!(rig.calls(), 0);
                    let (probe, budget) = probe.unwrap();
                    probe.assert_quiet(&budget);
                }
                actor.session.close().await.unwrap();
            }
        }
    }
}
