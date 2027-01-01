use super::*;
use broca_core::tool_plane::{BatchCtx, DispatchResult, ProviderHeldLifecycle, ProviderHeldReply};
use broca_protocol::{ToolCall, ToolCallId};
use broca_session_loop::queue::{queued_send, Queued, Receipt};
use broca_session_store::backend::SessionAddr;
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::record::{
    AccountQuestion, DeliveryOrdered, PromoteOutcome, QueuedSpendRetry, Record, Retraction,
    SendPromoted,
};

const ID: &str = "sub-steer";

#[derive(Default)]
struct Releases(std::sync::Mutex<Vec<HeldRelease>>);

#[async_trait]
impl ProviderHeldLifecycle for Releases {
    async fn wait(&self, _: &BatchCtx, _: &ToolCall, _: &ProviderHeldReply) -> DispatchResult {
        panic!("a signal check only asks the provider to hand back")
    }

    fn release_held(&self, release: HeldRelease) {
        self.0.lock().unwrap().push(release);
    }
}

struct Probe(Arc<Releases>);

#[async_trait]
impl RunExecutor for Probe {
    fn provider_held_lifecycle(&self) -> Option<Arc<dyn ProviderHeldLifecycle>> {
        Some(self.0.clone())
    }

    async fn execute_on_store(
        &self,
        _: StoreRunJob,
        _: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        panic!("a signal check must not dispatch another job")
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Original {
    Ordinary,
    Marked,
    Damaged,
    Missing,
}

fn retract(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

async fn rearm(selected: bool, bound: bool, promoted: bool, original: Original) {
    let side = held().await.restarted().await;
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let root = class.store_root(&side.dir);
    let addr = SessionAddr(broca_core::session_addr(&side.key));
    let mut session = Session::load(
        runtime.backend(class),
        addr.clone(),
        &crate::store_open::triple(&side.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let mut parts = runtime.parts_for(class, side.cipher).clone();
    let request = person("waiting input");
    let receipt = Receipt {
        sent_by: request.principal.clone(),
        title: Some("waiting input".into()),
        ..Receipt::default()
    };
    let mut queued = |id, key| {
        queued_send(
            id,
            Some(key),
            &request,
            &receipt,
            Queued::default(),
            None,
            &mut parts,
        )
        .unwrap()
    };
    let mut floor = queued("sub-floor", "floor");
    floor.refuse_spend_limit = Some(true);
    let mut floors = vec![Record::QueuedSend(floor), retract("sub-floor")];
    if selected {
        let mut selection = queued("sub-selection", "selection");
        selection.delivery = Some("selected_turn".into());
        selection.replaces_send_id = Some("previous".into());
        let mut request = selection.request.as_ref().unwrap().parse();
        request["service_tier_level"] = Value::Null;
        selection.request = Some(request.into());
        floors.extend([Record::QueuedSend(selection), retract("sub-selection")]);
    }
    session.append(&floors, true).await.unwrap();
    session.seal(None, 1).await.unwrap();

    let mut send = queued(ID, "waiting-key");
    send.refuse_spend_limit = (original == Original::Marked).then_some(true);
    let mut records = Vec::new();
    if !promoted {
        records.push(Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: ID.into(),
            order: json!({"modes":["steer"]}),
            sent_by: Some(serde_json::to_value(&request.principal).unwrap()),
        }));
    }
    records.push(Record::QueuedSend(send));
    session.append(&records, true).await.unwrap();
    if original == Original::Marked {
        session.operations.queue[0].refuse_spend_limit = None;
        session.operations.marked_send_count = 0;
    }
    if promoted {
        session
            .operations
            .apply(&Record::SendPromoted(SendPromoted {
                request_id: "test-promotion".into(),
                caller: "reserved:gateway".into(),
                send_id: "waiting-key".into(),
                submission_id: Some(ID.into()),
                outcome: PromoteOutcome::Promoted,
                reason: None,
                run_id: Some("r1".into()),
                at_ms: 2,
            }))
            .unwrap();
    }
    if original == Original::Missing {
        let pending = session.operations.queue[0].clone();
        session.append(&[retract(ID)], true).await.unwrap();
        session.operations.queue.push(pending);
    }
    if bound {
        let id = "sub-fixture-run";
        let question = include_str!("../../../../../../broca-session-store/src/record/account_question/account_question.golden.json");
        let question = AccountQuestion::read(Raw::Len(question.trim_end().as_bytes())).unwrap();
        let retry =
            QueuedSpendRetry::new(id.into(), question, "saved choice".into(), 1, 10, 5).unwrap();
        session
            .append(
                &[
                    Record::QueuedSend(queued(id, "follower")),
                    Record::QueuedSpendRetry(retry),
                ],
                true,
            )
            .await
            .unwrap();
    }
    let sealed = session.seal(None, 2).await.unwrap();
    assert_eq!(session.operations.marked_send_count, 0);
    assert_eq!(session.operations.has_spend_retries(), bound);
    assert_eq!(session.operations.queue[0].submission_id, ID);
    assert_eq!(
        session.operations.queue[0].send_id.as_deref(),
        Some("waiting-key")
    );
    assert_eq!(session.operations.queue[0].was_promoted(), promoted);
    assert_eq!(
        session.operations.queue[0].sender.as_deref(),
        Some("gateway")
    );
    let names = |need| {
        session
            .head()
            .features
            .iter()
            .any(|feature| feature == need)
    };
    assert!(names(broca_records::floor::PREPAID_REFUSAL_FEATURE));
    assert_eq!(names(broca_records::floor::SELECTED_TURN_FEATURE), selected);
    if original == Original::Damaged {
        let path = root
            .join("objects")
            .join(&addr.0)
            .join(broca_session_store::codec::hex(&sealed.change.0))
            .join("l");
        std::fs::write(path, b"damaged queued-original segment").unwrap();
    }

    let releases = Arc::new(Releases::default());
    let mut actor = crate::store_actor::StoreActor::new(
        side.key.clone(),
        session,
        Arc::new(Probe(releases.clone())),
        Box::new(parts),
    );
    assert!(actor.waiting_on_hold());
    let before = actor.session.position();
    let pending = actor.session.operations().queue.clone();
    let readable = matches!(original, Original::Ordinary | Original::Marked);
    if !promoted {
        assert_eq!(
            actor.takes_queued_steer(ID).await,
            readable,
            "{selected} {bound} {original:?}"
        );
    }
    actor.rearm_held_release().await;
    assert_eq!(actor.session.position(), before);
    assert_eq!(actor.session.operations().queue, pending);
    assert!(actor.waiting_on_hold());
    {
        let calls = releases.0.lock().unwrap();
        let calls: Vec<_> = calls
            .iter()
            .map(|release| (&release.run_id, &release.tool_call_id, release.reason))
            .collect();
        let expected = (
            RunId("r1".into()),
            ToolCallId("c1".into()),
            SteerYield::PersonMessage,
        );
        assert_eq!(
            calls,
            readable
                .then_some((&expected.0, &expected.1, expected.2))
                .into_iter()
                .collect::<Vec<_>>(),
            "{selected} {bound} {promoted} {original:?}"
        );
    }
    actor.into_session().close().await.unwrap();
}

#[tokio::test]
async fn refusal_order_hand_back_requires_a_readable_original() {
    for selected in [false, true] {
        for bound in [false, true] {
            for promoted in [false, true] {
                for original in [
                    Original::Ordinary,
                    Original::Marked,
                    Original::Damaged,
                    Original::Missing,
                ] {
                    rearm(selected, bound, promoted, original).await;
                }
            }
        }
    }
}
