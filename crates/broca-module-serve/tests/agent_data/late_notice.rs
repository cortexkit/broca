//! A session that moves away while a tool call's provider still owes it a result.

use super::*;
use broca_module::{
    held_slots::{HeldSlots, SlotDelivery},
    late_results_puller::{FeedError, FeedReply, LateResultsFeed, LateResultsIntake},
    late_results_store::LateResultsStore,
};
use broca_protocol::ToolCallId;
use broca_session_store::{
    codec::Digest,
    record::{BatchEnd, BatchStart, CallOutcome, Record, ToolIntent, ToolOutcome},
};
use cortexkit_role_tool_provider::late_results::{kinds, Cursor, LateEntry};

const PROVIDER: &str = "tools";
const CALL_KEY: &str = "lineage:1";

/// A provider's feed holding one settled call, until broca acknowledges it.
#[derive(Default)]
struct OneResult {
    acknowledged: AtomicBool,
}

#[async_trait]
impl LateResultsFeed for OneResult {
    async fn pull(
        &self,
        _module: &str,
        since: Option<&Cursor>,
        _limit: Option<u32>,
    ) -> Result<FeedReply, FeedError> {
        let entries = if since.is_some_and(|cursor| cursor.seq >= 1) {
            Vec::new()
        } else {
            let content = json!({"content": [{"type": "text", "text": "the build passed"}]});
            vec![LateEntry::new(
                kinds::RESULT,
                "reserved:broca",
                "ref",
                1,
                "reserved:broca",
                CALL_KEY,
                "event-1",
                1,
            )
            .with_result(content)]
        };
        Ok(FeedReply {
            entries,
            cursor: Cursor {
                provider_incarnation: "incarnation".into(),
                seq: 1,
            },
            more: false,
        })
    }

    async fn ack(&self, _module: &str, _through: &Cursor) -> Result<(), FeedError> {
        self.acknowledged.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// A finished run whose one call was handed back when the person steered: the model went on with
/// the call's interim result, and its provider still works on it and owes its final one.
fn handed_back_history() -> Seed {
    let mut seeded = seed_history(true);
    let run_id = seeded
        .records
        .iter()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start.run_id.clone()),
            _ => None,
        })
        .unwrap();
    let end = seeded
        .records
        .iter()
        .position(|record| matches!(record, Record::RunEnd(_)))
        .unwrap();
    let (batch_id, call) = ("batch".to_owned(), ToolCallId("call".into()));
    seeded.records.splice(
        end..end,
        [
            Record::BatchStart(BatchStart {
                run_id: run_id.clone(),
                batch_id: batch_id.clone(),
                step_id: 1,
                planned: vec![call.clone()],
                mid: None,
                shown_tags: Vec::new(),
            }),
            Record::ToolIntent(ToolIntent {
                run_id: run_id.clone(),
                batch_id: batch_id.clone(),
                tool_call_id: call.clone(),
                tool_name: Some("build".into()),
                module_id: Some(PROVIDER.into()),
                args_digest: Digest([0; 32]),
                args: None,
                call_key: Some(CALL_KEY.into()),
                approval_digest: None,
                dispatched_at_ms: Some(1),
                schema_pin: None,
                hooks: None,
                key_derived: None,
                tool_route: None,
                wake_at_ms: None,
            }),
            Record::ToolOutcome(ToolOutcome {
                yielded_by: Some(PROVIDER.into()),
                display_fact: None,
                activity_watermark_ms: None,
                unsent_intent_key: None,
                run_id: run_id.clone(),
                batch_id: batch_id.clone(),
                tool_call_id: call,
                outcome: CallOutcome::Completed,
                result_digest: Digest([0; 32]),
                is_error: false,
                reason: None,
                finished_at_ms: Some(2),
                detail: None,
                hooks: None,
                call_key: None,
            }),
            Record::BatchEnd(BatchEnd { run_id, batch_id }),
        ],
    );
    seeded
}

/// Stores [`handed_back_history`] as `session`, with its ref in the session-ref index.
async fn seed_handed_back(rig: &Rig, session: &BindIdentity) {
    store_session_with(
        rig,
        session,
        handed_back_history(),
        broca_records::session_storage::StorageClass::Durable,
    )
    .await;
    broca_core::SessionRefIndex::record_session(
        rig.index.as_ref(),
        &broca_core::session_addr(session),
        session,
    )
    .unwrap();
}

/// What became of the provider's final result after broca read its feed.
#[derive(Debug, PartialEq)]
struct Outcome {
    /// The session holds more than before.
    reached_the_session: bool,
    /// broca told the provider that it may forget the result.
    acknowledged: bool,
}

/// The provider finishes the call, and broca reads its feed once.
async fn read_feed(rig: &Rig, session: &BindIdentity) -> Outcome {
    let before = rig.stored(session);
    let store = Arc::new(LateResultsStore::open(&rig.root.join("late-results.db")).unwrap());
    store
        .register_calls(&[broca_core::tool_plane::LateResultRegistration {
            lineage: "lineage".into(),
            call_key: CALL_KEY.into(),
            module: PROVIDER.into(),
            bind: session.clone(),
            scope: None,
            routed: false,
        }])
        .unwrap();
    let resumer = Arc::new(broca_module_serve::held_runtime::LateBoundResumer::default());
    resumer.bind(rig.registry.clone());
    let feed = Arc::new(OneResult::default());
    let intake = LateResultsIntake::new(
        store,
        "broca",
        Arc::new(SlotDelivery::new(
            HeldSlots::new(),
            resumer,
            Arc::new(broca_subc::late_entry_tool_result),
        )),
        feed.clone(),
    );
    intake.set_session_store(rig.registry.store_runtime().unwrap());
    intake.set_registry(rig.registry.clone());
    // A tick reads the feed only for a provider whose puller runs.
    intake.wake_puller(PROVIDER);
    intake.tick(PROVIDER).await.unwrap();
    Outcome {
        reached_the_session: rig.stored(session) != before,
        acknowledged: feed.acknowledged.load(Ordering::SeqCst),
    }
}

/// A handed-back call still runs at its provider, and its final result is written into the session
/// as a notice, so it is one of the background jobs that would change the session during a move.
/// The computer the session leaves can no longer write the notice, and the one it goes to doesn't
/// know the call, so a session that moved first never gets the result. It waits instead.
#[ignore = "a session moves away while a handed-back call still runs, and never gets the call's final result"]
#[tokio::test]
async fn a_session_owed_a_handed_back_calls_result_does_not_move_without_it() {
    let stays = Rig::new("handed-back-stays", Arc::new(FakeDoor::default())).await;
    let session = stays.session("handed-back");
    seed_handed_back(&stays, &session).await;
    assert_eq!(
        read_feed(&stays, &session).await,
        Outcome {
            reached_the_session: true,
            acknowledged: true
        },
        "a session that stays gets the result"
    );

    let source = Rig::new("handed-back", Arc::new(FakeDoor::default())).await;
    seed_handed_back(&source, &session).await;
    let params = source.params(CUT, std::slice::from_ref(&session));
    let mut mover = Wire::new(&source, entorhinal(), true).await;
    let busy = mover
        .call("busy", json!({"refs": params["refs"]}))
        .await
        .unwrap();
    let prepared = mover.call("prepare", params.clone()).await;
    if prepared.is_ok() {
        mover.call("export", params.clone()).await.unwrap();
        let release = json!({"cutId": CUT, "refs": params["refs"], "holder": "receiver"});
        mover.call("release", release).await.unwrap();
        panic!(
            "busy answered {}, the session moved away, and then the call's final result came: {:?}",
            busy["refs"][0],
            read_feed(&source, &session).await
        );
    }
    assert_code(prepared, "busy");
    assert_eq!(busy["refs"][0]["state"], "busy", "{busy}");
}
