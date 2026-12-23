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
fn handed_back_history(at_ms: u64) -> Seed {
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
                finished_at_ms: Some(at_ms),
                detail: None,
                hooks: None,
                call_key: None,
            }),
            Record::BatchEnd(BatchEnd { run_id, batch_id }),
        ],
    );
    seeded
}

/// Stores the history of a call handed back a moment ago as `session`.
async fn seed_handed_back(rig: &Rig, session: &BindIdentity) {
    seed_handed_back_at(rig, session, broca_core::clock::epoch_millis().unwrap()).await;
}

/// Stores [`handed_back_history`] as `session`, with its ref in the session-ref index.
async fn seed_handed_back_at(rig: &Rig, session: &BindIdentity, at_ms: u64) {
    store_session_with(
        rig,
        session,
        handed_back_history(at_ms),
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

/// broca's intake of late results, installed as the daemon installs it.
struct Intake {
    intake: Arc<LateResultsIntake>,
    store: Arc<LateResultsStore>,
    feed: Arc<OneResult>,
}

impl Intake {
    fn install(rig: &Rig) -> Self {
        let store = Arc::new(LateResultsStore::open(&rig.root.join("late-results.db")).unwrap());
        let resumer = Arc::new(broca_module_serve::held_runtime::LateBoundResumer::default());
        resumer.bind(rig.registry.clone());
        let feed = Arc::new(OneResult::default());
        let intake = LateResultsIntake::new(
            store.clone(),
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
        Self {
            intake,
            store,
            feed,
        }
    }

    /// Records, as the call's dispatch does, that the session waits for the call's results.
    fn register(&self, session: &BindIdentity) {
        self.store
            .register_calls(&[broca_core::tool_plane::LateResultRegistration {
                lineage: "lineage".into(),
                call_key: CALL_KEY.into(),
                module: PROVIDER.into(),
                bind: session.clone(),
                scope: None,
                routed: false,
            }])
            .unwrap();
    }

    /// The provider finishes the call, and broca reads its feed once.
    async fn read_feed(&self, rig: &Rig, session: &BindIdentity) -> Outcome {
        let before = rig.stored(session);
        // A tick reads the feed only for a provider whose puller runs.
        self.intake.wake_puller(PROVIDER);
        self.intake.tick(PROVIDER).await.unwrap();
        Outcome {
            reached_the_session: rig.stored(session) != before,
            acknowledged: self.feed.acknowledged.load(Ordering::SeqCst),
        }
    }
}

/// [`Intake::read_feed`] of an intake installed only now, for a call it knows.
async fn read_feed(rig: &Rig, session: &BindIdentity) -> Outcome {
    let intake = Intake::install(rig);
    intake.register(session);
    intake.read_feed(rig, session).await
}

/// What `busy` answers for the session.
async fn busy(rig: &Rig, session: &BindIdentity) -> Value {
    let refs = rig.params(CUT, std::slice::from_ref(session))["refs"].clone();
    let mut mover = Wire::new(rig, entorhinal(), true).await;
    mover.call("busy", json!({ "refs": refs })).await.unwrap()["refs"][0].clone()
}

/// Moves the session to another computer.
async fn move_away(rig: &Rig, session: &BindIdentity) {
    let params = rig.params(CUT, std::slice::from_ref(session));
    let mut mover = Wire::new(rig, entorhinal(), true).await;
    mover.call("prepare", params.clone()).await.unwrap();
    mover.call("export", params.clone()).await.unwrap();
    let release = json!({"cutId": CUT, "refs": params["refs"], "holder": "receiver"});
    mover.call("release", release).await.unwrap();
}

/// A handed-back call still runs at its provider, and its final result is written into the session
/// as a notice, so it is one of the background jobs that would change the session during a move.
/// The computer the session leaves can no longer write the notice, and the one it goes to doesn't
/// know the call, so a session that moved first never gets the result. It waits instead.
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

/// The session is held only while the result can still come: once it is stored, or once the
/// intake has given the call's registration up, the session moves.
#[tokio::test]
async fn a_session_moves_once_its_handed_back_calls_result_is_stored_or_given_up() {
    let rig = Rig::new("handed-back-done", Arc::new(FakeDoor::default())).await;
    let session = rig.session("handed-back");
    seed_handed_back(&rig, &session).await;
    let intake = Intake::install(&rig);
    intake.register(&session);
    let owed = busy(&rig, &session).await;
    assert_eq!(owed["state"], "busy", "{owed}");
    assert_eq!(owed["reason_code"], "background_job", "{owed}");
    let outcome = intake.read_feed(&rig, &session).await;
    assert!(outcome.reached_the_session && outcome.acknowledged);
    // The notice in the session ends the debt, not the registration: a stop right after the
    // notice was written can leave the registration behind.
    intake.register(&session);
    let stored = busy(&rig, &session).await;
    assert_eq!(stored["state"], "idle", "{stored}");
    move_away(&rig, &session).await;

    let rig = Rig::new("handed-back-given-up", Arc::new(FakeDoor::default())).await;
    seed_handed_back(&rig, &session).await;
    let intake = Intake::install(&rig);
    intake.register(&session);
    assert_eq!(busy(&rig, &session).await["state"], "busy");
    intake
        .store
        .remove_calls(&[(PROVIDER.to_owned(), CALL_KEY.to_owned())])
        .unwrap();
    let given_up = busy(&rig, &session).await;
    assert_eq!(given_up["state"], "idle", "{given_up}");
}

/// A session that moved away while it was still owed a result can't take it here any more. Its
/// provider's entry is acknowledged all the same: the acknowledgement covers a feed only up to
/// its first unsettled entry, so keeping this one would hold back every later result.
#[tokio::test]
async fn a_result_for_a_session_that_moved_away_does_not_block_its_providers_feed() {
    let rig = Rig::new("handed-back-moved", Arc::new(FakeDoor::default())).await;
    let session = rig.session("handed-back");
    seed_handed_back(&rig, &session).await;
    // Nothing is registered yet, so nothing holds the session here.
    let intake = Intake::install(&rig);
    move_away(&rig, &session).await;
    intake.register(&session);
    assert_eq!(
        intake.read_feed(&rig, &session).await,
        Outcome {
            reached_the_session: false,
            acknowledged: true
        }
    );
    broca_test_support::wait_until("the call's registration to be given up", || async {
        intake
            .store
            .registrations()
            .unwrap()
            .is_empty()
            .then_some(())
            .ok_or_else(|| "still registered".to_owned())
    })
    .await;
}

/// A provider that was uninstalled never settles its call, so a handed-back call holds its
/// session for a day at most, though its registration is still there.
#[tokio::test]
async fn a_handed_back_call_holds_its_session_for_a_day_at_most() {
    let day = broca_module::late_results_puller::HANDED_BACK_HOLDS_SESSION.as_millis() as u64;
    let minute = 60_000;
    for (age, state) in [(day - minute, "busy"), (day + minute, "idle")] {
        let rig = Rig::new("handed-back-age", Arc::new(FakeDoor::default())).await;
        let session = rig.session("handed-back");
        let now = broca_core::clock::epoch_millis().unwrap();
        seed_handed_back_at(&rig, &session, now - age).await;
        let intake = Intake::install(&rig);
        intake.register(&session);
        let answer = busy(&rig, &session).await;
        assert_eq!(answer["state"], state, "handed back {age} ms ago: {answer}");
        if state == "idle" {
            move_away(&rig, &session).await;
        }
        assert_eq!(intake.store.registrations().unwrap().len(), 1);
    }
}
