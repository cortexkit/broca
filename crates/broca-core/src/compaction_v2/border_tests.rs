//! What the compaction provider is told of a session that continues a chat whose older messages
//! another store holds.

use super::*;
use crate::compaction_v2::request::{self, At, Prepared};
use cortexkit_role_compaction::read::Entry;

/// The number of the chat's last message before the session's first one.
const BORDER: u64 = 1_400;

struct NothingReleased;

impl request::ReadBack for NothingReleased {
    async fn read_back(&self, _: &[Message], _: &[usize]) -> Result<Vec<Message>, String> {
        panic!("the stored prompt is whole")
    }
}

fn moved() -> views::MovedThrough {
    views::MovedThrough {
        mid: "old-1400".into(),
        ordinal: BORDER,
        tag_checkpoint: Some(311),
    }
}

/// The transcript of a step in a session that holds `own` messages: the entry that stands in for
/// the border, and the session's own, each with its stored message.
fn transcript(own: usize) -> (Vec<Entry>, Vec<Message>) {
    let messages = vec![text(Role::User, "question"); own];
    let mut facts = facts(own);
    for facts in &mut facts {
        facts.ordinal += BORDER;
    }
    let mut entries = vec![moved().stand_in().unwrap()];
    entries.extend(project(&messages, &facts, &Deliveries::new(), true));
    let mut stored = vec![Message::new(Role::System, Vec::new())];
    stored.extend(messages);
    (entries, stored)
}

/// Prepares the request of `step` in a session that holds `own` messages.
async fn prepare(
    state: &tokio::sync::Mutex<state::State>,
    runtime: &runtime::Runtime,
    plane: &RecordingPlane,
    (step, own): (u64, usize),
) {
    let Prepared::Ready { prompt, .. } =
        prepare_at(state, runtime, plane, (step, own), |_| {}).await
    else {
        panic!("the request fits")
    };
    assert_eq!(prompt.len(), own);
}

/// The same with a request that `change` makes another one.
async fn prepare_at(
    state: &tokio::sync::Mutex<state::State>,
    runtime: &runtime::Runtime,
    plane: &RecordingPlane,
    (step, own): (u64, usize),
    change: impl for<'a> FnOnce(&mut At<'a>),
) -> Prepared {
    prepare_reading(state, runtime, plane, (step, own), change, &NothingReleased).await
}

/// The same with `read_back` as the chat's own store.
async fn prepare_reading(
    state: &tokio::sync::Mutex<state::State>,
    runtime: &runtime::Runtime,
    plane: &RecordingPlane,
    (step, own): (u64, usize),
    change: impl for<'a> FnOnce(&mut At<'a>),
    read_back: &impl request::ReadBack,
) -> Prepared {
    let (entries, stored) = transcript(own);
    let mut at = At {
        after_apply: Default::default(),
        step,
        preset: "worker",
        entries: &entries,
        rides: &Default::default(),
        stored: &stored,
        conditions: &conditions(),
        plan_version: recorded(),
        previous: None,
        current: &send_context(),
        cache_expired: false,
        detects_cache_expired: false,
        after_page_entry_budget: 100,
        chain_reset: false,
        now: 1,
        next_mid: "m12345678.9",
        render: None,
        overflow: None,
        media_over: None,
        media_shape: None,
        media_reentry: false,
        media_replay: false,
        stops: None,
    };
    change(&mut at);
    let journal = MemoryJournal::default();
    request::prepare_reading_back(
        state,
        runtime,
        &journal,
        plane,
        at,
        read_back,
        |_| panic!("no image"),
        |_| Ok(10),
    )
    .await
    .unwrap()
}

/// A step can have frozen an empty view. A provider restart must not make its
/// second rendering take a new view that its first request did not have.
#[tokio::test]
async fn setup_only_offers_a_first_view_before_the_step_is_frozen() {
    let state = tokio::sync::Mutex::new(state::State::default());
    state.lock().await.set_moved(Some(moved()));
    for (step, expected) in [(1, Some(json!(true))), (1, None), (2, Some(json!(true)))] {
        let plane = RecordingPlane::default();
        plane
            .answers
            .lock()
            .unwrap()
            .push_back(json!({"answer":"ready"}));
        prepare(&state, &runtime::Runtime::default(), &plane, (step, 1)).await;
        let calls = plane.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "compaction.setup");
        assert_eq!(calls[0].1.get("view_in_setup"), expected.as_ref());
    }
}

/// A request that may already have left, or that the model refused as too long, is past the point
/// where a first view could still go into it.
#[tokio::test]
async fn setup_offers_no_first_view_to_a_replayed_or_refused_request() {
    type Change = fn(&mut At<'_>);
    let changes: [(&str, Change); 3] = [
        ("a replayed step", |at| at.media_replay = true),
        ("a step prepared again for its media", |at| {
            at.media_reentry = true
        }),
        ("a request refused as too long", |at| {
            at.overflow = Some(request::Overflow {
                request_tokens: Some(20),
            })
        }),
    ];
    for (name, change) in changes {
        let state = tokio::sync::Mutex::new(state::State::default());
        state.lock().await.set_moved(Some(moved()));
        let plane = RecordingPlane::default();
        // The refused request asks for a shorter view, too, and gets none here.
        plane
            .answers
            .lock()
            .unwrap()
            .extend([json!({"answer":"ready"}), json!({"unanswered":true})]);
        prepare_at(&state, &runtime::Runtime::default(), &plane, (1, 1), change).await;
        let calls = plane.calls.lock().unwrap();
        assert_eq!(calls[0].0, "compaction.setup", "{name}");
        assert_eq!(calls[0].1.get("view_in_setup"), None, "{name}");
    }
}

/// The request boundary and the Setup call are not atomic. A view can be
/// waiting before we open the route, not only while we wait for its answer.
#[tokio::test]
async fn setup_accepts_the_view_between_the_step_boundary_and_setup() {
    let state = tokio::sync::Mutex::new(state::State::default());
    state.lock().await.set_moved(Some(moved()));
    let plane = RecordingPlane::default();
    plane
        .answers
        .lock()
        .unwrap()
        .extend([json!({"answer":"ready"}), json!({"answer":"received"})]);
    let first = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: moved().mid,
            },
        )],
    );
    let identity = first.applied();
    state.lock().await.restore_accepted(first).unwrap();
    prepare(&state, &runtime::Runtime::default(), &plane, (1, 1)).await;
    assert_eq!(
        state.lock().await.applied_identity().as_ref(),
        Some(&identity)
    );
    let calls = plane.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, "compaction.setup");
    assert_eq!(calls[0].1["view_in_setup"], true);
    // Applying the view tells the provider which version the request uses.
    assert_eq!(calls[1].0, "compaction.notice");
    assert_eq!(calls[1].1["applied_view"], json!(identity));
}

/// A store that reads the transcript again for every view, as it does for one that cuts earlier
/// than what the step was given.
struct Rereads(usize);

impl request::ReadBack for Rereads {
    async fn read_back(&self, _: &[Message], _: &[usize]) -> Result<Vec<Message>, String> {
        panic!("the stored prompt is whole")
    }

    async fn reach(&self, view: &View) -> Result<Option<request::Reached>, String> {
        let (entries, stored) = transcript(self.0);
        Ok(Some(request::Reached {
            view: view.version,
            entries: entries.into(),
            rides: Default::default(),
            stored,
            applied: conditions(),
        }))
    }
}

/// The caller keeps the transcript that a first view was read for, so it has to hear which view
/// that was, also when the view came with Setup and not with a ride.
#[tokio::test]
async fn a_first_view_names_the_transcript_that_was_read_for_it() {
    for (waiting, expected) in [(true, Some(1)), (false, None)] {
        let state = tokio::sync::Mutex::new(state::State::default());
        state.lock().await.set_moved(Some(moved()));
        let plane = RecordingPlane::default();
        plane
            .answers
            .lock()
            .unwrap()
            .extend([json!({"answer":"ready"}), json!({"answer":"received"})]);
        if waiting {
            let first = View::seal(
                1,
                vec![Edit::new(
                    1,
                    EditOp::Cut {
                        through: moved().mid,
                    },
                )],
            );
            state.lock().await.restore_accepted(first).unwrap();
        }
        let runtime = runtime::Runtime::default();
        let prepared = prepare_reading(&state, &runtime, &plane, (1, 1), |_| {}, &Rereads(1)).await;
        let Prepared::Ready { reached, .. } = prepared else {
            panic!("the request fits")
        };
        assert_eq!(reached, expected, "a view waits: {waiting}");
    }
}

/// The request may reenter with an empty, frozen view. Even a new provider
/// must not change its bytes. An already-ready provider gets no new handover.
#[tokio::test]
async fn no_first_view_on_replay_or_when_the_provider_is_already_ready() {
    let state = tokio::sync::Mutex::new(state::State::default());
    state.lock().await.set_moved(Some(moved()));
    let plane = RecordingPlane::default();
    let runtime = runtime::Runtime::default();
    plane
        .answers
        .lock()
        .unwrap()
        .extend([json!({"answer":"ready"}), json!({"answer":"received"})]);
    state.lock().await.start_step(1);
    let first = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: moved().mid,
            },
        )],
    );
    state.lock().await.restore_accepted(first).unwrap();
    prepare(&state, &runtime, &plane, (1, 1)).await;
    assert!(state.lock().await.applied_identity().is_none());
    assert!(plane.calls.lock().unwrap()[0]
        .1
        .get("view_in_setup")
        .is_none());
    // Skip the ordinary boundary that would take this view. Without a new
    // Setup, preparing the request must not apply the view on its own.
    prepare(&state, &runtime, &plane, (2, 2)).await;
    assert!(state.lock().await.applied_identity().is_none());
    let calls = plane.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, "compaction.notice");
}

/// What `plane` was told since the last call of this: each call's method, the number of the
/// newest message it names, and the numbers of the entries it carries.
fn told(plane: &RecordingPlane) -> Vec<(String, Option<u64>, Vec<u64>)> {
    let calls = std::mem::take(&mut *plane.calls.lock().unwrap());
    let number = |entry: &serde_json::Value| entry["ordinal"].as_u64();
    let told = calls.into_iter().map(|(method, params)| {
        let entries = params["entries"].as_array().into_iter().flatten();
        let entries = entries.map(|entry| number(entry).unwrap()).collect();
        (method, number(&params["newest"]), entries)
    });
    told.collect()
}

/// The provider hears of the session's own messages only, never of the entry that stands in for
/// the border: neither as the newest message a Setup names, nor in a notice. In a session without
/// a message of its own, Setup names none and no notice follows.
#[tokio::test]
async fn the_provider_is_never_told_of_the_entry_that_stands_in_for_the_border() {
    let ready = || json!({"answer": "ready"});
    let received = || json!({"answer": "received"});
    for own in 0..=2 {
        for set_up_before in [false, true] {
            let case = format!("{own} messages, set up before: {set_up_before}");
            let plane = RecordingPlane::default();
            let answers = [ready(), received(), received(), received()];
            plane.answers.lock().unwrap().extend(answers);
            let state = tokio::sync::Mutex::new(state::State::default());
            state.lock().await.set_moved(Some(moved()));
            let runtime = runtime::Runtime::default();
            if set_up_before {
                // This Setup names no message, so it covers nothing the steps below observe.
                assert!(runtime.setup(&plane, &setup()).await);
                told(&plane);
            }

            prepare(&state, &runtime, &plane, (1, own)).await;
            let newest = BORDER + own as u64;
            let numbers: Vec<u64> = (BORDER + 1..=newest).collect();
            let setup = (
                "compaction.setup".to_owned(),
                numbers.last().copied(),
                vec![],
            );
            let notice = (
                "compaction.notice".to_owned(),
                Some(newest),
                numbers.clone(),
            );
            let expected = match (set_up_before, own) {
                (false, _) => vec![setup],
                (true, 0) => vec![],
                (true, _) => vec![notice],
            };
            assert_eq!(told(&plane), expected, "{case}");

            // The next step has one more message, and the provider hears of just that one.
            prepare(&state, &runtime, &plane, (2, own + 1)).await;
            let next = newest + 1;
            let notice = ("compaction.notice".to_owned(), Some(next), vec![next]);
            assert_eq!(told(&plane), [notice], "{case}, the next step");
        }
    }
}
