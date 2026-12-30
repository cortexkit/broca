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
    let (entries, stored) = transcript(own);
    let at = At {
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
    let journal = MemoryJournal::default();
    let prepared = request::prepare_reading_back(
        state,
        runtime,
        &journal,
        plane,
        at,
        &NothingReleased,
        |_| panic!("no image"),
        |_| Ok(10),
    );
    let Prepared::Ready { prompt, .. } = prepared.await.unwrap() else {
        panic!("the request fits")
    };
    assert_eq!(prompt.len(), own);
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
