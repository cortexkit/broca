//! A ride whose answer brings no usable view: the newest view the provider has published goes into
//! the request that the ride was for.

use super::*;
use crate::compaction_v2::request::{self, At, Overflow, Prepared, Stops};
use tokio_util::sync::CancellationToken;

struct NothingReleased;

impl request::ReadBack for NothingReleased {
    async fn read_back(&self, _: &[Message], _: &[usize]) -> Result<Vec<Message>, String> {
        panic!("the stored prompt is whole")
    }
}

/// A provider that is ready, takes every notice, and answers each ride with `ride`.
struct Provider {
    ride: serde_json::Value,
    calls: std::sync::Mutex<Vec<(String, serde_json::Value)>>,
}

#[async_trait::async_trait]
impl runtime::Plane for Provider {
    async fn call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<Box<serde_json::value::RawValue>, runtime::CallError> {
        self.calls.lock().unwrap().push((method.into(), params));
        let answer = match method {
            "compaction.setup" => json!({"answer": "ready"}),
            "compaction.notice" => json!({"answer": "received"}),
            _ => self.ride.clone(),
        };
        if answer["unanswered"] == true {
            return Err(runtime::CallError::Unavailable);
        }
        if let Some(code) = answer["refused"].as_str() {
            let refusal = crate::compaction_v2::protocol::wire::Refusal::new(code, "refused", None);
            return Err(runtime::CallError::Refused(refusal));
        }
        Ok(serde_json::value::to_raw_value(&answer).unwrap())
    }
}

/// A view that cuts through the message `mid`. An edit's id belongs to one edit for good, so
/// every version has its own.
fn cut(version: u64, mid: &str) -> View {
    let through = mid.into();
    View::seal(version, vec![Edit::new(version, EditOp::Cut { through })])
}

struct Sent {
    prepared: Prepared,
    facts: Vec<String>,
    calls: Vec<(String, serde_json::Value)>,
}

impl Sent {
    fn prompt(&self) -> usize {
        match &self.prepared {
            Prepared::Ready { prompt, .. } => prompt.len(),
            other => panic!("no request: {other:?}"),
        }
    }

    fn rides(&self) -> usize {
        let rides = self.calls.iter();
        rides.filter(|call| call.0 == "compaction.ride").count()
    }
}

/// Prepares a step of three messages. The provider was set up before, and published `waiting`
/// after the step's boundary.
async fn step(
    ride: serde_json::Value,
    waiting: Option<View>,
    change: impl FnOnce(&mut At<'_>),
) -> Sent {
    let plane = Provider {
        ride,
        calls: Default::default(),
    };
    let runtime = runtime::Runtime::default();
    assert!(runtime.setup(&plane, &setup()).await);
    plane.calls.lock().unwrap().clear();
    let state = tokio::sync::Mutex::new(state::State::default());
    if let Some(waiting) = waiting {
        state.lock().await.restore_accepted(waiting).unwrap();
    }
    let stored = vec![text(Role::User, "a message"); 3];
    let entries = project(&stored, &facts(3), &Deliveries::new(), true);
    let (conditions, current) = (conditions(), send_context());
    let previous = session_conditions::SendContext {
        surface: "another".into(),
        ..send_context()
    };
    let rides = Default::default();
    let mut at = At {
        after_apply: Default::default(),
        step: 1,
        preset: "worker",
        entries: &entries,
        rides: &rides,
        stored: &stored,
        conditions: &conditions,
        plan_version: recorded(),
        previous: Some(&previous),
        current: &current,
        cache_expired: false,
        detects_cache_expired: false,
        after_page_entry_budget: 100,
        chain_reset: false,
        now: 1,
        next_mid: "m12345678.3",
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
    let prepared = request::prepare_reading_back(
        &state,
        &runtime,
        &journal,
        &plane,
        at,
        &NothingReleased,
        |_| panic!("no image"),
        |_| Ok(10),
    )
    .await
    .unwrap();
    let facts = journal.facts.lock().unwrap().clone();
    let calls = plane.calls.lock().unwrap().clone();
    Sent {
        prepared,
        facts,
        calls,
    }
}

fn answers_without_a_view() -> [(&'static str, serde_json::Value); 4] {
    let stale = json!({"answer": "view", "view": cut(1, "m12345678.1")});
    [
        ("nothing", json!({"answer": "nothing"})),
        ("no answer", json!({"unanswered": true})),
        ("a refusal", json!({"refused": "internal"})),
        ("a view that isn't newer", stale),
    ]
}

/// Without this the request would be written to the cache under the old view, and once more
/// under the waiting one at the next step.
#[tokio::test]
async fn a_ride_that_brings_no_view_takes_the_waiting_one_into_the_same_request() {
    for (name, answer) in answers_without_a_view() {
        let sent = step(answer, Some(cut(2, "m12345678.0")), |_| ()).await;
        assert_eq!(sent.rides(), 1, "{name}");
        assert_eq!(sent.prompt(), 2, "{name}: the first message is cut");
        assert_eq!(sent.facts.first().unwrap(), "applied:2:1", "{name}");
        let Prepared::Ready { applied, .. } = &sent.prepared else {
            unreachable!()
        };
        let identity = cut(2, "m12345678.0").applied();
        assert_eq!(applied.as_ref(), Some(&identity), "{name}");
        // The provider hears in the same step which view the request uses.
        let (method, last) = sent.calls.last().unwrap();
        assert_eq!(method, "compaction.notice", "{name}");
        assert_eq!(last["applied_view"], json!(identity), "{name}");
    }
}

#[tokio::test]
async fn a_ride_that_brings_no_view_changes_nothing_when_none_waits() {
    for (name, answer) in answers_without_a_view().into_iter().take(3) {
        let sent = step(answer, None, |_| ()).await;
        assert_eq!((sent.rides(), sent.prompt()), (1, 3), "{name}");
        assert!(sent.facts.is_empty(), "{name}: {:?}", sent.facts);
    }
}

#[tokio::test]
async fn the_view_a_ride_brings_goes_before_the_waiting_one() {
    let answer = json!({"answer": "view", "view": cut(3, "m12345678.1")});
    let sent = step(answer, Some(cut(2, "m12345678.0")), |_| ()).await;
    assert_eq!(sent.prompt(), 1);
    assert_eq!(sent.facts[..2], ["accepted:3", "applied:3:1"]);
}

/// A view that waits belongs to the next step's boundary unless something rewrites this request.
#[tokio::test]
async fn a_step_that_doesnt_ride_leaves_the_waiting_view_to_the_next_boundary() {
    let waiting = Some(cut(2, "m12345678.0"));
    let sent = step(json!({"answer": "nothing"}), waiting, |at| {
        at.previous = None
    })
    .await;
    assert_eq!((sent.rides(), sent.prompt()), (0, 3));
    assert!(sent.facts.is_empty(), "{:?}", sent.facts);
}

/// A waiting view that doesn't fit the transcript is refused as at a boundary, and the request
/// goes out as it was.
#[tokio::test]
async fn a_waiting_view_that_the_boundary_refuses_leaves_the_request_as_it_was() {
    let waiting = Some(cut(2, "unknown"));
    let sent = step(json!({"answer": "nothing"}), waiting, |_| ()).await;
    assert_eq!((sent.rides(), sent.prompt()), (1, 3));
    assert!(sent.facts.is_empty(), "{:?}", sent.facts);
    let notices = serde_json::to_string(&sent.calls).unwrap();
    assert!(notices.contains("view_refused"), "{notices}");
}

/// A request that the model provider refused as too long isn't sent again unchanged on silence,
/// but the waiting view can be just what makes it fit.
#[tokio::test]
async fn an_unanswered_ride_for_a_refused_request_sends_it_again_only_under_a_waiting_view() {
    let refused = |at: &mut At<'_>| {
        at.overflow = Some(Overflow {
            request_tokens: Some(1_000),
        });
    };
    let silence = || json!({"unanswered": true});
    let sent = step(silence(), Some(cut(2, "m12345678.0")), refused).await;
    assert_eq!(sent.prompt(), 2);
    let sent = step(silence(), None, refused).await;
    assert!(matches!(sent.prepared, Prepared::OverflowRideUnanswered));
}

#[tokio::test]
async fn a_stop_during_the_ride_applies_no_waiting_view() {
    let cancel: &'static CancellationToken = Box::leak(Box::default());
    let stop: &'static CancellationToken = Box::leak(Box::default());
    cancel.cancel();
    let waiting = Some(cut(2, "m12345678.0"));
    let sent = step(json!({"answer": "nothing"}), waiting, |at| {
        at.stops = Some(Stops { cancel, stop });
    })
    .await;
    assert!(matches!(sent.prepared, Prepared::Stopped));
    assert!(sent.facts.is_empty(), "{:?}", sent.facts);
}
