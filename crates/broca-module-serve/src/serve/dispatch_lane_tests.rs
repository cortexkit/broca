//! What a session's requests may rely on about each other's order.

use std::sync::{Arc, Mutex};

use broca_module::store_reads::turn::place_taken;
use tokio::sync::Notify;

use super::*;
use crate::manifest::*;

/// What the requests of one session did, in order.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<String>>>);

impl Seen {
    fn note(&self, what: &str) {
        self.0.lock().unwrap().push(what.into());
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

/// Sends the request `method` on `lane`: it notes its start, takes its place, waits for `answer`
/// and notes its answer.
fn sent(lane: &Arc<DispatchLane>, method: &'static str, seen: &Seen, answer: &Arc<Notify>) {
    let (ticket, seen, answer) = (lane.reserve(), seen.clone(), Arc::clone(answer));
    tokio::spawn(async move {
        let turn = ticket.wait().await;
        run_in_turn(Some(turn), method, async {
            seen.note(&format!("{method} starts"));
            place_taken().await;
            answer.notified().await;
            seen.note(&format!("{method} answered"));
        })
        .await;
    });
}

async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

/// A read starts only once everything sent before it is answered, so it sees all of it.
#[tokio::test]
async fn a_read_waits_for_what_was_sent_before_it() {
    let (lane, seen) = (Arc::new(DispatchLane::new()), Seen::default());
    let (send, head) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    sent(&lane, OP_SEND, &seen, &send);
    sent(&lane, OP_HEAD, &seen, &head);
    settle().await;
    assert_eq!(seen.take(), ["session.send starts"]);
    send.notify_one();
    settle().await;
    assert_eq!(
        seen.take(),
        ["session.send answered", "session.head starts"]
    );
}

/// Nothing sent after a read waits for the read's answer.
#[tokio::test]
async fn nothing_waits_for_a_read_sent_before_it() {
    let (lane, seen) = (Arc::new(DispatchLane::new()), Seen::default());
    let (read, later) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    later.notify_one();
    sent(&lane, OP_READ, &seen, &read);
    sent(&lane, OP_SEND, &seen, &later);
    settle().await;
    assert_eq!(
        seen.take(),
        [
            "session.read starts",
            "session.send starts",
            "session.send answered"
        ]
    );
    read.notify_one();
    settle().await;
    assert_eq!(seen.take(), ["session.read answered"]);
}

/// A subscription keeps the turn until it is attached, so its stream has the events of a message
/// sent right after it. So does every request that changes the session, for what follows it.
#[tokio::test]
async fn a_subscription_and_a_change_keep_the_turn_until_they_are_answered() {
    for method in [
        OP_SUBSCRIBE,
        OP_SEND,
        OP_CANCEL,
        OP_RETRACT,
        OP_REFRESH,
        "session.upload_append",
        "session.upload_status",
    ] {
        let (lane, seen) = (Arc::new(DispatchLane::new()), Seen::default());
        let (first, second) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        sent(&lane, method, &seen, &first);
        sent(&lane, OP_HEAD, &seen, &second);
        settle().await;
        assert_eq!(seen.take(), [format!("{method} starts")]);
        first.notify_one();
        settle().await;
        assert_eq!(
            seen.take(),
            [
                format!("{method} answered"),
                "session.head starts".to_owned()
            ]
        );
    }
}

/// One session's reads go on a bounded number at a time, so they leave the connection's request
/// slots to other sessions.
#[tokio::test]
async fn a_sessions_reads_go_on_a_bounded_number_at_a_time() {
    let (lane, seen) = (Arc::new(DispatchLane::new()), Seen::default());
    let (answer, send) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    for _ in 0..READS_BESIDE + 1 {
        sent(&lane, OP_SESSION_SEND_STATUS, &seen, &answer);
    }
    sent(&lane, OP_SEND, &seen, &send);
    settle().await;
    let started = seen.take();
    assert_eq!(started.len(), READS_BESIDE, "{started:?}");
    answer.notify_one();
    settle().await;
    assert_eq!(
        seen.take(),
        [
            "session.send_status answered",
            "session.send_status starts",
            "session.send starts"
        ]
    );
}

/// A read that ends without saying it took its place, as one refused before it reads anything,
/// passes its turn on.
#[tokio::test]
async fn a_read_refused_before_it_reads_passes_its_turn_on() {
    let lane = Arc::new(DispatchLane::new());
    let turn = lane.reserve().wait().await;
    run_in_turn(Some(turn), OP_HEAD, async {}).await;
    lane.reserve().wait().await;
}
