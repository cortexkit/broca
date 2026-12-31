//! A queued send that was moved into the running turn, across a restart and a crash.

use super::super::media_render::crash_cuts::boundaries;
use super::*;
use crate::promote::{route, Ask};
use cortexkit_role_llm_runner::promote::{PromoteReason, PromoteReply, PromoteRequest};

const WORDS: &str = "the words that waited";

async fn queue(rig: &Rig) -> SendOutcome {
    let mut request = request(WORDS);
    request.tools = None;
    request.policy_allowed = Default::default();
    rig.registry
        .route_submission(
            &rig.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r2".into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::SendId("k2".into()),
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
        .unwrap()
}

async fn promote(rig: &Rig, request_id: &str) -> PromoteReply {
    let ask = Ask {
        principal: None,
        scope: Default::default(),
        request: PromoteRequest::new("k2", request_id),
    };
    route(&rig.registry, &rig.key, ask).await.unwrap()
}

/// Waits until nothing runs or waits any more, and gives how often the words stand in the chat.
async fn placed(rig: &Rig) -> usize {
    broca_test_support::wait_until("the chat is idle with an empty queue", || async {
        let view = rig.view().await;
        let busy = rig
            .registry
            .open_handle(&rig.key)
            .is_some_and(|handle| handle.run_in_flight.load(Ordering::Acquire) != 0);
        let run = view.operations.run.as_ref();
        if !busy
            && view.operations.queue.is_empty()
            && run.is_some_and(|run| run.finished.is_some())
        {
            Ok(())
        } else {
            Err(format!("{:?} {run:?}", view.operations.queue))
        }
    })
    .await;
    let view = rig.view().await;
    let messages = view.conversation.held_messages_of(Role::User).unwrap();
    let with_words = messages
        .iter()
        .filter(|message| format!("{message:?}").contains(WORDS));
    with_words.count()
}

fn answers() -> Vec<Vec<NormalizedEvent>> {
    let step = super::super::super::tests::text_step;
    vec![step("a1", "one"), step("a2", "two"), step("a3", "three")]
}

/// A request that arrives while the module prepares to stop is recorded, and the first model
/// request after the restart has the words.
#[tokio::test]
async fn a_send_promoted_while_the_module_stops_is_in_the_first_request_after_it() {
    let original = Rig::new(Cutting::new(1, Vec::new(), Vec::new())).await;
    original.send_and_hang(request("hello")).await;
    original.registry.begin_accepting_drain(u64::MAX);
    let queued = queue(&original).await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    assert_eq!(promote(&original, "a").await, PromoteReply::Promoted);
    original.stop().await;
    let restarted = original
        .restarted(Cutting::new(0, Vec::new(), answers()))
        .await;
    assert_eq!(placed(&restarted).await, 1);
    let first = &restarted.provider.inner.calls()[0];
    assert!(format!("{:?}", first.prompt).contains(WORDS), "{first:?}");
    assert_eq!(promote(&restarted, "a").await, PromoteReply::Promoted);
    assert_eq!(promote(&restarted, "b").await, PromoteReply::Delivered);
    let story = restarted.story().await;
    assert!(!story.contains(&"start r2".to_owned()), "{story:?}");
    restarted.stop().await;
}

/// In an idle chat whose sends wait for the restart no run is active, so the send stays as it is
/// and runs as the next turn. The first answer stays the same afterwards.
#[tokio::test]
async fn without_an_active_run_a_send_stays_queued() {
    let original = Rig::new(Cutting::new(0, Vec::new(), answers())).await;
    original.send(request("hello")).await;
    original.ended().await;
    original.registry.begin_accepting_drain(u64::MAX);
    let queued = queue(&original).await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    let not_promoted = PromoteReply::NotPromoted {
        reason: PromoteReason::NoActiveRun,
    };
    assert_eq!(promote(&original, "a").await, not_promoted);
    assert!(!original.view().await.operations.queue[0].was_promoted());
    original.stop().await;
    let restarted = original
        .restarted(Cutting::new(0, Vec::new(), answers()))
        .await;
    assert_eq!(placed(&restarted).await, 1);
    assert_eq!(promote(&restarted, "a").await, not_promoted);
    assert_eq!(promote(&restarted, "b").await, PromoteReply::Delivered);
    let story = restarted.story().await;
    assert!(story.contains(&"start r2".to_owned()), "{story:?}");
    restarted.stop().await;
}

/// The chat at each record a crash can leave its log at, from the queued send on: whichever it is,
/// the words end up in the chat exactly once, and an answer that was given is given again.
#[tokio::test]
async fn a_crash_at_any_record_delivers_a_promoted_send_exactly_once() {
    let original = Rig::new(Cutting::new(1, Vec::new(), Vec::new())).await;
    original.send_and_hang(request("hello")).await;
    queue(&original).await;
    assert_eq!(promote(&original, "a").await, PromoteReply::Promoted);
    let whole = original
        .restarted(Cutting::new(0, Vec::new(), answers()))
        .await;
    assert_eq!(placed(&whole).await, 1);
    whole.stop().await;
    original.stop().await;

    let (log, cuts) = boundaries(&whole.dir, &whole.key, Cipher::None).await;
    let from = cuts
        .iter()
        .position(|(_, what)| what == "QueuedSend")
        .expect("the queued send is in the open log");
    let after: Vec<&str> = cuts[from..].iter().map(|(_, what)| what.as_str()).collect();
    for kind in ["SendPromoted", "Delivery", "StepStart", "RunEnd"] {
        assert!(after.contains(&kind), "{after:?}");
    }
    for (at, (cut, what)) in cuts.iter().enumerate().skip(from) {
        let dir = whole.snapshot_dir(false);
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.join(&log))
            .unwrap()
            .set_len(*cut)
            .unwrap();
        let provider = Cutting::new(0, Vec::new(), answers());
        let rig = Rig::at(dir, whole.key.clone(), provider, None).await;
        rig.recover().await;
        // Opening the chat starts what its queue holds, when no unfinished run does.
        rig.registry.actor_for(&rig.key).await.unwrap();
        assert_eq!(placed(&rig).await, 1, "cut {at} after {what}");
        let answered = cuts[..=at].iter().any(|(_, what)| what == "SendPromoted");
        let again = promote(&rig, "a").await;
        let first = if answered {
            PromoteReply::Promoted
        } else {
            PromoteReply::Delivered
        };
        assert_eq!(again, first, "cut {at} after {what}");
        rig.stop().await;
    }
}
