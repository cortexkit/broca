//! Which paused runs take a queued send that somebody asks to move into the running turn, and what
//! the next process is told of it.

use super::sign_in_probe_tests::paused_on;
use super::*;
use crate::promote::Ask;
use broca_protocol::PauseReason;
use broca_session_store::record::{Pause, QueuedSend};
use cortexkit_role_llm_runner::promote::{PromoteReason, PromoteReply, PromoteRequest};

/// A plain send that waits in the queue as `sub-r2`, under the send id `k2`.
pub(super) fn waiting() -> Record {
    let words = serde_json::json!([
        {"role": "user", "content": [{"type": "text", "text": "words that wait"}]}
    ]);
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        submission_id: "sub-r2".into(),
        send_id: Some("k2".into()),
        input: serde_json::from_value(words).unwrap(),
        setup: Vec::new(),
        written_at_ms: Some(1),
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

/// The request to move [`waiting`] into the running turn.
pub(super) fn ask() -> Ask {
    Ask {
        principal: None,
        scope: Default::default(),
        request: PromoteRequest::new("k2", "ask-1"),
    }
}

pub(super) fn no_active_run() -> PromoteReply {
    PromoteReply::NotPromoted {
        reason: PromoteReason::NoActiveRun,
    }
}

fn paused_for(reason: PauseReason) -> Record {
    let samples = cortexkit_role_llm_runner::vectors::file("spend-limit-pause.json").unwrap();
    let samples: serde_json::Value = serde_json::from_str(samples).unwrap();
    Record::Pause(Pause {
        run_id: "r1".into(),
        reason,
        ts_ms: broca_core::clock::epoch_millis(),
        error: None,
        account_limit: None,
        spend_limit: (reason == PauseReason::SpendLimit).then(|| {
            Box::new(broca_session_store::record::SpendLimitPause {
                detail: serde_json::from_value(samples["status"]["spend_limit"].clone()).unwrap(),
                request_id: "r1:step-1".into(),
                question: broca_session_store::record::SpendLimitQuestion::BudgetOwner,
            })
        }),
        unsettled: None,
        routing_admission: None,
    })
}

/// A run that waits for a restart or a held call goes on by itself, so it takes the send. One that
/// waits for a person or for a limit refuses steers, and a send moved into it would wait with it
/// while the asker reads that it was sent: it stays queued.
#[tokio::test]
async fn only_a_pause_that_takes_steers_takes_a_promoted_send() {
    for (reason, takes) in [
        (PauseReason::Restart, true),
        (PauseReason::ToolHeld, true),
        (PauseReason::AuthRequired, false),
        (PauseReason::SpendLimit, false),
        (PauseReason::AccountLimit, false),
    ] {
        let mut actor = paused_on(&format!("promote-{reason:?}"), false, 0)
            .await
            .actor;
        actor.append_own(paused_for(reason)).await.unwrap();
        actor.append_own(waiting()).await.unwrap();
        let answer = actor.promote(ask()).await.unwrap();
        let expected = if takes {
            PromoteReply::Promoted
        } else {
            no_active_run()
        };
        assert_eq!(answer, expected, "{reason:?}");
        let queue = &actor.session.operations().queue;
        assert_eq!(queue.len(), 1, "{reason:?}");
        assert_eq!(queue[0].joins_run("r1"), takes, "{reason:?}");
    }
}

/// While the module stops for a restart, a session that gets a promoted send is registered for the
/// next process, which opens only registered sessions by itself. Its unfinished run registered it
/// already, but that marker can be missing, and then the send would wait until somebody opens the
/// chat.
#[tokio::test]
async fn a_send_promoted_while_the_module_stops_registers_its_session() {
    let fixture = paused_on("promote-registers", false, 0).await;
    let index = broca_test_support::scratch_root()
        .join(format!("promote-registers-index-{}", std::process::id()));
    let addr = broca_session_store::backend::SessionAddr(broca_core::session_addr(&tests::bind()));
    let mut actor = fixture.actor.with_recovery_index(index.clone());
    actor
        .append_own(paused_for(PauseReason::Restart))
        .await
        .unwrap();
    actor.append_own(waiting()).await.unwrap();
    fixture.registry.begin_accepting_drain(u64::MAX);
    // The marker existed and was lost: the folder that held it is there.
    crate::store_open::recovery::register_candidate(&index, &addr).unwrap();
    crate::store_open::recovery_index::remove(&index, &addr).unwrap();
    let registered = || crate::store_open::recovery_index::registered_for_test(&index, &addr);
    assert!(!registered());
    let answer = actor.promote(ask()).await.unwrap();
    assert_eq!(answer, PromoteReply::Promoted);
    assert!(registered());
    let _ = std::fs::remove_dir_all(index);
}
