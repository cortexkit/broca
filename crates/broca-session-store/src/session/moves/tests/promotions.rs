//! The floor of a checkpoint that carries a queued send which was moved into a run.

use super::*;
use crate::record::{PromoteOutcome, QueuedSend, SendPromoted};
use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, SEND_PROMOTED_FEATURE};

fn queued() -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        submission_id: "sub-1".into(),
        send_id: Some("send-1".into()),
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: None,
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

fn promoted() -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: "ask-1".into(),
        caller: "reserved:chat".into(),
        send_id: "send-1".into(),
        submission_id: Some("sub-1".into()),
        outcome: PromoteOutcome::Promoted,
        reason: None,
        run_id: Some("r1".into()),
        at_ms: 7,
    })
}

/// A backup can hold a head older than the log it was copied with, so the head doesn't always say
/// that the log has a promoted send. A checkpoint of such a session names the format from the queue
/// alone, in the head and in the state root, so that an older build never opens it. A send that
/// only waits needs no name.
#[test]
fn a_checkpoint_with_a_promoted_send_marks_a_head_that_lost_the_name() {
    block_on(async {
        for (records, named) in [(vec![queued(), promoted()], true), (vec![queued()], false)] {
            let source = Root::new();
            let fresh = Root::new();
            std::fs::create_dir_all(&fresh.0).unwrap();
            let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
            let store = LocalBackend::new(&source.0);
            let mut session = history(&store, &deployment).await;
            let before = session.head_version();
            session.append(&records, true).await.unwrap();
            drop(session);
            let old = store.read_head_version(&addr(), before).unwrap().unwrap();
            let (_, current) = store.read_head(&addr()).await.unwrap().unwrap();
            store
                .write_head(&addr(), &old, Some(current), current + 1)
                .await
                .unwrap();

            let store = LocalBackend::for_state_root(&source.0, &fresh.0);
            let mut session = Session::load(&store, addr(), &triple(), &deployment)
                .await
                .unwrap();
            assert!(session.head().features.is_empty(), "the older head");
            session.seal(None, 100).await.unwrap();
            assert_eq!(session.operations.queue[0].joins_run("r1"), named);
            let floor = fresh.0.join(FEATURE_FLOOR_FILENAME);
            if named {
                assert_eq!(session.head().features, [SEND_PROMOTED_FEATURE]);
                assert!(read_floor(&floor).unwrap().contains(SEND_PROMOTED_FEATURE));
            } else {
                assert!(session.head().features.is_empty());
                assert!(!floor.exists());
            }
        }
    });
}
