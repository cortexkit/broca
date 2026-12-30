//! A released session in which a note waits that can only ride along with a run somebody else starts.
//! No such run comes any more.

use super::*;
use crate::serve::{ServeError, ServeHandler, SessionChangeError};
use broca_protocol::{BindPrincipal, SendScope};
use broca_session_store::record::{DeliveryOrdered, Retention, RetentionEvent};
use cortexkit_role_llm_runner::session_retention::{ReleaseState, RunActiveState};

fn owner() -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: "starter".into(),
    }
}

/// A run of [`owner`] that ended at `ended_ms`, and a queued send `note`: one that starts a run of
/// its own, or one that only rides on another's.
fn waiting(ended_ms: u64, starts_a_run: bool) -> Vec<Record> {
    let principal = serde_json::to_value(owner()).unwrap();
    let Record::RunStart(mut start) = store_start("r1", None, STARTED_MS) else {
        unreachable!("`store_start` builds a run start");
    };
    start.principal = Some(principal.clone());
    let Record::QueuedSend(mut queued) = store_queued(None, ENDED_MS) else {
        unreachable!("`store_queued` builds a queued send");
    };
    queued.send_id = Some("note".into());
    queued.submission_id = "sub-r2".into();
    let mut receipt = queued.receipt.unwrap().parse();
    receipt["principal"] = principal;
    queued.receipt = Some(receipt.into());
    let mut records = vec![
        Record::RunStart(start),
        store_end("r1", ended_ms),
        store_billed("r1"),
    ];
    if !starts_a_run {
        records.push(Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: "sub-r2".into(),
            order: serde_json::json!({"modes": ["tool_result"]}),
            sent_by: None,
        }));
    }
    records.push(Record::QueuedSend(queued));
    records
}

/// The release takes the note back in its own write: the sender hears so, and nothing holds the
/// session back from its deletion. A release at an expected revision is refused for it and leaves it
/// waiting, because the head that its caller compared doesn't show the note.
#[tokio::test]
async fn a_release_takes_back_a_note_no_run_can_deliver() {
    for expects in [false, true] {
        let rig = Rig::new(
            &format!("released-note-{expects}"),
            Duration::from_millis(1),
        )
        .await;
        let key = rig.key("released");
        // The session's last activity lies ahead of the clock, so that it still answers for the
        // note after the release.
        let due_ms = crate::actor::epoch_ms() + 600_000;
        rig.seed_in(StorageClass::Ordinary, &key, &waiting(due_ms, false), false)
            .await;
        let status = || async {
            ServeHandler::send_status(&rig.registry, &key, "note", Some(&owner())).await
        };
        let waits = || async {
            let status = status().await.unwrap().result;
            assert!(
                matches!(status, broca_wire::SendResult::Pending { .. }),
                "{status:?}"
            );
        };
        waits().await;
        let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
        let revision = crate::store_head::revision(&view);
        drop(view);
        let (owner, scope) = (owner(), SendScope::Unstamped);
        let release = |expect| {
            let registry = &rig.registry;
            registry.session_release(&key, Some(&owner), &scope, expect)
        };
        if expects {
            let refused = release(Some(revision)).await;
            assert!(
                matches!(&refused, Err(SessionChangeError::RunActive(state))
                    if *state == RunActiveState::queued()),
                "{refused:?}"
            );
            waits().await;
        }
        let reply = release(None).await.unwrap();
        assert_eq!(reply.state, ReleaseState::pending());
        let taken_back = status().await;
        assert!(
            matches!(&taken_back, Err(ServeError::SendRetracted { submission_id })
                if submission_id == "sub-r2"),
            "{taken_back:?}"
        );
        broca_test_support::wait_until("the session closed", || async {
            match rig.registry.open_sessions() {
                open if open.is_empty() => Ok(()),
                open => Err(format!("{open:?}")),
            }
        })
        .await;
        assert_eq!(rig.registry.sweep_once(due_ms).await.unwrap(), 1);
        assert_eq!(rig.runtime.class_of(&key).unwrap(), None);
    }
}

/// A session released before a release took such notes back goes too. One in which a send waits that
/// starts a run stays until that run was made.
#[tokio::test]
async fn a_note_doesnt_keep_a_session_released_before() {
    let rig = Rig::new("released-note-before", Duration::from_secs(600)).await;
    let keys = [false, true].map(|starts_a_run| {
        let key = rig.key(if starts_a_run { "run" } else { "note" });
        let mut records = waiting(ENDED_MS, starts_a_run);
        records.push(Record::Retention(Retention {
            event: RetentionEvent::Released,
            at_ms: ENDED_MS,
            policy: None,
        }));
        (key, records)
    });
    for (key, records) in &keys {
        rig.seed(key, records, false).await;
    }
    assert_eq!(rig.registry.sweep_once(DEADLINE_MS).await.unwrap(), 1);
    let [(note, _), (run, _)] = &keys;
    assert_eq!(rig.runtime.class_of(note).unwrap(), None);
    assert_eq!(
        rig.runtime.class_of(run).unwrap(),
        Some(StorageClass::Ephemeral)
    );
}
