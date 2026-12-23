//! The floor of records that need model list trust: a run start with its list's trust id, and a
//! queued send that ended undelivered.

use super::*;
use crate::record::{QueueEnd, Retraction};
use broca_records::floor::{read_floor, CATALOG_TRUST_FEATURE, FEATURE_FLOOR_FILENAME};
use serde_json::json;

fn start(run_id: &str, trust_id: Option<&str>) -> Record {
    let mut config = json!({"context_epoch": 0});
    if let Some(trust_id) = trust_id {
        config["trust_id"] = trust_id.into();
    }
    let mut start = fixture_run_start(Vec::new());
    start.run_id = run_id.into();
    start.run_choices = Some(json!({"config": config}));
    Record::RunStart(Box::new(start))
}

fn retraction(ended: bool) -> Record {
    Record::Retraction(Retraction {
        submission_id: "sub-r".into(),
        failure: Some(json!({"run_id": "r", "error": {"class": "transient", "message": "m"}})),
        ended: ended.then(|| QueueEnd {
            reason: json!({"kind": "catalog_withdrawn"}),
            at_ms: 7,
        }),
    })
}

/// Neither record is written while the state root can't take the name. Once it can, the name is
/// in the state root and in the session's head, which a move carries to the next computer.
#[test]
fn a_failed_raise_writes_no_record_that_needs_catalog_trust() {
    block_on(async {
        for record in [start("marked", Some("list-a")), retraction(true)] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
            let mut session = history(&store, &deployment).await;
            let written = session.records_from(0).await.unwrap();
            let head = store.read_head(&addr()).await.unwrap();
            let floor = root.0.join(FEATURE_FLOOR_FILENAME);
            std::fs::create_dir(&floor).unwrap();
            let refused = session.append(std::slice::from_ref(&record), true).await;
            assert!(refused.is_err(), "{record:?}");
            assert!(!session.poisoned(), "the raise failed before the append");
            assert_eq!(session.records_from(0).await.unwrap(), written);
            assert_eq!(store.read_head(&addr()).await.unwrap(), head);

            std::fs::remove_dir(&floor).unwrap();
            session
                .append(std::slice::from_ref(&record), true)
                .await
                .unwrap();
            assert!(read_floor(&floor).unwrap().contains(CATALOG_TRUST_FEATURE));
            assert_eq!(session.head().features, [CATALOG_TRUST_FEATURE]);
            drop(session);
            let reopened = Session::load(&store, addr(), &triple(), &deployment)
                .await
                .unwrap();
            assert_eq!(reopened.head().features, [CATALOG_TRUST_FEATURE]);
            let records = reopened.records_from(0).await.unwrap();
            assert!(records.iter().any(|(_, written)| *written == record));
        }
    });
}

/// A computer whose model list has no trust id keeps its rollback targets.
#[test]
fn records_without_catalog_trust_raise_nothing() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let mut session = history(&store, &deployment).await;
        session
            .append(&[start("plain", None), retraction(false)], true)
            .await
            .unwrap();
        assert!(session.head().features.is_empty());
        assert!(!root.0.join(FEATURE_FLOOR_FILENAME).exists());
    });
}

/// A seal moves the marked start into a checkpoint, on a state root that hasn't the name yet.
#[test]
fn a_checkpoint_with_a_trust_id_raises_the_floor_again() {
    block_on(async {
        let source = Root::new();
        let fresh = Root::new();
        std::fs::create_dir_all(&fresh.0).unwrap();
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let store = LocalBackend::new(&source.0);
        let mut session = history(&store, &deployment).await;
        session
            .append(&[start("marked", Some("list-a"))], true)
            .await
            .unwrap();
        drop(session);
        let store = LocalBackend::for_state_root(&source.0, &fresh.0);
        let mut session = Session::load(&store, addr(), &triple(), &deployment)
            .await
            .unwrap();
        session.seal(None, 100).await.unwrap();
        let floor = read_floor(&fresh.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
        assert!(floor.contains(CATALOG_TRUST_FEATURE));
        assert_eq!(session.head().features, [CATALOG_TRUST_FEATURE]);
        let run = session.operations.run.as_ref().unwrap();
        let kept = run.start.as_ref().unwrap().run_choices.as_ref().unwrap();
        assert_eq!(kept["config"]["trust_id"], "list-a");
    });
}

/// Seals the session on a state root without the name, and returns the names its head then has.
async fn seal_on_a_fresh_root(source: &Root, deployment: &DeploymentKey) -> Vec<String> {
    let fresh = Root::new();
    std::fs::create_dir_all(&fresh.0).unwrap();
    let store = LocalBackend::for_state_root(&source.0, &fresh.0);
    let mut session = Session::load(&store, addr(), &triple(), deployment)
        .await
        .unwrap();
    session.seal(None, 100).await.unwrap();
    let floor = read_floor(&fresh.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
    assert!(floor.contains(CATALOG_TRUST_FEATURE));
    session.head().features.clone()
}

/// A later run without an id leaves nothing in the state to show that an earlier one had it. The
/// earlier start is still in the session, so its head alone has to say so.
#[test]
fn a_checkpoint_after_an_unmarked_run_still_needs_catalog_trust() {
    block_on(async {
        let source = Root::new();
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let store = LocalBackend::new(&source.0);
        let mut session = history(&store, &deployment).await;
        for start in [start("marked", Some("list-a")), start("plain", None)] {
            session.append(&[start], true).await.unwrap();
        }
        drop(session);
        let features = seal_on_a_fresh_root(&source, &deployment).await;
        assert_eq!(features, [CATALOG_TRUST_FEATURE]);
    });
}

/// A backup can hold a head older than the log it was copied with. A checkpoint of such a session
/// puts the name back into the head, from the records alone.
#[test]
fn a_checkpoint_marks_a_head_that_lost_catalog_trust() {
    block_on(async {
        for record in [start("marked", Some("list-a")), retraction(true)] {
            let source = Root::new();
            let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
            let store = LocalBackend::new(&source.0);
            let mut session = history(&store, &deployment).await;
            let before = session.head_version();
            session.append(&[record], true).await.unwrap();
            drop(session);
            let old = store.read_head_version(&addr(), before).unwrap().unwrap();
            let (_, current) = store.read_head(&addr()).await.unwrap().unwrap();
            store
                .write_head(&addr(), &old, Some(current), current + 1)
                .await
                .unwrap();
            let features = seal_on_a_fresh_root(&source, &deployment).await;
            assert_eq!(features, [CATALOG_TRUST_FEATURE]);
        }
    });
}
