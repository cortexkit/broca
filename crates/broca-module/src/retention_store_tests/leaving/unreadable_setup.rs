//! What a run spent stays owed while the setup its start names can't be read for a moment, as when
//! too many files are open. The session is the only place that knows it, so nothing deletes or
//! leaves the session until a later read has exported it.

use super::super::damaged_requests::{answered, closed, now_ms};
use super::super::ledger_deadline::message;
use super::*;
use broca_records::move_fence;
use broca_session_store::record::PartKind;
use broca_session_store::session::moves;
use broca_session_store::setup::SetupStore;

/// A stored setup part, and where its file waits while reads of it fail.
struct Part {
    path: PathBuf,
    aside: PathBuf,
}

impl Part {
    /// Every read fails with an error that doesn't say the part is gone: a folder is in the place
    /// of its file.
    fn fail_reads(&self) {
        std::fs::rename(&self.path, &self.aside).unwrap();
        std::fs::create_dir(&self.path).unwrap();
    }

    fn mend(&self) {
        std::fs::remove_dir(&self.path).unwrap();
        std::fs::rename(&self.aside, &self.path).unwrap();
    }
}

/// Creates the session `key` in the root of `class`, holding a run that ended at `ended_ms` and
/// whose spend isn't exported, then `last`. Only an ephemeral one expires. Returns the setup part
/// that the run's start names.
async fn seed_owing(
    rig: &Rig,
    class: StorageClass,
    key: &BindIdentity,
    ended_ms: u64,
    last: Vec<Record>,
) -> Part {
    let store = class.store_root(&rig.root);
    let backend = LocalBackend::for_state_root(store.clone(), &rig.root);
    let format = serde_json::to_value(broca_protocol::request::ResponseFormat::default()).unwrap();
    let (bytes, _) = broca_session_loop::parts::canonical(&format).unwrap();
    let setup = deployment().setup_key();
    let (part, _) = SetupStore::new(&backend, &setup)
        .put(PartKind::ResponseFormat, &bytes)
        .await
        .unwrap();
    let retention = (class == StorageClass::Ephemeral).then_some(SECONDS);
    let Record::RunStart(mut start) = started("r1", retention) else {
        unreachable!("`started` builds a run start");
    };
    start.setup = vec![part.clone()];
    let mut records = vec![Record::RunStart(start)];
    records.extend(message(1, ended_ms, 10));
    records.extend(answered(1, 2, ended_ms));
    records.push(store_end("r1", ended_ms));
    exportable(&mut records);
    records.extend(last);
    rig.seed_in(class, key, &records, false).await;
    Part {
        path: store.join("setup").join(setup.name(&part.digest)),
        aside: rig.root.join("aside"),
    }
}

/// The input tokens of each run's segment that the export holds.
fn exported(rig: &Rig) -> Vec<Option<u64>> {
    let index = &rig.runtime.billing().unwrap().index;
    let facts = index.read_page(None, 100).unwrap().facts;
    facts
        .iter()
        .filter_map(|fact| fact.segment.as_session())
        .map(|segment| segment.usage.input_tokens)
        .collect()
}

/// Neither a pass nor the operator deletes the session. The next open exports what its run spent,
/// and then the pass deletes it.
#[tokio::test]
async fn a_session_whose_spend_cant_be_read_for_a_moment_is_kept() {
    let rig = Rig::new("setup-unread", Duration::from_millis(50)).await;
    let key = rig.key("chat");
    let ended = now_ms();
    let part = seed_owing(&rig, StorageClass::Ephemeral, &key, ended, Vec::new()).await;
    let due = ended + 2 * SECONDS * 1_000;
    part.fail_reads();
    let swept = rig.service.sweep_store(&rig.runtime, due, true).await;
    assert!(swept.is_empty(), "{swept:?}");
    let deleted = rig
        .service
        .delete_store_session_for_operator(&rig.runtime, &key, due, false)
        .await;
    assert_eq!(
        deleted,
        Ok(crate::retention::store::OperatorDeletion::Busy(
            "a run's spend is not exported yet"
        ))
    );
    assert!(rig.holds(&key));
    part.mend();
    rig.registry.actor_for(&key).await.unwrap();
    closed(&rig, &key).await;
    assert_eq!(rig.billing_owed(&key).await, 0);
    assert_eq!(exported(&rig), [Some(100)]);
    let swept = rig.service.sweep_store(&rig.runtime, due, true).await;
    assert_eq!(swept, [key]);
}

/// A chat that goes on in another session is left only once what it spent is exported.
#[tokio::test]
async fn a_session_whose_spend_cant_be_read_for_a_moment_is_not_left() {
    let rig = Rig::new("leave-setup-unread", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let part = seed_owing(&rig, CLASS, &key, ENDED_MS, vec![freeze()]).await;
    part.fail_reads();
    assert!(rig.leave(&key).await.is_err());
    assert!(rig.mark(&key).is_none());
    assert_eq!(rig.billing_owed(&key).await, 1);
    part.mend();
    rig.leave(&key).await.unwrap();
    assert_eq!(rig.billing_owed(&key).await, 0);
    assert_eq!(exported(&rig), [Some(100)]);
}

/// Nobody else goes on with what an archived session or one that was left still owes, so the
/// session is deleted here only once that is exported.
#[tokio::test]
async fn an_unserved_session_whose_spend_cant_be_read_for_a_moment_is_kept() {
    for archived in [false, true] {
        let name = format!("unserved-setup-unread-{archived}");
        let rig = Rig::new(&name, Duration::from_secs(600)).await;
        let key = rig.key("chat");
        let last = (!archived).then(freeze).into_iter().collect();
        let part = seed_owing(&rig, CLASS, &key, ENDED_MS, last).await;
        if archived {
            let sidecar = moved_away::begin_move(&rig, &key).await;
            let (backend, deployment) = (rig.runtime.backend(CLASS), rig.runtime.deployment());
            moves::release_to_archive(&backend, &addr(&key), "cut", "the archive", deployment)
                .await
                .unwrap();
            move_fence::release_to_archive(&rig.root, &sidecar, "cut", "the archive")
                .unwrap()
                .unwrap();
        } else {
            mark_as_left(&rig, &key, false);
        }
        part.fail_reads();
        assert!(rig.release(&key).await.is_err(), "archived {archived}");
        assert!(rig.stored(&key), "archived {archived}");
        assert!(exported(&rig).is_empty(), "archived {archived}");
        part.mend();
        assert_eq!(rig.release(&key).await, Ok(ReleaseState::deleted()));
        assert_eq!(exported(&rig), [Some(100)], "archived {archived}");
    }
}

/// A cache warm was recorded after its run had been billed, and the process ended before what it
/// cost was exported. The session's records can't tell that, so the pass that deletes the session
/// exports it first, and keeps the session as long as that fails.
#[tokio::test]
async fn a_late_cache_warm_is_exported_before_its_session_is_deleted() {
    let rig = Rig::new("late-warm", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let ended = now_ms();
    let warmed = Record::Warmed(broca_session_store::record::Warmed {
        run_id: "r1".into(),
        step_id: 1,
        trigger: Some("keep_warm".into()),
        request_body_sha256: broca_session_store::codec::Digest([1; 32]),
        warm_body_sha256: broca_session_store::codec::Digest([2; 32]),
        usage: broca_protocol::Usage {
            input_tokens: Some(3),
            cached_input_tokens: Some(1_000),
            ..Default::default()
        },
        served_account_ref: None,
        sent_at_ms: ended,
        ttl_ms: None,
        expires_at_ms: None,
        attempt_id: None,
        billing: None,
        ratelimit_headers: None,
        reached_cache: None,
        requested_cache_ttl_ms: None,
    });
    let last = vec![store_billed("r1"), warmed];
    let part = seed_owing(&rig, StorageClass::Ephemeral, &key, ended, last).await;
    let due = ended + 2 * SECONDS * 1_000;
    part.fail_reads();
    let swept = rig.service.sweep_store(&rig.runtime, due, true).await;
    assert!(swept.is_empty(), "{swept:?}");
    part.mend();
    let swept = rig.service.sweep_store(&rig.runtime, due, true).await;
    assert_eq!(swept, [key]);
    let warms = exported(&rig).into_iter().filter(|input| *input == Some(3));
    assert_eq!(warms.count(), 1);
}
