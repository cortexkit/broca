use std::future::ready;
use std::io;
use std::num::NonZeroU128;
use std::path::PathBuf;

use broca_session_store::backend::SessionAddr;
use broca_session_store::head::Head;
use broca_session_store::keys::{self, DataKey, DeploymentKey};
use cortexkit_restore::call::{Call, CallKind};
use cortexkit_restore::run::Phase;

use super::super::super::{AFTER_SEND_CHECKPOINT_PUBLICATION, RESOLVE_SERVICE_FOLDER};
use super::{
    checks, decode, fs, identity, observe, observe_activity, read_staged_return, receive_reply,
    receive_undo, snapshot, Activity, Arc, Attempt, Boundary, Cell, CheckError, Cipher,
    EditedStore, KeyStatus, LocalBackend, PreparationKeys, Rig, Session, UndoOutcome, AT, CIPHERS,
    INDEX,
};
use crate::state_root_lock::{acquire, StateRootLock};
use crate::store_replacement::candidate::{prepare_return, PreparedReturn};
use crate::store_replacement::evidence::return_record::RETURN_NAME;
use crate::store_replacement::evidence::{
    digest_tree, SendCheckpointPredecessor, TreeKind, PRIVATE_PREFIX,
};
use crate::store_replacement::{CheckResult, KeyRequirements};

const DAMAGED: CheckError = CheckError::Refused("here_unreadable");
const STOPPED: CheckError = CheckError::NotFinished;
const KEY_NEEDED: CheckError = CheckError::Refused("needs_recovery_key");

mod outgoing;
mod rechecks;
mod returning;

fn assert_refused(result: CheckResult<Option<PreparedReturn<'_>>>, expected: CheckError) {
    assert_eq!(
        result.err(),
        Some(expected),
        "expected a refusal, not a prepared value"
    );
}

async fn stage(store: &EditedStore) {
    let outcome = receive_undo(&store.call(), &mut |_| Ok(()), async || Ok(store.answer()))
        .await
        .unwrap();
    assert_eq!(outcome, UndoOutcome::Staged);
}

fn restamp_legacy_return(store: &EditedStore) {
    // A committed return can already name a class with missing or unreadable
    // heads. Match its digest so startup reaches the inventory check.
    let path = store.rig.private().join(RETURN_NAME);
    let mut record: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    record["data"]["live_digest"] = serde_json::json!(
        digest_tree(&store.rig.live(), TreeKind::Class, |_| Ok(()))
            .unwrap()
            .sha256
    );
    fs::write(path, serde_json::to_vec(&record).unwrap()).unwrap();
}

fn retire_service(rig: &Rig, rebind: bool) -> PathBuf {
    let retired = rig.base.join("retired-service-folder");
    fs::rename(&rig.undo, &retired).unwrap();
    if rebind {
        fs::create_dir(&rig.undo).unwrap();
        fs::write(rig.undo.join("unrelated"), b"new service owner").unwrap();
    }
    retired
}

#[cfg(target_os = "linux")]
fn assert_no_fixture_handles(rig: &Rig, lock: Option<&StateRootLock>) {
    for entry in fs::read_dir("/proc/self/fd").unwrap() {
        let target = match fs::read_link(entry.unwrap().path()) {
            Ok(target) => target,
            // A parallel test can close an fd after read_dir sees it.
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => panic!("could not inspect an open file descriptor: {error}"),
        };
        assert!(
            !target.starts_with(&rig.base)
                || Some(target.as_path()) == lock.map(StateRootLock::path),
            "still open: {}",
            target.display()
        );
    }
}

async fn with_keys(
    lock: &StateRootLock,
    expected: KeyRequirements,
    reply: io::Result<PreparationKeys>,
) -> CheckResult<Option<PreparedReturn<'_>>> {
    with_report(lock, expected, reply, None).await
}

async fn with_report(
    lock: &StateRootLock,
    expected: KeyRequirements,
    reply: io::Result<PreparationKeys>,
    report: Option<(u64, usize)>,
) -> CheckResult<Option<PreparedReturn<'_>>> {
    let calls = Cell::new(0);
    let mut reports = Vec::new();
    let result = prepare_return(
        lock,
        AT,
        |required| {
            calls.set(calls.get() + 1);
            assert_eq!(required, expected);
            ready(reply)
        },
        |units| {
            reports.push(units);
            Ok(())
        },
    )
    .await;
    assert_eq!(calls.get(), 1);
    if let Some((first, count)) = report {
        assert_eq!(reports.len(), count);
        assert_eq!(reports[0], first);
        assert!(reports[1..].iter().all(|count| *count > 0));
    } else {
        assert!(reports.is_empty());
    }
    result
}

fn settled(store: &EditedStore) -> PreparationKeys {
    PreparationKeys {
        deployment: Arc::new(store.key.duplicate_for_worker()),
        status: KeyStatus::Settled,
        absent: Default::default(),
    }
}

async fn without_callbacks(lock: &StateRootLock) -> CheckResult<Option<PreparedReturn<'_>>> {
    prepare_return(
        lock,
        AT,
        |_| -> std::future::Ready<io::Result<PreparationKeys>> {
            panic!("key callback on a failed or absent entry")
        },
        |_| panic!("work callback on a failed or absent entry"),
    )
    .await
}

#[tokio::test]
async fn prepare_return_checks_both_directions_without_the_service() {
    for cipher in CIPHERS {
        for with_original in [false, true] {
            let store = EditedStore::new(cipher, with_original).await;
            let rig = &store.rig;
            stage(&store).await;
            let retired = retire_service(rig, cipher == Cipher::None);
            let before = (
                snapshot(&rig.state),
                snapshot(&rig.undo),
                snapshot(&retired),
            );
            let index_id = identity(&rig.state.join(INDEX)).unwrap();
            let lock = acquire(&rig.state).unwrap();
            let required = if cipher == Cipher::None {
                [].into()
            } else {
                [vec![9]].into()
            };
            {
                let (activity, _observer) = observe_activity();
                let staged = read_staged_return(&lock).unwrap().unwrap();
                let report = Some((3, if with_original { 3 } else { 1 }));
                let prepared = with_report(&lock, required, Ok(settled(&store)), report)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(prepared.receipt() == staged.receipt());
                outgoing::assert_batches(&store, &prepared);
                if with_original {
                    assert_eq!(
                        staged.binding().addresses,
                        std::slice::from_ref(&store.incoming.addr)
                    );
                    let result = prepared.prepared().unwrap();
                    assert_eq!(result.chats.keys().collect::<Vec<_>>(), [&store.local.addr]);
                    let class = prepared.working_path().unwrap();
                    assert_eq!(
                        prepared.final_digest().unwrap(),
                        crate::store_replacement::evidence::digest_tree(
                            class,
                            crate::store_replacement::evidence::TreeKind::Class,
                            |_| Ok(()),
                        )
                        .unwrap()
                        .sha256
                    );
                } else {
                    assert!(prepared.working_path().is_none());
                    assert!(prepared.prepared().is_none());
                    assert!(prepared.final_digest().is_none());
                }
                prepared.recheck().unwrap();
                #[cfg(target_os = "linux")]
                assert_no_fixture_handles(rig, Some(&lock));
                assert_eq!(activity.get(), Activity::default());
            }
            drop(lock);
            let unavailable = Attempt {
                keys: Some(&|| Err(io::Error::other("vault not available"))),
                ..Attempt::default()
            };
            assert_eq!(rig.start_return(&unavailable, AT).await, Err(STOPPED));
            assert_eq!(unavailable.counts(), (0, 1, 0));
            assert_eq!(checks::check_here(&rig.state), Err(DAMAGED));
            assert_command_fences(rig).await;
            #[cfg(target_os = "linux")]
            assert_no_fixture_handles(rig, None);
            assert_eq!(
                (
                    snapshot(&rig.state),
                    snapshot(&rig.undo),
                    snapshot(&retired)
                ),
                before
            );
            assert_eq!(identity(&rig.state.join(INDEX)).unwrap(), index_id);
        }
    }
}

async fn assert_command_fences(rig: &Rig) {
    for (kind, phase) in [
        (CallKind::Here, Phase::Here),
        (
            CallKind::Check {
                folder: rig.backup.clone(),
            },
            Phase::Check,
        ),
        (
            CallKind::TakeOver {
                folder: rig.backup.clone(),
                replace: false,
            },
            Phase::Place,
        ),
    ] {
        // Place checks that its destination folder exists before it checks for a staged return.
        let expected = if phase == Phase::Place && !rig.undo.exists() {
            CheckError::Refused("no_destination")
        } else {
            DAMAGED
        };
        let call = Call {
            kind,
            run: Some(super::RUN.into()),
            json: true,
        };
        let reply = if phase == Phase::Check {
            let mut reply = rig.reply(Phase::Place);
            reply["step"]["phase"] = serde_json::to_value(phase).unwrap();
            reply
        } else {
            rig.reply(phase)
        };
        let reply = Cell::new(Some(decode(reply)));
        let answer = receive_reply(
            &call,
            AT,
            &mut |_| panic!("a guarded command must not report progress"),
            || {
                ready(Ok(reply
                    .take()
                    .expect("a guarded command needs only the first answer")))
            },
        )
        .await;
        assert_eq!(answer.err(), Some(expected), "{:?}", call.kind);
        assert!(reply.take().is_none());
    }
}

#[tokio::test]
async fn prepare_return_distinguishes_absence_stale_sentinel_and_ambiguity() {
    let store = EditedStore::new(Cipher::None, false).await;
    let rig = &store.rig;
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&rig.state);
    assert!(matches!(without_callbacks(&lock).await, Ok(None)));
    assert_eq!(snapshot(&rig.state), before);
    fs::write(
        rig.sentinel(),
        format!("broca-restore-pending/v1:{}", super::RUN),
    )
    .unwrap();
    let before = snapshot(&rig.state);
    assert_refused(without_callbacks(&lock).await, DAMAGED);
    assert_eq!(snapshot(&rig.state), before);
    fs::remove_file(rig.sentinel()).unwrap();
    drop(lock);

    stage(&store).await;
    let other = rig.state.join(format!("{PRIVATE_PREFIX}other"));
    fs::create_dir(&other).unwrap();
    fs::write(other.join("evidence"), b"other run").unwrap();
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&rig.state);
    assert_refused(without_callbacks(&lock).await, DAMAGED);
    assert_eq!(snapshot(&rig.state), before);
}

#[tokio::test]
async fn prepare_return_does_not_resolve_any_service_folder() {
    let store = EditedStore::new(Cipher::None, true).await;
    stage(&store).await;
    retire_service(&store.rig, true);
    let lock = acquire(&store.rig.state).unwrap();
    let _observer = observe(|point, _| {
        assert_ne!(point, Boundary::Step(RESOLVE_SERVICE_FOLDER));
        Ok(())
    });
    let prepared = with_report(&lock, [].into(), Ok(settled(&store)), Some((3, 3)))
        .await
        .unwrap()
        .unwrap();
    prepared.recheck().unwrap();
}

#[tokio::test]
async fn prepare_return_refuses_unaccounted_history_with_healthy_heads() {
    for remove_directory in [false, true] {
        let store = EditedStore::new(Cipher::None, true).await;
        stage(&store).await;
        let head_dir = store.rig.live().join("heads").join(&store.later.addr.0);
        if remove_directory {
            fs::remove_dir_all(&head_dir).unwrap();
        } else {
            fs::remove_file(head_dir.join("head")).unwrap();
        }
        assert!(store
            .rig
            .live()
            .join("logs")
            .join(&store.later.addr.0)
            .is_dir());
        assert_staged_inventory_refusal(&store, DAMAGED).await;
    }
}

#[tokio::test]
async fn prepare_return_requires_an_outgoing_head_for_every_original_chat() {
    for keep_head_dir in [false, true] {
        let store = EditedStore::new(Cipher::None, true).await;
        stage(&store).await;
        // With history removed, only the staged original requires this address to have a head.
        clear_live_chat(&store, &store.local.addr, keep_head_dir);
        assert_staged_inventory_refusal(&store, DAMAGED).await;
    }
}

fn clear_live_chat(store: &EditedStore, addr: &SessionAddr, keep_head_dir: bool) {
    let live = store.rig.live();
    for name in ["heads", "logs", "objects"] {
        let path = live.join(name).join(&addr.0);
        if path.is_dir() {
            fs::remove_dir_all(path).unwrap();
        }
    }
    if keep_head_dir {
        fs::create_dir(live.join("heads").join(&addr.0)).unwrap();
    }
}

#[tokio::test]
async fn prepare_return_lists_a_headless_outgoing_chat_but_cannot_stage_it() {
    let store = EditedStore::new(Cipher::None, true).await;
    stage(&store).await;
    clear_live_chat(&store, &store.later.addr, true);
    restamp_legacy_return(&store);
    let lock = acquire(&store.rig.state).unwrap();
    let before = snapshot(&store.rig.state);
    let backup = snapshot(&store.rig.backup);
    let service = snapshot(&store.rig.undo);
    let prepared = with_report(&lock, [].into(), Ok(settled(&store)), Some((2, 3)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        prepared.headless_outgoing(),
        std::slice::from_ref(&store.later.addr)
    );
    let batches = prepared.outgoing_batches();
    assert_eq!(batches.len(), 2);
    assert!(!batches[&store.local.addr].entries().is_empty());
    assert!(batches.contains_key(&store.incoming.addr));
    prepared.recheck().unwrap();

    let _observer = observe(|point, _| {
        assert_ne!(point, Boundary::Step(AFTER_SEND_CHECKPOINT_PUBLICATION));
        Ok(())
    });
    assert_eq!(
        prepared
            .stage_checkpoint(NonZeroU128::MIN, SendCheckpointPredecessor::FirstExchange)
            .err(),
        Some(DAMAGED)
    );
    assert_eq!(snapshot(&store.rig.state), before);
    assert_eq!(snapshot(&store.rig.backup), backup);
    assert_eq!(snapshot(&store.rig.undo), service);
    let head_dir = store.rig.live().join("heads").join(&store.later.addr.0);
    assert!(fs::read_dir(head_dir).unwrap().next().is_none());
}

#[tokio::test]
async fn prepare_return_refuses_duplicate_session_references_in_one_class() {
    let store = EditedStore::new(Cipher::None, false).await;
    stage(&store).await;
    let bind = broca_protocol::BindIdentity::new("/another-fixture/project", "broca", "new-chat");
    let addr = broca_session_store::backend::SessionAddr(broca_core::session_addr(&bind));
    assert_ne!(addr, store.later.addr);
    let writer = Session::create(
        LocalBackend::new(store.rig.live()),
        addr,
        broca_module::store_open::triple(&bind),
        &store.key,
        false,
    )
    .await
    .unwrap();
    writer.close().await.unwrap();
    assert_staged_inventory_refusal(&store, DAMAGED).await;
}

#[tokio::test]
async fn prepare_return_blank_class_and_headless_chats_need_no_keys() {
    for has_heads in [false, true] {
        let store = EditedStore::new(Cipher::XChaCha20Poly1305, false).await;
        stage(&store).await;
        let live = store.rig.live();
        let current = |chat: &super::Chat| live.join("heads").join(&chat.addr.0).join("head");
        let tombstone = fs::read(current(&store.later)).unwrap();
        let version = fs::read(current(&store.local)).unwrap();
        fs::remove_dir_all(&live).unwrap();
        fs::create_dir(&live).unwrap();
        let mut headless = Vec::new();
        if has_heads {
            let unpublished = current(&store.local).with_file_name("v");
            fs::create_dir_all(&unpublished).unwrap();
            fs::write(unpublished.join("1"), version).unwrap();
            let deleting = current(&store.later).with_file_name("head.deleting");
            fs::create_dir_all(deleting.parent().unwrap()).unwrap();
            fs::write(deleting, tombstone).unwrap();
            fs::create_dir(live.join("setup")).unwrap();
            fs::write(live.join("setup/shared"), b"orphaned setup is allowed").unwrap();
            headless = vec![store.local.addr.clone(), store.later.addr.clone()];
            headless.sort();
        } else {
            fs::write(live.join(".DS_Store"), b"ignored").unwrap();
        }
        restamp_legacy_return(&store);
        let lock = acquire(&store.rig.state).unwrap();
        let before = snapshot(&store.rig.state);
        let prepared = with_report(&lock, [].into(), Ok(settled(&store)), Some((0, 1)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prepared.headless_outgoing(), headless);
        assert!(prepared.outgoing_batches().is_empty());
        prepared.recheck().unwrap();
        assert_eq!(snapshot(&store.rig.state), before);
    }
}

#[tokio::test]
async fn prepare_return_no_heads_cannot_hide_files() {
    let store = EditedStore::new(Cipher::None, false).await;
    stage(&store).await;
    fs::remove_dir_all(store.rig.live().join("heads")).unwrap();
    fs::remove_dir_all(store.rig.live().join("logs")).unwrap();
    fs::write(store.rig.live().join("leftover"), b"not a blank store").unwrap();
    assert_staged_inventory_refusal(&store, DAMAGED).await;
}

#[tokio::test]
async fn prepare_return_bad_head_is_local_damage_but_new_features_require_update() {
    let store = EditedStore::new(Cipher::None, false).await;
    stage(&store).await;
    let path = store
        .rig
        .live()
        .join("heads")
        .join(&store.later.addr.0)
        .join("head");
    fs::write(path, b"bad head").unwrap();
    assert_staged_inventory_refusal(&store, DAMAGED).await;

    let store = EditedStore::new(Cipher::None, false).await;
    stage(&store).await;
    edit_head(&store, &store.later.addr, |head, _| {
        head.features.push("future-feature".into())
    });
    assert_staged_inventory_refusal(&store, CheckError::Refused("update_required")).await;
}

async fn assert_staged_inventory_refusal(store: &EditedStore, expected: CheckError) {
    restamp_legacy_return(store);
    let lock = acquire(&store.rig.state).unwrap();
    assert!(read_staged_return(&lock).unwrap().is_some());
    let before = snapshot(&store.rig.state);
    assert_refused(without_callbacks(&lock).await, expected);
    assert_eq!(snapshot(&store.rig.state), before);
}

fn edit_head(store: &EditedStore, addr: &SessionAddr, edit: impl FnOnce(&mut Head, &DataKey)) {
    super::super::outgoing_fixture::edit_head(&store.rig.live(), addr, &store.key, edit);
}

#[tokio::test]
async fn prepare_return_requests_exact_head_alternatives_and_classifies_key_replies() {
    let store = EditedStore::new(Cipher::XChaCha20Poly1305, true).await;
    for addr in LocalBackend::new(store.rig.live())
        .stored_sessions()
        .unwrap()
    {
        edit_head(&store, &addr, |head, data| {
            let alternate = DeploymentKey::new(27, &[23; 32]);
            let mut wrapped = head.keys[0].clone();
            wrapped.deployment = 27;
            wrapped.wrapped.0 = keys::wrap(&alternate, &head.session_id, data).unwrap();
            head.keys.push(wrapped);
        });
    }
    stage(&store).await;
    let incoming: KeyRequirements = [vec![9], vec![9, 27]].into();
    let lock = acquire(&store.rig.state).unwrap();
    let before = snapshot(&store.rig.state);
    for grant_alternate in [false, true] {
        let loaded = settled(&store);
        if grant_alternate {
            loaded.deployment.set_granted([9, 27].into());
        }
        let prepared = with_report(&lock, incoming.clone(), Ok(loaded), Some((3, 3)))
            .await
            .unwrap()
            .unwrap();
        prepared.recheck().unwrap();
    }
    for (status, expected) in [
        (KeyStatus::Settled, KEY_NEEDED),
        (KeyStatus::NotSettled, STOPPED),
    ] {
        let keys = PreparationKeys {
            deployment: Arc::new(DeploymentKey::unloaded(Some(9))),
            status,
            absent: Default::default(),
        };
        assert_refused(with_keys(&lock, incoming.clone(), Ok(keys)).await, expected);
    }
    let only_alternate = PreparationKeys {
        deployment: Arc::new(DeploymentKey::new(27, &[23; 32])),
        status: KeyStatus::Settled,
        absent: Default::default(),
    };
    assert_refused(
        with_keys(&lock, incoming.clone(), Ok(only_alternate)).await,
        KEY_NEEDED,
    );
    assert_refused(
        with_keys(&lock, incoming, Err(io::Error::other("key request failed"))).await,
        STOPPED,
    );
    assert_eq!(snapshot(&store.rig.state), before);
}
