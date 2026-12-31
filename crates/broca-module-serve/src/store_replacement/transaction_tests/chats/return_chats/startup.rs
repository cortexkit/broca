use std::path::{Path, PathBuf};

use cortexkit_restore::answer::codes;
use serde_json::Value;

use crate::state_root_lock::acquire;
use crate::store_replacement::evidence::kept_return::{self, DISPLACED, ORIGINAL};
use crate::store_replacement::evidence::return_record::{
    ReturnEvidence, ReturnPhase, ReturnRecord, RETURN_NAME,
};
use crate::store_replacement::evidence::send_pointer::NAME as POINTER;
use crate::store_replacement::evidence::{digest_tree, Evidence, SendCheckpointSeal, TreeKind};
use crate::store_replacement::transaction_tests::{cut_at, RESOLVE_SERVICE_FOLDER};

use super::*;

mod cuts;
mod empty_computer;
mod guards;
mod history;
#[cfg(feature = "test-clock")]
mod keeping;
mod leaves;
mod matches;
mod preflight;
mod receipts;
mod retained;

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);

pub(super) fn keys(key: &DeploymentKey) -> PreparationKeys {
    PreparationKeys {
        deployment: Arc::new(key.duplicate_for_worker()),
        status: KeyStatus::Settled,
        absent: Default::default(),
    }
}

async fn repeat(rig: &Rig) -> Result<UndoOutcome, CheckError> {
    let call = Call::parse([
        "--undo",
        rig.undo.to_str().unwrap(),
        "--run",
        rig.run,
        "--json",
    ])
    .unwrap();
    receive_undo(&call, &mut |_| Ok(()), async || {
        Ok(decode(rig.reply(Phase::Undo)))
    })
    .await
}

pub(super) fn folder(rig: &Rig, seal: &SendCheckpointSeal) -> PathBuf {
    kept_return::folder(&rig.state, seal.exchange())
}

fn record(rig: &Rig) -> Option<ReturnRecord> {
    let lock = acquire(&rig.state).unwrap();
    match Evidence::new(&lock, rig.run)
        .unwrap()
        .inspect_return()
        .unwrap()
    {
        ReturnEvidence::Present(record) => Some(*record),
        ReturnEvidence::Absent => None,
        ReturnEvidence::LoneTemp => panic!("expected a committed return"),
    }
}

pub(super) fn pointer(rig: &Rig) -> SendCheckpointSeal {
    let lock = acquire(&rig.state).unwrap();
    Evidence::new(&lock, rig.run)
        .unwrap()
        .read_send_pointer()
        .unwrap()
        .unwrap()
        .seal()
        .unwrap()
        .clone()
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn assert_completed(rig: &Rig, before: &ReturnRecord, at_ms: u64) -> PathBuf {
    let seal = pointer(rig);
    assert_ne!(seal, before.intent().unwrap().send_checkpoint);
    assert_eq!(
        seal.previous_id(),
        Some(before.intent().unwrap().send_checkpoint.exchange())
    );
    let kept = folder(rig, &seal);
    assert_eq!(
        read_json(&rig.state.join(POINTER))["exchanged_at_ms"],
        at_ms
    );
    let data = read_json(&kept.join(kept_return::NAME));
    assert_eq!(
        data["data"],
        json!({
            "run": rig.run,
            "plan_sha256": before.receipt.binding.plan_sha256,
            "exchange": format!("{:032x}", seal.exchange()),
            "exchanged_at_ms": at_ms,
        })
    );
    let digest = |path: &Path| {
        digest_tree(path, TreeKind::Class, |_| Ok(()))
            .unwrap()
            .sha256
    };
    assert_eq!(digest(&kept.join(DISPLACED)), before.live_digest);
    if let Some(expected) = &before.previous_digest {
        assert_eq!(&digest(&kept.join(ORIGINAL)), expected);
        assert!(rig.live().is_dir());
    } else {
        assert!(!kept.join(ORIGINAL).exists());
        assert!(!rig.live().exists());
    }
    rig.no_markers();
    assert!(record(rig).is_none());
    kept
}

fn no_service() -> ScopedObserver {
    observe(|at, _| {
        assert_ne!(at, Boundary::Step(RESOLVE_SERVICE_FOLDER));
        assert_ne!(at, Boundary::Step(CONFIRM_RESTORE_STEP));
        Ok(())
    })
}

#[tokio::test]
async fn startup_returns_settled_original_or_takes_back_the_only_class() {
    for cipher in CIPHERS {
        for original in [true, false] {
            let store = EditedStore::new(cipher, original).await;
            let rig = &store.rig;
            assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
            let before = record(rig).unwrap();
            let undo_before = snapshot(&rig.undo);
            let run = Attempt {
                keys: Some(&|| Ok(keys(&store.key))),
                ..Attempt::default()
            };
            {
                let _guard = no_service();
                rig.start_return(&run, AT + 1).await.unwrap();
            }
            let kept = assert_completed(rig, &before, AT + 1);
            assert!(!rig.private().exists());
            assert_eq!(snapshot(&kept.join(DISPLACED)), store.edited);
            if original {
                assert_eq!(Some(snapshot(&kept.join(ORIGINAL))), store.original);
                let original =
                    Fingerprints::collect(&store.local.view(&rig.live(), &store.key).await)
                        .await
                        .unwrap();
                assert!(original
                    .contains(&sender("fixture-sender"), "before")
                    .unwrap());
                assert!(!original
                    .contains(&sender("fixture-sender"), "open")
                    .unwrap());
                assert!(!rig
                    .live()
                    .join("heads")
                    .join(&store.incoming.addr.0)
                    .exists());
                assert!(!rig.live().join("heads").join(&store.later.addr.0).exists());
            }
            assert_eq!(snapshot(&rig.undo), undo_before);
            assert_eq!(run.counts(), (0, 1, 1));

            let state_finished = snapshot(&rig.state);
            assert_eq!(repeat(rig).await, Ok(UndoOutcome::Completed));
            assert_eq!(snapshot(&rig.state), state_finished);
            assert_eq!(snapshot(&rig.undo), undo_before);
        }
    }
}

#[tokio::test]
async fn startup_finishes_an_installed_return_before_forward_confirmation_or_refusal() {
    for cipher in CIPHERS {
        for forward in [
            "after saving original",
            "after installing candidate",
            "reconcile restore projections",
        ] {
            let rig = Rig::new(true);
            let key = deployment(cipher);
            Chat::create(
                &rig.live(),
                "before-half-restore",
                &key,
                &delivered("before"),
            )
            .await;
            let original = snapshot(&rig.live());
            Chat::create(&rig.entry(), "half-restored", &key, &[]).await;
            rig.seal();
            rig.place().await.unwrap();
            let refused = forward == "reconcile restore projections";
            let error = if refused { DAMAGED } else { STOP };
            {
                let _cut = observe(move |at, _| {
                    if at == Boundary::Step(forward) {
                        Err(error)
                    } else {
                        Ok(())
                    }
                });
                let run = Attempt {
                    keys: Some(&|| Ok(keys(&key))),
                    ..Attempt::default()
                };
                assert_eq!(rig.start(&run).await, Err(error));
            }
            assert_eq!(rig.refused().is_file(), refused);
            assert!(!rig.state.join(POINTER).exists());
            let installed = rig.live().is_dir();
            assert_eq!(installed, forward != "after saving original");
            let live = snapshot(&rig.live());
            if !installed {
                assert_eq!(repeat(&rig).await, Ok(UndoOutcome::Completed));
                assert!(record(&rig).is_none());
                assert_eq!(snapshot(&rig.live()), original);
                rig.acknowledged();
                continue;
            }
            assert_eq!(repeat(&rig).await, Ok(UndoOutcome::Staged));
            let before = record(&rig).unwrap();
            let undo_before = snapshot(&rig.undo);
            let run = Attempt {
                keys: Some(&|| Ok(keys(&key))),
                ..Attempt::default()
            };
            if refused {
                fs::write(rig.progress(), b"progress owned by the interrupted restore").unwrap();
                {
                    let _stop = observe(|at, _| {
                        assert_ne!(at, Boundary::Step(RESOLVE_SERVICE_FOLDER));
                        assert_ne!(at, Boundary::Step(CONFIRM_RESTORE_STEP));
                        if at == Boundary::Step("return restored marker removed") {
                            Err(STOP)
                        } else {
                            Ok(())
                        }
                    });
                    assert_eq!(rig.start_return(&run, AT + 1).await, Err(STOP));
                }
                assert!(!rig.marker().exists());
                assert!(rig.refused().is_file());
                assert!(rig.progress().is_file());
                assert!(rig.sentinel().is_file());
                let _never = no_service();
                rig.start_return(&Attempt::default(), AT + 2).await.unwrap();
            } else {
                let _never = no_service();
                rig.start_return(&run, AT + 1).await.unwrap();
            }
            let kept = assert_completed(&rig, &before, AT + 1);
            assert_eq!(snapshot(&kept.join(DISPLACED)), live);
            assert_eq!(snapshot(&kept.join(ORIGINAL)), original);
            assert_eq!(snapshot(&rig.undo), undo_before);
            assert_eq!(run.counts(), (0, 1, 1));
            rig.acknowledged();
        }
    }
}
