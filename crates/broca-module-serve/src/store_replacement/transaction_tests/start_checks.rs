use std::fs;
use std::io;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;

use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME, RESTORE_SENDS_FEATURE};
use broca_records::session_storage::StorageClass;
use broca_session_store::keys::Cipher;
use cortexkit_restore::answer::ProgressStatus;
use serde_json::{json, Value};

use super::super::candidate::{KeyStatus, PreparationKeys};
use super::super::evidence::{ExchangeState, RECEIPT_NAME};
use super::chats::{deployment, Chat};
use super::rig::{keys, plan_digest, silent, snapshot, Attempt, Rig};
use super::{cut_at, observe, Boundary, CheckError, STOP};

const DAMAGED: CheckError = CheckError::Refused("here_unreadable");
const UNKNOWN: CheckError = CheckError::Refused("run_unknown");
const CHANGED: CheckError = CheckError::Refused("plan_changed");

async fn placed(original: bool) -> Rig {
    let rig = Rig::new(original);
    rig.seal();
    rig.place().await.unwrap();
    rig
}

#[tokio::test]
async fn headless_input_with_no_local_class_or_floor_creates_no_runnable_chat() {
    let rig = Rig::new(false);
    fs::create_dir_all(rig.entry().join("logs/00112233445566778899aabbccddeeff")).unwrap();
    fs::write(
        rig.entry()
            .join("logs/00112233445566778899aabbccddeeff/stale"),
        b"not a chat",
    )
    .unwrap();
    rig.seal();
    assert!(!rig.state.exists());
    rig.place().await.unwrap();
    let run = Attempt::default();
    rig.start(&run).await.unwrap();
    assert_eq!(run.counts(), (2, 1, 1));
    assert!(rig.live().is_dir());
    assert!(snapshot(&rig.live()).is_empty());
    assert_eq!(
        fs::read_to_string(rig.state.join(FEATURE_FLOOR_FILENAME)).unwrap(),
        format!("{RESTORE_SENDS_FEATURE}\n")
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(rig.state.join(FORMAT_FLOOR_FILENAME)).unwrap())
            .unwrap(),
        json!({"floors": {"sessions": 44}})
    );
    assert!(!rig.previous().exists());
    rig.acknowledged();
}

#[tokio::test]
async fn fresh_and_reopened_exchange_require_a_last_start_answer_after_intent() {
    for reopened in [false, true] {
        for stopped in [false, true] {
            let rig = Rig::new(true);
            let chat =
                Chat::create(&rig.entry(), "last-gate", &deployment(Cipher::None), &[]).await;
            let incoming_head = rig.live().join("heads").join(chat.addr.0).join("head");
            rig.seal();
            rig.place().await.unwrap();
            if reopened {
                let _cut = cut_at("intent journal synced");
                assert_eq!(rig.start(&Attempt::default()).await, Err(STOP));
            }
            let intent_observed = Arc::new(std::sync::atomic::AtomicBool::new(reopened));
            let seen = Arc::clone(&intent_observed);
            let _observe = observe(move |at, _| {
                if at == Boundary::Step("intent journal synced") {
                    seen.store(true, Relaxed);
                }
                Ok(())
            });
            let run = Attempt {
                answer: Some(&|i, reply| {
                    if i == 1 {
                        assert!(intent_observed.load(Relaxed));
                        assert!(!rig.previous().exists());
                        if stopped {
                            reply["state"] = json!("stopped");
                        }
                    }
                    Ok(())
                }),
                ..Attempt::default()
            };
            if stopped {
                assert_eq!(rig.start(&run).await, Err(UNKNOWN));
                assert_eq!(run.counts(), (2, usize::from(!reopened), 0));
                assert!(rig.marker().is_file());
                assert!(rig.refused().is_file());
                assert!(!incoming_head.exists());
                rig.assert_original(true);
                let refused = fs::read(rig.refused()).unwrap();
                let blocked = Attempt {
                    answer: Some(&silent),
                    ..Attempt::default()
                };
                assert_eq!(rig.start(&blocked).await, Err(DAMAGED));
                assert_eq!(blocked.counts(), (0, 0, 0));
                assert_eq!(fs::read(rig.refused()).unwrap(), refused);
                rig.undo(&Attempt::default()).await.unwrap();
            } else {
                rig.start(&run).await.unwrap();
                assert_eq!(run.counts(), (2, usize::from(!reopened), 1));
                assert!(rig.previous().is_dir());
                assert!(incoming_head.is_file());
            }
            rig.acknowledged();
        }
    }
}

#[tokio::test]
async fn change_before_intent_checks_original_presence_but_undo_leaves_what_is_there() {
    for original in [true, false] {
        let rig = placed(original).await;
        let live = rig.live();
        let _observe = observe(move |at, _| {
            if at == Boundary::Step("intent source synced") {
                if original && live.is_dir() {
                    fs::remove_dir_all(&live).unwrap();
                }
                if !original && !live.is_dir() {
                    fs::create_dir(&live).unwrap();
                    fs::write(live.join("appeared"), b"local class appeared").unwrap();
                }
            }
            Ok(())
        });
        let run = Attempt::default();
        assert_eq!(rig.start(&run).await, Err(DAMAGED));
        assert_eq!(run.counts(), (1, 1, 0));
        assert!(rig.refused().is_file());
        assert!(matches!(
            rig.receipt().exchange,
            ExchangeState::NotStarted { .. }
        ));
        let before_undo = snapshot(&rig.live());
        let run = Attempt::default();
        rig.undo(&run).await.unwrap();
        assert_eq!(run.counts(), (1, 0, 0));
        assert_eq!(rig.live().is_dir(), !original);
        assert_eq!(snapshot(&rig.live()), before_undo);
        rig.acknowledged();
    }
}

#[tokio::test]
async fn a_local_edit_during_candidate_sync_requires_a_new_copy() {
    let rig = placed(true).await;
    let file = rig.live().join("local");
    {
        let file = file.clone();
        let _observer = observe(move |at, _| {
            if at == Boundary::Step("intent source synced") {
                fs::write(&file, b"newer live data").unwrap();
            }
            Ok(())
        });
        let run = Attempt::default();
        assert_eq!(rig.start(&run).await, Err(STOP));
        assert_eq!(run.counts(), (1, 1, 0));
    }
    rig.pending();
    assert!(!rig.previous().exists());
    assert!(matches!(
        rig.receipt().exchange,
        ExchangeState::NotStarted { .. }
    ));
    assert_eq!(fs::read(&file).unwrap(), b"newer live data");
    rig.start(&Attempt::default()).await.unwrap();
    assert_eq!(fs::read(file).unwrap(), b"newer live data");
    assert_eq!(
        fs::read(rig.previous().join("local")).unwrap(),
        b"newer live data"
    );
    rig.acknowledged();
}

#[tokio::test]
async fn a_sibling_class_collision_after_intent_stops_before_the_last_answer() {
    let rig = Rig::new(true);
    let chat = Chat::create(
        &rig.entry(),
        "late-collision",
        &deployment(Cipher::None),
        &[],
    )
    .await;
    rig.seal();
    rig.place().await.unwrap();
    let path = StorageClass::Ordinary
        .store_root(&rig.state)
        .join("objects")
        .join(chat.addr.0);
    let witness = path.join("new");
    let run = Attempt::default();
    {
        let witness = witness.clone();
        let _observer = observe(move |at, _| {
            if at == Boundary::Step("intent journal synced") {
                fs::create_dir_all(&path).unwrap();
                fs::write(&witness, b"sibling data").unwrap();
            }
            Ok(())
        });
        assert_eq!(
            rig.start(&run).await,
            Err(CheckError::Refused("chat_address_in_use"))
        );
    }
    assert_eq!(run.counts(), (1, 1, 0));
    assert!(rig.refused().is_file());
    rig.assert_original(true);
    rig.undo(&Attempt::default()).await.unwrap();
    assert_eq!(fs::read(witness).unwrap(), b"sibling data");
    rig.acknowledged();
}

#[tokio::test]
async fn post_intent_damage_or_impossible_layout_never_renames_and_undo_preserves_local_changes() {
    for reopened in [false, true] {
        for (original, damage) in [
            (true, "old file"),
            (true, "candidate file"),
            (false, "new live class"),
        ] {
            let rig = placed(original).await;
            let live = rig.live();
            let private = rig.private();
            let run = Attempt::default();
            {
                let _corrupt = observe(move |event, _| {
                    if event != Boundary::Step("intent journal synced") {
                        return Ok(());
                    }
                    if damage == "candidate file" {
                        let candidate = fs::read_dir(&private)
                            .unwrap()
                            .map(|e| e.unwrap().path())
                            .find(|p| {
                                p.file_name()
                                    .unwrap()
                                    .to_str()
                                    .unwrap()
                                    .starts_with("candidate-")
                            })
                            .unwrap();
                        fs::write(candidate.join("changed"), b"post-intent candidate data")
                            .unwrap();
                    } else {
                        fs::create_dir_all(&live).unwrap();
                        fs::write(live.join("local"), b"post-intent local data").unwrap();
                    }
                    if reopened {
                        Err(STOP)
                    } else {
                        Ok(())
                    }
                });
                assert_eq!(
                    rig.start(&run).await,
                    Err(if reopened { STOP } else { DAMAGED }),
                    "{damage}"
                );
            }
            if reopened {
                assert_eq!(rig.start(&run).await, Err(DAMAGED), "{damage}");
            }
            assert_eq!(run.callbacks.get(), 0);
            assert_eq!(run.answers.get(), 1 + usize::from(reopened));
            assert!(rig.marker().is_file());
            assert!(rig.refused().is_file());
            assert!(!rig.previous().exists());
            let before_undo = snapshot(&rig.live());
            rig.undo(&Attempt::default()).await.unwrap();
            assert_eq!(snapshot(&rig.live()), before_undo);
            assert!(!rig.taken_back().exists());
            rig.acknowledged();
        }
    }
}

#[tokio::test]
async fn impossible_receipt_pair_is_refused_without_a_callback() {
    let rig = placed(true).await;
    let receipt = rig.undo.join(RECEIPT_NAME);
    let before = fs::read(&receipt).unwrap();
    {
        let _cut = cut_at("intent journal synced");
        assert_eq!(rig.start(&Attempt::default()).await, Err(STOP));
    }
    fs::write(receipt, before).unwrap();
    let run = Attempt::default();
    assert_eq!(rig.start(&run).await, Err(DAMAGED));
    assert_eq!(run.counts(), (0, 0, 0));
    assert!(rig.refused().is_file());
    rig.assert_original(true);
}

#[tokio::test]
async fn transient_confirmations_io_key_and_projection_failures_are_retryable() {
    for kind in [
        "no answer",
        "permission",
        "vault",
        "progress I/O",
        "last gate I/O",
        "callback",
    ] {
        let rig = placed(true).await;
        let confirm = |i, _: &mut Value| {
            if kind == "no answer" || (kind == "last gate I/O" && i == 1) {
                Err(STOP)
            } else {
                Ok(())
            }
        };
        let key = || match kind {
            "permission" => Err(io::ErrorKind::PermissionDenied.into()),
            "vault" => Err(io::ErrorKind::NotConnected.into()),
            _ => Ok(keys(KeyStatus::Settled)),
        };
        let run = Attempt {
            answer: Some(&confirm),
            keys: Some(&key),
            project: Some(&|_| {
                if kind == "callback" {
                    Err(UNKNOWN)
                } else {
                    Ok(())
                }
            }),
            ..Attempt::default()
        };
        let mut hook = |_: &ProgressStatus| {
            if kind == "progress I/O" {
                Err(io::ErrorKind::WriteZero.into())
            } else {
                Ok(())
            }
        };
        assert_eq!(
            rig.start_with_hook(&run, || 0, &mut hook).await,
            Err(STOP),
            "{kind}"
        );
        rig.pending();
        let retry = Attempt::default();
        rig.start(&retry).await.unwrap();
        assert_eq!(retry.callbacks.get(), 1);
        rig.acknowledged();
    }
}

#[tokio::test]
async fn missing_encryption_key_is_refused_only_after_a_settled_answer() {
    for status in [KeyStatus::NotSettled, KeyStatus::Settled] {
        let rig = Rig::new(true);
        let cipher = Cipher::XChaCha20Poly1305;
        Chat::create(&rig.entry(), "key-incoming", &deployment(cipher), &[]).await;
        rig.seal();
        rig.place().await.unwrap();
        let run = Attempt {
            keys: Some(&|| Ok(keys(status))),
            ..Attempt::default()
        };
        let settled = status == KeyStatus::Settled;
        assert_eq!(
            rig.start(&run).await,
            Err(if settled {
                CheckError::Refused("needs_recovery_key")
            } else {
                STOP
            })
        );
        assert_eq!(run.counts(), (1, 1, 0));
        assert_eq!(rig.refused().is_file(), settled);
        assert!(rig.marker().is_file());
        rig.assert_original(true);
        if settled {
            rig.undo(&Attempt::default()).await.unwrap();
        } else {
            let retry = Attempt {
                keys: Some(&|| {
                    Ok(PreparationKeys {
                        deployment: Arc::new(deployment(cipher)),
                        status: KeyStatus::Settled,
                        absent: Default::default(),
                    })
                }),
                ..Attempt::default()
            };
            rig.start(&retry).await.unwrap();
            assert_eq!(retry.counts(), (2, 1, 1));
        }
        rig.acknowledged();
    }
}

#[tokio::test]
async fn expired_and_changed_start_answers_never_prepare_or_publish() {
    for (change, expected) in [("expired", UNKNOWN), ("plan", CHANGED), ("phase", UNKNOWN)] {
        let rig = placed(true).await;
        let run = Attempt {
            answer: Some(&|_, reply| {
                match change {
                    "expired" => reply["state"] = json!("expired"),
                    "plan" => {
                        reply["plan"]["here"]["machine_id"] = json!("changed-fixture-machine");
                        reply["plan_sha256"] = json!(plan_digest(&reply["plan"]));
                    }
                    _ => reply["step"]["phase"] = json!("check"),
                }
                Ok(())
            }),
            ..Attempt::default()
        };
        assert_eq!(rig.start(&run).await, Err(expected), "{change}");
        assert_eq!(run.counts(), (1, 0, 0));
        assert!(rig.marker().is_file());
        assert!(rig.refused().is_file());
        rig.assert_original(true);
        rig.undo(&Attempt::default()).await.unwrap();
        rig.acknowledged();
    }
}
