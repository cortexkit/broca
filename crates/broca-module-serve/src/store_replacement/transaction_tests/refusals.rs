use std::cell::Cell;
use std::fs;

use broca_records::floor::SESSIONS_FORMAT;
use broca_session_store::keys::Cipher;
use cortexkit_restore::folder::DOCUMENT_NAME;
use cortexkit_restore::run::Phase;
use serde_json::{json, Value};

use super::super::exchange::ProjectionDirection;
use super::chats::{deployment, Chat};
use super::rig::{decode, snapshot, Attempt, Rig, AT};
use super::CheckError;
use crate::store_replacement::command::UndoOutcome;

#[tokio::test]
async fn place_refusal_codes_preserve_input_and_never_publish_the_marker() {
    for (fault, code) in [
        ("expired", "run_unknown"),
        ("changed storage", "plan_changed"),
        ("wrong lock type", "no_destination"),
        ("digest", "folder_unreadable"),
        ("module", "other_module"),
        ("format", "update_required"),
        ("held lock", "in_use"),
        ("collision", "chat_address_in_use"),
        ("foreign sentinel", "here_unreadable"),
        ("space", "no_room"),
    ] {
        let rig = Rig::new(true);
        let addr = Chat::create(
            &rig.entry(),
            "refusal-incoming",
            &deployment(Cipher::None),
            &[],
        )
        .await
        .addr;
        rig.seal();
        let mut held = None;
        match fault {
            "wrong lock type" => fs::create_dir(rig.state.join("broca.lock")).unwrap(),
            "digest" => fs::write(rig.entry().join("added"), b"not in the digest").unwrap(),
            "module" | "format" => {
                let path = rig.backup.join(DOCUMENT_NAME);
                let mut document: Value =
                    serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                if fault == "module" {
                    document["module"] = json!("another-module");
                } else {
                    document["entries"][0]["formats"]["sessions"] = json!(SESSIONS_FORMAT + 1);
                }
                fs::write(path, serde_json::to_vec(&document).unwrap()).unwrap();
            }
            "held lock" => held = Some(crate::state_root_lock::acquire(&rig.state).unwrap()),
            "collision" => {
                let path = rig.live().join("objects").join(&addr.0);
                fs::create_dir_all(path).unwrap();
            }
            "foreign sentinel" => fs::write(rig.sentinel(), b"foreign-format").unwrap(),
            _ => (),
        }
        let old = snapshot(&rig.live());
        let backup = snapshot(&rig.backup);
        let count = Cell::new(0);
        let place = rig
            .place_with(
                || {
                    let i = count.get();
                    count.set(i + 1);
                    let mut answer = rig.reply(Phase::Place);
                    if fault == "expired" {
                        answer["state"] = json!("expired");
                    }
                    if fault == "changed storage" && i == 1 {
                        answer["step"]["storage"]["backend"]["path"] =
                            json!(rig.state.join("another.sqlite"));
                    }
                    Ok(decode(answer))
                },
                |bytes| {
                    if fault == "space" {
                        let sum = |p| snapshot(p).values().map(|b| b.len() as u64).sum::<u64>();
                        assert_eq!(
                            bytes,
                            sum(&rig.entry()) + sum(&rig.backup) + sum(&rig.live())
                        );
                        return Err(CheckError::Refused("no_room"));
                    }
                    Ok(())
                },
            )
            .await;
        assert_eq!(place, Err(CheckError::Refused(code)), "{fault}");
        assert_eq!(count.get(), if fault == "changed storage" { 2 } else { 1 });
        assert!(!rig.marker().exists());
        assert!(!rig.refused().exists());
        assert_eq!(snapshot(&rig.live()), old);
        assert_eq!(snapshot(&rig.backup), backup);
        drop(held);
        if fault == "foreign sentinel" {
            assert_eq!(
                rig.undo(&Attempt::default()).await,
                Err(CheckError::Refused(code))
            );
            assert_eq!(fs::read(rig.sentinel()).unwrap(), b"foreign-format");
        }
        if fault == "changed storage" {
            rig.undo(&Attempt::default()).await.unwrap();
        }
    }
}

#[tokio::test]
async fn malformed_incoming_retention_data_never_acknowledges_after_real_preparation() {
    for is_directory in [false, true] {
        let rig = Rig::new(true);
        let chat = Chat::create(
            &rig.entry(),
            "retained-incoming",
            &deployment(Cipher::None),
            &[],
        )
        .await;
        let unrelated = Chat::create(
            &rig.live(),
            "retained-local",
            &deployment(Cipher::None),
            &[],
        )
        .await;
        let local = rig.live().join("retained").join(&unrelated.addr.0);
        fs::create_dir(local.parent().unwrap()).unwrap();
        fs::write(&local, b"").unwrap();
        let malformed = rig.entry().join("retained").join(&chat.addr.0);
        fs::create_dir(malformed.parent().unwrap()).unwrap();
        if is_directory {
            fs::create_dir(malformed).unwrap();
        } else {
            fs::write(malformed, b"not an empty mark").unwrap();
        }
        rig.seal();
        rig.place().await.unwrap();
        let run = Attempt::default();
        assert_eq!(
            rig.start(&run).await,
            Err(CheckError::Refused("folder_unreadable"))
        );
        assert_eq!(run.counts(), (1, 1, 0));
        assert!(rig.marker().is_file());
        assert!(rig.refused().is_file());
        assert_eq!(fs::read(&local).unwrap(), b"");
        rig.assert_original(true);
        rig.undo(&Attempt::default()).await.unwrap();
        assert_eq!(fs::read(local).unwrap(), b"");
        rig.acknowledged();
    }
}

#[tokio::test]
async fn undo_after_acknowledgement_preserves_edits_and_new_chats_without_the_backup() {
    let rig = Rig::new(true);
    let key = deployment(Cipher::None);
    let local = Chat::create(&rig.live(), "local", &key, &[]).await;
    let old = snapshot(&rig.live());
    Chat::create(&rig.entry(), "incoming", &key, &[]).await;
    rig.seal();
    rig.place().await.unwrap();
    rig.start(&Attempt::default()).await.unwrap();
    rig.acknowledged();

    fs::remove_dir_all(&rig.backup).unwrap();
    fs::write(rig.live().join("local"), b"changed after installation").unwrap();
    let later = Chat::create(&rig.live(), "new-chat", &key, &[]).await;
    let edited = snapshot(&rig.live());
    let run = Attempt {
        project: Some(&|direction| {
            assert_eq!(direction, ProjectionDirection::Reverted);
            assert_ne!(snapshot(&rig.live()), edited);
            assert!(!rig.previous().exists());
            Ok(())
        }),
        ..Attempt::default()
    };
    assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
    assert_eq!(snapshot(&rig.live()), edited);
    rig.start_return(&run, AT + 1).await.unwrap();
    assert_eq!(run.counts(), (0, 1, 1));
    let kept = rig.kept();
    assert_eq!(snapshot(&kept.join("original")), old);
    assert_eq!(snapshot(&kept.join("displaced")), edited);
    local.view(&rig.live(), &key).await;
    later.view(&kept.join("displaced"), &key).await;
    rig.acknowledged();
    assert_eq!(
        rig.undo(&Attempt::default()).await,
        Ok(UndoOutcome::Completed)
    );
    assert_eq!(run.counts(), (0, 1, 1));
}
