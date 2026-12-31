use std::path::Path;

use broca_records::session_storage::StorageClass;
use cortexkit_restore::{call::Call, run::Phase};

use super::super::{deployment, turn, Chat, Record, RunFinishReason, RUN};
use super::{
    acquire, fs, ready, retire_service, snapshot, Arc, Attempt, Cipher, DeploymentKey, KeyStatus,
    PreparationKeys, Rig,
};
use crate::store_replacement::evidence::return_record::{
    ReturnEvidence, RETURN_NAME, RETURN_PREVIOUS,
};
use crate::store_replacement::evidence::{digest_tree, Evidence, ExchangeState, TreeKind};
use crate::store_replacement::transaction_tests::rig::decode;
use crate::store_replacement::CheckError;

mod boundary;
mod history;
mod residence;
mod retry;
mod unfinished;

pub(super) const USED: &str = "preparing-replacement.used";

async fn restore(rig: &Rig, key: &DeploymentKey) {
    Chat::create(&rig.entry(), "incoming", key, &[]).await;
    rig.seal();
    rig.place().await.unwrap();
    start_placed(rig, key).await;
}

async fn start_placed(rig: &Rig, key: &DeploymentKey) {
    rig.start(&Attempt {
        keys: Some(&|| Ok(settled(key))),
        ..Attempt::default()
    })
    .await
    .unwrap();
    rig.acknowledged();
}

/// Checked Place will not install this original with unreadable sends. Seed it at the
/// staged-return boundary instead: Undo rereads the original and must still handle damage
/// or a fenced chat without relying on what Place once checked.
async fn stage_return_with_original_refused_by_checked_place(
    rig: &Rig,
    key: &DeploymentKey,
    outgoing: &Chat,
    name: &str,
) {
    Chat::create(&rig.entry(), "incoming", key, &[]).await;
    rig.seal();
    rig.place().await.unwrap();
    let before = snapshot(&rig.live());
    let rejected = rig
        .start(&Attempt {
            keys: Some(&|| Ok(settled(key))),
            ..Attempt::default()
        })
        .await;
    assert_eq!(
        rejected,
        Err(CheckError::Refused("here_unreadable")),
        "{name}"
    );
    assert!(!rig.previous().exists());
    assert_eq!(snapshot(&rig.live()), before);
    rig.undo(&Attempt::default()).await.unwrap();
    rig.acknowledged();

    let saved = rig.base.join("synthetic-return-original");
    fs::rename(rig.live(), &saved).unwrap();
    fs::create_dir(rig.live()).unwrap();
    broca_test_support::remove_rig_dir(&rig.undo);
    fs::create_dir(&rig.undo).unwrap();
    rig.place().await.unwrap();
    start_placed(rig, key).await;
    residence::replace_outgoing(rig, outgoing, name, key).await;
    stage_rig(rig).await;

    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let ReturnEvidence::Present(mut record) = evidence.inspect_return().unwrap() else {
        panic!("expected a staged return record");
    };
    let previous = rig.private().join(RETURN_PREVIOUS);
    broca_test_support::remove_rig_dir(&previous);
    fs::rename(saved, &previous).unwrap();
    let digest = digest_tree(&previous, TreeKind::Class, |_| Ok(()))
        .unwrap()
        .sha256;
    let ExchangeState::Complete(intent) = &mut record.receipt.exchange else {
        panic!("expected the completed exchange receipt");
    };
    intent.old_digest = Some(digest.clone());
    record.previous_digest = Some(digest);
    let fixture = serde_json::json!({"version": 1, "data": record});
    fs::write(
        rig.private().join(RETURN_NAME),
        serde_json::to_vec(&fixture).unwrap(),
    )
    .unwrap();
}

async fn stage_rig(rig: &Rig) {
    let call = Call::parse(["--undo", rig.undo.to_str().unwrap(), "--run", RUN, "--json"]).unwrap();
    let result = super::stage_undo_from_service(&call, &mut |_| Ok(()), async || {
        Ok(decode(rig.reply(Phase::Undo)))
    })
    .await
    .unwrap();
    assert_eq!(result, super::UndoOutcome::Staged);
}

fn settled(key: &DeploymentKey) -> PreparationKeys {
    PreparationKeys {
        deployment: Arc::new(key.duplicate_for_worker()),
        status: KeyStatus::Settled,
    }
}

pub(super) fn attempts(rig: &Rig) -> Vec<std::path::PathBuf> {
    fs::read_dir(rig.private())
        .unwrap()
        .map(|child| child.unwrap().path())
        .filter(|child| {
            child
                .file_name()
                .unwrap()
                .as_encoded_bytes()
                .starts_with(b"return-work-")
        })
        .collect()
}

fn class(work: &Path) -> std::path::PathBuf {
    StorageClass::Durable.store_root(work)
}
