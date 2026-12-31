use std::path::Path;

use broca_records::session_storage::StorageClass;
use cortexkit_restore::{call::Call, run::Phase};

use super::super::{deployment, turn, Chat, Record, RunFinishReason, RUN};
use super::{
    acquire, fs, ready, retire_service, snapshot, Arc, Attempt, Cipher, DeploymentKey, KeyStatus,
    PreparationKeys, Rig,
};
use crate::store_replacement::transaction_tests::rig::decode;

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

async fn stage_rig(rig: &Rig) {
    let call = Call::parse(["--undo", rig.undo.to_str().unwrap(), "--run", RUN, "--json"]).unwrap();
    let result = super::receive_undo(&call, &mut |_| Ok(()), async || {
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
        absent: Default::default(),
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
