use std::collections::BTreeSet;
use std::fs;
use std::future::ready;
use std::path::PathBuf;
use std::sync::Arc;

use broca_session_store::keys::DeploymentKey;
use broca_store::SqliteStore;

use super::super::rig::{Rig, AT, INDEX, RUN};
use super::super::{observe, Boundary, READ_OUTGOING_LEDGER};
use super::return_chats::delivered;
use super::Chat;
use crate::state_root_lock::acquire;
use crate::store_replacement::candidate::{prepare_candidate, KeyStatus, PreparationKeys};
use crate::store_replacement::evidence::Evidence;

const INCOMING_KEY: u16 = 9;
const OUTGOING_KEY: u16 = 27;

fn incoming_key() -> DeploymentKey {
    DeploymentKey::new(INCOMING_KEY, &[17; 32])
}

fn outgoing_key() -> DeploymentKey {
    DeploymentKey::new(OUTGOING_KEY, &[29; 32])
}

async fn placed_with_distinct_keys() -> Rig {
    let rig = Rig::new(true);
    Chat::create(&rig.entry(), "incoming", &incoming_key(), &[]).await;
    Chat::create(
        &rig.live(),
        "outgoing",
        &outgoing_key(),
        &delivered("before-place"),
    )
    .await;
    rig.seal();
    drop(SqliteStore::open(rig.state.join(INDEX)).unwrap());
    rig.place().await.unwrap();
    rig
}

fn checkpoint_files(rig: &Rig) -> Vec<PathBuf> {
    match fs::read_dir(rig.state.join("restore-sends")) {
        Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("reading checkpoint directory: {error}"),
    }
}

#[tokio::test]
async fn ordinary_place_preparation_only_requests_incoming_keys_and_leaves_no_checkpoint() {
    let rig = placed_with_distinct_keys().await;
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = evidence.read_journal().unwrap().unwrap();
    assert_eq!(checkpoint_files(&rig), Vec::<PathBuf>::new());

    let _observer = observe(|point, _| {
        assert_ne!(
            point,
            Boundary::Step(READ_OUTGOING_LEDGER),
            "ordinary Place preparation read the outgoing ledger"
        );
        Ok(())
    });
    let mut requested = false;
    let _candidate = prepare_candidate(
        &lock,
        &evidence,
        &journal,
        AT,
        |required| {
            requested = true;
            assert_eq!(required, BTreeSet::from([vec![INCOMING_KEY]]));
            ready(Ok(PreparationKeys {
                deployment: Arc::new(incoming_key()),
                status: KeyStatus::Settled,
                absent: Default::default(),
            }))
        },
        |_| Ok(()),
    )
    .await
    .unwrap();

    assert!(requested, "preparation did not request the incoming key");
    assert_eq!(checkpoint_files(&rig), Vec::<PathBuf>::new());
}

mod checkpoints;
