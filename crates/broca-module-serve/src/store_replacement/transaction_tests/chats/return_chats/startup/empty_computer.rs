//! A new computer: the program ran once in the ordinary way, then the backup comes onto it.

use std::time::Duration;

use broca_module::executor::{RunExecutor, StoreRunEnd, StoreRunJob};
use broca_module::store_open::{complete_marker, StoreRuntimeSetup, StoreSlot};
use broca_module::{DefaultOpener, LineageRegistry};

use super::*;

struct NoRuns;

#[async_trait::async_trait]
impl RunExecutor for NoRuns {
    async fn execute_on_store(
        &self,
        _: StoreRunJob,
        _: tokio::sync::mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        panic!("nothing on this computer may run");
    }
}

/// Everything that an ordinary start does to the store before a restore looks at it.
async fn start_ordinarily(rig: &Rig, cipher: Cipher, key: &DeploymentKey) {
    let _lock = acquire(&rig.state).unwrap();
    let executor = Arc::new(NoRuns);
    let setup = StoreRuntimeSetup {
        run_index: None,
        state_root: rig.state.clone(),
        outgoing_receipts: None,
        executor: executor.clone(),
        idle_ttl: Duration::from_secs(60),
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing: None,
        run_events: None,
        send_states: None,
        part_folders: vec![],
    };
    let runtime = match cipher {
        Cipher::None => setup.open_without_key(None, cipher).await,
        _ => setup.open(key.duplicate_for_worker()).await,
    }
    .unwrap();
    let registry = LineageRegistry::new(Arc::new(DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(rig.state.join("leases"))),
        executor,
        Arc::new(StoreSlot::loaded(Arc::new(runtime))),
    )));
    registry.recover_store_crash_orphans().await.unwrap();
    assert!(registry.stop_and_seal().await);
}

#[tokio::test]
async fn a_backup_comes_onto_a_computer_that_only_started_once_and_leaves_it_again() {
    for cipher in CIPHERS {
        let rig = Rig::new(false);
        let key = deployment(cipher);
        start_ordinarily(&rig, cipher, &key).await;
        assert!(complete_marker(&rig.live()).is_file());
        assert!(!rig.live().join("heads").exists());
        let before = snapshot(&rig.live());

        let chat = Chat::create(&rig.entry(), "from-the-backup", &key, &[]).await;
        rig.seal();
        rig.place().await.unwrap();
        let run = Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        };
        rig.start(&run).await.unwrap();
        rig.acknowledged();
        assert!(rig
            .live()
            .join("heads")
            .join(&chat.addr.0)
            .join("head")
            .is_file());
        start_ordinarily(&rig, cipher, &key).await;

        assert_eq!(repeat(&rig).await, Ok(UndoOutcome::Staged));
        let run = Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        };
        rig.start_return(&run, AT + 1).await.unwrap();
        assert_eq!(snapshot(&rig.live()), before);
        start_ordinarily(&rig, cipher, &key).await;
    }
}

#[tokio::test]
async fn a_store_without_its_heads_is_still_damaged() {
    // The folder `heads` is lost, and what is left says that there were chats.
    for left in [
        "recovery-candidates/00112233445566778899aabbccddeeff",
        "recovery-candidates/other",
        "retained/00112233445566778899aabbccddeeff",
        "setup/part",
        "logs/00112233445566778899aabbccddeeff/log",
    ] {
        let rig = Rig::new(false);
        let key = deployment(Cipher::None);
        start_ordinarily(&rig, Cipher::None, &key).await;
        let file = rig.live().join(left);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(&file, b"").unwrap();
        Chat::create(&rig.entry(), "from-the-backup", &key, &[]).await;
        rig.seal();
        rig.place().await.unwrap();
        let before = snapshot(&rig.live());
        assert_eq!(rig.start(&Attempt::default()).await, Err(DAMAGED), "{left}");
        assert_eq!(snapshot(&rig.live()), before, "{left}");
    }
}
