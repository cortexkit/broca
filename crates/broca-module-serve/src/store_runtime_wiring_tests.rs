use super::{serving_store_setup, state_format, Settings, StoreRunEvents};
use broca_module::{
    executor::RunExecutor,
    store_open::{StoreRuntime, StoreSlot},
};
use broca_module_serve::start_databases::StartDatabases;
use broca_session_store::keys::DeploymentKey;
use broca_store::SqliteStore;
use std::{path::Path, sync::Arc, time::Duration};

struct NoRuns;
impl RunExecutor for NoRuns {}

fn assert_run_index(runtime: &StoreRuntime, index: &Arc<SqliteStore>, expected: &Path) {
    let (installed, path) = runtime
        .run_index_for_test()
        .expect("the serving runtime must retain the startup run index");
    assert!(Arc::ptr_eq(installed, index));
    assert_eq!(path.as_os_str(), expected.as_os_str());
}

#[tokio::test]
async fn serving_runtimes_share_the_startup_run_index_with_and_without_a_key() {
    let rig = broca_test_support::scratch_root()
        .join(format!("serving-runtime-wiring-{}", std::process::id()));
    std::fs::create_dir_all(&rig).unwrap();
    // The claim distinguishes spellings that the filesystem resolves to the same file.
    let root = rig.join(".");
    let path = root.join("run-index.db");
    assert_ne!(path.as_os_str(), rig.join("run-index.db").as_os_str());
    let index = Arc::new(
        state_format::open_run_index(&root, &StartDatabases::begin(Duration::ZERO)).unwrap(),
    );
    let events = StoreRunEvents::new(index.clone());
    let setup = serving_store_setup(
        &root,
        &Settings::default(),
        Arc::new(NoRuns),
        Duration::from_secs(60),
        index.clone(),
        &events,
        Vec::new(),
    )
    .unwrap();

    let slot = StoreSlot::awaiting_key(&root, 1);
    slot.open_without_key(&setup).await.unwrap();
    let plain = slot.runtime().unwrap();
    assert!(!plain.key_loaded());
    assert_run_index(&plain, &index, &path);

    let key = || DeploymentKey::new(1, &[7; 32]);
    slot.load(&setup, key()).await.unwrap();
    assert!(plain.key_loaded());
    assert_run_index(&plain, &index, &path);

    let keyed = setup.open(key()).await.unwrap();
    assert!(keyed.key_loaded());
    assert_run_index(&keyed, &index, &path);

    drop((keyed, plain, slot, setup, events, index));
    broca_test_support::remove_rig_dir(rig);
}
