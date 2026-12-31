#![cfg(unix)]

use broca_module::store_open::replacement::{prepare, Progress};
use broca_module::store_open::triple;
use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::{moves, Session};
use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::Arc;

const CHILD: &str = "BROCA_REPLACEMENT_FD_LIMIT_CHILD";
const CHATS: usize = 64;

struct WorkingRoot(PathBuf);

impl Drop for WorkingRoot {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

#[tokio::test]
async fn replacement_settles_more_chats_than_the_process_can_keep_open() {
    if std::env::var_os(CHILD).is_none() {
        // Lower the soft limit in a separate process, never in the test runner.
        let output = tokio::time::timeout(
            broca_test_support::EVENT_HANG_GUARD,
            tokio::process::Command::new("sh")
                .args(["-c", "ulimit -S -n 32 && exec \"$@\"", "fd-limit"])
                .arg(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "replacement_settles_more_chats_than_the_process_can_keep_open",
                ])
                .env(CHILD, "1")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("isolated fd-limit test hung")
        .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "child ran no test"
        );
        return;
    }

    let working = WorkingRoot(broca_test_support::scratch_root().join("fd-limited-replacement"));
    fs::create_dir(&working.0).unwrap();
    let class = StorageClass::Durable.store_root(&working.0);
    let marker = working.0.join("preparing-replacement");
    fs::write(&marker, b"broca-replacement/v1\n").unwrap();

    // Prove the child really cannot hold one file per chat, then release the probe handles.
    let held: Vec<_> = (0..CHATS).map_while(|_| File::open(&marker).ok()).collect();
    assert!(
        (16..CHATS).contains(&held.len()),
        "opened {} probe files",
        held.len()
    );
    drop(held);

    let key = Arc::new(DeploymentKey::unloaded(None));
    let mut addresses = Vec::new();
    for i in 0..CHATS {
        let bind = BindIdentity::new(
            working.0.join("absent-project"),
            "broca",
            format!("chat-{i}"),
        );
        let addr = SessionAddr(broca_core::session_addr(&bind));
        let backend = LocalBackend::for_state_root(&class, &working.0);
        Session::create(&backend, addr.clone(), triple(&bind), &key, false)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        let (_, version) = backend.read_stored_head(&addr).unwrap().unwrap();
        moves::freeze(&backend, &addr, version, "fd-limit-cut", &key)
            .await
            .unwrap();
        addresses.push(addr);
    }
    addresses.sort();
    let mut completed = Vec::new();
    let prepared = prepare(&working.0, &addresses, key, 7, |event| {
        if let Progress::Completed { addr } = event {
            completed.push(addr);
        }
        Ok::<_, std::convert::Infallible>(())
    })
    .await
    .unwrap();
    assert_eq!(completed, addresses);
    assert_eq!(prepared.chats.into_keys().collect::<Vec<_>>(), addresses);
}
