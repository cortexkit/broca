use cortexkit_doctor::runner::{self, Options};
use cortexkit_doctor::store::NotRead;
use cortexkit_doctor::{Finding, Mode};
use cortexkit_lease::FileLeaseStore;
use subc_protocol::FrameType;

use super::{Machine, Reap};

#[path = "../../doctor/snapshot.rs"]
mod snapshot;

#[tokio::test]
async fn doctor_reads_the_wal_after_a_running_broca_is_killed() {
    let machine = Machine::new("doctor-crash");
    let data = machine.0.join("doctor-data");
    let state = data.join("cortexkit/broca");
    let config = machine.0.join("config");
    std::fs::create_dir_all(config.join("cortexkit")).unwrap();
    std::fs::write(
        config.join("cortexkit/broca.jsonc"),
        serde_json::to_vec(&crate::stored_log::plain_storage()).unwrap(),
    )
    .unwrap();
    // Broca only needs a daemon to acknowledge readiness; no provider call or external service
    // is involved. The real Broca process opens and writes the SQLite databases itself.
    let server = crate::ungated_daemon::spawn_with_requests(
        &machine.connection_file(),
        |_, body| async move {
            let body = serde_json::from_slice::<serde_json::Value>(&body).unwrap();
            if body["op"] == "catalog.update" {
                (FrameType::Response, br#"{"op":"catalog.update"}"#.to_vec())
            } else {
                (
                    FrameType::Error,
                    br#"{"code":"unknown_method","message":"no services in the stand-in"}"#
                        .to_vec(),
                )
            }
        },
    )
    .await;
    let mut child = Reap(
        broca_test_support::retry_executable_file_busy(|| {
            machine
                .command("doctor-crash")
                .env("BROCA_STATE_ROOT", &state)
                .env("BROCA_PROVIDER_BASE_URL", "http://127.0.0.1:1")
                .spawn()
        })
        .unwrap(),
    );
    broca_test_support::wait_until("Broca to open its stores and become ready", || async {
        if machine.log_lines_containing("startup ready").is_empty() {
            Err(machine.stderr("doctor-crash"))
        } else {
            Ok(())
        }
    })
    .await;
    assert!(child.0.try_wait().unwrap().is_none());
    let lease = FileLeaseStore::new(&state);
    assert!(lease.any_held().unwrap());

    let options = Options::new().with_data_home(data).with_config_home(config);
    let check = |mode: Mode| -> Vec<Finding> {
        let output = runner::check(env!("CARGO_BIN_EXE_ck-broca"), mode, &options).unwrap();
        output
            .findings()
            .iter()
            .filter(|finding| finding.id().as_str().starts_with("store."))
            .cloned()
            .collect()
    };
    assert_eq!(check(Mode::Full), [NotRead::InUse.finding()]);
    assert!(check(Mode::Quick).is_empty());

    child.0.kill().unwrap();
    child.0.wait().unwrap();
    server.abort();
    assert!(!lease.any_held().unwrap());
    let wal = std::fs::metadata(state.join("run-index.db-wal")).unwrap();
    assert!(wal.len() > 32, "the killed Broca left committed WAL frames");
    assert!(state.join("run-index.db-shm").is_file());
    // Only now: a running Broca writes to its own files.
    let before = snapshot::take(&state).unwrap();
    let stopped = check(Mode::Full);
    assert_eq!(snapshot::take(&state).unwrap(), before);
    assert!(stopped.is_empty(), "{stopped:?}");
}
