use std::fs;
use std::process::Command;

use broca_records::floor::{
    raise_floor, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME, SESSIONS_FORMAT,
    USAGE_FACTS_FEATURE,
};

use super::*;

const CHILD: &str = "BROCA_EXCHANGE_FLOOR_TEST_ROOT";

#[tokio::test]
async fn resumed_exchange_checks_floors_even_with_no_rename_left() {
    if let Some(base) = std::env::var_os(CHILD) {
        fresh_floor_process(base).await;
        return;
    }
    for (cut, answers, callbacks) in [
        (Cut::BeforeRename(Rename::SaveOriginal), 2, 1),
        (Cut::AfterRename(Rename::Install), 1, 1),
        (Cut::AfterReceipt, 1, 0),
    ] {
        let rig = Rig::place(Original::Nonempty).await;
        let features = rig.state.join(FEATURE_FLOOR_FILENAME);
        let formats = rig.state.join(FORMAT_FLOOR_FILENAME);
        raise_floor(&features, &[USAGE_FACTS_FEATURE]).unwrap();
        {
            let _cut = observe(move |at, _| if at == cut { Err(STOPPED) } else { Ok(()) });
            assert_eq!(rig.fresh(&Run::default()).await, Err(STOPPED));
        }
        fs::remove_file(&features).unwrap();
        fs::write(formats, br#"{"floors":{"sessions":1}}"#).unwrap();
        let run = Run::default();
        assert_eq!(rig.resume(&run).await, Err(STOPPED), "{cut:?}");
        assert_eq!(run.counts(), (1, 0));
        rig.still_pending();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "store_replacement::exchange::tests::floors::resumed_exchange_checks_floors_even_with_no_rename_left",
                "--nocapture",
            ])
            .env(CHILD, rig.state.parent().unwrap())
            .env(
                "BROCA_EXCHANGE_FLOOR_COUNTS",
                format!("{answers},{callbacks}"),
            )
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        // Once the receipt exists, a child that ran no tests could also report
        // success. Check the repaired floor from the parent process.
        assert!(broca_records::floor::read_floor(&features)
            .unwrap()
            .contains(USAGE_FACTS_FEATURE));
        rig.completed();
    }
}

async fn fresh_floor_process(base: std::ffi::OsString) {
    let rig = Rig::at_base(base.into(), Original::Nonempty);
    let run = Run::default();
    rig.resume(&run).await.unwrap();
    let (answers, callbacks) = run.counts();
    assert_eq!(
        format!("{answers},{callbacks}"),
        std::env::var("BROCA_EXCHANGE_FLOOR_COUNTS").unwrap()
    );
    let floor = broca_records::floor::read_floor(&rig.state.join(FEATURE_FLOOR_FILENAME)).unwrap();
    assert!(floor.contains(USAGE_FACTS_FEATURE));
    rig.completed();
}

#[tokio::test]
async fn malformed_and_unreachable_format_numbers_refuse_forward_resume() {
    for malformed in [true, false] {
        let rig = Rig::place(Original::Nonempty).await;
        let path = rig.state.join(FORMAT_FLOOR_FILENAME);
        let high = SESSIONS_FORMAT + 7;
        fs::write(&path, format!(r#"{{"floors":{{"sessions":{high}}}}}"#)).unwrap();
        {
            let _cut = observe(|cut, _| {
                if cut == Cut::AfterRename(Rename::Install) {
                    Err(STOPPED)
                } else {
                    Ok(())
                }
            });
            assert_eq!(rig.fresh(&Run::default()).await, Err(STOPPED));
        }
        if malformed {
            fs::write(&path, br#"{"floors":{"sessions":0}}"#).unwrap();
        } else {
            fs::remove_file(&path).unwrap();
        }
        let before = fs::read(&path).ok();
        let run = Run::default();
        assert_eq!(rig.resume(&run).await, Err(DAMAGED));
        assert_eq!(run.counts(), (1, 0));
        assert_eq!(fs::read(path).ok(), before);
        rig.installed();
        rig.still_pending();
    }
}
