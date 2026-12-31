use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::process::{Child, Command};

use broca_records::floor::{
    raise_floor, read_floor, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME,
    RECORD_FIELDS_FEATURE_V1, RESTORE_SENDS_FEATURE, SESSIONS_FORMAT, USAGE_FACTS_FEATURE,
};

use super::*;

const LOCAL_NAME: &str = "fixture-local/v1";
const CHILD_STATE: &str = "BROCA_INTENT_FLOOR_CHILD_STATE";
const RESTORE_SENDS_FORMAT: u64 = 44;

#[tokio::test]
async fn intent_adds_only_the_send_floor_and_preserves_existing_names_and_numbers() {
    for existing in [false, true] {
        let rig = Rig::new();
        rig.place(Vec::new());
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let candidate = prepare(&lock, &evidence).await;
        assert!(candidate.prepared().required_features.is_empty());
        let feature_path = evidence.root().join(FEATURE_FLOOR_FILENAME);
        let format_path = evidence.root().join(FORMAT_FLOOR_FILENAME);
        let high = SESSIONS_FORMAT + 3;
        if existing {
            raise_floor(&feature_path, &[USAGE_FACTS_FEATURE, LOCAL_NAME]).unwrap();
            write(&format_path, &format_json(high, Some(11)));
        } else {
            assert!(!feature_path.exists());
            assert!(!format_path.exists());
        }
        let compared = record_intent(&evidence, &candidate, |_| Ok(()))
            .unwrap_or_else(|error| panic!("{error:?}"));
        let (_, journal) = compared.into_parts();
        let JournalPhase::Exchanging(intent) = journal.phase else {
            panic!("missing intent")
        };
        let ExchangeState::Exchanging(receipt_intent) = rig.receipt(&evidence).exchange else {
            panic!("missing receipt intent")
        };
        assert!(intent == receipt_intent);
        if existing {
            assert_eq!(
                intent.floors.features,
                [USAGE_FACTS_FEATURE, LOCAL_NAME, RESTORE_SENDS_FEATURE]
                    .map(str::to_owned)
                    .into()
            );
            assert_eq!(
                intent.floors.formats,
                [
                    ("sessions".into(), number(high)),
                    ("future".into(), number(11)),
                ]
                .into()
            );
            assert_eq!(fs::read(&format_path).unwrap(), format_json(high, Some(11)));
        } else {
            assert_eq!(
                intent.floors.features,
                [RESTORE_SENDS_FEATURE.into()].into()
            );
            assert_eq!(
                intent.floors.formats,
                [("sessions".into(), number(RESTORE_SENDS_FORMAT))].into()
            );
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&fs::read(&format_path).unwrap())
                    .unwrap(),
                json!({"floors": {"sessions": RESTORE_SENDS_FORMAT}})
            );
        }
        assert_eq!(read_floor(&feature_path).unwrap(), intent.floors.features);
        assert_eq!(intent.old_digest, None);
    }
}

#[tokio::test]
async fn a_memoized_but_missing_or_low_required_floor_does_not_commit_intent() {
    for low in [false, true] {
        let rig = Rig::new();
        let (address, _) = rig.incoming_chat().await;
        rig.place(vec![address]);
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let candidate = prepare(&lock, &evidence).await;
        assert!(!candidate.prepared().required_features.is_empty());
        // Warm the memo for the whole intent. An unraised name would make the next call take
        // the cold path and repair the damaged floor instead of exercising the memoized path.
        let mut required = candidate.prepared().required_features.clone();
        required.insert(RESTORE_SENDS_FEATURE.into());
        let raised = floors::raise_and_read(evidence.root(), &required, None).unwrap();
        assert_eq!(raised.features, required);
        assert_eq!(raised.formats["sessions"], number(RESTORE_SENDS_FORMAT));
        if low {
            write(
                &evidence.root().join(FORMAT_FLOOR_FILENAME),
                &format_json(1, None),
            );
        } else {
            fs::remove_file(evidence.root().join(FEATURE_FLOOR_FILENAME)).unwrap();
        }
        assert_eq!(
            record_intent(&evidence, &candidate, |_| Ok(())).err(),
            Some(STOPPED)
        );
        assert!(matches!(
            rig.receipt(&evidence).exchange,
            ExchangeState::NotStarted { .. }
        ));
        assert!(matches!(
            evidence.read_journal().unwrap().unwrap().phase,
            JournalPhase::Placed
        ));
        rig.pending_markers(&evidence);
    }
}

#[tokio::test]
async fn floors_are_repaired_in_a_fresh_process_on_both_sides_of_reset() {
    // Re-enter this test in a fresh process so the old process's cached floor cannot help.
    // The parent checks the resulting files and receipt after the child exits.
    if let Some(state) = std::env::var_os(CHILD_STATE) {
        let lock = crate::state_root_lock::acquire(Path::new(&state)).unwrap();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        reset_cancelled_intent(&evidence).unwrap();
        return;
    }
    for reset in [false, true] {
        let rig = Rig::new();
        rig.place(Vec::new());
        let recorded = {
            let lock = rig.lock();
            let evidence = Evidence::new(&lock, RUN).unwrap();
            let candidate = prepare(&lock, &evidence).await;
            let names = [USAGE_FACTS_FEATURE, LOCAL_NAME, RESTORE_SENDS_FEATURE]
                .map(str::to_owned)
                .into();
            let raised = floors::raise_and_read(evidence.root(), &names, None).unwrap();
            assert_eq!(raised.features, names);
            assert_eq!(raised.formats["sessions"], number(RESTORE_SENDS_FORMAT));
            cut_after_receipt(&evidence, &candidate);
            if reset {
                cut_after_reset(&evidence);
                write(
                    &evidence.root().join(FEATURE_FLOOR_FILENAME),
                    b"fixture-local/v1\n",
                );
                write(
                    &evidence.root().join(FORMAT_FLOOR_FILENAME),
                    &format_json(1, None),
                );
            } else {
                fs::remove_file(evidence.root().join(FEATURE_FLOOR_FILENAME)).unwrap();
                fs::remove_file(evidence.root().join(FORMAT_FLOOR_FILENAME)).unwrap();
            }
            assert_eq!(verify_floors(&evidence, &raised), Err(STOPPED));
            assert_eq!(restore_floors(&evidence, &raised), Err(STOPPED));
            assert_eq!(
                matches!(
                    rig.receipt(&evidence).exchange,
                    ExchangeState::Exchanging(_)
                ),
                !reset
            );
            raised
        };
        fresh_reset(&rig.state);
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        verify_floors(&evidence, &recorded).unwrap();
        assert_eq!(
            read_floor(&evidence.root().join(FEATURE_FLOOR_FILENAME)).unwrap(),
            recorded.features
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &fs::read(evidence.root().join(FORMAT_FLOOR_FILENAME)).unwrap()
            )
            .unwrap(),
            json!({"floors": {"sessions": RESTORE_SENDS_FORMAT}})
        );
        let ExchangeState::NotStarted { floors } = rig.receipt(&evidence).exchange else {
            panic!("intent was not reset")
        };
        assert!(floors == Some(recorded));
        rig.pending_markers(&evidence);
    }
}

#[tokio::test]
async fn malformed_or_unreachable_floors_are_conclusive_on_both_sides_of_reset() {
    for reset in [false, true] {
        for damaged in [
            "high sessions",
            "other entry",
            "malformed format",
            "malformed names",
        ] {
            let rig = Rig::new();
            rig.place(Vec::new());
            let lock = rig.lock();
            let evidence = Evidence::new(&lock, RUN).unwrap();
            let candidate = prepare(&lock, &evidence).await;
            let feature_path = evidence.root().join(FEATURE_FLOOR_FILENAME);
            let format_path = evidence.root().join(FORMAT_FLOOR_FILENAME);
            raise_floor(&feature_path, &[RECORD_FIELDS_FEATURE_V1, LOCAL_NAME]).unwrap();
            let high = SESSIONS_FORMAT + 1;
            if damaged == "high sessions" {
                write(&format_path, &format_json(high, None));
            } else if damaged == "other entry" {
                write(&format_path, &format_json(1, Some(2)));
            }
            cut_after_receipt(&evidence, &candidate);
            let ExchangeState::Exchanging(intent) = rig.receipt(&evidence).exchange else {
                panic!("missing receipt intent")
            };
            if reset {
                cut_after_reset(&evidence);
            }
            match damaged {
                "high sessions" => fs::remove_file(&format_path).unwrap(),
                "other entry" => write(&format_path, &format_json(1, Some(1))),
                "malformed format" => write(&format_path, br#"{"floors":{"sessions":0}}"#),
                _ => write(&feature_path, &[0xff]),
            }
            let before = fs::read(&format_path).ok();
            assert_eq!(
                verify_floors(&evidence, &intent.floors),
                Err(DAMAGED),
                "{damaged}"
            );
            assert_eq!(reset_cancelled_intent(&evidence), Err(DAMAGED), "{damaged}");
            assert_eq!(fs::read(format_path).ok(), before);
            let ExchangeState::NotStarted { floors } = rig.receipt(&evidence).exchange else {
                panic!("intent was not reset")
            };
            assert!(floors == Some(intent.floors));
            assert!(matches!(
                evidence.read_journal().unwrap().unwrap().phase,
                JournalPhase::Placed
            ));
            rig.pending_markers(&evidence);
        }
    }
}

#[test]
fn a_cold_raise_refuses_an_unreachable_number_without_writing_a_lower_one() {
    let rig = Rig::new();
    let recorded = RecordedFloors {
        features: BTreeSet::from([RECORD_FIELDS_FEATURE_V1.into()]),
        formats: [("sessions".into(), number(2))].into(),
    };
    assert_eq!(
        floors::raise_and_read(&rig.state, &BTreeSet::new(), Some(&recorded)).err(),
        Some(DAMAGED)
    );
    assert!(!rig.state.join(FORMAT_FLOOR_FILENAME).exists());
    assert!(!rig.state.join(FEATURE_FLOOR_FILENAME).exists());
}

fn cut_after_receipt(evidence: &Evidence<'_>, candidate: &Candidate) {
    assert_eq!(
        observing(
            |event| if matches!(event, Event::Receipt) {
                Err(STOPPED)
            } else {
                Ok(())
            },
            || { record_intent(evidence, candidate, |_| Ok(())) }
        )
        .err(),
        Some(STOPPED)
    );
}

fn cut_after_reset(evidence: &Evidence<'_>) {
    assert_eq!(
        observing(
            |event| if matches!(event, Event::Reset) {
                Err(STOPPED)
            } else {
                Ok(())
            },
            || { reset_cancelled_intent(evidence) }
        ),
        Err(STOPPED)
    );
}

fn number(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}

fn format_json(sessions: u64, future: Option<u64>) -> Vec<u8> {
    let mut value = json!({"floors":{"sessions":sessions}});
    if let Some(future) = future {
        value["floors"]["future"] = json!(future);
    }
    serde_json::to_vec(&value).unwrap()
}

fn fresh_reset(root: &Path) {
    struct KillOnDrop(Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let child_test = concat!(
        module_path!(),
        "::floors_are_repaired_in_a_fresh_process_on_both_sides_of_reset"
    );
    let mut child = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                child_test.strip_prefix("broca_module_serve::").unwrap(),
                "--nocapture",
            ])
            .env(CHILD_STATE, root)
            .spawn()
            .unwrap(),
    );
    broca_test_support::wait_until_sync("fresh intent floor process", || {
        let status = child
            .0
            .try_wait()
            .unwrap()
            .ok_or("floor process still running")?;
        assert!(status.success(), "floor process failed: {status}");
        Ok(())
    });
}
