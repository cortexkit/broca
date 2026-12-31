use super::super::{original::copy, repairs::history_identity::saved_admission_pause};
use super::*;
use crate::store_media::tests::{end, start};
use broca_records::floor;
use broca_session_store::record::{Record, RestoreBoundary};
use std::time::SystemTime;

#[derive(Clone, Copy, Debug)]
enum Publication {
    RootOnly,
    AddAdmission,
    HigherKept,
    OldHigherKept,
}

async fn publication_matches_before_writer(key: impl Fn() -> DeploymentKey) {
    for mode in [
        Publication::RootOnly,
        Publication::AddAdmission,
        Publication::HigherKept,
        Publication::OldHigherKept,
    ] {
        let rig = Rig::new();
        let key = Arc::new(key());
        let bind = bind(&rig, "publication");
        let addr = rig.create(&bind, &key).await;
        let add_admission = matches!(mode, Publication::AddAdmission);
        if add_admission {
            let mut writer = Session::load(backend(&rig), addr.clone(), &triple(&bind), &key)
                .await
                .unwrap();
            writer
                .append(
                    &[
                        start("pause", vec![]),
                        saved_admission_pause("pause"),
                        end("pause"),
                    ],
                    true,
                )
                .await
                .unwrap();
            writer.close().await.unwrap();
            rig.change_head(&addr, &key, |head, _| {
                head.features
                    .retain(|name| name != ROUTING_ADMISSION_FEATURE);
            });
        } else if matches!(mode, Publication::RootOnly) {
            rig.change_head(&addr, &key, |head, _| {
                head.features.push(ROUTING_ADMISSION_FEATURE.into());
                head.features.sort_unstable();
            });
        }
        let floor_path = rig.root.join(FEATURE_FLOOR_FILENAME);
        if floor_path.exists() {
            fs::remove_file(&floor_path).unwrap();
        }
        // Use a fresh path because the process remembers the format markers it wrote before.
        let rig = copy(&rig);
        let floor_path = rig.root.join(FEATURE_FLOOR_FILENAME);
        freeze(&rig, &addr, &key, CUT).await;
        let (original, at) = current(&rig, &addr, &key);
        let higher = matches!(mode, Publication::HigherKept | Publication::OldHigherKept);
        if higher {
            let kept_dir = rig.head_path(&addr).with_file_name("v");
            let path = rig.head_path(&addr);
            let published = fs::read(&path).unwrap();
            let (mut other_history, auth) = head::open(&published[8..], &key).unwrap();
            other_history.history_version += 40;
            other_history.next_seq += 400;
            let mut kept = (at + 2).to_le_bytes().to_vec();
            kept.extend(head::seal(&other_history, &auth));
            fs::write(kept_dir.join((at + 2).to_string()), kept).unwrap();
            if matches!(mode, Publication::OldHigherKept) {
                for file in fs::read_dir(kept_dir).unwrap() {
                    fs::File::options()
                        .write(true)
                        .open(file.unwrap().path())
                        .unwrap()
                        .set_modified(SystemTime::UNIX_EPOCH)
                        .unwrap();
                }
            }
        }

        let before = snapshot(&rig.root);
        let evidence = trial(&rig, &addr, Arc::clone(&key))
            .await
            .unwrap_or_else(|| panic!("{mode:?} did not trial"));
        assert_eq!(snapshot(&rig.root), before);
        let expected_version = at
            + if higher {
                3
            } else if add_admission {
                2
            } else {
                1
            };
        assert_eq!(evidence.effective_version, expected_version, "{mode:?}");
        assert_eq!(
            !evidence.added_formats.is_empty(),
            add_admission,
            "{mode:?}"
        );
        let mut expected = original;
        expected.residence = Residence::Local(());
        if add_admission {
            expected.features.push(ROUTING_ADMISSION_FEATURE.into());
            expected.features.sort_unstable();
        }
        let key_at_check = Arc::clone(&key);
        let path = rig.head_path(&addr);
        observe_local_check(move |outcome| {
            let Outcome::Kept {
                repair: Some(report),
            } = outcome
            else {
                panic!("{mode:?}: {outcome:?}")
            };
            assert_eq!(report.from, at + 1);
            assert_eq!(report.to, report.from);
            assert_eq!(
                report.written,
                (higher || add_admission).then_some(expected_version)
            );
            assert_eq!(report.cut, None);
            assert_eq!(report.before, report.after);
            let bytes = fs::read(path).unwrap();
            assert_eq!(
                Version::from_le_bytes(bytes[..8].try_into().unwrap()),
                expected_version
            );
            assert_eq!(head::open(&bytes[8..], &key_at_check).unwrap().0, expected);
        });
        let (prepared, events) = rig
            .run(std::slice::from_ref(&addr), key.duplicate_for_worker())
            .await;
        assert!(matches!(
            prepared.unwrap().chats[&addr].outcome,
            Outcome::Kept { .. }
        ));
        assert_eq!(
            events,
            [
                Progress::HeadChecked { addr: addr.clone() },
                Progress::Completed { addr: addr.clone() }
            ]
        );
        let view = view(&rig, &addr, &key).await;
        assert_eq!(
            view.ledger_tail_until(|_| true).await.unwrap()[0].1,
            Record::RestoreBoundary(RestoreBoundary { at_ms: AT })
        );
        assert_eq!(
            floor::read_floor(&floor_path)
                .unwrap()
                .contains(ROUTING_ADMISSION_FEATURE),
            !higher
        );
    }
}

#[tokio::test]
async fn plain_trial_predicts_publications() {
    publication_matches_before_writer(plain).await;
}

#[tokio::test]
async fn encrypted_trial_predicts_publications() {
    publication_matches_before_writer(|| DeploymentKey::new(1, &[7; 32])).await;
}

#[tokio::test]
async fn an_existing_floor_from_an_earlier_settlement_does_not_change_the_writer_start() {
    let rig = Rig::new();
    let addresses = plain_pair(&rig).await;
    for addr in &addresses {
        rig.change_head(addr, &plain(), |head, _| {
            head.features.push(ROUTING_ADMISSION_FEATURE.into());
            head.features.sort_unstable();
        });
        freeze(&rig, addr, &plain(), CUT).await;
        let at = current(&rig, addr, &plain()).1;
        let evidence = trial(&rig, addr, Arc::new(plain())).await.unwrap();
        assert_eq!(evidence.effective_version, at + 1);
        assert!(evidence.added_formats.is_empty());
    }
    assert!(!rig.root.join(FEATURE_FLOOR_FILENAME).exists());
    let (result, events) = rig.run(&addresses, plain()).await;
    let prepared = result.unwrap();
    let Outcome::Kept {
        repair: Some(first),
    } = prepared.chats[&addresses[0]].outcome
    else {
        panic!("the first chat should install the missing floor");
    };
    assert_eq!(first.written, None);
    assert_eq!(
        prepared.chats[&addresses[1]].outcome,
        Outcome::Kept { repair: None }
    );
    let mut expected = sealed::checked_events(&addresses);
    for addr in addresses {
        assert_eq!(prepared.chats[&addr].residence, Residence::Local(()));
        expected.push(Progress::Completed { addr });
    }
    assert_eq!(events, expected);
}
