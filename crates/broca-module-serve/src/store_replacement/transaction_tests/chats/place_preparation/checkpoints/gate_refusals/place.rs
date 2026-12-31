use std::cell::Cell;

use super::super::{class_digest, READ_OUTGOING_LEDGER};
use super::*;
use crate::store_replacement::place::verify_stage;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    FirstReport,
    Keys,
    OutgoingReport,
    LastReport,
}

const CUTS: [Cut; 4] = [
    Cut::FirstReport,
    Cut::Keys,
    Cut::OutgoingReport,
    Cut::LastReport,
];

#[derive(Clone, Copy, Debug)]
enum Edit {
    Original(Change),
    Entry,
    CandidateBytes,
    CandidateFiles,
}

impl Edit {
    fn apply(self, fixture: &Fixture, entry: &Path) {
        let rig = &fixture.rig;
        match self {
            Self::Original(change) => change.apply(&rig.live(), &fixture.saved()),
            Self::Entry => change_bytes(
                &entry
                    .join("heads")
                    .join(&fixture.incoming.addr.0)
                    .join("head"),
            ),
            Self::CandidateBytes => {
                let file = only_child(rig, "candidate-").join("local");
                assert_eq!(
                    fs::read(&file).unwrap(),
                    fs::read(rig.live().join("local")).unwrap()
                );
                change_bytes(&file);
            }
            Self::CandidateFiles => {
                fs::remove_file(only_child(rig, "candidate-").join("local")).unwrap();
            }
        }
    }
}

async fn refuse_at_callback(cut: Cut, edit: Edit, expected: CheckError) {
    let fixture = Fixture::placed(!matches!(edit, Edit::Original(Change::Appeared))).await;
    let rig = &fixture.rig;
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = evidence.read_journal().unwrap().unwrap();
    let entry = verify_stage(&evidence, &journal, |_| Ok(())).unwrap().entry;
    let before = fixture.sources(&entry);

    // Measure the last callback on the unchanged inputs rather than pinning the builder's
    // internal progress cadence. The next preparation removes the abandoned working trees.
    let mut last = 0;
    if cut == Cut::LastReport {
        prepare_checked_place(
            &lock,
            &evidence,
            &journal,
            AT,
            |keys| fixture.keys(keys),
            |_| {
                last += 1;
                Ok(())
            },
        )
        .await
        .unwrap()
        .recheck()
        .unwrap();
        assert!(last > 1);
        assert_eq!(fixture.sources(&entry), before);
    }

    let after_edit = Cell::new(None);
    let change = || {
        assert_eq!(fixture.sources(&entry), before);
        edit.apply(&fixture, &entry);
        assert!(after_edit.replace(Some(fixture.sources(&entry))).is_none());
    };

    let requests = Cell::new(0);
    let mut reports = 0;
    let mut outgoing_report = false;
    let _observer = observe(move |point, _| {
        if cut == Cut::Keys {
            assert_ne!(point, Boundary::Step(READ_OUTGOING_LEDGER));
        }
        Ok(())
    });
    let result = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        AT,
        |keys| {
            requests.set(requests.get() + 1);
            if cut == Cut::Keys {
                change();
            }
            fixture.keys(keys)
        },
        |units| {
            reports += 1;
            let first_after_keys = requests.get() == 1 && !outgoing_report;
            if first_after_keys {
                outgoing_report = true;
                assert_eq!(units, u64::from(rig.live().is_dir()));
            }
            if match cut {
                Cut::FirstReport => reports == 1,
                Cut::Keys => false,
                Cut::OutgoingReport => first_after_keys,
                Cut::LastReport => reports == last,
            } {
                change();
            }
            Ok(())
        },
    )
    .await;
    assert_eq!(result.err(), Some(expected), "{cut:?} {edit:?}");
    assert!(requests.get() <= 1);
    if cut == Cut::LastReport {
        assert_eq!(reports, last);
    }
    assert_eq!(
        fixture.sources(&entry),
        after_edit.into_inner().expect("cut was reached")
    );
    assert!(checkpoint_files(rig).is_empty());
}

#[tokio::test]
async fn checked_place_refuses_original_presence_and_staged_entry_changes_at_callbacks() {
    for cut in CUTS {
        for edit in [
            Edit::Original(Change::Missing),
            Edit::Original(Change::Appeared),
            Edit::Entry,
        ] {
            refuse_at_callback(cut, edit, DAMAGED).await;
        }
    }
}

#[tokio::test]
async fn checked_place_retries_original_bytes_identity_and_inventory_changes_at_callbacks() {
    for cut in CUTS {
        for change in [Change::Bytes, Change::Identity, Change::Inventory] {
            refuse_at_callback(cut, Edit::Original(change), STOPPED).await;
        }
    }
}

#[tokio::test]
async fn checked_place_retries_when_the_last_report_changes_the_candidate() {
    for edit in [Edit::CandidateBytes, Edit::CandidateFiles] {
        refuse_at_callback(Cut::LastReport, edit, STOPPED).await;
    }
}

#[tokio::test]
async fn place_checkpoint_checks_sources_and_candidate_before_publication() {
    for (edit, expected) in [
        (Edit::Original(Change::Missing), DAMAGED),
        (Edit::Original(Change::Appeared), DAMAGED),
        (Edit::Entry, DAMAGED),
        (Edit::Original(Change::Bytes), STOPPED),
        (Edit::Original(Change::Identity), STOPPED),
        (Edit::Original(Change::Inventory), STOPPED),
        (Edit::CandidateBytes, STOPPED),
        (Edit::CandidateFiles, STOPPED),
    ] {
        let fixture = Fixture::placed(!matches!(edit, Edit::Original(Change::Appeared))).await;
        let rig = &fixture.rig;
        let lock = acquire(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let journal = evidence.read_journal().unwrap().unwrap();
        let entry = verify_stage(&evidence, &journal, |_| Ok(())).unwrap().entry;
        let before = fixture.sources(&entry);
        let prepared = prepare_checked_place(
            &lock,
            &evidence,
            &journal,
            AT,
            |keys| fixture.keys(keys),
            |_| Ok(()),
        )
        .await
        .unwrap();
        prepared.recheck().unwrap();
        assert_eq!(fixture.sources(&entry), before);
        edit.apply(&fixture, &entry);
        let after_edit = fixture.sources(&entry);
        let _observer = forbid_publication();
        assert_eq!(
            prepared.stage_checkpoint(EXCHANGE, FIRST).err(),
            Some(expected),
            "{edit:?}"
        );
        assert!(checkpoint_files(rig).is_empty());
        assert_eq!(fixture.sources(&entry), after_edit);
    }
}

#[tokio::test]
async fn place_checkpoint_withholds_the_seal_if_an_original_changes_after_publication() {
    let fixture = Rc::new(Fixture::placed(true).await);
    let rig = &fixture.rig;
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = evidence.read_journal().unwrap().unwrap();
    let entry = verify_stage(&evidence, &journal, |_| Ok(())).unwrap().entry;
    let before = fixture.sources(&entry);
    let prepared = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        AT,
        |keys| fixture.keys(keys),
        |_| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(fixture.sources(&entry), before);
    let publication = Publication::change_live(&fixture, &entry);
    assert_eq!(
        prepared.stage_checkpoint(EXCHANGE, FIRST).err(),
        Some(STOPPED)
    );
    publication.assert_file_survived(&fixture, &entry);
}

#[tokio::test]
async fn staged_place_checkpoint_rechecks_the_original() {
    for edit in [Change::Bytes, Change::Inventory] {
        let fixture = Fixture::placed(true).await;
        let rig = &fixture.rig;
        let lock = acquire(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let journal = evidence.read_journal().unwrap().unwrap();
        let entry = verify_stage(&evidence, &journal, |_| Ok(())).unwrap().entry;
        let before = fixture.sources(&entry);
        let staged = prepare_checked_place(
            &lock,
            &evidence,
            &journal,
            AT,
            |keys| fixture.keys(keys),
            |_| Ok(()),
        )
        .await
        .unwrap()
        .stage_checkpoint(EXCHANGE, FIRST)
        .unwrap();
        assert_eq!(fixture.sources(&entry), before);
        staged.recheck().unwrap();
        assert_eq!(fixture.sources(&entry), before);

        edit.apply(&rig.live(), &fixture.saved());
        let after_edit = fixture.sources(&entry);
        assert_eq!(staged.recheck(), Err(STOPPED), "{edit:?}");
        evidence.reopen_send_checkpoint(staged.seal()).unwrap();
        assert_eq!(fixture.sources(&entry), after_edit);
    }
}

#[tokio::test]
async fn place_checkpoint_does_not_replace_a_committed_checkpoint_with_a_new_binding() {
    let fixture = Fixture::placed(true).await;
    let rig = &fixture.rig;
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = evidence.read_journal().unwrap().unwrap();
    let entry = verify_stage(&evidence, &journal, |_| Ok(())).unwrap().entry;
    let prepare = || {
        prepare_checked_place(
            &lock,
            &evidence,
            &journal,
            AT,
            |keys| fixture.keys(keys),
            |_| Ok(()),
        )
    };
    let before = fixture.sources(&entry);
    let initial = prepare()
        .await
        .unwrap()
        .stage_checkpoint(EXCHANGE, FIRST)
        .unwrap();
    let baseline = class_digest(initial.candidate().path());
    let seal = initial.seal().clone();
    let [path]: [PathBuf; 1] = checkpoint_files(rig).try_into().unwrap();
    let bytes = fs::read(&path).unwrap();
    drop(initial);
    assert_eq!(fixture.sources(&entry), before);

    // Change a copied file without changing send history or the address inventory.
    Change::Bytes.apply(&rig.live(), &fixture.saved());
    let after_edit = fixture.sources(&entry);
    let rebuilt = prepare().await.unwrap();
    rebuilt.recheck().unwrap();
    assert_ne!(class_digest(rebuilt.candidate().path()), baseline);
    {
        let _observer = forbid_publication();
        assert_eq!(
            rebuilt.stage_checkpoint(EXCHANGE, FIRST).err(),
            Some(DAMAGED)
        );
    }
    assert_eq!(checkpoint_files(rig), std::slice::from_ref(&path));
    assert_eq!(fs::read(path).unwrap(), bytes);
    evidence.reopen_send_checkpoint(&seal).unwrap();

    let fresh = std::num::NonZeroU128::new(2).unwrap();
    prepare()
        .await
        .unwrap()
        .stage_checkpoint(fresh, FIRST)
        .unwrap();
    assert_eq!(checkpoint_files(rig).len(), 2);
    assert_eq!(fixture.sources(&entry), after_edit);
}
