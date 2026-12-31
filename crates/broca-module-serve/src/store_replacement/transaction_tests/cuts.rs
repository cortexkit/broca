use std::fs;

use super::super::evidence::{ExchangeState, JournalPhase, JOURNAL_NAME, RECEIPT_NAME};
use super::rig::{silent, snapshot, Attempt, Rig};
use super::{cut_at, observe, Boundary, ScopedObserver, STOP};

const RECORD_CUTS: [(&str, bool); 4] = [
    ("temporary synced", false),
    ("temporary synced", true),
    ("record renamed", false),
    ("record synced", false),
];

fn record_cut(
    name: &'static str,
    ordinal: usize,
    stage: &'static str,
    partial: bool,
) -> ScopedObserver {
    let mut matched = 0;
    observe(move |at, path| {
        if at != Boundary::Record(stage, name) {
            return Ok(());
        }
        matched += 1;
        if matched != ordinal {
            return Ok(());
        }
        if partial {
            let file = fs::OpenOptions::new()
                .write(true)
                .open(path.unwrap())
                .unwrap();
            file.set_len(7).unwrap();
            file.sync_all().unwrap();
        }
        Err(STOP)
    })
}

#[tokio::test]
async fn every_place_record_boundary_is_reopened_before_start_or_undo() {
    for (record, ordinal) in [(RECEIPT_NAME, 1), (JOURNAL_NAME, 1), (JOURNAL_NAME, 2)] {
        for (stage, partial) in RECORD_CUTS {
            let rig = Rig::new(true);
            rig.seal();
            {
                let _cut = record_cut(record, ordinal, stage, partial);
                assert_eq!(
                    rig.place().await,
                    Err(STOP),
                    "{record} {ordinal} {stage} {partial}"
                );
            }
            let run = Attempt {
                answer: Some(&silent),
                ..Attempt::default()
            };
            if ordinal == 1 {
                let disk = snapshot(&rig.state);
                rig.start(&run).await.unwrap();
                assert_eq!(run.counts(), (0, 0, 0));
                assert_eq!(snapshot(&rig.state), disk);
            } else if stage != "temporary synced" {
                rig.place().await.unwrap();
            }
            rig.assert_original(true);
            let undo = Attempt::default();
            rig.undo(&undo).await.unwrap();
            assert_eq!(undo.counts(), (1, 0, 0));
            rig.acknowledged();
            rig.assert_original(true);
        }
    }
}

#[tokio::test]
async fn place_sentinel_and_marker_cuts_leave_only_originals_and_allow_undo() {
    for step in [
        "before sentinel link",
        "after sentinel link",
        "after sentinel sync",
        "before marker write",
        "after marker write",
        "after marker sync",
    ] {
        let rig = Rig::new(true);
        rig.seal();
        {
            let _cut = cut_at(step);
            assert_eq!(rig.place().await, Err(STOP), "{step}");
        }
        rig.assert_original(true);
        assert!(matches!(rig.journal().phase, JournalPhase::Placing));
        assert_eq!(rig.sentinel().is_file(), step != "before sentinel link");
        assert_eq!(
            rig.marker().is_file(),
            matches!(step, "after marker write" | "after marker sync")
        );
        rig.undo(&Attempt::default()).await.unwrap();
        rig.acknowledged();
    }

    let rig = Rig::new(false);
    rig.seal();
    assert_eq!(
        rig.place_with(
            || Ok(super::rig::decode(
                rig.reply(cortexkit_restore::run::Phase::Place)
            )),
            |_| Err(STOP)
        )
        .await,
        Err(STOP)
    );
    assert_eq!(
        fs::read_dir(&rig.state)
            .unwrap()
            .map(|item| item.unwrap().file_name())
            .collect::<Vec<_>>(),
        ["broca.lock"]
    );
    assert_eq!(fs::read_dir(&rig.undo).unwrap().count(), 0);
    rig.undo(&Attempt::default()).await.unwrap();
    rig.assert_original(false);
}

#[tokio::test]
async fn each_exchange_record_cut_allows_resume_or_revert_after_reopening() {
    for (record, ordinal) in [
        (RECEIPT_NAME, 1),
        (JOURNAL_NAME, 1),
        (RECEIPT_NAME, 2),
        (JOURNAL_NAME, 2),
    ] {
        for (stage, partial) in RECORD_CUTS {
            for revert in [false, true] {
                let rig = Rig::new(true);
                rig.seal();
                rig.place().await.unwrap();
                let initial = Attempt::default();
                {
                    let _cut = record_cut(record, ordinal, stage, partial);
                    assert_eq!(
                        rig.start(&initial).await,
                        Err(STOP),
                        "{record} {ordinal} {stage} {partial}"
                    );
                }
                rig.pending();
                assert_eq!(initial.callbacks.get(), usize::from(ordinal == 2));
                let next = Attempt::default();
                if revert {
                    rig.undo(&next).await.unwrap();
                    rig.assert_original(true);
                    assert_eq!(
                        next.callbacks.get(),
                        usize::from(
                            (record, ordinal, stage) != (RECEIPT_NAME, 1, "temporary synced")
                        )
                    );
                } else {
                    rig.start(&next).await.unwrap();
                    let completion_is_durable =
                        ordinal == 2 && (record == JOURNAL_NAME || stage != "temporary synced");
                    assert_eq!(next.callbacks.get(), usize::from(!completion_is_durable));
                    super::send_exchange::assert_completed(&rig);
                }
                rig.acknowledged();
            }
        }
    }
}

#[tokio::test]
async fn each_rename_layout_and_finish_gap_resumes_from_disk_or_reverts() {
    for original in [true, false] {
        for (step, before_movement, first_callback) in [
            ("before saving original", true, 0),
            ("after saving original", false, 0),
            ("before installing candidate", !original, 0),
            ("after installing candidate", false, 0),
            ("after installed callback", false, 1),
        ] {
            if !original && step.contains("saving original") {
                continue;
            }
            for revert in [true, false] {
                let rig = Rig::new(original);
                rig.seal();
                rig.place().await.unwrap();
                let first = Attempt::default();
                {
                    let _cut = cut_at(step);
                    assert_eq!(rig.start(&first).await, Err(STOP), "{original} {step}");
                }
                rig.pending();
                assert_eq!(first.counts(), (2, 1, first_callback));
                let retry = Attempt::default();
                if revert {
                    rig.undo(&retry).await.unwrap();
                    assert_eq!(retry.counts(), (1, 0, 1));
                    rig.assert_original(original);
                } else {
                    rig.start(&retry).await.unwrap();
                    assert_eq!(retry.counts(), (1 + usize::from(before_movement), 0, 1));
                    assert_eq!(rig.previous().is_dir(), original);
                    assert!(rig.live().is_dir());
                }
                rig.acknowledged();
            }
        }
    }

    for (step, pending) in [
        ("after complete receipt", true),
        ("after complete journal", true),
        ("after sentinel unlink", true),
        ("after sentinel removal", true),
        ("after acknowledgement", false),
        ("after progress removal", false),
        ("after root sync", false),
        ("after private cleanup", false),
        ("after journal removal", false),
    ] {
        let rig = Rig::new(true);
        rig.seal();
        rig.place().await.unwrap();
        {
            let _cut = cut_at(step);
            assert_eq!(rig.start(&Attempt::default()).await, Err(STOP), "{step}");
        }
        assert_eq!(rig.marker().is_file(), pending);
        assert!(!rig.refused().exists());
        let installed = snapshot(&rig.live());
        fs::remove_dir_all(&rig.backup).unwrap();
        if !pending {
            fs::remove_dir_all(&rig.undo).unwrap();
        }
        let retry = Attempt {
            answer: if pending { None } else { Some(&silent) },
            ..Attempt::default()
        };
        rig.start(&retry).await.unwrap();
        assert_eq!(retry.counts(), (usize::from(pending), 0, 0));
        assert_eq!(snapshot(&rig.live()), installed);
        if step == "after journal removal" {
            assert_eq!(fs::read_dir(rig.private()).unwrap().count(), 0);
        } else {
            rig.acknowledged();
        }
    }
}

#[tokio::test]
async fn receipt_only_intent_survives_candidate_discard_and_preserves_undo_callback_rule() {
    for original in [true, false] {
        for (discard, revert) in [(false, true), (true, true), (true, false)] {
            let rig = Rig::new(original);
            rig.seal();
            rig.place().await.unwrap();
            {
                let _cut = cut_at("intent receipt synced");
                assert_eq!(rig.start(&Attempt::default()).await, Err(STOP));
            }
            let ExchangeState::Exchanging(intent) = rig.receipt().exchange else {
                panic!("expected a receipt-only intent")
            };
            let candidate = rig.private().join(intent.candidate);
            assert!(candidate.is_dir());
            assert!(matches!(rig.journal().phase, JournalPhase::Placed));
            if discard {
                let retry = Attempt {
                    keys: Some(&|| {
                        assert!(!candidate.exists());
                        Err(std::io::ErrorKind::Interrupted.into())
                    }),
                    ..Attempt::default()
                };
                assert_eq!(rig.start(&retry).await, Err(STOP));
                assert_eq!(retry.counts(), (1, 1, 0));
                assert!(matches!(
                    rig.receipt().exchange,
                    ExchangeState::NotStarted { floors: Some(_) }
                ));
            }
            rig.pending();
            rig.assert_original(original);
            let retry = Attempt::default();
            if revert {
                let sentinel = rig.sentinel();
                let _watch = observe(move |at, _| {
                    if at == Boundary::Step("after undone receipt") {
                        assert!(sentinel.is_file());
                    }
                    Ok(())
                });
                rig.undo(&retry).await.unwrap();
                assert_eq!(retry.counts(), (1, 0, usize::from(!discard)));
                rig.assert_original(original);
            } else {
                rig.start(&retry).await.unwrap();
                assert_eq!(retry.counts(), (2, 1, 1));
            }
            rig.acknowledged();
        }
    }
}

#[tokio::test]
async fn interruption_of_reset_receipt_distinguishes_committed_and_temporary_evidence() {
    for (stage, partial) in RECORD_CUTS {
        for revert in [true, false] {
            let rig = Rig::new(false);
            rig.seal();
            rig.place().await.unwrap();
            {
                let _cut = cut_at("intent receipt synced");
                assert_eq!(rig.start(&Attempt::default()).await, Err(STOP));
            }
            {
                let _cut = record_cut(RECEIPT_NAME, 1, stage, partial);
                assert_eq!(rig.start(&Attempt::default()).await, Err(STOP));
            }
            rig.pending();
            assert!(!rig.live().exists());
            if revert {
                let run = Attempt::default();
                rig.undo(&run).await.unwrap();
                assert_eq!(
                    run.counts(),
                    (1, 0, usize::from(stage == "temporary synced"))
                );
                rig.assert_original(false);
            } else {
                let run = Attempt::default();
                rig.start(&run).await.unwrap();
                assert_eq!(run.counts(), (2, 1, 1));
            }
            rig.acknowledged();
        }
    }
}

#[tokio::test]
async fn undo_records_and_renames_can_be_reopened_without_moving_the_returned_class_again() {
    for step in [
        "after undoing receipt",
        "before taking back",
        "after taking back",
        "before returning original",
        "after returning original",
        "after undo marker removal",
        "after undone receipt",
        "after sentinel unlink",
    ] {
        let rig = Rig::new(true);
        rig.seal();
        rig.place().await.unwrap();
        rig.start(&Attempt::default()).await.unwrap();
        fs::write(rig.live().join("new"), b"new work").unwrap();
        let first = Attempt::default();
        {
            let _cut = cut_at(step);
            assert_eq!(rig.undo(&first).await, Err(STOP), "{step}");
        }
        if !matches!(step, "after undoing receipt" | "after sentinel unlink") {
            assert!(rig.sentinel().is_file());
        }
        let next = Attempt::default();
        rig.undo(&next).await.unwrap();
        rig.assert_original(true);
        rig.acknowledged();
        assert_eq!(fs::read(rig.taken_back().join("new")).unwrap(), b"new work");
        let after_callback = matches!(
            step,
            "after undo marker removal" | "after undone receipt" | "after sentinel unlink"
        );
        assert_eq!(first.callbacks.get(), usize::from(after_callback));
        assert_eq!(
            next.callbacks.get(),
            usize::from(!matches!(
                step,
                "after undone receipt" | "after sentinel unlink"
            ))
        );
        rig.undo(&next).await.unwrap();
        assert!(next.callbacks.get() <= 1);
    }

    for ordinal in [1, 2] {
        for (stage, partial) in RECORD_CUTS {
            let rig = Rig::new(true);
            rig.seal();
            rig.place().await.unwrap();
            rig.start(&Attempt::default()).await.unwrap();
            {
                let _cut = record_cut(RECEIPT_NAME, ordinal, stage, partial);
                assert_eq!(rig.undo(&Attempt::default()).await, Err(STOP));
            }
            rig.undo(&Attempt::default()).await.unwrap();
            rig.assert_original(true);
            rig.acknowledged();
        }
    }
}
