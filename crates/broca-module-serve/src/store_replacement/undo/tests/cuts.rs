use std::fs;

use super::rig::{Forward, Original, Rig, Run, NEW, STOPPED};
use super::*;

#[tokio::test]
async fn every_undo_cut_repeats_the_recorded_disposition_without_permitting_start_or_place() {
    use Cut::*;
    use Rename::*;
    for (original, phase, cut, calls_at_cut, calls_on_repeat) in [
        (Original::Nonempty, Forward::Acknowledged, Undoing, 0, 1),
        (
            Original::Nonempty,
            Forward::Complete,
            BeforeRename(TakeBack),
            0,
            1,
        ),
        (
            Original::Nonempty,
            Forward::Complete,
            AfterRename(TakeBack),
            0,
            1,
        ),
        (
            Original::Nonempty,
            Forward::Complete,
            BeforeRename(ReturnPrevious),
            0,
            1,
        ),
        (
            Original::Nonempty,
            Forward::Complete,
            AfterRename(ReturnPrevious),
            0,
            1,
        ),
        (
            Original::Empty,
            Forward::Complete,
            BeforeRename(ReturnPrevious),
            0,
            1,
        ),
        (
            Original::Empty,
            Forward::Complete,
            AfterRename(ReturnPrevious),
            0,
            1,
        ),
        (
            Original::Nonempty,
            Forward::Saved,
            BeforeRename(ReturnPrevious),
            0,
            1,
        ),
        (
            Original::Nonempty,
            Forward::Saved,
            AfterRename(ReturnPrevious),
            0,
            1,
        ),
        (
            Original::Absent,
            Forward::Complete,
            BeforeRename(TakeBack),
            0,
            1,
        ),
        (
            Original::Absent,
            Forward::Complete,
            AfterRename(TakeBack),
            0,
            1,
        ),
        (Original::Nonempty, Forward::Complete, MarkerRemoved, 1, 1),
        (Original::Nonempty, Forward::Complete, Undone, 1, 0),
    ] {
        let rig = Rig::new(original);
        rig.forward(phase);
        let document = rig.receipt().binding.document_sha256;
        let run = Run::default();
        {
            let _cut = observe(move |at, _| if at == cut { Err(STOPPED) } else { Ok(()) });
            assert_eq!(rig.undo(&run).await, Err(STOPPED), "{original:?} {cut:?}");
        }
        assert_eq!((run.answers.get(), run.callbacks.get()), (1, calls_at_cut));
        if cut != Undoing {
            assert!(rig.sentinel().is_file());
        }
        if cut == AfterRename(ReturnPrevious) {
            rig.original_restored();
            assert_eq!(run.callbacks.get(), 0);
        }
        let before = rig.snapshot();
        let started = rig.start_without_service().await;
        assert_eq!(started, if cut == Undoing { Ok(()) } else { Err(DAMAGED) });
        assert_eq!(rig.place_again(document), Err(DAMAGED));
        assert_eq!(rig.snapshot(), before, "{original:?} {cut:?}");

        let run = Run::default();
        rig.undo(&run).await.unwrap();
        assert_eq!(
            (run.answers.get(), run.callbacks.get()),
            (1, calls_on_repeat)
        );
        rig.original_restored();
        rig.clean();
        if phase != Forward::Saved {
            assert_eq!(fs::read(rig.taken_back().join("new")).unwrap(), NEW);
        } else {
            assert!(!rig.taken_back().exists());
        }
    }
}

#[tokio::test]
async fn refused_start_marker_remains_owned_after_undo_removes_restored_json() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Installed);
    fs::remove_file(rig.journal()).unwrap();
    assert_eq!(rig.start_without_service().await, Err(DAMAGED));
    assert!(rig.refused().is_file());
    fs::write(rig.progress(), b"owned interrupted progress").unwrap();
    let run = Run::default();
    {
        let _cut = observe(|cut, _| {
            if cut == Cut::MarkerRemoved {
                Err(STOPPED)
            } else {
                Ok(())
            }
        });
        assert_eq!(rig.undo(&run).await, Err(STOPPED));
    }
    assert!(!rig.marker().exists());
    assert!(rig.refused().is_file());
    assert!(rig.progress().is_file());
    assert!(rig.sentinel().is_file());
    rig.original_restored();
    let before = rig.snapshot();
    assert_eq!(rig.start_without_service().await, Err(DAMAGED));
    assert_eq!(
        rig.place_again(rig.receipt().binding.document_sha256),
        Err(DAMAGED)
    );
    assert_eq!(rig.snapshot(), before);
    rig.undo(&run).await.unwrap();
    assert_eq!(run.callbacks.get(), 2);
    rig.clean();
}

#[tokio::test]
async fn failed_projection_is_retryable_and_does_not_repeat_a_rename() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Acknowledged);
    let failed = Run {
        callback_error: true,
        ..Run::default()
    };
    assert_eq!(rig.undo(&failed).await, Err(STOPPED));
    assert_eq!(failed.callbacks.get(), 1);
    assert!(rig.sentinel().is_file());
    rig.original_restored();
    let run = Run::default();
    let _cut = observe(|_, from| {
        assert!(from.is_none(), "repeat moved a class again");
        Ok(())
    });
    rig.undo(&run).await.unwrap();
    assert_eq!(run.callbacks.get(), 1);
    rig.clean();
}

#[tokio::test]
async fn stopped_digest_progress_does_not_record_an_undo_decision() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Acknowledged);
    let original = rig.snapshot();
    let run = Run::default();
    let result = rig
        .attempt(&run, &rig.call(), Ok(rig.answer()), &mut |status| {
            assert_eq!(status.done, super::rig::OLD.len() as u64);
            Err(io::Error::other("progress stopped"))
        })
        .await;
    assert_eq!(result, Err(STOPPED));
    assert_eq!(run.callbacks.get(), 0);
    assert_eq!(rig.snapshot(), original);
    rig.undo(&run).await.unwrap();
    assert_eq!(run.callbacks.get(), 1);
}

#[cfg(windows)]
#[tokio::test]
async fn no_class_handles_are_open_at_either_undo_rename() {
    use std::cell::Cell;
    use std::os::windows::fs::OpenOptionsExt;
    use std::rc::Rc;

    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Acknowledged);
    fs::create_dir(rig.live().join("new-chat")).unwrap();
    fs::write(rig.live().join("new-chat/head"), b"new chat").unwrap();
    let probes = Rc::new(Cell::new(0));
    let checked = probes.clone();
    let _cut = observe(move |_, source| {
        if let Some(source) = source {
            let mut paths = vec![source.to_path_buf()];
            while let Some(path) = paths.pop() {
                if path.is_dir() {
                    paths.extend(
                        fs::read_dir(&path)
                            .unwrap()
                            .map(|item| item.unwrap().path()),
                    );
                }
                // A retained directory or file reader conflicts with this open.
                fs::OpenOptions::new()
                    .read(true)
                    .share_mode(0)
                    .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
                    .open(path)
                    .unwrap();
            }
            checked.set(checked.get() + 1);
        }
        Ok(())
    });
    rig.undo(&Run::default()).await.unwrap();
    assert_eq!(probes.get(), 2);
    rig.clean();
}
