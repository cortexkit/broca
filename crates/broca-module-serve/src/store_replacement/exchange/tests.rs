use std::cell::RefCell;
use std::path::Path;

use super::*;

mod floors;
mod gates;
mod rig;

use rig::{Original, Rig, Run, RUN, STOPPED};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Cut {
    BeforeRename(Rename),
    AfterRename(Rename),
    AfterCallback,
    AfterReceipt,
}

type Observe = Box<dyn FnMut(Cut, Option<&Path>) -> CheckResult<()>>;
thread_local! {
    static OBSERVER: RefCell<Option<Observe>> = const { RefCell::new(None) };
}

struct Clear;
impl Drop for Clear {
    fn drop(&mut self) {
        OBSERVER.take();
    }
}

fn observe(observer: impl FnMut(Cut, Option<&Path>) -> CheckResult<()> + 'static) -> Clear {
    assert!(OBSERVER.replace(Some(Box::new(observer))).is_none());
    Clear
}

pub(super) fn at(cut: Cut) -> CheckResult<()> {
    use Rename::*;
    super::super::transaction_tests::at(match cut {
        Cut::BeforeRename(SaveOriginal) => "before saving original",
        Cut::AfterRename(SaveOriginal) => "after saving original",
        Cut::BeforeRename(Install) => "before installing candidate",
        Cut::AfterRename(Install) => "after installing candidate",
        Cut::AfterCallback => "after installed callback",
        Cut::AfterReceipt => "after complete receipt",
    })?;
    OBSERVER.with_borrow_mut(|observer| observer.as_mut().map_or(Ok(()), |call| call(cut, None)))
}

pub(super) fn before_rename(rename: Rename, source: &Path) -> CheckResult<()> {
    super::super::transaction_tests::at(match rename {
        Rename::SaveOriginal => "before saving original",
        Rename::Install => "before installing candidate",
    })?;
    OBSERVER.with_borrow_mut(|observer| {
        observer
            .as_mut()
            .map_or(Ok(()), |call| call(Cut::BeforeRename(rename), Some(source)))
    })
}

#[tokio::test]
async fn every_rename_and_completion_cut_resumes_from_disk() {
    use Cut::*;
    use Rename::*;
    for (original, cut, calls_at_cut, asks_on_resume, calls_on_resume) in [
        (Original::Nonempty, BeforeRename(SaveOriginal), 0, 2, 1),
        (Original::Nonempty, AfterRename(SaveOriginal), 0, 1, 1),
        (Original::Nonempty, BeforeRename(Install), 0, 1, 1),
        (Original::Nonempty, AfterRename(Install), 0, 1, 1),
        (Original::Nonempty, AfterCallback, 1, 1, 1),
        (Original::Nonempty, AfterReceipt, 1, 1, 0),
        (Original::Empty, BeforeRename(SaveOriginal), 0, 2, 1),
        (Original::Empty, AfterRename(SaveOriginal), 0, 1, 1),
        (Original::Empty, BeforeRename(Install), 0, 1, 1),
        (Original::Empty, AfterRename(Install), 0, 1, 1),
        (Original::Absent, BeforeRename(Install), 0, 2, 1),
        (Original::Absent, AfterRename(Install), 0, 1, 1),
        (Original::Absent, AfterReceipt, 1, 1, 0),
    ] {
        let rig = Rig::place(original).await;
        let run = Run::default();
        {
            let _cut = observe(move |at, _| if at == cut { Err(STOPPED) } else { Ok(()) });
            assert_eq!(rig.fresh(&run).await, Err(STOPPED), "{original:?} {cut:?}");
        }
        assert_eq!(run.counts(), (2, calls_at_cut));
        rig.still_pending();
        match cut {
            BeforeRename(SaveOriginal) => rig.unmoved(),
            AfterRename(SaveOriginal) | BeforeRename(Install) if original != Original::Absent => {
                assert!(rig.previous().is_dir());
                assert!(!rig.live().exists());
                assert!(rig.candidate().is_dir());
            }
            BeforeRename(Install) => rig.unmoved(),
            _ => rig.installed(),
        }

        let run = Run::default();
        rig.resume(&run).await.unwrap();
        assert_eq!(run.counts(), (asks_on_resume, calls_on_resume));
        rig.completed();
    }
}

#[tokio::test]
async fn a_missing_previous_or_a_complete_receipt_with_unmoved_classes_is_not_installed() {
    for lose_previous in [true, false] {
        let rig = Rig::place(Original::Empty).await;
        if lose_previous {
            let _cut = observe(|cut, _| {
                if cut == Cut::AfterRename(Rename::Install) {
                    Err(STOPPED)
                } else {
                    Ok(())
                }
            });
            assert_eq!(rig.fresh(&Run::default()).await, Err(STOPPED));
            std::fs::remove_dir(rig.previous()).unwrap();
        } else {
            rig.fresh(&Run::default()).await.unwrap();
            std::fs::rename(rig.live(), rig.candidate()).unwrap();
            std::fs::rename(rig.previous(), rig.live()).unwrap();
        }
        let run = Run::default();
        assert_eq!(rig.resume(&run).await, Err(DAMAGED));
        assert_eq!(run.counts(), (1, 0));
        rig.still_pending();
    }
}

#[cfg(windows)]
#[tokio::test]
async fn no_class_handles_are_open_at_either_rename() {
    use std::cell::Cell;
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt;
    use std::rc::Rc;

    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    let rig = Rig::place(Original::Nonempty).await;
    let probes = Rc::new(Cell::new(0));
    let checked = probes.clone();
    let _cut = observe(move |cut, from| {
        if let (Cut::BeforeRename(_), Some(from)) = (cut, from) {
            let mut paths = vec![from.to_path_buf()];
            while let Some(path) = paths.pop() {
                if path.is_dir() {
                    paths.extend(
                        std::fs::read_dir(&path)
                            .unwrap()
                            .map(|item| item.unwrap().path()),
                    );
                }
                // Open exclusively so a retained reader under the class is visible.
                OpenOptions::new()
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
    rig.fresh(&Run::default()).await.unwrap();
    assert_eq!(probes.get(), 2);
    rig.completed();
}

#[tokio::test]
async fn after_a_restart_the_checked_writer_repeats_install_and_undo_without_duplicate_names() {
    use super::super::evidence::{UndoDisposition, UndoState, TAKEN_BACK_NAME};
    use broca_store::replacement_index;
    let (rig, index) = Rig::place_with_index(Original::Absent).await;
    drop(index);
    let reference = broca_core::agent_session_ref(&Rig::bind());
    let present = || {
        let db = replacement_index::open_read_only(&rig.state, RUN)
            .unwrap()
            .unwrap();
        db.holds_any_ref([reference.as_str()]).unwrap()
    };
    assert!(!present());
    let project = || Run {
        rebuild: true,
        ..Run::default()
    };
    {
        let _stop = observe(|cut, _| {
            if cut == Cut::AfterCallback {
                Err(STOPPED)
            } else {
                Ok(())
            }
        });
        assert_eq!(rig.fresh(&project()).await, Err(STOPPED));
    }
    assert!(present());
    let resumed = project();
    rig.resume(&resumed).await.unwrap();
    assert_eq!(resumed.counts(), (1, 1));
    rig.completed();
    assert!(present());
    {
        let mut receipt = rig.receipt();
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let undo = evidence.undo(&rig.undo).unwrap();
        receipt.undo_state = UndoState::Undoing(UndoDisposition::TakeBack);
        undo.write_receipt(&receipt).unwrap();
        std::fs::rename(rig.live(), rig.undo.join(TAKEN_BACK_NAME)).unwrap();
    }
    for _ in 0..2 {
        let receipt = rig.receipt();
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let mut progress = 0;
        reconcile(
            &evidence,
            &receipt,
            ProjectionDirection::Reverted,
            project_chats,
            &mut |n| {
                progress += n;
                Ok(())
            },
        )
        .await
        .unwrap();
        assert!(progress > 0);
        assert!(!present());
        assert!(rig
            .undo
            .join(TAKEN_BACK_NAME)
            .join("heads")
            .join(&rig.addr.0)
            .join("head")
            .is_file());
    }
}
