use std::fs;
use std::io::Write;

use broca_protocol::BindIdentity;

use super::super::super::evidence::{ExchangeIntent, JOURNAL_NAME, PRIVATE_PREFIX};
use super::rig::CALLBACK_WORK;
use super::*;

const UNKNOWN: CheckError = CheckError::Refused(codes::RUN_UNKNOWN);
const COLLISION: CheckError = CheckError::Refused(super::super::super::ADDRESS_IN_USE);

#[tokio::test]
async fn last_gate_stops_or_installs_on_both_fresh_and_unmoved_resume() {
    for fresh in [true, false] {
        for error in [None, Some(UNKNOWN), Some(STOPPED)] {
            let rig = Rig::place(Original::Nonempty).await;
            if !fresh {
                cut_before_old_rename(&rig).await;
                fs::remove_dir_all(&rig.backup).unwrap();
            }
            let run = Run {
                last_gate: error,
                ..Run::default()
            };
            let result = rig
                .attempt(&run, fresh, |amount| {
                    if run.counts().0 == 2 {
                        assert_eq!(
                            amount, CALLBACK_WORK,
                            "only the projection reports work after the final answer"
                        );
                    }
                    Ok(())
                })
                .await;
            assert_eq!(result, error.map_or(Ok(()), Err));
            assert_eq!(run.counts(), (2, usize::from(error.is_none())));
            if error.is_some() {
                rig.unmoved();
            } else {
                rig.completed();
            }
        }
    }
}

#[tokio::test]
async fn newly_reserved_index_name_blocks_the_last_gate_on_fresh_and_resume() {
    for fresh in [true, false] {
        let (rig, index) = Rig::place_with_index(Original::Nonempty).await;
        if !fresh {
            cut_before_old_rename(&rig).await;
        }
        let path = rig
            .state
            .join(format!("{PRIVATE_PREFIX}{RUN}"))
            .join(JOURNAL_NAME);
        let bind = BindIdentity::new("/another-fixture-project", "broca", &Rig::bind().session);
        let mut reserved = false;
        let run = Run::default();
        let result = rig
            .attempt(&run, fresh, |_| {
                if !reserved && exchange_intent(&path).is_some() {
                    index
                        .resolve_session_address(&bind, Some(&bind.project_root), None)
                        .unwrap();
                    reserved = true;
                }
                Ok(())
            })
            .await;
        assert!(reserved);
        assert_eq!(result, Err(COLLISION));
        assert_eq!(run.counts(), (1, 0));
        rig.unmoved();
        drop(index);
    }
}

#[tokio::test]
async fn a_busy_index_at_the_last_gate_does_not_finish() {
    let (rig, index) = Rig::place_with_index(Original::Empty).await;
    drop(index);
    let busy = rusqlite::Connection::open(rig.state.join("run-index.db")).unwrap();
    let mode: String = busy
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
    cut_before_old_rename(&rig).await;
    busy.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let run = Run::default();
    assert_eq!(rig.resume(&run).await, Err(STOPPED));
    assert_eq!(run.counts(), (1, 0));
    rig.unmoved();
    busy.execute_batch("ROLLBACK").unwrap();
    drop(busy);
    rig.resume(&Run::default()).await.unwrap();
    rig.completed();
}

#[tokio::test]
async fn a_class_changed_after_intent_is_never_renamed() {
    for fresh in [true, false] {
        for old in [true, false] {
            let rig = Rig::place(Original::Nonempty).await;
            let journal_path = rig
                .state
                .join(format!("{PRIVATE_PREFIX}{RUN}"))
                .join(JOURNAL_NAME);
            let mut changed = false;
            let mut change = || {
                let intent = exchange_intent(&journal_path).unwrap();
                let root = if old {
                    rig.live()
                } else {
                    journal_path.parent().unwrap().join(intent.candidate)
                };
                // Append rather than replace: the comparison may already have read the first
                // chunk of this file, but the next read must see the newly appended bytes.
                let file = if old {
                    root.join("existing")
                } else {
                    root.join("heads").join(&rig.addr.0).join("head")
                };
                fs::OpenOptions::new()
                    .append(true)
                    .open(file)
                    .unwrap()
                    .write_all(b"changed")
                    .unwrap();
                changed = true;
            };
            if !fresh {
                cut_before_old_rename(&rig).await;
                change();
            }
            let run = Run::default();
            let mut tried_to_change = false;
            let result = rig
                .attempt(&run, fresh, |_| {
                    if fresh && !tried_to_change && exchange_intent(&journal_path).is_some() {
                        change();
                        tried_to_change = true;
                    }
                    Ok(())
                })
                .await;
            assert!(changed);
            assert_eq!(result, Err(DAMAGED), "fresh={fresh} old={old}");
            assert_eq!(run.counts(), (1, 0));
            assert!(rig.live().is_dir());
            assert!(rig.candidate().is_dir());
            assert!(!rig.previous().exists());
            rig.still_pending();
        }
    }
}

#[tokio::test]
async fn neither_forward_rename_may_cross_an_absent_or_foreign_sentinel() {
    for rename in [Rename::SaveOriginal, Rename::Install] {
        for foreign in [false, true] {
            let rig = Rig::place(Original::Nonempty).await;
            let sentinel = rig.sentinel();
            let _cut = observe(move |cut, _| {
                if cut == Cut::BeforeRename(rename) {
                    if foreign {
                        fs::write(&sentinel, b"unrelated state format").unwrap();
                    } else {
                        fs::remove_file(&sentinel).unwrap();
                    }
                }
                Ok(())
            });
            let run = Run::default();
            assert_eq!(rig.fresh(&run).await, Err(DAMAGED));
            assert_eq!(run.counts(), (2, 0));
            assert_eq!(rig.live().is_dir(), rename == Rename::SaveOriginal);
            assert_eq!(rig.previous().is_dir(), rename == Rename::Install);
            assert!(rig.candidate().is_dir());
            assert_eq!(
                fs::read(rig.sentinel()).ok().as_deref(),
                foreign.then_some(b"unrelated state format".as_slice())
            );
            rig.still_pending();
        }
    }
}

#[tokio::test]
async fn projection_or_its_progress_can_fail_after_install_without_completing() {
    for callback_error in [true, false] {
        let rig = Rig::place(Original::Absent).await;
        let run = Run {
            callback_error,
            ..Run::default()
        };
        let mut progress = false;
        let result = rig
            .attempt(&run, true, |amount| {
                if amount == CALLBACK_WORK {
                    progress = true;
                    return Err(STOPPED);
                }
                Ok(())
            })
            .await;
        assert_eq!(progress, !callback_error);
        assert_eq!(result, Err(STOPPED));
        assert_eq!(run.counts(), (2, 1));
        assert!(matches!(
            rig.receipt().exchange,
            ExchangeState::Exchanging(_)
        ));
        rig.installed();
        rig.still_pending();
        rig.resume(&Run::default()).await.unwrap();
        rig.completed();
    }
}

fn exchange_intent(path: &Path) -> Option<ExchangeIntent> {
    #[derive(serde::Deserialize)]
    struct Record {
        data: Journal,
    }
    let record = serde_json::from_slice::<Record>(&fs::read(path).unwrap()).unwrap();
    match record.data.phase {
        JournalPhase::Exchanging(intent) => Some(intent),
        _ => None,
    }
}

pub(super) async fn cut_before_old_rename(rig: &Rig) {
    let _cut = observe(|cut, _| {
        if cut == Cut::BeforeRename(Rename::SaveOriginal) {
            Err(STOPPED)
        } else {
            Ok(())
        }
    });
    assert_eq!(rig.fresh(&Run::default()).await, Err(STOPPED));
    rig.unmoved();
}
