use super::*;

use broca_protocol::caller::RunFinishReason;
use broca_records::floor::HARNESS_FREEZE_FEATURE;
use broca_session_store::codec::hex;
use broca_session_store::record::{
    HarnessFrozen, ImportReceipt, Placement, Record, Retention, RetentionEvent, RunEnd,
};
use broca_session_store::session::restore::{restore, Restored};
use broca_session_store::session::SessionError;
use broca_session_store::synthetic::{self, Shape};

use crate::store_open::triple;

fn backend(rig: &Rig) -> LocalBackend {
    LocalBackend::for_state_root(&rig.class, &rig.root)
}

async fn load(rig: &Rig, addr: &SessionAddr, bind: &BindIdentity) -> Session<LocalBackend> {
    Session::load(backend(rig), addr.clone(), &triple(bind), &plain())
        .await
        .unwrap()
}

fn log_path(rig: &Rig, addr: &SessionAddr, log: Id128) -> PathBuf {
    rig.class.join("logs").join(&addr.0).join(hex(&log.0))
}

pub(super) fn copy(rig: &Rig) -> Rig {
    let copy = Rig::new();
    for (path, entry) in snapshot(&rig.root) {
        let target = copy.root.join(path.strip_prefix(&rig.root).unwrap());
        match entry {
            Entry::Directory => fs::create_dir_all(target).unwrap(),
            Entry::File(bytes) => fs::write(target, bytes).unwrap(),
            Entry::Link(_) => panic!("the fixture has no links"),
        }
    }
    copy
}

async fn assert_refused_without_chat_writes(rig: &Rig, addr: &SessionAddr) {
    let before = snapshot(&rig.root);
    let (result, events) = rig.run(std::slice::from_ref(addr), plain()).await;
    assert_eq!(result, Err(PrepareError::UnrestorableChat));
    assert_eq!(events, [Progress::HeadChecked { addr: addr.clone() }]);
    rig.assert_only_marker_used(before);
}

async fn missing_log_with_complete_older_version(frozen: bool) {
    let rig = Rig::new();
    let bind = bind(&rig, "missing-log");
    let addr = rig.create(&bind, &plain()).await;
    let mut session = load(&rig, &addr, &bind).await;
    synthetic::write(&mut session, &Shape::production(4))
        .await
        .unwrap();
    let old_log = session.open_log().0;
    let current_log = session.seal(None, 5).await.unwrap().change;
    assert_ne!(old_log, current_log);
    if frozen {
        session
            .append(
                &[Record::HarnessFrozen(HarnessFrozen {
                    move_id: "old-move".into(),
                    request_key: "freeze-1".into(),
                })],
                true,
            )
            .await
            .unwrap();
    }
    assert_eq!(
        session
            .head()
            .features
            .iter()
            .any(|f| f == HARNESS_FREEZE_FEATURE),
        frozen
    );
    session.close().await.unwrap();
    fs::remove_file(log_path(&rig, &addr, current_log)).unwrap();

    let control = copy(&rig);
    let restored = restore(&backend(&control), &addr, &plain(), 7)
        .await
        .unwrap();
    assert!(
        matches!(restored, Restored::Repaired { from, to, cut: None, .. } if to < from),
        "{restored:?}"
    );
    assert_refused_without_chat_writes(&rig, &addr).await;
}

#[tokio::test]
async fn missing_original_log_refuses_before_rollback_without_freeze_feature() {
    missing_log_with_complete_older_version(false).await;
}

#[tokio::test]
async fn missing_original_log_refuses_before_rollback_with_freeze_feature() {
    missing_log_with_complete_older_version(true).await;
}

fn retention(event: RetentionEvent) -> Record {
    Record::Retention(Retention {
        event,
        at_ms: 6,
        policy: None,
    })
}

#[tokio::test]
async fn released_chat_gets_no_boundary() {
    let rig = Rig::new();
    let bind = bind(&rig, "released");
    let addr = rig.create(&bind, &plain()).await;
    let mut session = load(&rig, &addr, &bind).await;
    session
        .append(&[retention(RetentionEvent::Released)], true)
        .await
        .unwrap();
    session.close().await.unwrap();

    let view = Session::view(backend(&rig), addr.clone(), &triple(&bind), &plain())
        .await
        .unwrap();
    assert_eq!(view.operations.released_at_ms, Some(6));
    drop(view);
    assert_refused_without_chat_writes(&rig, &addr).await;
}

#[tokio::test]
async fn incomplete_batch_below_durable_bound_refuses_the_original_view() {
    let rig = Rig::new();
    let bind = bind(&rig, "durable-batch");
    let addr = rig.create(&bind, &plain()).await;
    let mut session = load(&rig, &addr, &bind).await;
    let (log, start) = session.open_log();
    synthetic::write(&mut session, &Shape::production(4))
        .await
        .unwrap();
    session.close().await.unwrap();
    let path = log_path(&rig, &addr, log);
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    let durable = file.metadata().unwrap().len();
    assert!(start + 1 < durable);
    // A published durability claim survives the incomplete batch in this copy.
    rig.change_head(&addr, &plain(), |head, _| {
        head.open_log.as_mut().unwrap().synced_len = durable;
    });
    file.set_len(start + 1).unwrap();
    drop(file);

    let result = Session::view(backend(&rig), addr.clone(), &triple(&bind), &plain()).await;
    assert!(
        matches!(result, Err(SessionError::Corrupt { at, durable_bound })
        if at == start && durable_bound == durable),
        "{:?}",
        result.err()
    );
    assert_refused_without_chat_writes(&rig, &addr).await;
}

async fn unfinished_import(rig: &Rig, bind: &BindIdentity) -> SessionAddr {
    let addr = SessionAddr(broca_core::session_addr(bind));
    let mut session = Session::create_at_ordinal(
        backend(rig),
        addr.clone(),
        triple(bind),
        &plain(),
        false,
        8,
        0,
    )
    .await
    .unwrap();
    write_import(&mut session, false).await;
    session.close().await.unwrap();
    addr
}

pub(super) async fn write_import(
    session: &mut Session<LocalBackend>,
    complete: bool,
) -> (Id128, u64) {
    let first = session.first_ordinal();
    let mut runs = synthetic::Runs::new(&Shape::production(4), first - 1);
    let mut records: Vec<_> = runs.start("import").into_iter().flatten().collect();
    let [Record::RunStart(start), Record::Input(input), Record::EntryFacts(facts)] =
        records.as_mut_slice()
    else {
        panic!("expected a run start and its input");
    };
    start.seeded = Some(true);
    start.compaction_plan_version = Some(5);
    input.placement = Placement::Imported;
    input.submission_id = None;
    let id = "foreign-message".to_owned();
    let facts = Arc::make_mut(facts);
    facts.run_id = None;
    facts.mid.clone_from(&id);
    records.push(Record::RunEnd(RunEnd {
        run_id: "import".into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    }));
    let receipt = ImportReceipt {
        import_id: "archive-import".into(),
        digest: "backup-digest".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: 1,
        dropped_system_messages: 0,
        sealed_move: None,
        move_id: None,
    };
    let prepared = session
        .prepare_import(&records, Vec::new(), vec![(id, first)], &receipt, None)
        .await
        .unwrap();
    // Stop between batches: the seeded run and its first message reached disk; its end didn't.
    session
        .append_import_batch(&prepared, &prepared.records[..3])
        .await
        .unwrap();
    let partial = session.open_log();
    if complete {
        session
            .append_import_batch(&prepared, &prepared.records[3..])
            .await
            .unwrap();
    }
    partial
}

#[tokio::test]
async fn unfinished_archive_import_refuses_before_repair_even_with_missing_objects() {
    for missing in [None, Some("-import-receipt"), Some("-imported-ids")] {
        let rig = Rig::new();
        let bind = bind(&rig, "unfinished-import");
        let addr = unfinished_import(&rig, &bind).await;
        if let Some(suffix) = missing {
            let path = snapshot(&rig.class.join("objects").join(&addr.0))
                .into_keys()
                .find(|path| path.to_str().unwrap().ends_with(suffix))
                .expect("the import stored this object");
            fs::remove_file(path).unwrap();
        }
        let view = Session::view(backend(&rig), addr.clone(), &triple(&bind), &plain())
            .await
            .unwrap();
        assert!(view.head().start.is_some());
        let run = view.operations.run.as_ref().unwrap();
        assert!(run.seeded && run.finished.is_none());
        drop(view);

        if missing.is_some() {
            let control = copy(&rig);
            let restored = restore(&backend(&control), &addr, &plain(), 7)
                .await
                .unwrap();
            assert!(
                matches!(restored, Restored::Repaired { cut: Some(_), .. }),
                "{restored:?}"
            );
        }
        assert_refused_without_chat_writes(&rig, &addr).await;
    }
}

#[tokio::test]
async fn rollback_to_an_unfinished_archive_import_refuses_settlement() {
    let rig = Rig::new();
    let bind = bind(&rig, "import-rollback");
    let addr = SessionAddr(broca_core::session_addr(&bind));
    let mut writer = Session::create_at_ordinal(
        backend(&rig),
        addr.clone(),
        triple(&bind),
        &plain(),
        false,
        8,
        0,
    )
    .await
    .unwrap();
    let (older_log, prefix) = write_import(&mut writer, true).await;
    let old_incarnation = writer.head().incarnation;
    let sealed = writer.seal_import_end(5).await.unwrap();
    writer.close().await.unwrap();
    // The current view holds the completed import. The earlier log was copied while that
    // import was in progress, and a missing sealed segment now forces the rollback.
    fs::File::options()
        .write(true)
        .open(log_path(&rig, &addr, older_log))
        .unwrap()
        .set_len(prefix)
        .unwrap();
    fs::remove_file(
        rig.class
            .join("objects")
            .join(&addr.0)
            .join(hex(&sealed.change.0))
            .join("l"),
    )
    .unwrap();
    let before = Session::view(backend(&rig), addr.clone(), &triple(&bind), &plain())
        .await
        .unwrap();
    assert!(before
        .operations
        .run
        .as_ref()
        .is_none_or(|run| run.finished.is_some()));
    drop(before);

    let (result, events) = rig.run(std::slice::from_ref(&addr), plain()).await;
    assert_eq!(result, Err(PrepareError::UnrestorableChat));
    assert_eq!(events, [Progress::HeadChecked { addr: addr.clone() }]);
    let after = Session::view(backend(&rig), addr, &triple(&bind), &plain())
        .await
        .unwrap();
    assert_ne!(after.head().incarnation, old_incarnation);
    assert!(after
        .operations
        .run
        .as_ref()
        .is_some_and(|run| run.seeded && run.finished.is_none()));
    assert!(!after
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .any(|(_, record)| matches!(record, Record::RestoreBoundary(_))));
}

#[cfg(all(unix, feature = "test-clock"))]
#[tokio::test]
async fn first_view_io_stops_preparation_even_if_the_next_view_can_succeed() {
    use broca_session_store::backend::after_next_head_read_for_test;

    let rig = Rig::new();
    let bind = bind(&rig, "transient-io");
    let addr = rig.create(&bind, &plain()).await;
    let log_dir = rig.class.join("logs").join(&addr.0);
    let saved = rig.root.join("saved-logs");
    let before = snapshot(&rig.root);

    let result = prepare(
        &rig.root,
        std::slice::from_ref(&addr),
        Arc::new(plain()),
        7,
        |_| {
            let (log_dir, saved) = (log_dir.clone(), saved.clone());
            after_next_head_read_for_test(move || {
                // Opening a log through this non-directory gives a typed I/O error, not NoSuchLog.
                fs::rename(&log_dir, &saved).unwrap();
                fs::write(&log_dir, b"not a directory").unwrap();
                after_next_head_read_for_test(move || {
                    fs::remove_file(&log_dir).unwrap();
                    fs::rename(saved, log_dir).unwrap();
                });
            });
            Ok::<_, Infallible>(())
        },
    )
    .await;
    assert!(
        saved.is_dir(),
        "preparation attempted another head read after the failed view"
    );
    Session::view(backend(&rig), addr, &triple(&bind), &plain())
        .await
        .unwrap();
    assert_eq!(result, Err(PrepareError::Io(io::ErrorKind::NotADirectory)));
    rig.assert_only_marker_used(before);
}
