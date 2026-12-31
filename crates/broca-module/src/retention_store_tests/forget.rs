use super::super::forget::ADDRESSES_PER_PASS;
use super::*;
use broca_core::SessionRefIndex;
use broca_session_store::expired::{self, Marker};
use broca_session_store::keys::Cipher;
use broca_store::{SessionAddressResolver, SessionInventory, SqliteStore};
use tokio_util::sync::CancellationToken;

const DAY: u64 = 24 * 60 * 60 * 1000;
const NOW: u64 = 1_800_000_000_000;

struct Indexed {
    store: SqliteStore,
    index: SessionInventory,
    rig: Rig,
}

impl Indexed {
    async fn new(name: &str) -> Self {
        let rig = Rig::new(name, Duration::from_secs(30)).await;
        let db = rig.root.join("run-index.db");
        let store = SqliteStore::open(&db).unwrap();
        let index = SessionInventory::open(db).unwrap();
        // Move the test clock as an operator test does, so the clock-jump safeguard doesn't
        // mistake the two simulated dates for a large wall clock correction.
        std::fs::write(rig.root.join("test-clock"), format!("{{\"now_ms\":{NOW}}}")).unwrap();
        rig.service.clock.refresh().unwrap();
        Self { rig, store, index }
    }

    fn marker(&self, key: &BindIdentity, at: u64, release: bool) -> PathBuf {
        self.marker_of(&broca_session_store::keys::random_id(), key, at, release)
    }

    fn marker_of(
        &self,
        id: &broca_session_store::codec::Id128,
        key: &BindIdentity,
        at: u64,
        release: bool,
    ) -> PathBuf {
        expired::write(
            &self.rig.ephemeral(),
            &addr(key),
            id,
            Marker {
                format: 1,
                triple: triple(key),
                expired_at_ms: at,
                seq: 0,
                next_tag: 42,
                next_notice_seq: 42,
                runs: vec!["r1".into()],
                history_version: Some(42),
                policy_deleted: release.then_some(true),
                deleted_at_ms: Some(at),
            },
            Cipher::None,
            self.rig.runtime.deployment(),
        )
        .unwrap();
        self.marker_folder(key)
            .join(broca_session_store::codec::hex(&id.0))
    }

    fn marker_folder(&self, key: &BindIdentity) -> PathBuf {
        self.rig.ephemeral().join("expired").join(addr(key).0)
    }

    fn seed_index(&self, key: &BindIdentity) {
        self.store.record_session(&addr(key).0, key).unwrap();
    }

    fn named(&self, key: &BindIdentity) -> bool {
        self.index.identity_at(&addr(key).0).unwrap().is_some()
    }

    fn db(&self) -> rusqlite::Connection {
        broca_store::open_sqlite_writer(
            &self.rig.root.join("run-index.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        )
        .unwrap()
    }

    async fn pass(&self, now: u64) {
        self.rig
            .service
            .forget_expired(&self.rig.runtime, now, &CancellationToken::new(), || false)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn timed_expiry_keeps_its_name_at_day_29_and_forgets_it_at_day_31() {
    use crate::serve::{ServeError, ServeHandler, SessionReadRequest};
    let test = Indexed::new("forget-grace").await;
    let key = test.rig.key("old chat");
    test.seed_index(&key);
    test.marker(&key, NOW - 29 * DAY, false);
    test.marker(&key, NOW - 31 * DAY, false);
    let reused_before_grace = test.rig.key("reused before grace");
    test.marker(&reused_before_grace, NOW - 29 * DAY, false);
    test.pass(NOW).await;
    assert!(test.named(&key));
    let read = || {
        test.rig
            .registry
            .read(SessionReadRequest::new(key.clone(), None, None))
    };
    assert!(matches!(read().await, Err(ServeError::Expired { .. })));
    assert!(matches!(
        test.rig.registry.head(&key).await,
        Err(ServeError::Expired { .. })
    ));
    test.rig.open_for_retained_send(&reused_before_grace).await;
    assert_eq!(
        test.rig
            .runtime
            .current_view(&reused_before_grace)
            .await
            .unwrap()
            .unwrap()
            .head()
            .history_version,
        43
    );
    // At the end of the name range the pass resets the cursor without holding any names.
    test.pass(NOW).await;
    test.pass(NOW + 2 * DAY).await;
    assert!(!test.named(&key));
    assert!(!test.marker_folder(&key).exists());
    let never_existed = test.rig.key("never existed");
    let unwritten = test
        .rig
        .registry
        .read(SessionReadRequest::new(never_existed.clone(), None, None))
        .await
        .unwrap();
    assert_eq!(unwritten.incarnation, "unwritten");
    assert_eq!(
        serde_json::to_value(read().await.unwrap()).unwrap(),
        serde_json::to_value(unwritten).unwrap()
    );
    let head = test.rig.registry.head(&key).await.unwrap();
    let never = test.rig.registry.head(&never_existed).await.unwrap();
    assert_eq!(
        serde_json::to_value(head).unwrap(),
        serde_json::to_value(never).unwrap()
    );
    test.rig.open_for_retained_send(&key).await;
    assert_eq!(
        test.rig
            .runtime
            .current_view(&key)
            .await
            .unwrap()
            .unwrap()
            .head()
            .history_version,
        0
    );
    assert!(test.rig.registry.stop_and_seal().await);
}

/// The runner contract has the head and the reads of a released session refuse `unknown_session`
/// once it's deleted. Answering like a name that was never used would tell a reader that comes
/// late, or that asks twice, that nothing had been there.
#[tokio::test]
async fn a_released_chat_answers_that_it_is_gone_for_30_days() {
    use crate::serve::{ServeError, ServeHandler, SessionReadRequest};
    let test = Indexed::new("forget-released").await;
    let key = test.rig.key("released chat");
    test.seed_index(&key);
    test.marker(&key, NOW, true);
    for day in [0, 29] {
        test.pass(NOW + day * DAY).await;
        test.pass(NOW + day * DAY).await;
        assert!(test.named(&key), "day {day}");
        let read = test
            .rig
            .registry
            .read(SessionReadRequest::new(key.clone(), None, None))
            .await;
        assert!(matches!(read, Err(ServeError::UnknownSession)), "day {day}");
        let head = test.rig.registry.head(&key).await;
        assert!(matches!(head, Err(ServeError::UnknownSession)), "day {day}");
    }
    test.pass(NOW + 31 * DAY).await;
    test.pass(NOW + 31 * DAY).await;
    assert!(!test.named(&key));
    assert!(!test.marker_folder(&key).exists());
}

#[tokio::test]
async fn forgetting_waits_until_it_can_check_the_index_outboxes() {
    let test = Indexed::new("forget-missing-index").await;
    let key = test.rig.key("unavailable index");
    test.seed_index(&key);
    let marker = test.marker(&key, NOW - 31 * DAY, false);
    let Indexed { rig, store, index } = test;
    drop((store, index));
    let path = rig.root.join("run-index.db");
    let parked = path.with_extension("parked");
    std::fs::rename(&path, &parked).unwrap();
    rig.service
        .forget_expired(&rig.runtime, NOW, &CancellationToken::new(), || false)
        .await
        .unwrap();
    assert!(marker.exists());
    std::fs::rename(parked, &path).unwrap();
    rig.service
        .forget_expired(&rig.runtime, NOW, &CancellationToken::new(), || false)
        .await
        .unwrap();
    let index = SessionInventory::open(path).unwrap();
    assert!(!marker.exists());
    assert!(index.identity_at(&addr(&key).0).unwrap().is_none());
}

#[tokio::test]
async fn forgetting_keeps_marker_files_when_an_index_delete_is_refused_or_fails() {
    let test = Indexed::new("forget-index-refusal").await;
    let key = test.rig.key("old chat");
    test.seed_index(&key);
    let path = test.marker(&key, NOW - 31 * DAY, false);
    let witness = std::fs::read(&path).unwrap();
    let conn = test.db();
    conn.execute(
        "INSERT INTO bus_event_outbox(event_key,run_id,seq,subject,epoch,session,body,at_ms)
         VALUES ('event','r1',1,'subject','epoch',?1,X'7B7D',0)",
        [serde_json::to_string(&key).unwrap()],
    )
    .unwrap();
    test.pass(NOW).await;
    assert!(test.named(&key));
    assert_eq!(
        std::fs::read(&path).unwrap(),
        witness,
        "a pending event keeps the marker"
    );

    conn.execute_batch(
        "UPDATE bus_event_outbox SET published_ms=1;
        CREATE TRIGGER reject_forget BEFORE DELETE ON agent_data_session_ref
        BEGIN SELECT RAISE(FAIL, 'test write failure'); END;",
    )
    .unwrap();
    test.pass(NOW).await; // Wrap the cursor to retry the same address.
    test.pass(NOW).await;
    assert!(test.named(&key));
    assert_eq!(
        std::fs::read(&path).unwrap(),
        witness,
        "a failed delete keeps the marker"
    );

    conn.execute_batch("DROP TRIGGER reject_forget").unwrap();
    test.pass(NOW).await;
    test.pass(NOW).await;
    assert!(!test.named(&key));
    assert!(!path.exists());
}

#[tokio::test]
async fn forgetting_refuses_to_delete_an_address_whose_inventory_names_another_session() {
    let test = Indexed::new("forget-conflicting-name").await;
    let key = test.rig.key("old chat");
    let other = test.rig.key("different chat");
    let address = addr(&key).0;
    test.seed_index(&key);
    let path = test.marker(&key, NOW - 31 * DAY, false);
    let witness = std::fs::read(&path).unwrap();
    let conn = test.db();
    conn.execute(
        "UPDATE agent_data_session_ref SET session=?1 WHERE address=?2",
        [&other.session, &address],
    )
    .unwrap();
    assert!(matches!(
        test.index.forget_address(&address, &key, None),
        Err(broca_store::StoreError::InconsistentSnapshot(_))
    ));
    test.pass(NOW).await;
    assert_eq!(test.index.identity_at(&address).unwrap(), Some(other));
    for table in ["agent_data_session_ref", "agent_data_session_ref_v2"] {
        let rows: i64 = conn
            .query_row(
                &format!("SELECT count(*) FROM {table} WHERE address=?1"),
                [&address],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rows, 1, "{table}");
    }
    assert_eq!(std::fs::read(path).unwrap(), witness);
}

#[tokio::test]
async fn forgetting_defers_a_marker_written_after_selecting_the_batch_floor() {
    let test = Indexed::new("forget-marker-ahead-of-floor").await;
    let mut keys = [
        test.rig.key("first candidate"),
        test.rig.key("second candidate"),
    ];
    keys.sort_by_key(|key| addr(key).0);
    let [first, second] = keys;
    test.seed_index(&first);
    test.seed_index(&second);
    let address = addr(&second).0;
    let conn = test.db();
    let aliases = || {
        conn.query_row(
            "SELECT count(*) FROM agent_data_session_ref_v2 WHERE address=?1",
            [&address],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    let before = aliases();
    assert!(before > 0);
    test.marker(&first, NOW - 31 * DAY, false);
    let old_marker = test.marker(&second, NOW - 31 * DAY, false);
    let old_bytes = std::fs::read(&old_marker).unwrap();
    let new_witness = std::cell::OnceCell::new();
    test.rig
        .service
        .forget_expired(&test.rig.runtime, NOW, &CancellationToken::new(), || {
            // The pass has published its counter and given back the first lease. The second
            // address can now be deleted again, with a sequence above that counter.
            let _lease = test.rig.service.lease(&second).unwrap();
            let path = test.marker(&second, NOW, true);
            let bytes = std::fs::read(&path).unwrap();
            new_witness.set((path, bytes)).unwrap();
            false
        })
        .await
        .unwrap();
    assert!(!test.named(&first));
    assert_eq!(
        test.index.identity_at(&address).unwrap(),
        Some(second.clone())
    );
    assert_eq!(aliases(), before);
    let (path, bytes) = new_witness.into_inner().unwrap();
    assert_eq!(std::fs::read(&old_marker).unwrap(), old_bytes);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    let sequence = test
        .rig
        .runtime
        .expiry_markers(&second)
        .unwrap()
        .iter()
        .map(|marker| marker.seq)
        .max()
        .unwrap();
    let root = test.rig.ephemeral();
    assert!(expired::forgotten(&root).unwrap().unwrap() < sequence);
    test.pass(NOW + 31 * DAY).await;
    test.pass(NOW + 31 * DAY).await;
    assert!(!test.named(&second));
    assert_eq!(aliases(), 0);
    assert!(!test.marker_folder(&second).exists());
    assert!(expired::forgotten(&root).unwrap().unwrap() >= sequence);
}

#[tokio::test]
async fn forgetting_keeps_a_marker_whose_sequence_cannot_be_read() {
    let test = Indexed::new("forget-file-time").await;
    let key = test.rig.key("damaged marker");
    test.seed_index(&key);
    let marker = test.marker(&key, NOW - 31 * DAY, false);
    std::fs::write(&marker, b"unreadable marker").unwrap();
    test.pass(NOW + 100_000 * DAY).await;
    test.pass(NOW + 100_000 * DAY).await;
    assert!(test.named(&key));
    assert!(test.marker_folder(&key).exists());
    assert_eq!(
        broca_session_store::expired::forgotten(&test.rig.ephemeral()).unwrap(),
        None
    );
}

#[tokio::test]
async fn only_a_periodic_full_pass_forgets_and_markerless_reservations_stay() {
    let test = Indexed::new("forget-periodic").await;
    let expired = test.rig.key("past chat");
    let reserved = test.rig.key("only bound");
    test.seed_index(&expired);
    test.seed_index(&reserved);
    test.marker(&expired, NOW - 31 * DAY, false);
    test.rig
        .service
        .sweep_due_store(&test.rig.runtime, NOW)
        .await;
    test.rig
        .service
        .sweep_store(&test.rig.runtime, NOW, true)
        .await;
    assert!(test.named(&expired));
    assert!(test.marker_folder(&expired).exists());
    test.rig.registry.sweep_once(NOW).await.unwrap();
    broca_test_support::wait_until("the marker pass retires the old name", || async {
        (!test.marker_folder(&expired).exists())
            .then_some(())
            .ok_or_else(|| "marker still exists".to_owned())
    })
    .await;
    assert!(!test.named(&expired));
    assert!(test.named(&reserved));
}

#[tokio::test]
async fn forgetting_advances_past_a_full_window_of_kept_markers() {
    let test = Indexed::new("forget-cursor-past-kept-markers").await;
    let mut keys: Vec<_> = (0..ADDRESSES_PER_PASS + 2)
        .map(|n| test.rig.key(&format!("chat {n}")))
        .collect();
    keys.sort_by_cached_key(|key| addr(key).0);
    let due = keys.pop().unwrap();
    test.seed_index(&due);
    let due_marker = test.marker(&due, NOW - 31 * DAY, false);
    let kept: Vec<_> = keys
        .iter()
        .map(|key| test.marker(key, NOW - DAY, false))
        .collect();

    test.pass(NOW).await;
    assert!(test.named(&due));
    assert!(
        due_marker.is_file(),
        "the due address is outside the first window"
    );

    test.pass(NOW).await;
    assert!(!test.named(&due));
    assert!(
        !due_marker.exists(),
        "a window with no removals must still advance"
    );
    assert!(
        kept.iter().all(|marker| marker.is_file()),
        "the younger markers remain in their grace period"
    );
}

#[tokio::test(start_paused = true)]
async fn stopping_during_the_forgetting_pause_leaves_the_next_address_untouched() {
    let test = Indexed::new("forget-stop-during-pause").await;
    let mut keys = [
        test.rig.key("first candidate"),
        test.rig.key("second candidate"),
    ];
    keys.sort_by_key(|key| addr(key).0);
    for key in &keys {
        test.seed_index(key);
        test.marker(key, NOW - 31 * DAY, false);
    }
    let stop = CancellationToken::new();
    let mut pass =
        std::pin::pin!(test
            .rig
            .service
            .forget_expired(&test.rig.runtime, NOW, &stop, || true));
    assert!(futures::poll!(pass.as_mut()).is_pending());
    assert!(!test.named(&keys[0]));
    assert!(test.named(&keys[1]));
    let paused_at = tokio::time::Instant::now();
    stop.cancel();
    assert!(matches!(
        futures::poll!(pass),
        std::task::Poll::Ready(Ok(()))
    ));
    assert_eq!(tokio::time::Instant::now(), paused_at);
    assert!(test.named(&keys[1]));
    assert!(test.marker_folder(&keys[1]).exists());
}

#[tokio::test]
async fn each_remaining_file_holds_the_name_even_when_it_is_unreadable() {
    let test = Indexed::new("forget-files-hold").await;
    let root = test.rig.ephemeral();
    let paths = [
        ("head", root.join("heads"), "head"),
        ("deleting", root.join("heads"), "head.deleting"),
        ("old-head", root.join("heads"), "v/1"),
        ("log", root.join("logs"), ""),
        ("objects", root.join("objects"), ""),
        (
            "move",
            test.rig.root.join("session-store-moves/fences"),
            ".moving",
        ),
        (
            "tombstone",
            test.rig.root.join("session-store-moves/fences"),
            ".moved",
        ),
        (
            "sealed-part",
            test.rig.root.join("session-store-moves/fences"),
            ".left",
        ),
        (
            "held-part",
            test.rig.root.join("session-store-moves/part-holds"),
            ".json",
        ),
        (
            "archive",
            test.rig.root.join("session-store-moves/fences"),
            ".moved",
        ),
    ];
    let mut keys = Vec::new();
    for (name, dir, file) in paths {
        let key = test.rig.key(name);
        test.seed_index(&key);
        test.marker(&key, NOW - 31 * DAY, false);
        let path = if file.is_empty() {
            let path = dir.join(addr(&key).0);
            std::fs::create_dir_all(&path).unwrap();
            keys.push((key, path));
            continue;
        } else if file.starts_with('.') {
            dir.join(format!("{}{}", addr(&key).0, file))
        } else {
            dir.join(addr(&key).0).join(file)
        };
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        if name == "archive" {
            broca_records::move_fence::atomic_json(
                &test.rig.root,
                &path,
                &broca_records::move_fence::Archived {
                    cut_id: "cut".into(),
                    archive: "archive".into(),
                    lineage_id: addr(&key).0,
                },
            )
            .unwrap();
        } else {
            std::fs::write(&path, b"damaged contents").unwrap();
        }
        keys.push((key, path));
    }
    test.pass(NOW).await;
    for (key, path) in &keys {
        assert!(test.named(key), "{}", key.session);
        assert!(test.marker_folder(key).exists());
        if path.is_dir() {
            std::fs::remove_dir(path).unwrap();
        } else {
            std::fs::remove_file(path).unwrap();
        }
        if key.session == "old-head" {
            std::fs::remove_dir(path.parent().unwrap()).unwrap();
        }
    }
    test.pass(NOW).await;
    test.pass(NOW).await;
    for (key, _) in &keys {
        assert!(!test.named(key), "{}", key.session);
        assert!(!test.marker_folder(key).exists());
    }
}

#[tokio::test]
async fn forgetting_waits_when_a_sealed_parts_naming_head_cannot_be_read() {
    let test = Indexed::new("forget-named-part").await;
    let part = test.rig.key("old part");
    let naming = test.rig.key("naming the old part");
    test.seed_index(&part);
    test.marker(&part, NOW - 31 * DAY, false);
    let head_dir = test.rig.ephemeral().join("heads").join(addr(&naming).0);
    std::fs::create_dir_all(&head_dir).unwrap();
    std::fs::write(head_dir.join("head"), b"unreadable head").unwrap();
    broca_records::part_names::add(&test.rig.root, &addr(&part).0, &addr(&naming).0).unwrap();
    test.pass(NOW).await;
    assert!(test.named(&part));
    assert!(test.marker_folder(&part).exists());
    std::fs::remove_dir_all(head_dir).unwrap();
    test.pass(NOW).await;
    test.pass(NOW).await;
    assert!(!test.named(&part));
    assert!(!test.marker_folder(&part).exists());
}

#[tokio::test]
async fn forgetting_waits_for_a_held_call_and_its_unreadable_projection() {
    use broca_core::tool_plane::LateResultRegistration;
    let test = Indexed::new("forget-held").await;
    let key = test.rig.key("held");
    test.seed_index(&key);
    test.marker(&key, NOW - 31 * DAY, false);
    let path = test.rig.root.join("late-results.db");
    let intake = crate::late_results_store::LateResultsStore::open(&path).unwrap();
    let call = LateResultRegistration {
        lineage: addr(&key).0,
        call_key: format!("{}:1", addr(&key).0),
        module: "provider".into(),
        bind: key.clone(),
        scope: None,
        routed: false,
    };
    intake.register_calls(std::slice::from_ref(&call)).unwrap();
    test.pass(NOW).await;
    assert!(test.named(&key));
    intake
        .record_withdrawal(&call, "pending", 1, &serde_json::json!({"attempt": 1}))
        .unwrap();
    intake
        .remove_calls(&[(call.module.clone(), call.call_key.clone())])
        .unwrap();
    test.pass(NOW).await;
    test.pass(NOW).await;
    assert!(
        test.named(&key),
        "a pending withdrawal outlives its registration"
    );
    intake
        .record_withdrawal(
            &call,
            "done",
            2,
            &serde_json::json!({"answer": "withdrawn"}),
        )
        .unwrap();
    drop(intake);
    let parked = path.with_extension("parked");
    std::fs::rename(&path, &parked).unwrap();
    test.pass(NOW).await;
    test.pass(NOW).await;
    assert!(
        test.named(&key),
        "a missing intake after registration cannot prove settlement"
    );
    std::fs::rename(&parked, path).unwrap();
    test.pass(NOW).await;
    test.pass(NOW).await;
    assert!(!test.named(&key));
    assert!(!test.marker_folder(&key).exists());
}

#[tokio::test]
async fn a_deletion_cut_short_is_finished_at_once_and_its_name_forgotten_30_days_later() {
    let test = Indexed::new("forget-release-cuts").await;
    let mid_files = test.rig.key("head already moved");
    let after_files = test.rig.key("files gone");
    let after_rows = test.rig.key("rows gone");
    for key in [&mid_files, &after_files, &after_rows] {
        test.seed_index(key);
        test.marker(key, NOW - DAY, false);
        test.marker(key, NOW, true);
    }
    test.rig.seed(&mid_files, &[], false).await;
    let head_dir = test.rig.ephemeral().join("heads").join(addr(&mid_files).0);
    std::fs::rename(head_dir.join("head"), head_dir.join("head.deleting")).unwrap();
    assert!(test
        .index
        .forget_address(&addr(&after_rows).0, &after_rows, None)
        .unwrap());
    // The deleting head is the final file unlinked; a crash before rmdir leaves an empty
    // folder, not a session or a reason to keep its marker.
    std::fs::create_dir_all(
        test.rig
            .ephemeral()
            .join("heads")
            .join(addr(&after_files).0),
    )
    .unwrap();
    for key in [&mid_files, &after_files, &after_rows] {
        assert!(test.marker_folder(key).exists());
    }
    test.pass(NOW).await;
    test.rig.registry.sweep_once(NOW).await.unwrap();
    assert!(!head_dir.exists(), "the pass finishes the deletion itself");
    for key in [&mid_files, &after_files, &after_rows] {
        assert!(test.marker_folder(key).exists());
    }
    assert!(test.named(&mid_files) && test.named(&after_files));
    std::fs::write(
        test.rig.root.join("test-clock"),
        format!("{{\"now_ms\":{}}}", NOW + 31 * DAY),
    )
    .unwrap();
    test.rig.registry.sweep_once(NOW + 31 * DAY).await.unwrap();
    broca_test_support::wait_until("the marker pass forgets the three names", || async {
        [&mid_files, &after_files, &after_rows]
            .into_iter()
            .all(|key| !test.marker_folder(key).exists())
            .then_some(())
            .ok_or_else(|| "markers still exist".to_owned())
    })
    .await;
    for key in [&mid_files, &after_files, &after_rows] {
        assert!(!test.named(key));
        assert!(!test.marker_folder(key).exists());
    }
}

/// The 30 days are for whoever asks after the chat is gone. A computer that was cut off in the
/// middle of a deletion and stayed off for longer only finishes it now.
#[tokio::test]
async fn a_deletion_finished_after_weeks_keeps_its_name_for_30_days_from_then() {
    let test = Indexed::new("forget-late-finish").await;
    let key = test.rig.key("cut short long ago");
    test.seed_index(&key);
    test.rig.seed(&key, &[], false).await;
    let view = test.rig.runtime.current_view(&key).await.unwrap().unwrap();
    let id = view.head().session_id;
    drop(view);
    test.marker_of(&id, &key, NOW - 40 * DAY, true);
    let head_dir = test.rig.ephemeral().join("heads").join(addr(&key).0);
    std::fs::rename(head_dir.join("head"), head_dir.join("head.deleting")).unwrap();
    test.rig.registry.sweep_once(NOW).await.unwrap();
    assert!(!head_dir.exists());
    for day in [0, 29] {
        test.pass(NOW + day * DAY).await;
        test.pass(NOW + day * DAY).await;
        assert!(test.named(&key), "day {day}");
        let markers = test.rig.runtime.expiry_markers(&key).unwrap();
        assert_eq!(markers.len(), 1, "day {day}");
        assert_eq!(markers[0].expired_at_ms, NOW - 40 * DAY);
        assert_eq!(markers[0].deleted_at_ms, Some(NOW));
    }
    test.pass(NOW + 31 * DAY).await;
    test.pass(NOW + 31 * DAY).await;
    assert!(!test.named(&key));
    assert!(!test.marker_folder(&key).exists());
}

#[tokio::test]
async fn forgetting_resumes_a_batch_with_a_durable_counter_before_or_between_unlinks() {
    use broca_session_store::expired::{self, ForgetMarkers};
    for remove_first in [false, true] {
        let test = Indexed::new("forget-counter-cuts").await;
        let root = test.rig.ephemeral();
        let first = test.rig.key("first of the batch");
        let second = test.rig.key("second of the batch");
        for key in [&first, &second] {
            test.seed_index(key);
            test.marker(key, NOW - 31 * DAY, false);
        }
        test.marker(&first, NOW - 31 * DAY, false);
        let markers =
            ForgetMarkers::read(&root, &addr(&first), test.rig.runtime.deployment()).unwrap();
        assert!(
            markers.remove(0).is_err(),
            "marker removal requires the published counter"
        );
        let floor = expired::raise_forgotten(&root, 2).unwrap();
        if remove_first {
            assert!(test
                .index
                .forget_address(&addr(&first).0, &first, None)
                .unwrap());
            ForgetMarkers::read(&root, &addr(&first), test.rig.runtime.deployment())
                .unwrap()
                .remove(floor)
                .unwrap();
        }
        test.pass(NOW).await;
        assert_eq!(expired::forgotten(&root).unwrap(), Some(2));
        for key in [&first, &second] {
            assert!(!test.named(key));
            assert!(!test.marker_folder(key).exists());
        }
    }
}

#[tokio::test]
async fn forgetting_refuses_a_damaged_counter_and_does_not_remove_names() {
    let test = Indexed::new("forget-damaged-counter").await;
    let root = test.rig.ephemeral();
    let key = test.rig.key("name stays");
    test.seed_index(&key);
    test.marker(&key, NOW - 31 * DAY, false);
    std::fs::write(root.join("forgotten"), [1, 0, 0, 0]).unwrap();
    assert!(test
        .rig
        .service
        .forget_expired(&test.rig.runtime, NOW, &CancellationToken::new(), || false)
        .await
        .is_err());
    assert!(test.named(&key));
    assert!(test.marker_folder(&key).exists());
    assert!(test.rig.runtime.forgotten_generation().is_err());
}

/// A separate measurement because making hundreds of thousands of synthetic folders would
/// dominate the ordinary regression suite. The first 500 names have authentic markers; the
/// remaining folders represent names the cursor hasn't reached.
#[tokio::test]
#[ignore = "synthetic full-size retention measurement"]
async fn forgetting_one_pass_on_four_hundred_thousand_indexed_addresses() {
    let test = Indexed::new("forget-full-size").await;
    let conn = test.db();
    conn.execute_batch("BEGIN;
        WITH RECURSIVE n(i) AS (VALUES (0) UNION ALL SELECT i+1 FROM n WHERE i<399499)
        INSERT INTO agent_data_session_ref
        SELECT printf('%032x',i),printf('ffffffff%08x',i),'/synthetic/project','runner',printf('chat-%d',i) FROM n;
        INSERT INTO agent_data_session_ref_v2 SELECT session_ref,address FROM agent_data_session_ref;
        INSERT INTO agent_data_census SELECT address,1 FROM agent_data_session_ref;
        UPDATE agent_data_session_ref_v2_rule SET sessions=399500;
        COMMIT;").unwrap();
    for i in 0..500 {
        let key = test.rig.key(&format!("marker-{i}"));
        assert!(addr(&key).0.as_str() < "ffffffff00000000");
        test.seed_index(&key);
        test.marker(&key, NOW - 31 * DAY, false);
    }
    let expired = test.rig.ephemeral().join("expired");
    for i in 0..269_500 {
        std::fs::create_dir(expired.join(format!("ffffffff{i:08x}"))).unwrap();
    }
    let count = || {
        conn.query_row("SELECT count(*) FROM agent_data_session_ref", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert_eq!(count(), 400_000);
    let bound = test.rig.key("marker-0");
    let creation = std::time::Instant::now();
    for _ in 0..1_000 {
        test.store.reserve_for_creation(&bound, None).unwrap();
    }
    println!(
        "ordinary first-send address check (one warm indexed snapshot, mean of 1000): {:?}",
        creation.elapsed() / 1_000
    );
    let io = || std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let before = io();
    let start = std::time::Instant::now();
    test.pass(NOW).await;
    let elapsed = start.elapsed();
    let after = io();
    assert_eq!(count(), 399_500);
    println!("400000 index rows, 270000 marker addresses, 500 forgotten in {elapsed:?}; process I/O before:\n{before}after:\n{after}");
}
