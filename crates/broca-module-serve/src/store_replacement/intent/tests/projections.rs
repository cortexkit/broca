use super::super::super::{evidence::UndoDisposition, projection};
use super::*;
use broca_core::{agent_session_ref, SessionInventory};
use broca_records::part_names;
use broca_session_store::head::{self, EarlierPart, EarlierParts};
use broca_session_store::keys::Cipher;
use broca_session_store::session::{PartRef as HistoryRef, PartSession, PartThrough};
use broca_store::{replacement_index, SqliteStore};

fn bind(name: &str) -> BindIdentity {
    BindIdentity::new("/synthetic/intent/project", "fixture", name)
}

fn has(db: &SqliteStore, name: &str) -> bool {
    let reference = agent_session_ref(&bind(name));
    replacement_index::holds_any_ref(db, [reference.as_str()]).unwrap()
}

fn usage(state: &Path) -> Vec<(i64, String, String, String)> {
    let conn = rusqlite::Connection::open_with_flags(
        state.join("run-index.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut statement = conn
        .prepare(
            "SELECT export_seq,fact_id,run_id,segment_json FROM export_facts ORDER BY export_seq",
        )
        .unwrap();
    statement
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[tokio::test]
async fn both_directions_use_the_live_heads_and_preserve_local_reservations_and_usage() {
    let rig = Rig::new();
    let (incoming, _) = rig.incoming_chat().await;
    let live = LocalBackend::for_state_root(rig.live(), &rig.state);
    chat(&live, "local", vec![]).await;
    let path = rig.state.join("run-index.db");
    let db = SqliteStore::open(&path).unwrap();
    db.rebuild_inventory(&rig.state).unwrap();
    let reserved = bind("reserved");
    db.resolve_session_address(&reserved, Some(&reserved.project_root), None)
        .unwrap();
    assert!(has(&db, "reserved"));
    assert!(!has(&db, "incoming"));
    drop(db);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO export_facts(fact_id,run_id,segment_json) VALUES('kept','run','{}')",
            [],
        )
        .unwrap();
    let before = usage(&rig.state);
    assert_eq!(before.len(), 1);
    // The local inventory is now older than the local chats.
    chat(&live, "missed", vec![]).await;
    // Restore starts with the runner stopped. Its cached log handles must
    // not survive into the folder exchange, especially on Windows.
    drop(live);
    rig.place(vec![incoming.clone()]);
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let candidate = prepare(&lock, &evidence).await;
    record_intent(&evidence, &candidate, |_| Ok(())).unwrap();
    let mut receipt = rig.receipt(&evidence);
    let old = rig.undo.join("previous");
    fs::rename(rig.live(), &old).unwrap();
    fs::rename(candidate.path(), rig.live()).unwrap();
    let reconcile = |receipt: &Receipt| {
        let db = replacement_index::open_writer(evidence.root(), RUN)
            .unwrap()
            .unwrap();
        let mut work = 0;
        projection::rebuild(evidence.root(), Some(&db), receipt, &mut |n| {
            work += n;
            Ok(())
        })
        .unwrap();
        assert!(work > 0);
        assert!(has(&db, "missed") && has(&db, "local") && has(&db, "reserved"));
        assert_eq!(usage(&rig.state), before);
        has(&db, "incoming")
    };
    assert!(reconcile(&receipt));
    assert!(reconcile(&receipt));
    fs::rename(rig.live(), rig.undo.join("taken-back")).unwrap();
    fs::rename(&old, rig.live()).unwrap();
    receipt.undo_state = UndoState::Undoing(UndoDisposition::TakeBackAndReturn);
    let fence = broca_records::move_fence::left::left_path(evidence.root(), &incoming.0)
        .with_extension("moved");
    write(&fence, b"reserved by another move");
    assert!(reconcile(&receipt), "the move still needs this address");
    fs::remove_file(fence).unwrap();
    assert!(!reconcile(&receipt));
    assert!(!reconcile(&receipt));
    assert!(rig
        .undo
        .join("taken-back/heads")
        .join(incoming.0)
        .join("head")
        .is_file());
}

#[test]
fn undo_preserves_a_new_reservation_and_a_chat_in_another_storage_class() {
    use broca_records::session_storage::session_storage_head;
    use broca_store::session_address::ScopeReservation;

    let rig = Rig::new();
    let scoped = bind("scoped");
    let other = bind("other");
    let mut addresses = [&scoped, &other].map(|bind| SessionAddr(broca_core::session_addr(bind)));
    let other_head = session_storage_head(&rig.state, StorageClass::Ordinary, &addresses[1].0);
    addresses.sort();
    rig.place(addresses.to_vec());
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let state = evidence.root();
    let mut receipt = rig.receipt(&evidence);
    receipt.undo_state = UndoState::Undoing(UndoDisposition::TakeBack);
    // The runner can reserve names after the restore succeeds but before Undo.
    // Simulate that interval, then put back the marker that blocks ordinary readers.
    evidence.remove_sentinel().unwrap();
    let db = SqliteStore::open(state.join("run-index.db")).unwrap();
    db.rebuild_inventory(state).unwrap();
    let reservation = ScopeReservation {
        owner: broca_protocol::BindPrincipal::Reserved {
            module_id: "example".into(),
        },
        scope_ref: "fixture-project".into(),
    };
    db.resolve_session_address(&scoped, Some(&scoped.project_root), Some(&reservation))
        .unwrap();
    db.resolve_session_address(&other, Some(&other.project_root), None)
        .unwrap();
    drop(db);
    write(&other_head, b"present but unreadable");
    evidence.ensure_sentinel().unwrap();
    let db = replacement_index::open_writer(state, RUN).unwrap().unwrap();
    projection::rebuild(state, Some(&db), &receipt, &mut |_| Ok(())).unwrap();
    assert_eq!(db.scope_reservation(&scoped).unwrap(), Some(reservation));
    assert!(has(&db, "scoped") && has(&db, "other"));
    assert_eq!(fs::read(other_head).unwrap(), b"present but unreadable");
}

async fn encrypted_consumer(rig: &Rig, source: &SessionAddr, name: &str) -> SessionAddr {
    let live = LocalBackend::for_state_root(rig.live(), &rig.state);
    let identity = bind(name);
    let addr = SessionAddr(broca_core::session_addr(&identity));
    let key = DeploymentKey::new(4, &[8; 32]).creating(Cipher::XChaCha20Poly1305);
    Session::create_at_ordinal(
        &live,
        addr.clone(),
        broca_module::store_open::triple(&identity),
        &key,
        false,
        2,
        1,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
    let (bytes, version) = live.read_stored_head(&addr).unwrap().unwrap();
    let (mut current, data_key) = head::open(&bytes, &key).unwrap();
    let earlier = EarlierPart {
        store: broca_module::store_open::PART_STORE.into(),
        part: HistoryRef {
            locator: PartSession::locator(
                source,
                &broca_module::store_open::triple(&bind("source")),
            ),
            incarnation: "a".repeat(32),
            position: "s1.1".into(),
            first: 1,
            tag_before: 0,
            through: PartThrough {
                ordinal: 1,
                mid: "m0".into(),
                tag_checkpoint: 1,
            },
        },
    };
    current.earlier = Some(EarlierParts {
        parts: vec![earlier],
    });
    let mut encoded = version.to_le_bytes().to_vec();
    encoded.extend(head::seal(&current, &data_key));
    write(
        &rig.live().join("heads").join(&addr.0).join("head"),
        &encoded,
    );
    addr
}

#[tokio::test]
async fn even_without_an_index_a_reopened_encrypted_head_protects_its_earlier_part() {
    let rig = Rig::new();
    let live = LocalBackend::for_state_root(rig.live(), &rig.state);
    let source = chat(&live, "source", vec![]).await;
    let addr = encrypted_consumer(&rig, &source, "continuation").await;
    rig.place(vec![]);
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let receipt = rig.receipt(&evidence);
    let state = evidence.root();
    assert!(replacement_index::open_writer(state, RUN)
        .unwrap()
        .is_none());
    assert_eq!(
        projection::rebuild(state, None, &receipt, &mut |_| Err(STOPPED)),
        Err(STOPPED)
    );
    projection::rebuild(state, None, &receipt, &mut |_| Ok(())).unwrap();
    assert!(!part_names::complete(state).unwrap());
    part_names::finish(state).unwrap();
    assert_eq!(
        part_names::list(state, &source.0).unwrap().unwrap(),
        std::slice::from_ref(&addr.0)
    );
    part_names::remove(state, &source.0, &addr.0).unwrap();
    projection::rebuild(state, None, &receipt, &mut |_| Ok(())).unwrap();
    assert_eq!(
        part_names::list(state, &source.0).unwrap().unwrap(),
        [addr.0]
    );
    assert!(!state.join("run-index.db").exists());
}

#[tokio::test]
async fn rebuilding_part_names_protects_readable_chats_parts_but_not_marked_chats_parts() {
    let rig = Rig::new();
    let live = LocalBackend::for_state_root(rig.live(), &rig.state);
    let source = chat(&live, "source", vec![]).await;
    let readable = encrypted_consumer(&rig, &source, "readable").await;
    let closed = encrypted_consumer(&rig, &source, "marked").await;
    live.mark_restore_key_absent(&closed).unwrap();

    rig.place(vec![]);
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let state = evidence.root();
    projection::rebuild(state, None, &rig.receipt(&evidence), &mut |_| Ok(())).unwrap();
    part_names::finish(state).unwrap();
    assert_eq!(
        part_names::list(state, &source.0).unwrap().unwrap(),
        [readable.0]
    );
}
