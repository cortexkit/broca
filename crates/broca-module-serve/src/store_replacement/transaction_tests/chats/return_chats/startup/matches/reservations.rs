use super::*;

#[tokio::test]
async fn undo_preserves_an_unscoped_headless_reservation_but_retires_a_new_name() {
    let rig = Rig::new(false);
    let key = deployment(Cipher::None);
    let reserved = Chat::create(&rig.entry(), "reserved", &key, &[]).await;
    let new = Chat::create(&rig.entry(), "unreserved", &key, &[]).await;
    fs::create_dir_all(&rig.state).unwrap();
    let index = rig.state.join(INDEX);
    let db = SqliteStore::open(&index).unwrap();
    broca_core::SessionInventory::rebuild_inventory(&db, &rig.state).unwrap();
    let bind = bind(&reserved);
    db.resolve_session_address(&bind, Some(&bind.project_root), None)
        .unwrap();
    drop(db);
    let mode: String = rusqlite::Connection::open(&index)
        .unwrap()
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
    let projected = |chat: &Chat| {
        rusqlite::Connection::open(&index)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM agent_data_session_ref WHERE address=?1",
                [&chat.addr.0],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    assert_eq!([projected(&reserved), projected(&new)], [1, 0]);

    rig.seal();
    rig.place().await.unwrap();
    assert_eq!(
        rig.receipt().binding.reserved,
        std::slice::from_ref(&reserved.addr)
    );
    rig.start(&Attempt::default()).await.unwrap();
    assert_eq!([projected(&reserved), projected(&new)], [1, 1]);
    assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
    rig.start_return(&Attempt::default(), AT + 1).await.unwrap();
    assert!(!rig.live().exists());
    assert_eq!([projected(&reserved), projected(&new)], [1, 0]);
}
