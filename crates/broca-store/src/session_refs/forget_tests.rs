use super::*;

#[test]
fn forgetting_removes_every_address_row_but_leaves_usage_and_publications() {
    let store = SqliteStore::open_in_memory().unwrap();
    let key = BindIdentity::new("/project", "harness", "chat");
    let addr = session_addr(&key);
    let index = SessionInventory::shared(&store.conn);
    let runs = [String::from("run")].into_iter().collect();
    {
        let conn = store.conn.lock().unwrap();
        insert(&conn, &addr, &key).unwrap();
        for sql in [
            "INSERT INTO agent_data_session_ref_v2 VALUES ('old-alias',?1)",
            "INSERT INTO session_scope_reservation VALUES (?1,'owner','scope')",
            "INSERT INTO agent_data_census VALUES (?1,0)",
            "INSERT INTO agent_data_census_inflight VALUES (?1)",
            "INSERT INTO agent_data_census_unreadable VALUES (?1,'old error')",
        ] {
            conn.execute(sql, [&addr]).unwrap();
        }
        conn.execute_batch(
            "INSERT INTO export_facts(fact_id,run_id,segment_json) VALUES ('usage','run','{}');
             INSERT INTO export_imported_runs VALUES ('chat','run','cut');
             INSERT INTO agent_data_census_done VALUES (1);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO bus_event_outbox(event_key,run_id,seq,subject,epoch,session,body,at_ms)
             VALUES ('event','run',1,'subject','epoch',?1,X'7B7D',0)",
            [serde_json::to_string(&key).unwrap()],
        )
        .unwrap();
        conn.execute_batch("UPDATE bus_event_outbox SET published_ms=1;
             INSERT INTO send_state_outbox VALUES ('send','subject','old-alias','send',1,X'7B7D',0,1);").unwrap();
        conn.execute(
            "INSERT INTO route_fact_outbox VALUES ('route','subject',?1,0,1)",
            [br#"{"op":"route.account_observe","params":{"run_id":"run"}}"#.as_slice()],
        )
        .unwrap();
    }
    for table in ["bus_event_outbox", "send_state_outbox", "route_fact_outbox"] {
        store
            .conn
            .lock()
            .unwrap()
            .execute(&format!("UPDATE {table} SET published_ms=NULL"), [])
            .unwrap();
        assert!(
            !index.forget_address(&addr, &key, Some(&runs)).unwrap(),
            "unpublished {table} keeps the name"
        );
        store
            .conn
            .lock()
            .unwrap()
            .execute(&format!("UPDATE {table} SET published_ms=1"), [])
            .unwrap();
    }
    assert!(index.forget_address(&addr, &key, Some(&runs)).unwrap());
    let conn = store.conn.lock().unwrap();
    for table in [
        "agent_data_session_ref",
        "agent_data_session_ref_v2",
        "session_scope_reservation",
        "agent_data_census",
        "agent_data_census_inflight",
        "agent_data_census_unreadable",
    ] {
        assert_eq!(
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            0,
            "{table}"
        );
    }
    for table in [
        "agent_data_census_done",
        "export_facts",
        "export_imported_runs",
        "bus_event_outbox",
        "send_state_outbox",
        "route_fact_outbox",
    ] {
        assert_eq!(
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            1,
            "{table}"
        );
    }
    assert_eq!(
        conn.query_row(
            "SELECT sessions FROM agent_data_session_ref_v2_rule",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
}

#[test]
fn a_census_read_before_forgetting_cannot_restore_the_address() {
    let root =
        broca_test_support::scratch_root().join(format!("forget-census-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("run-index.db");
    let store = SqliteStore::open(&db).unwrap();
    let key = BindIdentity::new("/project", "harness", "chat");
    tests::stored(&root, &key);
    let addr = session_addr(&key);
    let index = SessionInventory::shared(&store.conn);
    let hook_index = SessionInventory::shared(&store.conn);
    let head_dir = tests::head_path(&root, &key).parent().unwrap().to_owned();
    let hook_key = key.clone();
    let hook_addr = addr.clone();
    census::AFTER_READ_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            std::fs::remove_dir_all(head_dir).unwrap();
            assert!(hook_index
                .forget_address(&hook_addr, &hook_key, None)
                .unwrap());
        }));
    });
    let mut census_conn =
        crate::open_sqlite_writer(&db, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    let sessions = StoredSessions::new(&root);
    assert!(
        census::run(&mut census_conn, &sessions, None, false)
            .unwrap()
            .complete
    );
    begin_again(&census_conn).unwrap();
    assert!(
        census::run(&mut census_conn, &sessions, None, false)
            .unwrap()
            .complete
    );
    assert_eq!(index.identity_at(&addr).unwrap(), None);
    drop((index, store, census_conn));
    let _ = std::fs::remove_dir_all(root);
}
