use std::{collections::BTreeMap, ffi::OsString, fs, path::PathBuf};

use broca_protocol::BindPrincipal;
use rusqlite::{params, Connection};

use super::{BindClassification::*, ClassifyError::*, *};
use crate::{
    replacement_index::{open_preview, RUN_INDEX},
    session_address::{record_scope_reservation, ScopeReservation},
};

struct Fixture(PathBuf);

impl Fixture {
    fn new(name: &str, seed: impl FnOnce(&Connection)) -> Self {
        let path = broca_test_support::scratch_root().join(name);
        fs::create_dir(&path).unwrap();
        let store = SqliteStore::open(path.join(RUN_INDEX)).unwrap();
        seed(&store.conn.lock().unwrap());
        drop(store);
        Self(path)
    }

    fn files(&self) -> BTreeMap<OsString, Vec<u8>> {
        fs::read_dir(&self.0)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), fs::read(entry.path()).unwrap())
            })
            .collect()
    }

    fn classify(
        &self,
        binds: &[BindIdentity],
        expected: Result<BTreeMap<SessionAddr, BindClassification>, ClassifyError>,
    ) {
        let before = self.files();
        let index = open_preview(&self.0).unwrap().unwrap();
        assert_eq!(index.classify_binds(binds), expected);
        drop(index);
        assert_eq!(self.files(), before);
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn bind(session: &str) -> BindIdentity {
    BindIdentity::new("/imagined/project", "runner", session)
}

fn legacy(bind: &BindIdentity) -> String {
    legacy_session_ref(
        &bind.harness,
        bind.project_root.to_str().unwrap(),
        &bind.session,
    )
}

fn row(conn: &Connection, bind: &BindIdentity, address: &str, primary: &str) {
    conn.execute(
        "INSERT INTO agent_data_session_ref(session_ref,address,project_root,harness,session)
         VALUES (?1,?2,?3,?4,?5)",
        params![
            primary,
            address,
            bind.project_root.to_str().unwrap(),
            bind.harness,
            bind.session
        ],
    )
    .unwrap();
}

fn canonical_row(conn: &Connection, bind: &BindIdentity) {
    row(conn, bind, &session_addr(bind), &legacy(bind));
}

fn alias(conn: &Connection, address: &str, reference: &str) {
    conn.execute(
        "INSERT INTO agent_data_session_ref_v2(session_ref,address) VALUES (?1,?2)",
        params![reference, address],
    )
    .unwrap();
}

fn reserve(conn: &Connection, bind: &BindIdentity) {
    record_scope_reservation(
        conn,
        &session_addr(bind),
        &ScopeReservation {
            owner: BindPrincipal::Reserved {
                module_id: "core".into(),
            },
            scope_ref: "synthetic-scope".into(),
        },
    )
    .unwrap();
}

fn classifications<const N: usize>(
    expected: [(&BindIdentity, BindClassification); N],
) -> BTreeMap<SessionAddr, BindClassification> {
    expected
        .into_iter()
        .map(|(bind, classification)| (SessionAddr(session_addr(bind)), classification))
        .collect()
}

#[test]
fn classifies_mixed_inventory_without_repairing_it() {
    let exact = bind("exact-with-alias");
    let legacy_only = bind("exact-without-alias");
    let bad_alias = bind("noncanonical-alias");
    let other_root = bind("same-name-at-another-root");
    let trailing_slash = bind("same-name-with-trailing-slash");
    let scope_only = bind("scope-only");
    let free = bind("free");
    let unrelated = bind("unrelated");
    let fixture = Fixture::new("classify-mixed-inventory", |conn| {
        for chat in [&exact, &legacy_only, &bad_alias, &unrelated] {
            canonical_row(conn, chat);
        }
        for chat in [&exact, &bad_alias, &unrelated] {
            alias(conn, &session_addr(chat), &agent_session_ref(chat));
        }
        alias(conn, &session_addr(&bad_alias), "noncanonical");
        for (chat, root) in [
            (&other_root, "/imagined/other"),
            (&trailing_slash, "/imagined/project/"),
        ] {
            let stored = BindIdentity::new(root, &chat.harness, &chat.session);
            assert_ne!(session_addr(chat), session_addr(&stored));
            canonical_row(conn, &stored);
        }
        reserve(conn, &scope_only);
    });
    let expected = [
        (&exact, Exact),
        (&legacy_only, Exact),
        (&bad_alias, Conflict),
        (&other_root, Conflict),
        (&trailing_slash, Conflict),
        (&scope_only, Conflict),
        (&free, Unreserved),
    ];
    let requests: Vec<_> = expected.iter().map(|(chat, _)| (*chat).clone()).collect();
    fixture.classify(&requests, Ok(classifications(expected)));
}

#[test]
fn contradictory_primary_rows_conflict() {
    let misplaced = bind("wrong-stored-address");
    let wrong_key = bind("wrong-primary-key");
    let wrong_bind = bind("wrong-bind-at-address");
    let two_rows = bind("multiple-primary-rows");
    let spelling = bind("wrong-root-spelling-at-address");
    let fixture = Fixture::new("classify-contradictory-primary-rows", |conn| {
        row(
            conn,
            &misplaced,
            &session_addr(&bind("elsewhere")),
            &legacy(&misplaced),
        );
        row(
            conn,
            &wrong_key,
            &session_addr(&wrong_key),
            "00000000000000000000000000000000",
        );
        for (chat, other) in [
            (&wrong_bind, bind("wrong-name")),
            (&two_rows, bind("second-name")),
        ] {
            row(conn, &other, &session_addr(chat), &legacy(&other));
        }
        canonical_row(conn, &two_rows);
        alias(
            conn,
            &session_addr(&two_rows),
            &agent_session_ref(&two_rows),
        );
        let other_spelling =
            BindIdentity::new("/imagined/project/", &spelling.harness, &spelling.session);
        row(
            conn,
            &other_spelling,
            &session_addr(&spelling),
            &legacy(&spelling),
        );
    });
    let expected = [
        (&misplaced, Conflict),
        (&wrong_key, Conflict),
        (&wrong_bind, Conflict),
        (&two_rows, Conflict),
        (&spelling, Conflict),
    ];
    let requests: Vec<_> = expected.iter().map(|(chat, _)| (*chat).clone()).collect();
    fixture.classify(&requests, Ok(classifications(expected)));
}

#[test]
fn references_reserve_names_even_at_unrelated_binds() {
    let by_legacy = bind("legacy-appears-as-primary");
    let by_current = bind("current-appears-as-primary");
    let aliased_legacy = bind("legacy-appears-as-alias");
    let aliased_current = bind("current-appears-as-alias");
    let orphan = bind("orphan-alias");
    let fixture = Fixture::new("classify-references-at-other-binds", |conn| {
        // A readable but noncanonical primary key can still reserve a name.
        conn.execute_batch("PRAGMA ignore_check_constraints=ON")
            .unwrap();
        for (name, primary) in [
            ("legacy-impostor", legacy(&by_legacy)),
            ("current-impostor", agent_session_ref(&by_current)),
        ] {
            let stored = bind(name);
            row(conn, &stored, &session_addr(&stored), &primary);
        }
        conn.execute_batch("PRAGMA ignore_check_constraints=OFF")
            .unwrap();

        let foreign = bind("alias-impostor");
        canonical_row(conn, &foreign);
        alias(conn, &session_addr(&foreign), &legacy(&aliased_legacy));
        alias(
            conn,
            &session_addr(&foreign),
            &agent_session_ref(&aliased_current),
        );
        canonical_row(conn, &aliased_current);
        alias(conn, &session_addr(&orphan), &agent_session_ref(&orphan));
        alias(conn, &session_addr(&orphan), &legacy(&orphan));
    });
    let expected = [
        (&by_legacy, Conflict),
        (&by_current, Conflict),
        (&aliased_legacy, Conflict),
        (&aliased_current, Conflict),
        (&orphan, Unreserved),
    ];
    let requests: Vec<_> = expected.iter().map(|(chat, _)| (*chat).clone()).collect();
    fixture.classify(&requests, Ok(classifications(expected)));
}

#[test]
fn valid_reservation_beside_an_exact_row_keeps_it_exact() {
    let chat = bind("exact-with-scope");
    let fixture = Fixture::new("classify-exact-with-scope", |conn| {
        canonical_row(conn, &chat);
        reserve(conn, &chat);
    });
    fixture.classify(
        std::slice::from_ref(&chat),
        Ok(classifications([(&chat, Exact)])),
    );
}

#[test]
fn malformed_reservation_beside_an_exact_row_fails_the_batch() {
    let chat = bind("exact-with-broken-scope");
    let free = bind("free-with-unrelated-broken-scope");
    let fixture = Fixture::new("classify-exact-with-broken-scope", |conn| {
        canonical_row(conn, &chat);
        reserve(conn, &chat);
        conn.execute(
            "UPDATE session_scope_reservation SET owner=?1 WHERE address=?2",
            params!["not valid JSON", session_addr(&chat)],
        )
        .unwrap();
    });
    fixture.classify(
        std::slice::from_ref(&free),
        Ok(classifications([(&free, Unreserved)])),
    );
    fixture.classify(&[free, chat], Err(Index(IndexError::UnreadableIndex)));
}

#[test]
fn missing_tables_are_not_evidence_of_absence() {
    for (name, table) in [
        ("classify-no-inventory-table", "agent_data_session_ref"),
        ("classify-no-alias-table", "agent_data_session_ref_v2"),
        ("classify-no-scope-table", "session_scope_reservation"),
    ] {
        let fixture = Fixture::new(name, |conn| {
            conn.execute_batch(&format!("DROP TABLE {table}")).unwrap();
        });
        fixture.classify(&[bind("free")], Err(Index(IndexError::UnreadableIndex)));
        fixture.classify(&[], Err(Index(IndexError::UnreadableIndex)));
    }
}

#[test]
fn unreadable_inventory_fails_the_batch() {
    let chat = bind("unreadable-row");
    let fixture = Fixture::new("classify-unreadable-inventory-row", |conn| {
        canonical_row(conn, &chat);
        conn.execute(
            "UPDATE agent_data_session_ref SET project_root=X'80' WHERE address=?1",
            [session_addr(&chat)],
        )
        .unwrap();
    });
    fixture.classify(
        &[bind("free"), chat],
        Err(Index(IndexError::UnreadableIndex)),
    );
}

#[test]
fn duplicate_addresses_and_current_references_have_a_distinct_error() {
    let fixture = Fixture::new("classify-duplicate-requests", |_| {});
    fixture.classify(&[], Ok(BTreeMap::new()));

    let first = bind("duplicate-current-reference");
    let second = BindIdentity::new("/imagined/other", &first.harness, &first.session);
    assert_ne!(session_addr(&first), session_addr(&second));
    assert_eq!(agent_session_ref(&first), agent_session_ref(&second));
    fixture.classify(&[first, second], Err(DuplicateRequest));

    // The address derivation separates fields with U+001F. Synthetic input with that
    // separator in different fields exercises a duplicate address without a duplicate ref.
    let first = BindIdentity::new("/imagined/project", "one\u{1f}two", "duplicate-address");
    let second = BindIdentity::new("/imagined/project\u{1f}one", "two", "duplicate-address");
    assert_eq!(session_addr(&first), session_addr(&second));
    assert_ne!(agent_session_ref(&first), agent_session_ref(&second));
    fixture.classify(&[first, second], Err(DuplicateRequest));
}
