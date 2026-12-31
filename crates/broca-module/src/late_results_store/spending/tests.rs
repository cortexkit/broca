use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use broca_core::tool_plane::LateResultRegistration;
use broca_store::{open_sqlite_writer, schema_digest::schema_digest};

use super::*;

fn database(name: &str) -> PathBuf {
    let root = broca_test_support::scratch_root().join(format!("spending-withdrawals-{name}"));
    broca_owner_only::create_dir_all(&root).unwrap();
    root.join("late-results.db")
}

fn open(path: &Path) -> Arc<LateResultsStore> {
    Arc::new(LateResultsStore::open(path).unwrap())
}

fn withdrawal(request: &str) -> Withdrawal {
    Withdrawal::new(
        SessionIdentity {
            storage_class: StorageClass::Ordinary,
            address: SessionAddr("0123456789abcdef".to_owned()),
            session_id: Id128([12; 16]),
            incarnation: Id128([34; 16]),
        },
        RunId("run-1".to_owned()),
        End::Run {
            terminal_sequence: 42,
        },
        Target::BudgetOwner {
            module: "sample-budget".to_owned(),
        },
        request.to_owned(),
    )
    .unwrap()
}

fn registration() -> LateResultRegistration {
    serde_json::from_value(serde_json::json!({
        "lineage": "lineage", "call_key": "lineage:1", "module": "provider",
        "bind": {"project_root": "/project", "harness": "broca", "session": "session"},
        "scope": null
    }))
    .unwrap()
}

async fn prepare(store: &Arc<LateResultsStore>, identity: &Withdrawal) -> Claim {
    match store.prepare(identity.clone()).await.unwrap() {
        PrepareOutcome::Prepared(claim) => claim,
        other => panic!("expected a Prepared claim, got {other:?}"),
    }
}

fn limit(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
}

fn rows_on_disk(path: &Path) -> Vec<(Vec<u8>, String)> {
    let conn = open_sqlite_writer(path, Default::default()).unwrap();
    let mut stmt = conn
        .prepare("SELECT key, state FROM spending_withdrawals ORDER BY key")
        .unwrap();
    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn only_nonempty_unchanged_identifiers_and_canonical_addresses_are_accepted() {
    let sample = withdrawal("\u{0}  É/admission  ");
    assert_eq!(sample.request_id(), "\u{0}  É/admission  ");
    assert_eq!(Withdrawal::from_key(&sample.key()), Some(sample.clone()));
    let construct = |address: &str, run: &str, module: &str, request: &str| {
        Withdrawal::new(
            SessionIdentity {
                address: SessionAddr(address.to_owned()),
                ..sample.session().clone()
            },
            RunId(run.to_owned()),
            sample.end(),
            Target::BudgetOwner {
                module: module.to_owned(),
            },
            request.to_owned(),
        )
    };
    let address = &sample.session().address.0;
    for bad in ["", "/project/session", "0123456789ABCDEF"] {
        assert_eq!(
            construct(bad, "run", "owner", "request"),
            Err(InvalidIdentity::Address)
        );
    }
    assert_eq!(
        construct(address, "", "owner", "request"),
        Err(InvalidIdentity::Run)
    );
    for bad in ["", "prefrontal"] {
        assert_eq!(
            construct(address, "run", bad, "request"),
            Err(InvalidIdentity::Owner)
        );
    }
    assert!(construct(address, "run", "prefrontal-core", "request").is_ok());
    assert_eq!(
        construct(address, "run", "owner", ""),
        Err(InvalidIdentity::Request)
    );
}

#[tokio::test]
async fn every_identity_field_distinguishes_rows_and_exact_repeats_are_one_row() {
    let path = database("identity");
    let store = open(&path);
    let base = withdrawal("request");
    let changes: [fn(&mut Withdrawal); 11] = [
        |w| w.session.storage_class = StorageClass::Durable,
        |w| w.session.address = SessionAddr("fedcba9876543210".to_owned()),
        |w| w.session.session_id = Id128([20; 16]),
        |w| w.session.incarnation = Id128([30; 16]),
        |w| w.run = RunId("run-2".to_owned()),
        |w| {
            w.end = End::Run {
                terminal_sequence: 43,
            }
        },
        |w| w.end = End::Delete { head_version: 42 },
        |w| {
            w.end = End::Delete {
                head_version: u64::MAX,
            }
        },
        |w| {
            w.target = Target::BudgetOwner {
                module: "different-owner".to_owned(),
            }
        },
        |w| w.target = Target::Routing,
        |w| w.request_id = "Request".to_owned(),
    ];
    let mut expected = HashSet::from([base.clone()]);
    let _ = prepare(&store, &base).await;
    let _ = prepare(&store, &base).await;
    for change in changes {
        let mut distinct = base.clone();
        change(&mut distinct);
        let _ = prepare(&store, &distinct).await;
        assert!(expected.insert(distinct));
    }
    assert_eq!(rows_on_disk(&path).len(), 1 + changes.len());
    drop(store);

    let reopened = open(&path);
    let page = reopened
        .list(State::Prepared, None, limit(32))
        .await
        .unwrap();
    assert!(page.next.is_none());
    let actual = page
        .rows
        .into_iter()
        .map(|row| match row {
            ListedWithdrawal::Prepared(identity) => identity,
            other => panic!("expected a Prepared row, got {other:?}"),
        })
        .collect::<HashSet<_>>();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn competing_preparations_only_let_the_current_owner_forget() {
    let store = open(&database("prepare-claims"));
    let identity = withdrawal("request");
    // Neither attempt starts an end write. Takeover is safe only once any earlier end write
    // has finished or can no longer commit; these preparations have no such write in flight.
    let (a, b) = tokio::join!(prepare(&store, &identity), prepare(&store, &identity));
    let (earlier, later) = if a.serial < b.serial { (a, b) } else { (b, a) };
    assert_ne!(earlier, later);
    assert!(!store.claim_is_current(earlier.clone()).await.unwrap());
    assert!(store.claim_is_current(later.clone()).await.unwrap());
    assert_eq!(
        store.forget_uncommitted(earlier).await.unwrap(),
        ForgetOutcome::Superseded
    );
    let page = store.list(State::Prepared, None, limit(32)).await.unwrap();
    assert_eq!(page.rows, [ListedWithdrawal::Prepared(identity)]);
    assert!(store.claim_is_current(later.clone()).await.unwrap());
    assert_eq!(
        store.forget_uncommitted(later.clone()).await.unwrap(),
        ForgetOutcome::Forgotten
    );
    assert!(!store.claim_is_current(later.clone()).await.unwrap());
    assert_eq!(
        store.forget_uncommitted(later).await.unwrap(),
        ForgetOutcome::Absent
    );
}

#[tokio::test]
async fn competing_confirms_promote_once_and_acknowledgement_cannot_delete_a_preparation() {
    let path = database("confirm");
    let store = open(&path);
    let identity = withdrawal("request");
    assert_eq!(store.confirm(identity.clone()).await, Err(Error::Missing));
    let claim = prepare(&store, &identity).await;
    {
        store
            .lock()
            .unwrap()
            .execute_batch(
                "CREATE TABLE promotions (n INTEGER);
             CREATE TRIGGER count_promotion AFTER UPDATE ON spending_withdrawals BEGIN
                 INSERT INTO promotions VALUES (1);
             END;",
            )
            .unwrap();
    }
    let (a, b) = tokio::join!(
        store.confirm(identity.clone()),
        store.confirm(identity.clone())
    );
    let confirmed = a.unwrap();
    assert_eq!(confirmed.withdrawal(), &identity);
    assert_eq!(confirmed, b.unwrap());
    let promotions: u32 = store
        .lock()
        .unwrap()
        .query_row("SELECT count(*) FROM promotions", [], |row| row.get(0))
        .unwrap();
    assert_eq!(promotions, 1);
    assert!(!store.claim_is_current(claim.clone()).await.unwrap());
    assert_eq!(
        store.forget_uncommitted(claim).await.unwrap(),
        ForgetOutcome::AlreadyReady
    );
    assert_eq!(
        store.prepare(identity.clone()).await.unwrap(),
        PrepareOutcome::AlreadyReady
    );
    drop(store);

    let reopened = open(&path);
    let listed = reopened.list(State::Ready, None, limit(32)).await.unwrap();
    assert_eq!(listed.rows, [ListedWithdrawal::Ready(confirmed.clone())]);
    assert_eq!(
        reopened.acknowledge(confirmed.clone()).await.unwrap(),
        AcknowledgeOutcome::Acknowledged
    );
    assert_eq!(
        reopened.acknowledge(confirmed.clone()).await.unwrap(),
        AcknowledgeOutcome::Acknowledged
    );
    let claim = prepare(&reopened, &identity).await;
    assert_eq!(
        reopened.acknowledge(confirmed).await.unwrap(),
        AcknowledgeOutcome::RefusedPrepared
    );
    assert!(reopened.claim_is_current(claim).await.unwrap());
    assert_eq!(
        rows_on_disk(&path),
        [(identity.key(), "prepared".to_owned())]
    );
}

#[tokio::test]
async fn spending_schema_is_lazy_and_additive_with_and_without_legacy_registrations() {
    for (name, legacy) in [("new", false), ("registered", true)] {
        let path = database(name);
        let marker = path.with_file_name(super::super::REGISTRATION_MARKER);
        let number = path.with_extension("copy-number");
        let store = open(&path);
        let calls = if legacy {
            let call = registration();
            store.register_calls(std::slice::from_ref(&call)).unwrap();
            vec![call]
        } else {
            Vec::new()
        };
        drop(store);

        let store = open(&path);
        let baseline = schema_digest(&store.lock().unwrap());
        let marker_before = std::fs::read(&marker).ok();
        let number_before = std::fs::read_to_string(&number).ok();
        for state in [State::Prepared, State::Ready] {
            let page = store.list(state, None, limit(32)).await.unwrap();
            assert!(page.rows.is_empty());
            assert!(page.next.is_none());
        }
        assert_eq!(
            store.confirm(withdrawal("absent")).await,
            Err(Error::Missing)
        );
        assert!(!table_exists(&store.lock().unwrap()).unwrap());
        assert_eq!(schema_digest(&store.lock().unwrap()), baseline);
        assert_eq!(std::fs::read_to_string(&number).ok(), number_before);
        assert_eq!(marker.exists(), legacy);

        let identity = withdrawal("first prepare");
        let _ = prepare(&store, &identity).await;
        let assigned = std::fs::read_to_string(&number).unwrap();
        let header: i32 = store
            .lock()
            .unwrap()
            .pragma_query_value(None, "application_id", |row| row.get(0))
            .unwrap();
        assert_ne!(header, 0);
        assert_eq!(assigned, header.to_string());
        let _ = prepare(&store, &identity).await;
        assert_eq!(std::fs::read_to_string(&number).unwrap(), assigned);
        assert_eq!(std::fs::read(&marker).ok(), marker_before);

        let expected =
            open_sqlite_writer(&path.with_file_name("literal.db"), Default::default()).unwrap();
        expected
            .execute_batch(
                "CREATE TABLE registrations (
                module TEXT NOT NULL, call_key TEXT NOT NULL, lineage TEXT NOT NULL,
                registration TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'registered',
                PRIMARY KEY (module, call_key)
             );
             CREATE TABLE feeds (
                module TEXT PRIMARY KEY, provider_incarnation TEXT, seq INTEGER,
                ack_owed INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE receipts (
                provider TEXT NOT NULL, custodian TEXT NOT NULL, call_key TEXT NOT NULL,
                event_id TEXT NOT NULL, kind TEXT NOT NULL, disposition TEXT NOT NULL,
                PRIMARY KEY (provider, custodian, call_key, event_id)
             );
             CREATE TABLE spending_withdrawals (
                key BLOB PRIMARY KEY NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('prepared', 'ready'))
             ) STRICT, WITHOUT ROWID;",
            )
            .unwrap();
        if legacy {
            expected
                .execute_batch(
                    "CREATE TABLE held_withdrawals (
                    module TEXT NOT NULL, call_key TEXT NOT NULL, registration TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'watching', attempts INTEGER NOT NULL DEFAULT 0,
                    detail TEXT, PRIMARY KEY (module, call_key));",
                )
                .unwrap();
        }
        let expected_digest = schema_digest(&expected);
        assert_eq!(schema_digest(&store.lock().unwrap()), expected_digest);
        assert_eq!(store.registrations().unwrap(), calls);
        drop(store);

        let reopened = open(&path);
        assert_eq!(schema_digest(&reopened.lock().unwrap()), expected_digest);
        assert_eq!(reopened.registrations().unwrap(), calls);
        assert_eq!(
            rows_on_disk(&path),
            [(identity.key(), "prepared".to_owned())]
        );
        assert_eq!(marker.exists(), legacy);
    }
}

#[tokio::test]
async fn first_prepare_and_first_registration_each_make_an_earlier_copy_old() {
    for (name, prepare_first) in [("prepare-first", true), ("register-first", false)] {
        let path = database(name);
        let store = open(&path);
        let number_path = path.with_extension("copy-number");
        let copy_number = CopyNumber::of(&path);
        let identity = withdrawal("request");
        let call = registration();
        if prepare_first {
            let _ = prepare(&store, &identity).await;
        } else {
            store.register_calls(std::slice::from_ref(&call)).unwrap();
        }
        let number = || {
            std::fs::read_to_string(&number_path)
                .unwrap()
                .parse::<i32>()
                .unwrap()
        };
        let set_zero = || {
            store
                .lock()
                .unwrap()
                .pragma_update(None, "application_id", 0)
                .unwrap();
            std::fs::write(&number_path, "0").unwrap();
        };
        assert_ne!(number(), 0);

        // A known number makes this test prove renewal without comparing two random draws.
        set_zero();
        let copy_path = path.with_file_name("between.db");
        store
            .lock()
            .unwrap()
            .execute("VACUUM INTO ?1", [copy_path.to_str().unwrap()])
            .unwrap();
        let copy = open_sqlite_writer(&copy_path, Default::default()).unwrap();
        assert!(!copy_number.is_older_copy(&copy).unwrap());
        if prepare_first {
            store.register_calls(std::slice::from_ref(&call)).unwrap();
        } else {
            let _ = prepare(&store, &identity).await;
        }
        assert_ne!(number(), 0);
        assert!(copy_number.is_older_copy(&copy).unwrap());
        assert!(!copy_number.is_older_copy(&store.lock().unwrap()).unwrap());

        set_zero();
        let _ = prepare(&store, &identity).await;
        store.register_calls(std::slice::from_ref(&call)).unwrap();
        assert_eq!(number(), 0);
        assert!(!copy_number.is_older_copy(&store.lock().unwrap()).unwrap());
    }
}

#[tokio::test]
async fn a_failed_copy_number_renewal_does_not_create_the_table_and_can_be_retried() {
    let path = database("failed-renewal");
    let store = open(&path);
    let number = path.with_extension("copy-number");
    std::fs::create_dir(&number).unwrap();
    let identity = withdrawal("request");
    assert_eq!(
        store.prepare(identity.clone()).await,
        Err(Error::Unavailable)
    );
    assert!(!table_exists(&store.lock().unwrap()).unwrap());
    std::fs::remove_dir(&number).unwrap();
    let _ = prepare(&store, &identity).await;
    assert_ne!(std::fs::read_to_string(&number).unwrap(), "0");
    assert!(!CopyNumber::of(&path)
        .is_older_copy(&store.lock().unwrap())
        .unwrap());
    assert_eq!(
        rows_on_disk(&path),
        [(identity.key(), "prepared".to_owned())]
    );
}

#[tokio::test]
async fn scan_passes_over_malformed_unknown_and_noncanonical_rows_without_altering_them() {
    let path = database("invalid-mixed");
    let store = open(&path);
    let first = withdrawal("abc");
    let last = withdrawal("abcde");
    let unknown = withdrawal("wxyz");
    let first_claim = prepare(&store, &first).await;
    let last_claim = prepare(&store, &last).await;
    let unknown_claim = prepare(&store, &unknown).await;
    let ready = store.confirm(unknown.clone()).await.unwrap();
    {
        let conn = store.lock().unwrap();
        let mut alternate = first.key();
        alternate.push(0);
        let mut malformed = withdrawal("abcd").key();
        *malformed.last_mut().unwrap() = 0xff;
        for key in [alternate, malformed] {
            conn.execute(
                "INSERT INTO spending_withdrawals VALUES (?1, 'ready')",
                [key],
            )
            .unwrap();
        }
        assert!(conn
            .execute(
                "UPDATE spending_withdrawals SET state='future' WHERE key=?1",
                [unknown.key()]
            )
            .is_err());
        conn.execute_batch("PRAGMA ignore_check_constraints=ON")
            .unwrap();
        conn.execute(
            "UPDATE spending_withdrawals SET state='future' WHERE key=?1",
            [unknown.key()],
        )
        .unwrap();
        conn.execute_batch("PRAGMA ignore_check_constraints=OFF")
            .unwrap();
    }
    let before = rows_on_disk(&path);
    for state in [State::Prepared, State::Ready] {
        let mut cursor = None;
        let mut rows = Vec::new();
        for _ in 0..5 {
            let page = store.list(state, cursor, limit(1)).await.unwrap();
            cursor = page.next;
            assert!(cursor.is_some(), "every inspected row advances the scan");
            rows.extend(page.rows);
        }
        let page = store.list(state, cursor, limit(1)).await.unwrap();
        assert!(page.rows.is_empty());
        assert!(page.next.is_none());
        assert_eq!(
            rows,
            match state {
                State::Prepared => vec![
                    ListedWithdrawal::Prepared(first.clone()),
                    ListedWithdrawal::Invalid,
                    ListedWithdrawal::Invalid,
                    ListedWithdrawal::Invalid,
                    ListedWithdrawal::Prepared(last.clone())
                ],
                State::Ready => vec![
                    ListedWithdrawal::Invalid,
                    ListedWithdrawal::Invalid,
                    ListedWithdrawal::Invalid
                ],
            }
        );
    }
    assert!(store.claim_is_current(first_claim).await.unwrap());
    assert!(store.claim_is_current(last_claim).await.unwrap());
    assert_eq!(store.prepare(unknown.clone()).await, Err(Error::InvalidRow));
    assert_eq!(store.confirm(unknown).await, Err(Error::InvalidRow));
    assert_eq!(
        store.forget_uncommitted(unknown_claim).await,
        Err(Error::InvalidRow)
    );
    assert_eq!(store.acknowledge(ready).await, Err(Error::InvalidRow));
    assert_eq!(rows_on_disk(&path), before);
    drop(store);

    let snapshot = open(&path).capture_prepared().await.unwrap();
    assert_eq!(snapshot.invalid_rows, 3);
    assert_eq!(
        snapshot
            .claims
            .iter()
            .map(Claim::withdrawal)
            .collect::<Vec<_>>(),
        [&first, &last]
    );
    assert_eq!(rows_on_disk(&path), before);
}

#[tokio::test]
async fn full_page_of_invalid_rows_still_leads_to_a_ready_row() {
    let store = open(&database("invalid-full-page"));
    let identity = withdrawal("request");
    let _ = prepare(&store, &identity).await;
    let ready = store.confirm(identity).await.unwrap();
    {
        let conn = store.lock().unwrap();
        for n in 0u8..32 {
            conn.execute(
                "INSERT INTO spending_withdrawals VALUES (?1, 'ready')",
                [vec![0, n]],
            )
            .unwrap();
        }
    }
    let invalid = store.list(State::Ready, None, limit(32)).await.unwrap();
    assert_eq!(invalid.rows.len(), 32);
    assert!(invalid
        .rows
        .iter()
        .all(|row| *row == ListedWithdrawal::Invalid));
    assert!(invalid.next.is_some());
    let rest = store
        .list(State::Ready, invalid.next, limit(32))
        .await
        .unwrap();
    assert_eq!(rest.rows, [ListedWithdrawal::Ready(ready)]);
    assert!(rest.next.is_none());
}

#[tokio::test]
async fn unavailable_reads_are_not_the_end_and_do_not_spend_the_capture() {
    let path = database("capture-failed-read");
    let store = open(&path);
    let identity = withdrawal("request");
    let before = prepare(&store, &identity).await;
    store
        .lock()
        .unwrap()
        .execute_batch(
            "ALTER TABLE spending_withdrawals RENAME TO saved;
         CREATE TABLE spending_withdrawals (unreadable INTEGER);",
        )
        .unwrap();
    assert!(matches!(
        store.list(State::Prepared, None, limit(32)).await,
        Err(Error::Unavailable)
    ));
    assert!(matches!(
        store.capture_prepared().await,
        Err(Error::Unavailable)
    ));
    assert!(store.claim_is_current(before.clone()).await.unwrap());
    store
        .lock()
        .unwrap()
        .execute_batch(
            "DROP TABLE spending_withdrawals;
         ALTER TABLE saved RENAME TO spending_withdrawals;",
        )
        .unwrap();

    let (a, b) = tokio::join!(store.capture_prepared(), store.capture_prepared());
    let captured = match (a, b) {
        (Ok(captured), Err(Error::AlreadyCaptured))
        | (Err(Error::AlreadyCaptured), Ok(captured)) => captured,
        _ => panic!("exactly one capture must succeed"),
    };
    assert_eq!(captured.invalid_rows, 0);
    let [current]: [Claim; 1] = captured.claims.try_into().unwrap();
    assert_eq!(current.withdrawal(), &identity);
    assert!(store.claim_is_current(current.clone()).await.unwrap());
    assert!(!store.claim_is_current(before).await.unwrap());
    drop(store);

    let reopened = open(&path);
    let [recaptured]: [Claim; 1] = reopened
        .capture_prepared()
        .await
        .unwrap()
        .claims
        .try_into()
        .unwrap();
    assert_ne!(recaptured, current);
    assert!(reopened.claim_is_current(recaptured).await.unwrap());
    assert!(!reopened.claim_is_current(current).await.unwrap());
}

#[tokio::test]
async fn driver_start_is_unique_per_store_and_refuses_a_later_capture() {
    let path = database("driver");
    let store = open(&path);
    let other_controller = Arc::clone(&store);
    let (a, b) = tokio::join!(store.start_driver(), other_controller.start_driver());
    assert!(matches!(
        (a, b),
        (Ok(()), Err(Error::DriverStarted)) | (Err(Error::DriverStarted), Ok(()))
    ));
    assert!(matches!(
        store.capture_prepared().await,
        Err(Error::DriverStarted)
    ));
    assert!(!table_exists(&store.lock().unwrap()).unwrap());
    drop(other_controller);
    drop(store);

    let reopened = open(&path);
    let captured = reopened.capture_prepared().await.unwrap();
    assert!(captured.claims.is_empty());
    assert_eq!(captured.invalid_rows, 0);
    reopened.start_driver().await.unwrap();
    assert!(!table_exists(&reopened.lock().unwrap()).unwrap());
}

#[tokio::test]
async fn failed_prepare_leaves_the_previous_claim_current() {
    let path = database("failed-prepare");
    let store = open(&path);
    let identity = withdrawal("request");
    let claim = prepare(&store, &identity).await;
    store.lock().unwrap().busy_timeout(Duration::ZERO).unwrap();
    let contender = open_sqlite_writer(&path, Default::default()).unwrap();
    contender.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(
        store.prepare(identity.clone()).await,
        Err(Error::Unavailable)
    );
    contender.execute_batch("ROLLBACK").unwrap();
    assert_eq!(
        rows_on_disk(&path),
        [(identity.key(), "prepared".to_owned())]
    );
    assert!(store.claim_is_current(claim.clone()).await.unwrap());
    assert_eq!(
        store.forget_uncommitted(claim).await.unwrap(),
        ForgetOutcome::Forgotten
    );
}

#[tokio::test]
async fn failed_commit_rolls_back_promotion_without_ending_the_claim() {
    let path = database("failed-commit");
    let store = open(&path);
    let identity = withdrawal("request");
    let claim = prepare(&store, &identity).await;
    store.lock().unwrap().execute_batch(
        "PRAGMA foreign_keys=ON;
         CREATE TABLE fail_parent (id INTEGER PRIMARY KEY);
         CREATE TABLE fail_child (id INTEGER REFERENCES fail_parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER reject_promotion AFTER UPDATE ON spending_withdrawals BEGIN
             INSERT INTO fail_child VALUES (1);
         END;",
    ).unwrap();
    assert_eq!(
        store.confirm(identity.clone()).await,
        Err(Error::Unavailable)
    );
    assert!(store.claim_is_current(claim).await.unwrap());
    assert!(store
        .list(State::Ready, None, limit(32))
        .await
        .unwrap()
        .rows
        .is_empty());
    drop(store);

    let reopened = open(&path);
    assert_eq!(
        rows_on_disk(&path),
        [(identity.key(), "prepared".to_owned())]
    );
    let orphan_count: u32 = reopened
        .lock()
        .unwrap()
        .query_row("SELECT count(*) FROM fail_child", [], |row| row.get(0))
        .unwrap();
    assert_eq!(orphan_count, 0);
    reopened
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_promotion")
        .unwrap();
    assert_eq!(
        reopened
            .confirm(identity.clone())
            .await
            .unwrap()
            .withdrawal(),
        &identity
    );
}
