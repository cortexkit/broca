pub(super) use broca_module::store_billing::StoreBilling;
use broca_session_loop::durable::SetupParts;
use broca_session_loop::parts::{DeploymentParts, SetupSource};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Appended;
use broca_store::SqliteStore;
use rusqlite::{Connection, OpenFlags};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Row {
    seq: i64,
    pub id: String,
    pub run: String,
    pub json: String,
}

impl Row {
    pub(super) fn fact(&self) -> UsageExportSegment {
        serde_json::from_str(&self.json).unwrap()
    }
}

pub(super) fn rows(path: &Path) -> Vec<Row> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut statement = db.prepare(
        "SELECT export_seq, fact_id, run_id, segment_json FROM export_facts ORDER BY export_seq",
    ).unwrap();
    statement
        .query_map([], |row| {
            Ok(Row {
                seq: row.get(0)?,
                id: row.get(1)?,
                run: row.get(2)?,
                json: row.get(3)?,
            })
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

pub(super) fn assert_same_facts(original: &[Row], rebuilt: &[Row]) {
    fn by_id(rows: &[Row]) -> BTreeMap<&str, (&str, &str)> {
        let by_id: BTreeMap<_, _> = rows
            .iter()
            .map(|r| (r.id.as_str(), (r.run.as_str(), r.json.as_str())))
            .collect();
        assert_eq!(by_id.len(), rows.len(), "one row per fact id");
        by_id
    }
    assert_eq!(by_id(original), by_id(rebuilt));
}

pub(super) fn empty_index_with_source(path: &Path, source: &str) -> StoreBilling {
    drop(SqliteStore::open(path).unwrap());
    assert!(rows(path).is_empty());
    Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE export_meta SET source_instance_id = ?1 WHERE id = 1",
            [source],
        )
        .unwrap();
    let index = Arc::new(SqliteStore::open(path).unwrap());
    assert_eq!(index.source_instance_id(), source);
    StoreBilling { index }
}

type DiskSession = Session<LocalBackend>;
pub(super) enum Replay<'a> {
    Ordinary,
    Recovery,
    Fork(&'a forks::ForkReplay),
}

pub(super) struct DiskCase<'a> {
    pub rig: &'a SignedOutRig,
    pub bind: BindIdentity,
    pub index_path: PathBuf,
    key: DeploymentKey,
}

impl<'a> DiskCase<'a> {
    pub(super) fn new(rig: &'a SignedOutRig, case: &str) -> Self {
        Self {
            rig,
            bind: BindIdentity::new(&rig.root, "credit-recorder", case),
            index_path: rig.root.join("run-index.db"),
            key: DeploymentKey::new(1, &[7; 32]),
        }
    }

    fn backend(&self) -> LocalBackend {
        LocalBackend::for_state_root(
            self.rig.root.join(broca_records::SESSION_STORAGE_DIR),
            &self.rig.root,
        )
    }

    fn addr(&self) -> SessionAddr {
        SessionAddr(broca_core::session_addr(&self.bind))
    }

    fn triple(&self) -> broca_session_store::head::SessionTriple {
        broca_session_store::head::SessionTriple {
            project_root: self.rig.root.to_str().unwrap().into(),
            harness: "credit-recorder".into(),
            session: self.bind.session.clone(),
        }
    }

    pub(super) async fn create(&self) -> DiskSession {
        Session::create(self.backend(), self.addr(), self.triple(), &self.key, false)
            .await
            .unwrap()
    }

    pub(super) async fn reopen(&self) -> DiskSession {
        Session::load(self.backend(), self.addr(), &self.triple(), &self.key)
            .await
            .unwrap()
    }

    pub(super) fn parts(&self) -> DeploymentParts {
        DeploymentParts::stored(Arc::new(SetupSource {
            backend: self.backend(),
            key: self.key.setup_key(),
        }))
    }

    pub(super) async fn runtime(
        &self,
        billing: StoreBilling,
    ) -> broca_module::store_open::StoreRuntime {
        broca_module::store_open::StoreRuntime::open(
            &self.rig.root,
            DeploymentKey::new(1, &[7; 32]),
            self.rig.executor.clone(),
            Duration::from_secs(60),
        )
        .await
        .unwrap()
        .with_billing(billing)
    }

    pub(super) fn actor(
        &self,
        session: DiskSession,
        billing: Option<StoreBilling>,
    ) -> (Commands, tokio::task::JoinHandle<DiskSession>) {
        let actor = broca_module::store_actor::StoreActor::new(
            self.bind.clone(),
            session,
            self.rig.executor.clone(),
            Box::new(self.parts()),
        )
        .with_storage(SetupParts {
            backend: self.backend(),
            key: self.key.setup_key(),
        });
        let actor = match billing {
            Some(billing) => actor.with_billing(billing),
            None => actor,
        };
        let (commands, receiver) = mpsc::unbounded_channel();
        (commands, tokio::spawn(actor.serve(receiver)))
    }

    pub(super) async fn replay(
        &self,
        source: &str,
        closed: &std::sync::Weak<SqliteStore>,
        runs: &[&str],
        live: &Mutex<Vec<Row>>,
        replay: Replay<'_>,
    ) -> (Vec<Row>, Vec<(u64, Record)>) {
        broca_test_support::wait_until("the original export index closes", || async {
            (closed.strong_count() == 0)
                .then_some(())
                .ok_or_else(|| "an exporter still holds the index".to_owned())
        })
        .await;
        let index = Arc::new(SqliteStore::open(&self.index_path).unwrap());
        assert_eq!(index.source_instance_id(), source);
        let before = rows(&self.index_path);
        let recover_attempt = matches!(replay, Replay::Recovery);
        if recover_attempt {
            assert!(
                before.is_empty(),
                "the durable attempt has not been exported"
            );
        }
        let billing = StoreBilling {
            index: index.clone(),
        };
        let (commands, actor) = self.actor(self.reopen().await, Some(billing.clone()));
        actor_idle(&commands).await;
        drop(commands);
        let session = actor.await.unwrap();
        let durable = rows(&self.index_path);
        for row in &durable {
            assert!(!row.json.contains("\"hold_id\""));
            assert!(!row.json.contains("\"budget_hold\""));
        }
        if !recover_attempt {
            assert_eq!(before, durable, "restart leaves exported rows unchanged");
        }
        assert!(session.operations().billing_owed.is_empty());
        let high_water = index.high_water();
        let parts = self.parts();
        let rebuilt_path = self.rig.root.join("rebuilt-index.db");
        let rebuild = empty_index_with_source(&rebuilt_path, source);
        for run in runs {
            rebuild
                .insert(&session, &self.bind, &parts, run)
                .await
                .unwrap();
            billing
                .insert(&session, &self.bind, &parts, run)
                .await
                .unwrap();
        }
        if let Replay::Fork(fork) = replay {
            fork.replay(self, forks::keep_fork_spend_owed(rebuild))
                .await;
            fork.replay(self, billing).await;
        }
        let rebuilt = rows(&rebuilt_path);
        assert_same_facts(&durable, &rebuilt);
        assert_eq!(
            durable,
            rows(&self.index_path),
            "re-export leaves rows unchanged"
        );
        assert_eq!(index.high_water(), high_water);

        {
            let live = live.lock().unwrap();
            if recover_attempt {
                assert!(live.is_empty(), "the cut case has no live emission");
            }
            for row in live.iter() {
                assert_eq!(durable.iter().find(|stored| stored.id == row.id), Some(row));
            }
        }
        let records = session.records_from(0).await.unwrap();
        (durable, records)
    }
}

/// Keep the run at its durable step boundary until its live attempt is visible in SQLite.
/// This prevents the terminal exporter from supplying the attempt that the test reads here.
pub(super) fn watch_live_attempts(
    session: &mut DiskSession,
    index_path: &Path,
    expected: usize,
) -> Arc<Mutex<Vec<Row>>> {
    let waits = session.append_waits();
    let live = Arc::new(Mutex::new(Vec::new()));
    let observed = live.clone();
    let index_path = index_path.to_owned();
    session.add_append_observer(Box::new(move |appended| {
        let Appended::Records {
            records,
            durable: true,
            ..
        } = appended
        else {
            return;
        };
        for record in records {
            let Record::StepEnd(step) = record else {
                continue;
            };
            let run = step.run_id.clone();
            let live = observed.clone();
            let index_path = index_path.clone();
            waits.push(Box::pin(async move {
                let row = broca_test_support::wait_until("durable live attempt export", || async {
                    let run_rows: Vec<_> = rows(&index_path)
                        .into_iter()
                        .filter(|row| row.run == run)
                        .collect();
                    match run_rows.len().cmp(&expected) {
                        std::cmp::Ordering::Less => Err(format!(
                            "waiting for {expected} live attempts for {run}, got {run_rows:?}"
                        )),
                        std::cmp::Ordering::Equal => {
                            assert!(
                                run_rows.iter().all(|row| matches!(
                                    row.fact(),
                                    UsageExportSegment::Attempt(_)
                                )),
                                "live emission is attempts only"
                            );
                            Ok(run_rows)
                        }
                        std::cmp::Ordering::Greater => {
                            panic!("expected {expected} live attempts for {run}, got {run_rows:?}")
                        }
                    }
                })
                .await;
                live.lock().unwrap().extend(row);
            }));
        }
    }));
    live
}

/// Capture the attempt rows visible when RunEnd becomes durable, before run-end billing.
pub(super) fn watch_before_run_end(
    session: &mut DiskSession,
    index_path: &Path,
) -> Arc<Mutex<Vec<Row>>> {
    let live = Arc::new(Mutex::new(Vec::new()));
    let observed = live.clone();
    let index_path = index_path.to_owned();
    session.add_append_observer(Box::new(move |appended| {
        if matches!(appended, Appended::Records { records, durable: true, .. } if records.iter().any(|record| matches!(record, Record::RunEnd(_)))) {
            *observed.lock().unwrap() = rows(&index_path);
        }
    }));
    live
}
