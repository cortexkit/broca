use std::fs;
use std::path::Path;
use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::request::{GenerationConfig, ModelHandle, ResponseFormat, ToolChoice};
use broca_protocol::{BindIdentity, RunFinishReason};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::{self, Head, Residence, SessionTriple};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{
    Input, PartKind, PartRef, Placement, QueuedSend, Record, RunStart,
};
use broca_session_store::session::moves::{freeze, release, release_to_archive};
use broca_session_store::session::{Session, SessionView};
use broca_session_store::setup::SetupStore;
use broca_store::SqliteStore;
use serde_json::json;

use super::super::candidate::{KeyStatus, PreparationKeys};
use super::super::exchange::ProjectionDirection;
use super::rig::{snapshot, Attempt, Rig, AT, INDEX};

mod history;
mod missing_key;
mod outgoing_fixture;
mod place_preparation;
mod return_chats;
pub(super) use return_chats::delivered;

pub(super) fn deployment(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(9, &[17; 32]).creating(cipher)
}

pub(super) struct Chat {
    pub addr: SessionAddr,
    triple: SessionTriple,
}

impl Chat {
    pub fn triple(&self) -> &SessionTriple {
        &self.triple
    }

    pub async fn create(class: &Path, name: &str, key: &DeploymentKey, records: &[Record]) -> Self {
        let bind = BindIdentity::new("/fixture/old-project", "broca", name);
        let addr = SessionAddr(broca_core::session_addr(&bind));
        let triple = broca_module::store_open::triple(&bind);
        let mut writer = Session::create(
            LocalBackend::new(class),
            addr.clone(),
            triple.clone(),
            key,
            false,
        )
        .await
        .unwrap();
        if !records.is_empty() {
            writer.append(records, true).await.unwrap();
        }
        writer.close().await.unwrap();
        Self { addr, triple }
    }

    pub async fn view(&self, class: &Path, key: &DeploymentKey) -> SessionView<LocalBackend> {
        Session::view(
            LocalBackend::new(class),
            self.addr.clone(),
            &self.triple,
            key,
        )
        .await
        .unwrap()
    }

    pub(super) fn head(&self, class: &Path, key: &DeploymentKey) -> Head {
        let (bytes, _) = LocalBackend::new(class)
            .read_stored_head(&self.addr)
            .unwrap()
            .unwrap();
        head::open(&bytes, key).unwrap().0
    }
}

pub(super) fn turn(setup: Vec<PartRef>) -> [Record; 3] {
    let message =
        |text: &str| Message::new(Role::User, vec![ContentBlock::Text { text: text.into() }]);
    let run_id = "turn-in-backup";
    [
        Record::RunStart(Box::new(RunStart {
            model_follow: None,
            refuse_spend_limit: None,
            run_id: run_id.into(),
            model: ModelHandle::new("fixture", "fixture"),
            setup,
            renderer_version: 1,
            named_speaker: None,
            kept_notice: None,
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: None,
            written_at_ms: None,
            session_class: None,
            retention_secs: None,
            title: None,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: None,
            run_choices: Some(json!({"config": {
                "tools": [],
                "tool_choice": ToolChoice::default(),
                "generation": GenerationConfig::default(),
                "response_format": ResponseFormat::default(),
                "context_epoch": 0
            }})),
            origin: None,
            principal: None,
            scope: None,
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
            imported_ids: None,
            render_identity: None,
            message_marks: None,
        })),
        Record::Input(Input {
            run_id: run_id.into(),
            placement: Placement::RunInput,
            message: Arc::new(message("keep this turn")),
            written_at_ms: None,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: vec![],
            media: vec![],
        }),
        Record::QueuedSend(QueuedSend {
            wait_for_account: None,
            replaces_send_id: None,
            refuse_spend_limit: None,
            submission_id: "do-not-run".into(),
            input: vec![message("do not send")],
            media: vec![],
            setup: vec![],
            named_speaker: None,
            kept_notice: None,
            message_marks: None,
            send_id: None,
            written_at_ms: Some(4),
            ts_ms: None,
            request: None,
            receipt: None,
            delivery: None,
        }),
    ]
}

#[tokio::test]
async fn real_plain_and_encrypted_chats_acknowledge_without_activating_backup_work() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        Chat::create(&rig.live(), "local", &key, &turn(vec![])).await;
        let old = snapshot(&rig.live());
        let incoming = Chat::create(&rig.entry(), "incoming", &key, &turn(vec![])).await;
        let before = incoming.view(&rig.entry(), &key).await;
        assert_eq!(before.operations.queue.len(), 1);
        assert!(before.operations.run.as_ref().unwrap().finished.is_none());
        rig.seal();
        let backup = snapshot(&rig.backup);
        for class in [StorageClass::Ordinary, StorageClass::Ephemeral] {
            let root = class.store_root(&rig.state);
            fs::create_dir_all(&root).unwrap();
            fs::write(root.join("unrelated"), class.store_dir()).unwrap();
        }
        fs::write(
            rig.state.join("unrelated-sentinel"),
            b"not transaction evidence",
        )
        .unwrap();
        let index = SqliteStore::open(rig.state.join(INDEX)).unwrap();
        let sql = rusqlite::Connection::open(rig.state.join(INDEX)).unwrap();
        let usage = r#"{"input_tokens":42}"#;
        sql.execute(
            "INSERT INTO export_facts(fact_id, run_id, segment_json) VALUES ('fixture-fact', 'local-run', ?1)",
            [usage],
        ).unwrap();

        rig.place().await.unwrap();
        assert_eq!(snapshot(&rig.live()), old);
        let run = Attempt {
            keys: Some(&|| {
                Ok(PreparationKeys {
                    deployment: Arc::new(deployment(cipher)),
                    status: KeyStatus::Settled,
                    absent: Default::default(),
                })
            }),
            project: Some(&|direction| {
                assert_eq!(direction, ProjectionDirection::Installed);
                assert_eq!(
                    incoming.head(&rig.live(), &key).session_id,
                    before.head().session_id
                );
                Ok(())
            }),
            ..Attempt::default()
        };
        rig.start(&run).await.unwrap();
        assert_eq!(run.counts(), (2, 1, 1));
        let required = run.required.get().unwrap();
        if cipher == Cipher::None {
            assert!(required.is_empty());
        } else {
            assert_eq!(required, &std::collections::BTreeSet::from([vec![9]]));
        }
        rig.acknowledged();
        let live = snapshot(&rig.live());
        for (path, data) in &old {
            assert_eq!(live.get(path), Some(data), "{path}");
        }
        assert_eq!(snapshot(&rig.previous()), old);
        assert_eq!(snapshot(&rig.backup), backup);
        for class in [StorageClass::Ordinary, StorageClass::Ephemeral] {
            assert_eq!(
                snapshot(&class.store_root(&rig.state)),
                [("unrelated".into(), class.store_dir().as_bytes().to_vec())].into()
            );
        }
        assert_eq!(
            fs::read(rig.state.join("unrelated-sentinel")).unwrap(),
            b"not transaction evidence"
        );
        assert_eq!(
            sql.query_row(
                "SELECT segment_json FROM export_facts WHERE fact_id = 'fixture-fact'",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
            usage
        );
        drop(sql);
        drop(index);

        let after = incoming.view(&rig.live(), &key).await;
        assert_eq!(after.head().triple, before.head().triple);
        assert_eq!(after.head().session_id, before.head().session_id);
        assert!(after.operations.queue.is_empty());
        assert!(after.operations.billing_owed.is_empty());
        let records = after.open_log_records().await.unwrap();
        let old_records = before.open_log_records().await.unwrap();
        assert_eq!(&records[..old_records.len()], old_records);
        let appended = &records[old_records.len()..];
        assert!(appended.iter().any(
            |(_, r)| matches!(r, Record::RunEnd(end) if end.reason == RunFinishReason::Interrupted)
        ));
        assert!(appended
            .iter()
            .any(|(_, r)| matches!(r, Record::SendEnded(r) if r.submission_id == "do-not-run")));
        assert_eq!(
            appended
                .iter()
                .filter_map(|(_, r)| match r {
                    Record::RestoreBoundary(b) => Some(b.at_ms),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            [AT]
        );
        assert!(appended
            .iter()
            .all(|(_, r)| !matches!(r, Record::RunStart(_) | Record::QueuedSend(_))));
    }
}

#[tokio::test]
async fn both_index_writes_survive_an_interruption_before_acknowledgement() {
    use super::{cut_at, STOP};

    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let local = Chat::create(&rig.live(), "local", &key, &[]).await;
        let incoming = Chat::create(&rig.entry(), "incoming", &key, &[]).await;
        rig.seal();
        let path = rig.state.join(INDEX);
        drop(SqliteStore::open(&path).unwrap());
        // Inspect the committed rows before retrying. Normal startup rebuilds the
        // chat index from disk and could hide a missed write.
        let addresses = || {
            let db = rusqlite::Connection::open_with_flags(
                &path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let mut query = db
                .prepare("SELECT address FROM agent_data_session_ref")
                .unwrap();
            query
                .query_map([], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<Result<std::collections::BTreeSet<_>, _>>()
                .unwrap()
        };
        assert!(addresses().is_empty());
        rig.place().await.unwrap();
        let installed = std::collections::BTreeSet::from([local.addr.0.clone(), incoming.addr.0]);
        let original = std::collections::BTreeSet::from([local.addr.0]);
        {
            let _cut = cut_at("after installed callback");
            let start = Attempt {
                keys: Some(&|| {
                    Ok(PreparationKeys {
                        deployment: Arc::new(deployment(cipher)),
                        status: KeyStatus::Settled,
                        absent: Default::default(),
                    })
                }),
                ..Attempt::default()
            };
            assert_eq!(rig.start(&start).await, Err(STOP));
            assert_eq!(start.counts(), (2, 1, 1));
        }
        rig.pending();
        assert_eq!(addresses(), installed);
        rig.start(&Attempt::default()).await.unwrap();
        rig.acknowledged();
        assert_eq!(addresses(), installed);
        use crate::store_replacement::command::UndoOutcome;
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        assert_eq!(addresses(), installed);
        {
            let _cut = cut_at("return markers removed");
            let keys = || {
                Ok(PreparationKeys {
                    deployment: Arc::new(deployment(cipher)),
                    status: KeyStatus::Settled,
                    absent: Default::default(),
                })
            };
            let run = Attempt {
                keys: Some(&keys),
                ..Attempt::default()
            };
            assert_eq!(rig.start_return(&run, AT + 1).await, Err(STOP));
        }
        assert!(rig.sentinel().is_file());
        assert_eq!(addresses(), original);
        rig.start_return(&Attempt::default(), AT + 2).await.unwrap();
        rig.acknowledged();
        assert_eq!(addresses(), original);
    }
}

#[tokio::test]
async fn eligible_moving_chat_settles_and_departed_chats_keep_their_fences() {
    let rig = Rig::new(false);
    let key = deployment(Cipher::None);
    let class = rig.entry();
    let backend = LocalBackend::new(&class);
    let setup_key = key.setup_key_for(Cipher::None).unwrap();
    let mut chats = vec![];
    for (name, complete) in [
        ("moving", true),
        ("moved", true),
        ("archived", true),
        ("moved-incomplete", false),
        ("archived-incomplete", false),
    ] {
        let (kind, bytes) = if name == "moving" {
            (PartKind::Tools, b"[]".as_slice())
        } else {
            (PartKind::Plan, name.as_bytes())
        };
        let (part, _) = SetupStore::new(&backend, &setup_key)
            .put(kind, bytes)
            .await
            .unwrap();
        let filename = setup_key.name(&part.digest);
        let part_path = Path::new("setup-plain").join(filename.strip_prefix("plain/").unwrap());
        let chat = Chat::create(&class, name, &key, &turn(vec![part])).await;
        let (_, version) = backend.read_stored_head(&chat.addr).unwrap().unwrap();
        freeze(&backend, &chat.addr, version, "fixture-fence", &key)
            .await
            .unwrap();
        if name.starts_with("moved") {
            release(
                &backend,
                &chat.addr,
                "fixture-fence",
                "receiver",
                None,
                &key,
            )
            .await
            .unwrap();
            assert!(matches!(
                chat.head(&class, &key).residence,
                Residence::Moved(_)
            ));
        } else if name.starts_with("archived") {
            release_to_archive(
                &backend,
                &chat.addr,
                "fixture-fence",
                "00112233445566778899aabbccddeeff",
                &key,
            )
            .await
            .unwrap();
            assert!(matches!(
                chat.head(&class, &key).residence,
                Residence::Archived(_)
            ));
        } else {
            assert!(matches!(
                chat.head(&class, &key).residence,
                Residence::Moving(_)
            ));
        }
        if !complete {
            fs::remove_file(class.join(&part_path)).unwrap();
        }
        let fence = chat.head(&class, &key).residence;
        chats.push((chat, fence, part_path, complete));
    }
    rig.seal();
    rig.place().await.unwrap();
    rig.start(&Attempt::default()).await.unwrap();
    rig.acknowledged();
    for (chat, fence, part_path, complete) in chats {
        if matches!(fence, Residence::Moving(_)) {
            let view = chat.view(&rig.live(), &key).await;
            assert_eq!(view.head().residence, Residence::Local(()));
            assert!(view.operations.run.as_ref().unwrap().finished.is_some());
            assert!(matches!(
                view.ledger_tail_until(|record| matches!(record, Record::RestoreBoundary(_)))
                    .await
                    .unwrap()
                    .last(),
                Some((_, Record::RestoreBoundary(_)))
            ));
        } else {
            assert_eq!(chat.head(&rig.live(), &key).residence, fence);
        }
        assert_eq!(rig.live().join(part_path).is_file(), complete);
    }
}
