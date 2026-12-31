use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use broca_module::store_open::replacement::Outcome;
use broca_protocol::caller::RunFinishReason;
use broca_protocol::request::ModelHandle;
use broca_session_store::backend::SessionBackend;
use broca_session_store::codec::hex;
use broca_session_store::head::{self, SessionTriple};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{
    PartKind, PartRef, QueuedSend, Record, RunEnd, RunStart, SendEnded, SessionAdopted,
    SessionOpening,
};
use broca_session_store::session::moves::{freeze, release, release_to_archive};
use broca_session_store::setup::SetupStore;

use super::*;

mod fenced;

#[derive(Clone, Copy)]
enum Position {
    Local,
    Moving,
    Moved,
    Archived,
}

struct Rig {
    root: PathBuf,
    class: PathBuf,
    store: LocalBackend,
    key: Arc<DeploymentKey>,
    prepared: Prepared,
}

impl Rig {
    fn new(cipher: Cipher) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "replacement-setup-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let class = root.join(StorageClass::Durable.store_dir());
        let store = LocalBackend::for_state_root(&class, &root);
        Self {
            root,
            class,
            store,
            key: Arc::new(DeploymentKey::new(7, &[42; 32]).creating(cipher)),
            prepared: Prepared {
                chats: BTreeMap::new(),
                required_features: BTreeSet::new(),
                unverified_parts: Vec::new(),
            },
        }
    }

    async fn part(&self, bytes: &[u8]) -> (PartRef, String) {
        let key = self.key.setup_key_for(self.key.new_sessions()).unwrap();
        let (part, _) = SetupStore::new(&self.store, &key)
            .put(PartKind::Plan, bytes)
            .await
            .unwrap();
        let name = key.name(&part.digest);
        let path = match self.key.new_sessions() {
            Cipher::None => format!("setup-plain/{}", name.strip_prefix("plain/").unwrap()),
            Cipher::XChaCha20Poly1305 => format!("setup/{name}"),
        };
        (part, path)
    }

    async fn chat(&self, id: u8, records: &[Record]) -> (SessionAddr, SessionTriple) {
        let addr = SessionAddr(hex(&[id; 16]));
        let triple = SessionTriple {
            project_root: "/synthetic/replacement".into(),
            harness: "test-harness".into(),
            session: format!("chat-{id}"),
        };
        let mut session =
            Session::create(&self.store, addr.clone(), triple.clone(), &self.key, false)
                .await
                .unwrap();
        session.append(records, true).await.unwrap();
        (addr, triple)
    }

    async fn ready(&mut self, addr: &SessionAddr, position: Position) {
        let (_, version) = self.store.read_head(addr).await.unwrap().unwrap();
        if !matches!(position, Position::Local) {
            freeze(&self.store, addr, version, "fixture-cut", &self.key)
                .await
                .unwrap();
        }
        match position {
            Position::Moved => release(
                &self.store,
                addr,
                "fixture-cut",
                "receiver",
                None,
                &self.key,
            )
            .await
            .unwrap(),
            Position::Archived => release_to_archive(
                &self.store,
                addr,
                "fixture-cut",
                "00112233445566778899aabbccddeeff",
                &self.key,
            )
            .await
            .unwrap(),
            Position::Local | Position::Moving => {}
        }
        let (bytes, _) = self.store.read_head(addr).await.unwrap().unwrap();
        let (head, _) = head::open(&bytes, &self.key).unwrap();
        self.prepared.chats.insert(
            addr.clone(),
            PreparedChat {
                session_id: head.session_id,
                triple: head.triple,
                residence: head.residence,
                earlier: Vec::new(),
                features: head.features,
                outcome: if matches!(position, Position::Local) {
                    Outcome::Kept { repair: None }
                } else {
                    Outcome::Fenced
                },
            },
        );
    }

    async fn collect(&self) -> Result<BTreeSet<String>, SetupError> {
        collect(
            &self.root,
            &self.prepared,
            Arc::clone(&self.key),
            |_| Ok(()),
        )
        .await
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        // The backend can hold open log handles on Windows.
        let store = std::mem::replace(&mut self.store, LocalBackend::new(&self.class));
        drop(store);
        broca_test_support::remove_rig_dir(&self.root);
    }
}

fn run(id: &str, setup: Vec<PartRef>, title: Option<String>) -> [Record; 2] {
    [
        Record::RunStart(Box::new(RunStart {
            model_follow: None,
            refuse_spend_limit: None,
            run_id: id.into(),
            model: ModelHandle::new("test-provider", "test-model"),
            setup,
            renderer_version: 1,
            named_speaker: None,
            kept_notice: None,
            imported_ids: None,
            render_identity: None,
            message_marks: None,
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: None,
            written_at_ms: None,
            session_class: None,
            retention_secs: None,
            title,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: None,
            run_choices: None,
            origin: None,
            principal: None,
            scope: None,
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
        })),
        Record::RunEnd(RunEnd {
            run_id: id.into(),
            reason: RunFinishReason::Completed,
            usage: None,
            ts_ms: None,
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }),
    ]
}

fn queued(id: &str, setup: Vec<PartRef>) -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        submission_id: id.into(),
        send_id: Some(id.into()),
        input: Vec::new(),
        setup,
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

#[tokio::test]
async fn queue_parts_follow_final_queue_and_a_run_can_keep_the_same_part() {
    for position in [Position::Local, Position::Moving] {
        let mut rig = Rig::new(Cipher::None);
        let (ended, ended_path) = rig.part(b"ended-only").await;
        let (waiting, waiting_path) = rig.part(b"still waiting").await;
        let (kept, kept_path) = rig.part(b"also kept by a run").await;
        let records = [
            run("run", vec![kept.clone()], None).to_vec(),
            vec![
                queued("ended", vec![ended, kept]),
                Record::SendEnded(SendEnded {
                    submission_id: "ended".into(),
                    reason: None,
                }),
                queued("waiting", vec![waiting]),
            ],
        ]
        .concat();
        let (addr, _) = rig.chat(1, &records).await;
        rig.ready(&addr, position).await;
        let expected = BTreeSet::from([kept_path.clone(), waiting_path.clone()]);
        assert_eq!(rig.collect().await.unwrap(), expected);
        fs::remove_file(rig.class.join(ended_path)).unwrap();
        assert_eq!(rig.collect().await.unwrap(), expected);
        fs::remove_file(rig.class.join(waiting_path)).unwrap();
        assert_eq!(rig.collect().await.unwrap(), BTreeSet::from([kept_path]));
    }
}

#[tokio::test]
async fn local_and_moving_chats_require_readable_kept_and_open_plan_parts() {
    for position in [Position::Local, Position::Moving] {
        for opened in [false, true] {
            let mut rig = Rig::new(Cipher::XChaCha20Poly1305);
            let (part, path) = rig.part(b"required plan").await;
            let records = if opened {
                let principal = serde_json::json!({"kind":"reserved","module_id":"test-owner"});
                let scope =
                    serde_json::json!({"owner":principal,"ref":"test-head","scope_epoch":1});
                vec![Record::SessionAdopted(Box::new(SessionAdopted {
                    send_id: "adopt".into(),
                    plan_identity: "test-plan".into(),
                    last_ordinal: None,
                    opening: Some(SessionOpening {
                        import_generation: None,
                        principal,
                        scope,
                        setup: vec![part],
                        manifest: serde_json::json!({"plan_identity":"test-plan"}),
                    }),
                    retention_policy: None,
                    at_ms: Some(1),
                    request_plan_digest: None,
                }))]
            } else {
                run("run", vec![part], None).to_vec()
            };
            let (addr, triple) = rig.chat(1, &records).await;
            rig.ready(&addr, position).await;
            let view = Session::view(&rig.store, addr, &triple, &rig.key)
                .await
                .unwrap();
            assert_eq!(view.operations.owner.opened_plan.is_some(), opened);
            drop(view);
            assert_eq!(rig.collect().await.unwrap(), BTreeSet::from([path.clone()]));
            let path = rig.class.join(path);
            fs::remove_file(&path).unwrap();
            assert_eq!(rig.collect().await, Err(DAMAGED));
            fs::write(&path, b"corrupt payload").unwrap();
            assert_eq!(rig.collect().await, Err(DAMAGED));
            fs::remove_file(&path).unwrap();
            fs::create_dir(&path).unwrap();
            assert_eq!(rig.collect().await, Err(STOPPED));
        }
    }
}

#[tokio::test]
async fn a_loaded_head_key_does_not_hide_an_unavailable_setup_key() {
    let mut rig = Rig::new(Cipher::XChaCha20Poly1305);
    let setup_deployment = DeploymentKey::new(8, &[19; 32]);
    let key = setup_deployment
        .setup_key_for(Cipher::XChaCha20Poly1305)
        .unwrap();
    let (part, _) = SetupStore::new(&rig.store, &key)
        .put(PartKind::Plan, b"under another granted key")
        .await
        .unwrap();
    let name = key.name(&part.digest);
    let (addr, _) = rig.chat(1, &run("run", vec![part], None)).await;
    rig.ready(&addr, Position::Local).await;
    rig.key.set_granted(BTreeSet::from([7, 8]));
    assert_eq!(rig.collect().await, Err(SetupError::KeyUnavailable));
    assert!(rig.key.install(setup_deployment));
    assert_eq!(
        rig.collect().await.unwrap(),
        BTreeSet::from([format!("setup/{name}")])
    );
}

#[tokio::test]
async fn duplicates_keep_exact_local_bytes_only_with_proven_equivalence() {
    let local = Rig::new(Cipher::XChaCha20Poly1305);
    let incoming = Rig::new(Cipher::XChaCha20Poly1305);
    let (_, name) = local.part(b"duplicate content").await;
    let (_, same_name) = incoming.part(b"duplicate content").await;
    let (_, other_name) = incoming.part(b"different content").await;
    assert_eq!(name, same_name);
    let path = local.class.join(&name);
    let left = fs::read(&path).unwrap();
    let right = fs::read(incoming.class.join(&name)).unwrap();
    let other = fs::read(incoming.class.join(other_name)).unwrap();
    assert_ne!(left, right);
    let mut work = 0;
    check_duplicate(&local.key, &name, &left, &right, |delta| {
        work += delta;
        Ok(())
    })
    .unwrap();
    assert_eq!(work, 1);
    assert_eq!(fs::read(path).unwrap(), left);
    assert_eq!(
        check_duplicate(&local.key, &name, &left, &other, |_| Ok(())),
        Err(DAMAGED)
    );
    let wrong = DeploymentKey::new(7, &[99; 32]);
    assert_eq!(
        check_duplicate(&wrong, &name, &left, &right, |_| Ok(())),
        Err(DAMAGED)
    );
    let unloaded = DeploymentKey::unloaded(Some(7));
    unloaded.set_granted(BTreeSet::from([7]));
    assert_eq!(
        check_duplicate(&unloaded, &name, &left, &right, |_| Ok(())),
        Err(SetupError::KeyUnavailable)
    );
    assert_eq!(
        check_duplicate(&local.key, "setup/../invalid", &left, &left, |_| Ok(())),
        Err(DAMAGED)
    );
    assert_eq!(
        check_duplicate(&local.key, &name, &left, &right, |_| Err(
            CheckError::NotFinished
        )),
        Err(STOPPED)
    );
}
