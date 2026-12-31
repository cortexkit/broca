use super::*;
use crate::actor::SendPlan;
use crate::opener::DefaultOpener;
use crate::person_media::STAGING_ATTEMPTS;
use crate::registry::{ActorHandle, CreationCheck, LineageOpener, OpenError, RegistryHandle};
use crate::store_actor::differential::{core, head_scope};
use crate::store_actor::tests::{executor, plan_manifest, request, text_step, Inventory};
use broca_core::media_uploads::Uploads;
use broca_core::provider::StubProvider;
use broca_core::run::CatalogWithdrawn;
use broca_core::scope_admission::OwnerMismatch;
use broca_protocol::{BindPrincipal, SendScope};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::SessionAddr;
use broca_session_store::keys::DeploymentKey;
use broca_store::session_address::ScopeReservation;
use cortexkit_role_llm_runner::attachments::UploadBeginRequest;
use serde_json::{json, Value};
use std::path::PathBuf;

mod lease;

const IDLE_TTL: Duration = Duration::from_secs(60);

struct Rig {
    dir: PathBuf,
    guarded: BindIdentity,
    unrelated: BindIdentity,
    provider: StubProvider,
    runtime: Arc<StoreRuntime>,
    opener: Arc<DefaultOpener<FileLeaseStore>>,
    registry: LineageRegistry,
}

impl Rig {
    async fn new(list: Option<Arc<dyn SendListCheck>>) -> Self {
        Self::with_runs(list, 1).await
    }

    async fn with_runs(list: Option<Arc<dyn SendListCheck>>, runs: usize) -> Self {
        Self::from_snapshot(list, None, Cipher::None, runs).await
    }

    async fn from_snapshot(
        list: Option<Arc<dyn SendListCheck>>,
        outgoing: Option<(BindIdentity, Snapshot)>,
        cipher: Cipher,
        runs: usize,
    ) -> Self {
        let dir = super::super::super::scratch_dir();
        std::fs::create_dir_all(&dir).unwrap();
        broca_core::media_uploads::create_upload_directories(&dir).unwrap();
        let chat = |name| BindIdentity::new(dir.join("project"), "store-actor", name);
        let guarded = chat("replaced");
        let unrelated = chat("unrelated");
        let (guarded, snapshot) = match outgoing {
            Some(given) => given,
            None => {
                let batch =
                    verified_batch(&triple(&guarded), &[("displaced", "prefrontal-core")]).await;
                (guarded, Snapshot::new([batch]))
            }
        };
        let steps = (1..=runs)
            .map(|id| text_step(&format!("a{id}"), "done"))
            .collect();
        let mut store = executor(steps, None);
        store.provider.render_config = Some(image_render_config());
        store.planes.send_list = list;
        let provider = store.provider.inner.clone();
        let executor: Arc<dyn RunExecutor> = Arc::new(Executor { store });
        let runtime = Arc::new(
            StoreRuntime::open(
                &dir,
                DeploymentKey::new(1, &[7; 32]).creating(cipher),
                Arc::clone(&executor),
                IDLE_TTL,
            )
            .await
            .unwrap()
            .with_outgoing_receipts(snapshot),
        );
        let opener = Arc::new(
            DefaultOpener::new(
                Arc::new(FileLeaseStore::new(dir.join("leases"))),
                executor,
                Arc::new(StoreSlot::loaded(Arc::clone(&runtime))),
            )
            .with_idle_ttl(IDLE_TTL),
        );
        let registry = LineageRegistry::new(opener.clone());
        Self {
            dir,
            guarded,
            unrelated,
            provider,
            runtime,
            opener,
            registry,
        }
    }

    fn upload(&self, chat: &BindIdentity) -> String {
        let uploads = Uploads::at(&self.dir);
        let png = bytes_of(PNG);
        let now = crate::person_media::now_seconds();
        let upload = uploads
            .begin(
                chat,
                &UploadBeginRequest::new("image/png", png.len() as u64, digest(&png)),
                now,
            )
            .unwrap();
        let id = upload.upload_id;
        uploads.append(chat, &id, 0, &png, now).unwrap();
        uploads.commit(chat, &id, now).unwrap();
        id
    }

    fn assert_absent(&self, chat: &BindIdentity) {
        self.assert_no_chat(chat);
        assert!(self.provider.calls().is_empty());
    }

    fn assert_no_chat(&self, chat: &BindIdentity) {
        assert!(!self.runtime.holds(chat).unwrap());
        assert!(self.registry.slot_state(chat).is_none());
        let addr = SessionAddr(broca_core::session_addr(chat));
        for class in StorageClass::ALL {
            let root = class.store_root(&self.dir);
            for kind in ["heads", "logs", "objects"] {
                assert!(
                    !root.join(kind).join(&addr.0).exists(),
                    "unexpected {kind} for {chat:?}"
                );
            }
        }
    }

    fn assert_upload_unspent(&self, id: &str) {
        assert!(!self.dir.join("media-uploads/sent").join(id).exists());
    }

    async fn close(self) {
        let dir = self.dir.clone();
        assert!(self.registry.stop_and_seal().await);
        drop(self);
        broca_test_support::remove_rig_dir(&dir);
    }
}

fn principal(module: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module.into(),
    }
}

#[tokio::test]
async fn fresh_chat_after_displacement_does_not_alias_an_old_run() {
    use crate::serve::SendResponse;
    use crate::store_status::outgoing::Fingerprints;
    use broca_session_store::session::Session;
    let mut duplicates = Vec::new();
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let old = Rig::from_snapshot(None, None, cipher, 1).await;
        let key = &old.unrelated;
        let first = || send(key, "shared", photo("earlier", &[]));
        let SendResponse::Active {
            run_id: original, ..
        } = ServeHandler::send(&old.registry, first()).await.unwrap()
        else {
            panic!("initial send")
        };
        idle(&old.registry, key).await;
        assert_eq!(old.provider.calls().len(), 1);
        assert!(old.registry.stop_and_seal().await);
        let addr = SessionAddr(broca_core::session_addr(key));
        let class = old.runtime.class_of(key).unwrap().unwrap();
        let view = Session::view(
            old.runtime.class_backend(class),
            addr.clone(),
            &triple(key),
            old.runtime.deployment(),
        )
        .await
        .unwrap();
        let old_id = view.head().session_id;
        assert!(view.head().replacement_history().is_none());
        let receipts = Fingerprints::collect(&view).await.unwrap();
        assert!(receipts.contains(&core(), "shared").unwrap());
        let other = principal("other-module");
        assert!(!receipts.contains(&other, "shared").unwrap());
        drop(view);
        let after = Rig::from_snapshot(
            None,
            Some((key.clone(), Snapshot::new([receipts]))),
            cipher,
            1,
        )
        .await;
        let repeated = ServeHandler::send(&after.registry, first()).await;
        assert!(
            matches!(repeated, Err(ServeError::ReplacedChatOutcomeUnknown)),
            "{repeated:?}"
        );
        after.assert_absent(key);
        let fresh = || {
            let mut input = photo("new question", &[]);
            input.scope = head_scope(other.clone());
            input.principal = Some(other.clone());
            send(key, "shared", input)
        };
        let SendResponse::Active { run_id: new, .. } =
            ServeHandler::send(&after.registry, fresh()).await.unwrap()
        else {
            panic!("allowed different sender")
        };
        idle(&after.registry, key).await;
        let repeat = ServeHandler::send(&after.registry, fresh()).await;
        assert!(
            matches!(&repeat, Ok(SendResponse::Finished { run_id, .. }) if run_id == &new),
            "{repeat:?}"
        );
        assert_eq!(after.provider.calls().len(), 1);
        let view = Session::view(
            after.runtime.class_backend(class),
            addr,
            &triple(key),
            after.runtime.deployment(),
        )
        .await
        .unwrap();
        assert_ne!(old_id, view.head().session_id);
        assert!(view.head().replacement_history().is_some());
        assert_eq!(
            crate::send_fate::fresh_keyed_run_id(view.head(), "shared", 0, None).0,
            new
        );
        drop(view);
        after.close().await;
        let dir = old.dir.clone();
        drop(old);
        broca_test_support::remove_rig_dir(&dir);
        if original == new {
            duplicates.push(cipher);
        }
    }
    assert!(
        duplicates.is_empty(),
        "a new sender at a missing address received the previous run's ID: {duplicates:?}"
    );
}

#[tokio::test]
async fn discarded_first_sends_keep_their_admission_only_within_the_same_exchange() {
    use broca_session_store::{backend::MemoryBackend, session::Session};
    use std::num::NonZeroU128;
    let subject = BindIdentity::new("/project", "store-actor", "replaced");
    let triple = triple(&subject);
    let addr = SessionAddr(broca_core::session_addr(&subject));
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let key = DeploymentKey::new(1, &[7; 32]).creating(cipher);
        let backend = MemoryBackend::default();
        let mut identities = Vec::new();
        for (exchange, generation) in [(1, 0), (1, 0), (2, 0), (2, 1)] {
            let snapshot = Snapshot::for_exchange(
                NonZeroU128::new(exchange).unwrap(),
                [verified_batch(&triple, &[("displaced", "prefrontal-core")]).await],
            );
            let history = snapshot.history_for_creation(&triple, generation);
            let mut other = triple.clone();
            other.project_root = "/another-project".into();
            assert_ne!(history, snapshot.history_for_creation(&other, generation));
            let session = Session::create_after_replacement(
                &backend,
                addr.clone(),
                triple.clone(),
                &key,
                0,
                history,
            )
            .await
            .unwrap();
            let run =
                crate::send_fate::fresh_keyed_run_id(session.head(), "fresh", generation, None);
            assert_ne!(
                run,
                crate::send_fate::generation_keyed_run_id(session.head(), "fresh", generation)
            );
            identities.push((session.head().session_id, history, run));
            session.discard().await.unwrap();
        }
        assert_ne!(identities[0].0, identities[1].0);
        assert_eq!(identities[0].1, identities[1].1);
        assert_eq!(identities[0].2, identities[1].2);
        for change in identities[1..].windows(2) {
            assert_ne!(change[0].1, change[1].1);
            assert_ne!(change[0].2, change[1].2);
        }
    }
}

fn plan(declaration: Value) -> SendPlan {
    SendPlan {
        identity: "first-plan".into(),
        manifest: Some(Arc::new(plan_manifest("first-plan", declaration))),
        model_check: None,
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn displaced_incoming_name_refuses_first_send_and_lease_recheck_without_work() {
    use crate::store_status::outgoing::tests::verified_named_batch;
    use broca_session_store::{head::SessionTriple, OpeningAgentId};

    for (lease, succession) in [(false, false), (false, true), (true, false), (true, true)] {
        let name = OpeningAgentId::new("agent_old_head").unwrap();
        let batch = verified_named_batch(
            &SessionTriple {
                project_root: "/old-folder".into(),
                harness: "store-actor".into(),
                session: "old-session".into(),
            },
            &name,
            &[("displaced", core())],
        )
        .await;
        let guarded = BindIdentity::new("/fixture", "store-actor", "replaced");
        let rig = Rig::from_snapshot(
            None,
            Some((guarded, Snapshot::new([batch]))),
            Cipher::None,
            1,
        )
        .await;
        let key = &rig.unrelated;
        let upload = (!lease).then(|| rig.upload(key));
        let mut input = photo("retry", &upload.as_deref().into_iter().collect::<Vec<_>>());
        let mut send_plan = None;
        if succession {
            let successor = principal("successor");
            input.scope = head_scope(successor.clone());
            input.principal = Some(successor);
            send_plan = Some(plan(
                json!({"senders": [{"module": "successor", "succeeds": "prefrontal"}]}),
            ));
        }
        if lease {
            // An internal send with no attachments has no preliminary absence decision.
            input.scope = SendScope::Internal;
            assert!(input.content.is_empty());
        }
        let mut retry = send(key, "displaced", input);
        retry.opening_agent_id = Some(name);
        retry.plan = send_plan;
        let before = STAGING_ATTEMPTS.get();
        let answer = Box::pin(ServeHandler::send(&rig.registry, retry)).await;
        assert!(
            matches!(answer, Err(ServeError::ReplacedChatOutcomeUnknown)),
            "{answer:?}"
        );
        assert_eq!(
            rig.runtime.outgoing_receipt_counts(),
            (1, 1 + usize::from(succession))
        );
        assert_eq!(STAGING_ATTEMPTS.get(), before);
        rig.assert_absent(key);
        if let Some(upload) = upload.as_deref() {
            rig.assert_upload_unspent(upload);
        }
        let result = Box::pin(ServeHandler::send(
            &rig.registry,
            send(key, "fresh", photo("fresh", &[])),
        ))
        .await;
        assert!(result.is_ok(), "{result:?}");
        idle(&rig.registry, key).await;
        assert_eq!(rig.provider.calls().len(), 1);
        rig.close().await;
    }
}

async fn displaced_folder_trial(folder_changed: bool) {
    let rig = Rig::new(None).await;
    let chat = if folder_changed {
        BindIdentity::new(rig.dir.join("new-folder"), "store-actor", "replaced")
    } else {
        rig.guarded.clone()
    };
    let upload = rig.upload(&chat);
    let input = photo("retry", &[&upload]);
    let before = STAGING_ATTEMPTS.get();
    let answer = ServeHandler::send(&rig.registry, send(&chat, "displaced", input.clone())).await;
    if answer.is_ok() {
        idle(&rig.registry, &chat).await;
    }
    assert!(
        matches!(answer, Err(ServeError::ReplacedChatOutcomeUnknown)),
        "authorized repeat must be refused, got {answer:?} ({} provider calls)",
        rig.provider.calls().len()
    );
    assert_eq!(STAGING_ATTEMPTS.get(), before);
    rig.assert_absent(&chat);
    rig.assert_upload_unspent(&upload);

    ServeHandler::send(&rig.registry, send(&chat, "fresh", input))
        .await
        .unwrap();
    idle(&rig.registry, &chat).await;
    assert_eq!(rig.provider.calls().len(), 1);
    assert!(rig.dir.join("media-uploads/sent").join(upload).exists());
    let triple = triple(&chat);
    let expected = rig
        .runtime
        .outgoing_receipts()
        .unwrap()
        .history_for_creation(&triple, 0);
    let class = rig.runtime.class_of(&chat).unwrap().unwrap();
    let view = broca_session_store::session::Session::view(
        rig.runtime.class_backend(class),
        SessionAddr(broca_core::session_addr(&chat)),
        &triple,
        rig.runtime.deployment(),
    )
    .await
    .unwrap();
    assert_eq!(view.head().replacement_history(), Some(expected));
    drop(view);
    rig.close().await;
}

#[tokio::test]
async fn displaced_preliminary_refuses_the_same_send_after_only_the_folder_changes() {
    displaced_folder_trial(true).await;
}

#[tokio::test]
async fn displaced_preliminary_refuses_the_same_send_at_the_unchanged_address() {
    displaced_folder_trial(false).await;
}

#[tokio::test]
async fn displaced_preliminary_refuses_the_fetched_predecessor_before_staging_or_creating() {
    let rig = Rig::new(None).await;
    let key = &rig.guarded;
    let upload = rig.upload(key);
    let mut request = photo("retry", &[&upload]);
    let successor = principal("successor");
    request.scope = head_scope(successor.clone());
    request.principal = Some(successor);
    let fetched = plan(json!({"senders": [{"module": "successor", "succeeds": "prefrontal"}]}));
    let mut retry = send(key, "displaced", request.clone());
    retry.plan = Some(fetched.clone());
    let before = STAGING_ATTEMPTS.get();
    let error = ServeHandler::send(&rig.registry, retry).await;
    assert!(
        matches!(error, Err(ServeError::ReplacedChatOutcomeUnknown)),
        "{error:?}"
    );
    assert_eq!(STAGING_ATTEMPTS.get(), before);
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (1, 2));
    rig.assert_absent(key);
    rig.assert_upload_unspent(&upload);

    let mut fresh = send(key, "fresh", request);
    fresh.plan = Some(fetched);
    ServeHandler::send(&rig.registry, fresh).await.unwrap();
    idle(&rig.registry, key).await;
    assert!(rig.runtime.holds(key).unwrap());
    assert_eq!(rig.provider.calls().len(), 1);
    assert!(rig.dir.join("media-uploads/sent").join(upload).exists());
    rig.close().await;
}

#[tokio::test]
async fn displaced_preliminary_preserves_reservation_and_scope_refusals_with_attachments() {
    let rig = Rig::new(None).await;
    let key = &rig.guarded;
    let upload = rig.upload(key);
    let before = STAGING_ATTEMPTS.get();
    for (with_tools, fetched) in [(false, None), (true, None), (false, Some(plan(json!({}))))] {
        let mut wrong_owner = photo("retry", &[&upload]);
        wrong_owner.scope = head_scope(principal("another-owner"));
        if with_tools {
            wrong_owner.tools = request("").tools;
        }
        let mut retry = send(key, "displaced", wrong_owner);
        retry.plan = fetched;
        let error = ServeHandler::send(&rig.registry, retry).await;
        assert!(
            matches!(
                error,
                Err(ServeError::ScopeRefused(broca_core::ScopeRefusal::OwnerMismatch(ref mismatch)))
                    if matches!(**mismatch, OwnerMismatch::NotTheOwner { .. })
            ),
            "{error:?}"
        );
    }
    let authorized = send(key, "displaced", photo("retry", &[&upload]));
    let error = ServeHandler::send(&rig.registry, authorized).await;
    assert!(
        matches!(error, Err(ServeError::ReplacedChatOutcomeUnknown)),
        "{error:?}"
    );
    assert_eq!(STAGING_ATTEMPTS.get(), before);
    assert_eq!(
        rig.runtime.outgoing_receipt_counts(),
        (1, 1),
        "another owner is refused before the replaced chats are read"
    );

    let inventory = Inventory::open(&rig.dir, &rig.dir);
    rig.registry
        .set_session_address_inventory(inventory.store.clone());
    inventory.reserve(
        key,
        Some(&ScopeReservation {
            owner: core(),
            scope_ref: "another-scope".into(),
        }),
    );
    let retry = send(key, "displaced", photo("retry", &[&upload]));
    let error = ServeHandler::send(&rig.registry, retry).await;
    assert!(
        matches!(
            error,
            Err(ServeError::ScopeRefused(broca_core::ScopeRefusal::OwnerMismatch(ref mismatch)))
                if matches!(**mismatch, OwnerMismatch::Reserved { .. })
        ),
        "{error:?}"
    );
    assert_eq!(STAGING_ATTEMPTS.get(), before);
    assert_eq!(
        rig.runtime.outgoing_receipt_counts(),
        (1, 1),
        "reservation is checked first"
    );
    rig.assert_absent(key);
    rig.assert_upload_unspent(&upload);
    drop(inventory);
    rig.close().await;
}

#[derive(Default)]
struct RefusedList(AtomicUsize);

#[async_trait::async_trait]
impl SendListCheck for RefusedList {
    fn permitted_for(&self) -> Option<Duration> {
        None
    }

    fn list_id(&self) -> Option<String> {
        None
    }

    async fn may_admit(&self, _: Duration) -> Result<(), RunError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Err(RunError::CatalogWithdrawn(CatalogWithdrawn { cause: None }))
    }
}

fn assert_list_refusal<T: std::fmt::Debug>(reply: Result<T, ServeError>) {
    assert!(
        matches!(
            reply,
            Err(ServeError::CatalogWithdrawn(CatalogWithdrawn {
                cause: None
            }))
        ),
        "{reply:?}"
    );
}

#[tokio::test]
async fn displaced_preliminary_beats_only_the_creation_list_checks() {
    let list = Arc::new(RefusedList::default());
    let rig = Rig::new(Some(list.clone())).await;
    let key = &rig.guarded;
    let upload = rig.upload(key);
    let mut retry = send(key, "displaced", photo("retry", &[&upload]));
    retry.plan = Some(plan(json!({})));
    assert_list_refusal(
        rig.registry
            .check_creating_send_list(
                key,
                retry.send_id.as_deref(),
                retry.request.principal.as_ref(),
                &retry.request.scope,
                &retry.list_wait,
            )
            .await,
    );
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (0, 0));
    assert_eq!(list.0.load(Ordering::Relaxed), 1);
    // The adapter would stop at the earlier refusal. Exercise a send that reached the handler
    // independently, with its own list wait.
    retry.list_wait = Default::default();
    let before = STAGING_ATTEMPTS.get();
    let error = ServeHandler::send(&rig.registry, retry).await;
    assert!(
        matches!(error, Err(ServeError::ReplacedChatOutcomeUnknown)),
        "{error:?}"
    );
    assert_eq!(list.0.load(Ordering::Relaxed), 1);
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (1, 1));

    assert_list_refusal(
        ServeHandler::send(
            &rig.registry,
            send(key, "fresh", photo("fresh", &[&upload])),
        )
        .await,
    );
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (2, 2));
    // For an unrelated chat even an invalid attachment still loses to the list refusal.
    assert_list_refusal(
        ServeHandler::send(
            &rig.registry,
            send(&rig.unrelated, "displaced", photo("unrelated", &[&upload])),
        )
        .await,
    );
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (3, 2));
    assert_eq!(list.0.load(Ordering::Relaxed), 3);
    assert_eq!(STAGING_ATTEMPTS.get(), before);
    rig.assert_absent(key);
    rig.assert_absent(&rig.unrelated);
    rig.assert_upload_unspent(&upload);
    rig.close().await;
}

#[tokio::test]
async fn displaced_preliminary_distinguishes_unavailable_and_undeclared_senders() {
    let rig = Rig::new(Some(Arc::new(RefusedList::default()))).await;
    let key = &rig.guarded;
    let upload = rig.upload(key);
    let mut unfetched = plan(json!({}));
    unfetched.manifest = None;
    let before = STAGING_ATTEMPTS.get();
    for (sender, plan) in [
        (None, None),
        (Some(BindPrincipal::Unknown("unrecognized".into())), None),
        (Some(principal("successor")), Some(unfetched)),
    ] {
        for chat in [key, &rig.unrelated] {
            let mut input = photo("retry", &[&upload]);
            input.scope = SendScope::Internal;
            input.principal = sender.clone();
            let mut retry = send(chat, "fresh", input);
            retry.plan = plan.clone();
            let answer = ServeHandler::send(&rig.registry, retry).await;
            if chat == key {
                assert!(
                    matches!(answer, Err(ServeError::ReplacedChatOutcomeUnknown)),
                    "{answer:?}"
                );
            } else {
                assert_list_refusal(answer);
            }
        }
    }
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (6, 1));
    // A caller can write any proposal into its message; only the fetched declaration counts.
    let text = r#"{"senders":[{"module":"successor","succeeds":"prefrontal"}]}"#;
    for fetched in [
        None,
        Some(plan(json!({"senders": [{"module": "someone-else"}]}))),
        Some(plan(json!({"senders": [{"module": "successor"}]}))),
    ] {
        let successor = principal("successor");
        let mut input = photo(text, &[&upload]);
        input.scope = head_scope(successor.clone());
        input.principal = Some(successor);
        let mut retry = send(key, "displaced", input);
        retry.plan = fetched;
        assert_list_refusal(ServeHandler::send(&rig.registry, retry).await);
    }
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (9, 4));
    let mut without_content = photo("retry", &[]);
    without_content.scope = SendScope::Internal;
    assert_list_refusal(
        ServeHandler::send(&rig.registry, send(key, "displaced", without_content)).await,
    );
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (9, 4));
    assert_eq!(STAGING_ATTEMPTS.get(), before);
    rig.assert_absent(key);
    rig.assert_absent(&rig.unrelated);
    rig.assert_upload_unspent(&upload);
    rig.close().await;
}

/// Stops a request after its first reservation check, so a different task can create a chat or
/// reserve its address before the first request discloses its preliminary answer.
struct DisclosureGate {
    opener: Arc<DefaultOpener<FileLeaseStore>>,
    runtime: Arc<StoreRuntime>,
    before_match: bool,
    entered: tokio::sync::Notify,
    resume: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl DisclosureGate {
    fn pause_once(&self) {
        let resume = self.resume.lock().unwrap().take();
        if let Some(resume) = resume {
            self.entered.notify_one();
            tokio::task::block_in_place(|| {
                resume
                    .recv_timeout(broca_test_support::EVENT_HANG_GUARD)
                    .unwrap();
            });
        }
    }
}

#[async_trait::async_trait]
impl LineageOpener for DisclosureGate {
    fn store_slot(&self) -> &Arc<StoreSlot> {
        self.opener.store_slot()
    }

    fn store_runtime(&self) -> Option<Arc<StoreRuntime>> {
        // The preliminary matcher asks for the runtime only after the reservation check.
        if self.before_match {
            self.pause_once();
        }
        self.opener.store_runtime()
    }

    fn store_holding(&self, key: &BindIdentity) -> Result<Option<Arc<StoreRuntime>>, OpenError> {
        if !self.before_match && self.runtime.outgoing_receipt_counts() == (1, 1) {
            self.pause_once();
        }
        self.opener.store_holding(key)
    }

    async fn open(
        &self,
        key: &BindIdentity,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.opener.open(key, gen, registry).await
    }

    async fn open_with_creation_check(
        &self,
        key: &BindIdentity,
        gen: u64,
        registry: RegistryHandle,
        retention: Option<u64>,
        session_class: Option<String>,
        check: &CreationCheck<'_>,
    ) -> Result<Option<ActorHandle>, OpenError> {
        self.opener
            .open_with_creation_check(key, gen, registry, retention, session_class, check)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn displaced_preliminary_defers_to_the_actor_if_another_send_creates_the_chat() {
    let mut rig = Rig::new(None).await;
    let (release, resume) = std::sync::mpsc::channel();
    let gate = Arc::new(DisclosureGate {
        opener: rig.opener.clone(),
        runtime: rig.runtime.clone(),
        before_match: false,
        entered: Default::default(),
        resume: std::sync::Mutex::new(Some(resume)),
    });
    rig.registry = LineageRegistry::new(gate.clone());
    let key = &rig.guarded;
    let upload = rig.upload(key);
    let retry = send(key, "displaced", photo("retry", &[&upload]));
    let registry = rig.registry.clone();
    let trying = tokio::spawn(async move { ServeHandler::send(&registry, retry).await });
    tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        gate.entered.notified(),
    )
    .await
    .unwrap();
    rig.assert_absent(key);

    let first = send(key, "first", photo("new work", &[]));
    ServeHandler::send(&rig.registry, first).await.unwrap();
    idle(&rig.registry, key).await;
    let counts = rig.runtime.outgoing_receipt_counts();
    release.send(()).unwrap();
    let error = trying.await.unwrap();
    assert!(
        matches!(error, Err(ServeError::ReplacedChatOutcomeUnknown)),
        "{error:?}"
    );
    assert_eq!(
        rig.runtime.outgoing_receipt_counts(),
        (counts.0, counts.1 + 1),
        "the live actor checked the retry without selecting again"
    );
    assert_eq!(rig.provider.calls().len(), 1);
    rig.assert_upload_unspent(&upload);
    drop(gate);
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn displaced_preliminary_respects_a_reservation_made_before_disclosure() {
    let mut rig = Rig::new(None).await;
    let (release, resume) = std::sync::mpsc::channel();
    let gate = Arc::new(DisclosureGate {
        opener: rig.opener.clone(),
        runtime: rig.runtime.clone(),
        before_match: true,
        entered: Default::default(),
        resume: std::sync::Mutex::new(None),
    });
    rig.registry = LineageRegistry::new(gate.clone());
    let inventory = Inventory::open(&rig.dir, &rig.dir);
    rig.registry
        .set_session_address_inventory(inventory.store.clone());
    let key = &rig.guarded;
    let upload = rig.upload(key);
    let registry = rig.registry.clone();
    let retry = send(key, "displaced", photo("retry", &[&upload]));
    // Registry construction also reads the runtime. Pause only the request's lookup.
    *gate.resume.lock().unwrap() = Some(resume);
    let trying = tokio::spawn(async move { ServeHandler::send(&registry, retry).await });
    tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        gate.entered.notified(),
    )
    .await
    .unwrap();
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (0, 0));
    inventory.reserve(
        key,
        Some(&ScopeReservation {
            owner: core(),
            scope_ref: "another-scope".into(),
        }),
    );
    release.send(()).unwrap();
    let error = trying.await.unwrap();
    assert!(
        matches!(
            error,
            Err(ServeError::ScopeRefused(broca_core::ScopeRefusal::OwnerMismatch(ref mismatch)))
                if matches!(**mismatch, OwnerMismatch::Reserved { .. })
        ),
        "{error:?}"
    );
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (1, 1));
    rig.assert_absent(key);
    rig.assert_upload_unspent(&upload);
    drop(inventory);
    drop(gate);
    rig.close().await;
}
