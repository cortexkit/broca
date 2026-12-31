//! A chat goes on in a second session here: its closed messages stay in the first one, and the
//! messages in use come in a package.

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Mutex;

use async_trait::async_trait;
use broca_protocol::{BindScope, ScopeKind, SessionScope};
use broca_records::move_fence::io_trace;
use broca_session_store::codec::hex;
use cortexkit_role_llm_runner::harness_move::Model;
use cortexkit_role_llm_runner::sealed::{ExportRequest, ImportPackage, ImportReply, ImportRequest};
use serde_json::json;
use sha2::{Digest as _, Sha256};

use super::*;
use crate::move_in::{PackageSource, Page, PageError, PageRead};
use crate::registry::leaving::SealedHistoryError;
use crate::store_actor::move_in_tests::{reference, Packed};
use crate::store_export::{neutral_messages, tests::unread};
use crate::store_import_stage::{FsImportStaging, ImportCut};

#[path = "aborting.rs"]
mod aborting;

/// A package whose reads wait for a permit, and whose source can be exchanged.
struct Gated {
    packed: Mutex<Arc<Packed>>,
    gate: tokio::sync::Semaphore,
}

#[async_trait]
impl PackageSource for Gated {
    async fn page(&self, read: PageRead<'_>) -> Result<Page, PageError> {
        let _permit = self.gate.acquire().await.unwrap();
        let packed = Arc::clone(&self.packed.lock().unwrap());
        packed.page(read).await
    }
}

fn scope() -> SendScope {
    SendScope::Stamped(BindScope {
        scope: SessionScope {
            owner: owner(),
            scope_ref: "chat:1".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
            agent_id_frozen: false,
        },
        kind: ScopeKind::Head,
        parent: None,
        parent_state: None,
        owner_authorized: true,
    })
}

/// The package of what the session `key` holds after its sealed messages, and the request that
/// takes it into the session `to`.
async fn packed(
    rig: &Rig,
    key: &BindIdentity,
    part: &PartRef,
    to: &BindIdentity,
) -> (Arc<Packed>, ImportRequest) {
    let view = rig.runtime.current_view(key).await.unwrap().unwrap();
    let parts = broca_session_loop::parts::MemoryParts::default();
    let after = part.through.ordinal;
    let messages =
        neutral_messages(&view, &parts, after, view.conversation.placed, &unread()).await;
    let entries = broca_neutral::package::to_package(&messages.unwrap()).unwrap();
    let header = json!({
        "tag_floor": 9,
        "sealed": {"parts": [reference(part)]},
        "source": {"runner_module": "broca", "harness": "broca", "session": "first",
            "session_ref": "first",
            "model": {"provider": "provider", "model": "model"}},
    });
    let packed = Arc::new(Packed::of(&entries, &Default::default(), header));
    let mut request = packed.request();
    request.session_name = Some(to.session.clone());
    (packed, request)
}

/// A module in which the chat `first` was sealed and frozen, and what moves it to `second`.
struct Move {
    rig: Rig,
    first: BindIdentity,
    second: BindIdentity,
    part: PartRef,
    source: Arc<Gated>,
    request: ImportRequest,
}

pub(super) async fn take(
    rig: &Rig,
    into: &BindIdentity,
    request: &ImportRequest,
) -> Result<ImportReply, SealedHistoryError> {
    let (owner, scope) = (owner(), scope());
    let taken = rig
        .registry
        .move_in(into, Some(&owner), &scope, None, request.clone());
    Box::pin(taken).await
}

/// A new session in the durable store, as the registry creates one.
async fn empty(rig: &Rig, key: &BindIdentity) -> Session<LocalBackend> {
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    Session::create(backend, addr(key), triple(key), &deployment(), false)
        .await
        .unwrap()
}

impl Move {
    async fn new(name: &str) -> Self {
        let rig = Rig::new(name, Duration::from_secs(600)).await;
        let (first, second) = (rig.key("first"), rig.key("second"));
        let part = seed_chat(&rig, &first, &[freeze()]).await;
        let (packed, request) = packed(&rig, &first, &part, &second).await;
        let source = Arc::new(Gated {
            packed: Mutex::new(packed),
            gate: tokio::sync::Semaphore::new(1),
        });
        rig.registry
            .read_own_packages_from(Arc::clone(&source) as Arc<dyn PackageSource>);
        Self {
            rig,
            first,
            second,
            part,
            source,
            request,
        }
    }

    /// The module started again, after the one before gave the sessions up.
    async fn restarted(&self) -> Rig {
        self.rig.registry.stop_and_seal().await;
        let rig = self.rig.restarted().await;
        rig.registry
            .read_own_packages_from(Arc::clone(&self.source) as Arc<dyn PackageSource>);
        rig
    }

    async fn ask(
        &self,
        rig: &Rig,
        request: &ImportRequest,
    ) -> Result<ImportReply, SealedHistoryError> {
        take(rig, &self.second, request).await
    }

    fn named(&self) -> bool {
        let part = addr(&self.first).0;
        let names = part_names::list(&self.rig.root, &part).unwrap().unwrap();
        names.contains(&addr(&self.second).0)
    }

    /// How many messages the new session holds: none, or the one in use.
    async fn held(&self, rig: &Rig) -> usize {
        let Some(view) = rig.runtime.current_view(&self.second).await.unwrap() else {
            return 0;
        };
        let entries = view.entries(1, 100).await.unwrap();
        if entries.is_empty() {
            assert!(view.head().earlier().is_empty());
            assert!(view.operations.run.is_none());
        } else {
            assert_eq!(entries[0].ordinal, 4);
            assert_eq!(entries[0].state.facts.as_ref().unwrap().mid, "m4");
            assert_eq!(view.head().earlier()[0].part, self.part);
            assert!(view.import_receipt().await.unwrap().is_some());
            assert!(self.named());
        }
        entries.len()
    }
}

#[tokio::test]
async fn a_chat_goes_on_in_a_second_session_here() {
    let chat = Move::new("move-in").await;
    let rig = &chat.rig;
    let reply = chat.ask(rig, &chat.request).await.unwrap();
    assert_eq!(reply.session_id_new, "second");
    assert_eq!(chat.held(rig).await, 1);
    let mut later = chat.request.clone();
    later.move_id = "another".into();
    assert_eq!(
        chat.ask(rig, &later).await.unwrap_err().code(),
        "harness_move_key_reused"
    );
    later.request_key = "another".into();
    let occupied = chat.ask(rig, &later).await.unwrap_err();
    assert_eq!(occupied.code(), "invalid_params");
    assert_eq!(occupied.detail(), Some(json!({"field": "session_name"})));
    assert!(!cortexkit_role_llm_runner::errors::is_retryable(
        occupied.code()
    ));
    assert_eq!(chat.held(rig).await, 1);

    // The same request answers the same, also by a module that starts again and can't read the
    // package any more.
    chat.source.gate.close();
    assert_eq!(chat.ask(rig, &chat.request).await.unwrap(), reply);
    let restarted = chat.restarted().await;
    assert_eq!(chat.ask(&restarted, &chat.request).await.unwrap(), reply);

    // The first session stays as long as the second one needs its messages.
    let first = &chat.first;
    restarted.leave(first).await.unwrap();
    let released = restarted.release_part(&chat.part).await;
    assert_eq!(released, Err("sealed_part_in_use"));
}

/// A chat that stays in the module is read from the package its first session exported, files
/// included. The module reads it as the reader it was exported for, so it takes in no chat that
/// was exported for another runner.
#[tokio::test]
async fn a_chat_that_stays_here_is_read_from_its_own_package() {
    let rig = Rig::new("move-in-own", Duration::from_secs(600)).await;
    let (first, second) = (rig.key("first"), rig.key("second"));
    let part = exporting::seed(&rig, &first).await;
    let import = |reader: &'static str| {
        let (rig, first, second, part) = (&rig, &first, &second, &part);
        async move {
            let mut export =
                ExportRequest::new(MOVE.into(), "m4".into(), reader.into(), reader.into());
            export.sealed = true;
            let scope = SendScope::Internal;
            let exported = rig
                .registry
                .export_session(first, Some(&owner()), &scope, &export)
                .await
                .unwrap();
            let package = ImportPackage::new(
                "broca".into(),
                exported.package_id,
                exported.bytes,
                exported.sha256,
            );
            let mut request = ImportRequest::new(
                package,
                MOVE.into(),
                "broca".into(),
                Model::new("provider".into(), "model".into()),
                reader.into(),
            );
            request.session_name = Some(second.session.clone());
            let sealed = json!({"parts": [reference(part)]});
            request.sealed = Some(serde_json::from_value(sealed).unwrap());
            take(rig, second, &request).await
        }
    };
    let refused = import("other-runner").await.unwrap_err();
    assert_eq!(refused.code(), "harness_move_not_permitted");
    assert_eq!(import("broca").await.unwrap().session_id_new, "second");
    let view = rig.runtime.current_view(&second).await.unwrap().unwrap();
    let entries = view.entries(1, 100).await.unwrap();
    assert_eq!((entries.len(), entries[0].ordinal), (1, 4));
    let picture = hex(&Sha256::digest(exporting::picture()));
    assert!(view.open_log_medium(&picture).unwrap().stored());
}

/// A file of the chat's own package that can't be read now may be readable again, so the same
/// import can be asked again.
#[tokio::test]
async fn a_file_that_cant_be_read_now_refuses_for_now() {
    let rig = Rig::new("move-in-file", Duration::from_secs(600)).await;
    let (first, second) = (rig.key("first"), rig.key("second"));
    let part = exporting::seed(&rig, &first).await;
    let mut export = ExportRequest::new(MOVE.into(), "m4".into(), "broca".into(), "export".into());
    export.sealed = true;
    let scope = SendScope::Internal;
    let exported = rig
        .registry
        .export_session(&first, Some(&owner()), &scope, &export)
        .await
        .unwrap();
    let package = ImportPackage::new(
        "broca".into(),
        exported.package_id,
        exported.bytes,
        exported.sha256,
    );
    let mut request = ImportRequest::new(
        package,
        MOVE.into(),
        "broca".into(),
        Model::new("provider".into(), "model".into()),
        "import".into(),
    );
    request.session_name = Some(second.session.clone());
    let sealed = json!({"parts": [reference(&part)]});
    request.sealed = Some(serde_json::from_value(sealed).unwrap());

    // The picture is by far the largest thing that the session stored.
    let objects = CLASS.store_root(&rig.root).join("objects");
    let objects = objects.join(&addr(&first).0);
    let size = |path: &PathBuf| std::fs::metadata(objects.join(path)).unwrap().len();
    let stored = files_below(&objects).into_keys();
    let picture = objects.join(stored.max_by_key(size).unwrap());
    assert!(std::fs::metadata(&picture).unwrap().len() > 20_000);
    let away = rig.root.join("away");
    std::fs::rename(&picture, &away).unwrap();
    let refused = take(&rig, &second, &request).await.unwrap_err();
    assert_eq!(refused.code(), "harness_move_source_unavailable");
    std::fs::rename(&away, &picture).unwrap();
    take(&rig, &second, &request).await.unwrap();
}

/// Only the owner of the scope that the route has brings a session into being.
#[tokio::test]
async fn nobody_takes_a_chat_in_for_somebody_else() {
    let chat = Move::new("move-in-owner").await;
    for (principal, scope) in [
        (None, scope()),
        (Some(module("somebody-else")), scope()),
        (Some(owner()), SendScope::Internal),
    ] {
        let registry = &chat.rig.registry;
        let request = chat.request.clone();
        let refused = registry.move_in(&chat.second, principal.as_ref(), &scope, None, request);
        let refused = Box::pin(refused).await.unwrap_err();
        assert_eq!(refused.code(), "harness_move_not_permitted");
    }
    assert_eq!(chat.held(&chat.rig).await, 0);
}

#[tokio::test]
async fn an_import_without_a_way_to_its_package_can_be_asked_again() {
    let chat = Move::new("move-in-no-way").await;
    let mut request = chat.request.clone();
    request.package.runner_module = "example-runner".into();
    let refused = chat.ask(&chat.rig, &request).await.unwrap_err();
    assert_eq!(refused.code(), "harness_move_source_unavailable");
    assert!(cortexkit_role_llm_runner::errors::is_retryable_with_detail(
        refused.code(),
        refused.detail().as_ref()
    ));
}

/// Two of the same request at once, and a send that arrives while they wait for the package: the
/// chat is taken in once, both hear the same, and the send meets the session with the chat in it.
#[tokio::test]
async fn an_import_is_made_once_and_a_send_waits_for_it() {
    let chat = Move::new("move-in-twice").await;
    let rig = &chat.rig;
    let held = chat.source.gate.acquire().await.unwrap();
    let send = async {
        // The imports are at the session before it.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut request = crate::store_actor::move_in_tests::said("while it moves");
        request.principal = Some(owner());
        request.scope = scope();
        drop(held);
        rig.registry
            .route_submission(
                &chat.second,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("send-1".into())),
                    request: Box::new(request),
                    kind: crate::executor::RunKind::FreshOrResume,
                    key: crate::actor::SendKey::SendId("send-1".into()),
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap()
    };
    let one = chat.ask(rig, &chat.request);
    let other = chat.ask(rig, &chat.request);
    let (one, other, sent) = Box::pin(async { tokio::join!(one, other, send) }).await;
    assert_eq!(one.unwrap(), other.unwrap());
    let sent = format!("{sent:?}");
    assert!(sent.contains("first owner send requires plan"), "{sent}");
    assert_eq!(chat.held(rig).await, 1);
    let packed = Arc::clone(&chat.source.packed.lock().unwrap());
    assert_eq!(packed.package_reads(0), 1, "the package is read once");
}

/// The part that a try named but never came to need can go once the chat is gone.
#[tokio::test]
async fn a_name_without_a_need_doesnt_hold_a_part() {
    let chat = Move::new("move-in-leftover").await;
    let rig = &chat.rig;
    // An empty session, as a try that ended before its publication leaves it.
    empty(rig, &chat.second).await.close().await.unwrap();
    part_names::add(&rig.root, &addr(&chat.first).0, &addr(&chat.second).0).unwrap();
    rig.leave(&chat.first).await.unwrap();
    assert_eq!(rig.release_part(&chat.part).await, Ok(true));
    assert!(!chat.named());
}

/// Every write from the `stop`th on fails, which is what a process that ends there leaves behind.
/// The module that starts again finds the chat whole or not at all, never a published session
/// whose part has no name, and the same request then ends in the same chat.
#[tokio::test]
async fn an_import_stopped_at_any_write_is_made_once() {
    let mut outcomes = [0; 2];
    for stop in 0.. {
        let chat = Move::new(&format!("move-in-kill-{stop}")).await;
        let steps = Rc::new(Cell::new(0));
        let count = Rc::clone(&steps);
        let trace = io_trace::install(move |_| {
            count.set(count.get() + 1);
            if count.get() > stop {
                return Err(std::io::Error::other("the module ended"));
            }
            Ok(())
        });
        let answer = chat.ask(&chat.rig, &chat.request).await;
        // Neither a published try nor a failed one leaves its private copy behind.
        let staging = chat.rig.root.join("session-store-imports/staging");
        let left = std::fs::read_dir(staging).map_or(0, |tries| tries.count());
        assert_eq!(left, 0, "stopped at {stop}");
        // Its end writes nothing either.
        chat.rig.registry.stop_and_seal().await;
        drop(trace);
        let restarted = chat.restarted().await;
        let held = chat.held(&restarted).await;
        outcomes[held] += 1;
        let again = chat.ask(&restarted, &chat.request).await.unwrap();
        assert_eq!(chat.held(&restarted).await, 1, "stopped at {stop}");
        if let Ok(answer) = answer {
            assert_eq!(answer, again);
            assert_eq!(held, 1);
            break;
        }
    }
    assert!(outcomes[0] > 5, "{outcomes:?}");
}

/// The process dies at each step of the import, with nothing after it run.
#[tokio::test]
async fn an_import_that_dies_at_any_step_is_made_once() {
    for (at, whole) in [
        ("after_part_names", 0),
        ("before_first_batch", 0),
        ("between_batches", 0),
        ("after_last_batch", 0),
        ("after_receipt", 0),
        ("rename_logs", 0),
        ("after_publish", 1),
    ] {
        let chat = Move::new(&format!("move-in-dies-{at}")).await;
        let rig = &chat.rig;
        let store = CLASS.store_root(&rig.root);
        let session = empty(rig, &chat.second).await;
        let cut = ImportCut::new(at);
        let mut staging = FsImportStaging::new(&rig.root, store, rig.runtime.deployment_shared());
        staging.cut = Some(cut.clone());
        let command = crate::move_in::MoveInCommand {
            request: chat.request.clone(),
            principal: owner(),
            scope: match scope() {
                SendScope::Stamped(stamped) => Some(stamped.scope),
                _ => None,
            },
            project: None,
            now_ms: 9_000,
            packages: Arc::clone(&chat.source) as Arc<dyn PackageSource>,
            parts: Arc::clone(&rig.runtime) as Arc<dyn crate::move_in::PartStores>,
        };
        let died = crate::store_actor::move_in_tests::dies(
            chat.second.clone(),
            session,
            staging,
            command,
            cut,
        );
        died.await;
        assert!(chat.named(), "{at}");
        let restarted = chat.restarted().await;
        assert_eq!(chat.held(&restarted).await, whole, "{at}");
        chat.ask(&restarted, &chat.request).await.unwrap();
        assert_eq!(chat.held(&restarted).await, 1, "{at}");
    }
}

/// A part that is gone, was changed, or is another one refuses the import, by the reason it has.
#[tokio::test]
async fn a_part_that_isnt_what_its_reference_says_refuses_the_chat() {
    for (name, reason, retryable) in [
        ("missing", "missing", false),
        ("damaged", "damaged", false),
        ("position", "mismatch", false),
        ("through", "mismatch", false),
        ("store", "unsupported", false),
    ] {
        let mut chat = Move::new(&format!("move-in-part-{name}")).await;
        let mut part = chat.part.clone();
        match name {
            "missing" => {
                let head = CLASS
                    .store_root(&chat.rig.root)
                    .join("heads")
                    .join(&addr(&chat.first).0);
                std::fs::remove_dir_all(head).unwrap();
            }
            "damaged" => {
                let objects = CLASS
                    .store_root(&chat.rig.root)
                    .join("objects")
                    .join(&addr(&chat.first).0);
                damage(&objects);
            }
            "position" => part.position = "s1.1".into(),
            "through" => part.through.mid = "m2".into(),
            _ => {}
        }
        let mut named = reference(&part);
        if name == "store" {
            named.store = "thalamus-harness".into();
        }
        let packed = Arc::clone(&chat.source.packed.lock().unwrap());
        let changed = Arc::new(packed.with_parts(&[named]));
        chat.request = changed.request();
        chat.request.session_name = Some(chat.second.session.clone());
        *chat.source.packed.lock().unwrap() = changed;
        let refused = chat.ask(&chat.rig, &chat.request).await.unwrap_err();
        assert_eq!(
            refused.code(),
            "sealed_part_unreadable",
            "{name}: {refused:?}"
        );
        let detail = refused.detail().unwrap();
        assert_eq!(detail["reason"], reason, "{name}");
        assert_eq!(detail["through"]["ordinal"], 3);
        let may_pass = cortexkit_role_llm_runner::errors::is_retryable_with_detail(
            refused.code(),
            Some(&detail),
        );
        assert_eq!(may_pass, retryable);
        assert_eq!(chat.held(&chat.rig).await, 0);
    }
}

/// Changes a byte in every sealed object of a session.
fn damage(folder: &Path) {
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            damage(&path);
            continue;
        }
        let mut bytes = std::fs::read(&path).unwrap();
        let at = bytes.len() / 2;
        bytes[at] ^= 1;
        std::fs::write(&path, bytes).unwrap();
    }
}

const DAY_MS: u64 = 24 * 60 * 60 * 1_000;

/// The chat of [`seed_chat`], where a module sent each message: the first one eight days before
/// `now`, the others then. The fourth isn't sealed.
async fn seed_sent(rig: &Rig, key: &BindIdentity, now: u64) -> PartRef {
    let mut session = empty(rig, key).await;
    let mut records = vec![started("r1", None)];
    for ordinal in 1..=4 {
        let mut message = user_message(ordinal, ordinal - 1);
        if let Record::EntryFacts(facts) = &mut message[1] {
            let facts = Arc::make_mut(facts);
            facts.run_id = Some("r1".into());
            facts.written_at_ms = Some(if ordinal == 1 { now - 8 * DAY_MS } else { now });
            facts.client_message_id = Some(format!("app-{ordinal}"));
            facts.sender = Some("coordinator".into());
            facts.send_id = Some(format!("send-{ordinal}"));
        }
        records.extend(message);
    }
    let mut end = store_end("r1", ENDED_MS);
    if let Record::RunEnd(end) = &mut end {
        end.reason = RunFinishReason::Interrupted;
    }
    records.extend([end, store_billed("r1")]);
    session.append(&records, true).await.unwrap();
    let sealed = session.seal_at_entry(4, &Carry::default(), ENDED_MS).await;
    sealed.unwrap().expect("three messages are sealed");
    session.append(&[freeze()], true).await.unwrap();
    let part = session.sealed_part().await.unwrap().unwrap();
    session.close().await.unwrap();
    part
}

/// A chat of [`seed_sent`] that goes on in a second session, which `rig`'s module took in now.
struct Sent {
    rig: Rig,
    second: BindIdentity,
}

impl Sent {
    async fn new(rig: Rig, now: u64) -> Self {
        let (first, second) = (rig.key("first"), rig.key("second"));
        let part = seed_sent(&rig, &first, now).await;
        let (packed, request) = packed(&rig, &first, &part, &second).await;
        rig.registry
            .read_own_packages_from(packed as Arc<dyn PackageSource>);
        take(&rig, &second, &request).await.unwrap();
        Self { rig, second }
    }

    /// The answer to a send: the id of the message that it repeats, `other` with the id that was
    /// used again for something else, or `new`.
    async fn send(
        &self,
        send_id: &str,
        app_id: Option<&str>,
        text: &str,
        delivery: broca_protocol::Delivery,
        from: BindPrincipal,
    ) -> String {
        // Another module comes from broca itself, so that no owner is asked for and only the
        // message's sender tells the two apart.
        let scope = if from == owner() {
            scope()
        } else {
            SendScope::Internal
        };
        self.send_in(scope, send_id, app_id, text, delivery, from)
            .await
    }

    /// [`Self::send`] on a route with `scope`. `refused` when nobody may send there.
    async fn send_in(
        &self,
        scope: SendScope,
        send_id: &str,
        app_id: Option<&str>,
        text: &str,
        delivery: broca_protocol::Delivery,
        from: BindPrincipal,
    ) -> String {
        use crate::actor::{SendKey, SendOutcome};
        let mut request = crate::store_actor::move_in_tests::said(text);
        request.client_message_id = app_id.map(str::to_owned);
        request.scope = scope;
        request.principal = Some(from);
        let sent = self.rig.registry.route_submission(
            &self.second,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(format!("run-{send_id}"))),
                request: Box::new(request),
                kind: crate::executor::RunKind::FreshOrResume,
                key: SendKey::SendId(send_id.into()),
                skip_materialization: false,
                delivery,
                plan: None,
                order: None,
            },
        );
        match Box::pin(sent).await.unwrap() {
            SendOutcome::Finished {
                delivered: Some(delivered),
                run_id,
                reason,
            } => {
                assert_eq!(delivered.r#as, "step");
                let mid = delivered.r#ref.unwrap();
                // A message that stayed is answered with the run it is in and how that ended.
                assert_eq!(run_id.0 == "r1", mid != "m4", "{run_id:?}");
                let stayed = reason == RunFinishReason::Interrupted;
                assert_eq!(stayed, mid != "m4", "{reason:?}");
                mid
            }
            SendOutcome::SendIdReuse { differing } => format!("other {differing}"),
            SendOutcome::ScopeRefused(_) => "refused".into(),
            SendOutcome::Transient(why) => {
                assert!(why.ends_with("Try again."), "{why}");
                "try again".into()
            }
            other => {
                let other = format!("{other:?}");
                assert!(other.contains("first owner send requires plan"), "{other}");
                "new".into()
            }
        }
    }

    async fn asked(&self, app_id: &str, text: &str) -> String {
        let queue = broca_protocol::Delivery::Queue;
        self.send("another", Some(app_id), text, queue, owner())
            .await
    }
}

fn now_ms() -> u64 {
    broca_core::clock::epoch_millis().unwrap()
}

/// A send that reached the chat before it moved is the message that is there: nothing runs, and
/// its sender hears that message's id. That holds for a message that came along and for one that
/// stayed in the first session. The app's id and the sender have to be the same, whatever else is:
/// an app gives the send another id when it sends the message to the new session.
#[tokio::test]
async fn a_send_that_reached_the_chat_before_isnt_run_again() {
    use broca_protocol::Delivery::{Queue, Steer};
    let chat = Sent::new(
        Rig::new("move-in-sent", Duration::from_secs(600)).await,
        now_ms(),
    )
    .await;
    for (app_id, text, mid) in [("app-4", "message 4", "m4"), ("app-2", "message 2", "m2")] {
        for send_id in ["send-2", "send-4", "another"] {
            for delivery in [Queue, Steer] {
                let sent = chat.send(send_id, Some(app_id), text, delivery, owner());
                assert_eq!(sent.await, mid, "{send_id} {delivery:?}");
            }
        }
        let sent = chat.asked(app_id, "something else").await;
        assert_eq!(sent, "other client_message_id");
        for (send_id, app_id, from) in [
            ("send-2", None, owner()),
            ("send-4", None, owner()),
            ("send-2", Some("app-5"), owner()),
            ("send-2", Some(app_id), module("somebody-else")),
        ] {
            let sent = chat.send(send_id, app_id, text, Queue, from.clone()).await;
            assert_eq!(sent, "new", "{send_id} {app_id:?} {from:?}");
        }
    }
    // Written more than a week before the import.
    assert_eq!(chat.asked("app-1", "message 1").await, "new");
}

/// Whether a message is in the chat is told only to somebody who may send there.
#[tokio::test]
async fn a_stranger_isnt_told_what_was_sent() {
    let queue = broca_protocol::Delivery::Queue;
    let chat = Sent::new(
        Rig::new("move-in-stranger", Duration::from_secs(600)).await,
        now_ms(),
    )
    .await;
    let SendScope::Stamped(mut elsewhere) = scope() else {
        unreachable!("the scope is stamped");
    };
    elsewhere.scope.scope_ref = "chat:2".into();
    for (app_id, text) in [
        ("app-4", "message 4"),
        ("app-4", "something else"),
        ("app-2", "message 2"),
    ] {
        let scope = SendScope::Stamped(elsewhere.clone());
        let sent = chat.send_in(scope, "again", Some(app_id), text, queue, owner());
        assert_eq!(sent.await, "refused", "{app_id}: {text}");
    }
}

/// After a week nobody waits for the answer to an old send any more, so nothing is read for one.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_week_after_the_import_only_messages_in_use_are_known() {
    for (name, days, known) in [("before", 6, "m2"), ("after", 8, "new")] {
        let rig = Rig::new(&format!("move-in-week-{name}"), Duration::from_secs(600)).await;
        let imported = now_ms();
        let chat = Sent::new(rig, imported).await;
        let control = json!({ "now_ms": imported + days * DAY_MS }).to_string();
        std::fs::write(chat.rig.root.join("test-clock"), control).unwrap();
        chat.rig.service.clock.refresh().unwrap();
        assert_eq!(chat.asked("app-2", "message 2").await, known, "{days} days");
        assert_eq!(chat.asked("app-4", "message 4").await, "m4");
    }
}

/// A move may still be bringing the messages of the old session. Until they are there nobody can
/// say whether the send is a repeated one, so it doesn't run and its sender tries again.
#[tokio::test]
async fn a_send_waits_for_a_part_that_cant_be_read_now() {
    let chat = Sent::new(
        Rig::new("move-in-on-its-way", Duration::from_secs(600)).await,
        now_ms(),
    )
    .await;
    let view = chat.rig.runtime.current_view(&chat.second).await;
    let parts = view.unwrap().unwrap().head().earlier().to_vec();
    crate::store_open::awaited_parts::expect(&chat.rig.root, &parts).unwrap();
    let store = CLASS.store_root(&chat.rig.root);
    let head = store.join("heads").join(&addr(&chat.rig.key("first")).0);
    let away = chat.rig.root.join("away");
    std::fs::rename(&head, &away).unwrap();
    assert_eq!(chat.asked("app-2", "message 2").await, "try again");
    assert_eq!(chat.asked("app-4", "message 4").await, "m4");
    std::fs::rename(&away, &head).unwrap();
    assert_eq!(chat.asked("app-2", "message 2").await, "m2");
}

/// The new session goes on also when the old one is lost: the send counts as a new one.
#[tokio::test]
async fn a_send_isnt_held_up_by_a_part_that_cant_be_read() {
    let chat = Sent::new(
        Rig::new("move-in-unread", Duration::from_secs(600)).await,
        now_ms(),
    )
    .await;
    let store = CLASS.store_root(&chat.rig.root);
    damage(&store.join("objects").join(&addr(&chat.rig.key("first")).0));
    assert_eq!(chat.asked("app-2", "message 2").await, "new");
    assert_eq!(chat.asked("app-4", "message 4").await, "m4");
}
