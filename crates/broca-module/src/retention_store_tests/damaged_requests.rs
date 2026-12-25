//! Requests that meet a closed chat whose log a power cut damaged: the first one has it repaired,
//! once, and each is then answered as for a chat that was never damaged.

use super::ledger_deadline::{kept, message, remove_messages_in, DAY_MS};
use super::*;
use crate::closed_view_load;
use crate::reader_admission::ReadAccess;
use crate::serve::{SendRequest, SendResponse, ServeError, ServeHandler, StatusResponse};
use broca_protocol::{
    BindPrincipal, BindScope, Delivery, RunId, ScopeKind, SendScope, SessionScope,
};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{Retention, RetentionEvent, SessionAdopted, SessionOpening};
use cortexkit_role_llm_runner::session_retention::Keep;

const CLASS: StorageClass = StorageClass::Ordinary;

fn now_ms() -> u64 {
    crate::store_awaits::now_ms()
}

fn module(id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: id.into(),
    }
}

fn owner() -> BindPrincipal {
    module("coordinator")
}

/// The module that may only work in chats of its own, so that every request it makes needs to
/// know who owns the chat.
fn flows() -> BindPrincipal {
    module(broca_core::scope_admission::FLOW_ONLY_MODULE)
}

/// The scope of a flow that `owner` runs.
fn flow_scope(owner: &BindPrincipal) -> SessionScope {
    SessionScope {
        owner: owner.clone(),
        scope_ref: "flow-scope".into(),
        scope_epoch: 1,
        flow_id: Some("flow-1".into()),
        sender: Some(owner.clone()),
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    }
}

fn stamped(scope: SessionScope) -> SendScope {
    SendScope::Stamped(BindScope {
        scope,
        kind: ScopeKind::Head,
        parent: None,
        parent_state: None,
        owner_authorized: true,
    })
}

/// A run `owner` started at `at_ms`, under `scope`.
fn started(owner: &BindPrincipal, scope: Option<&SessionScope>, at_ms: u64) -> Record {
    let Record::RunStart(mut start) = store_start("r1", None, at_ms) else {
        unreachable!("`store_start` builds a run start");
    };
    start.principal = Some(serde_json::to_value(owner).unwrap());
    start.scope = scope.map(|scope| serde_json::to_value(scope).unwrap());
    Record::RunStart(start)
}

/// A finished run of `owner` with two messages, its spend exported.
fn finished(owner: &BindPrincipal, scope: Option<&SessionScope>, at_ms: u64) -> Vec<Record> {
    let mut records = vec![started(owner, scope, at_ms)];
    records.extend((1..=2).flat_map(|ordinal| message(ordinal, at_ms, 10)));
    records.extend([store_end("r1", at_ms), store_billed("r1")]);
    records
}

/// [`message`] of a person, not one of broca's own notices.
fn said(ordinal: u64) -> [Record; 2] {
    let mut records = message(ordinal, now_ms(), 10);
    let Record::EntryFacts(facts) = &mut records[1] else {
        unreachable!("a message is an input and its facts");
    };
    Arc::get_mut(facts).unwrap().native = false;
    records
}

/// Damages the record that begins at `at` in the log `log` of the chat `key`, kept under `store`.
fn damage(
    store: &std::path::Path,
    key: &BindIdentity,
    log: &broca_session_store::codec::Id128,
    at: u64,
) {
    let name = broca_session_store::codec::hex(&log.0);
    let path = store.join("logs").join(addr(key).0).join(name);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[at as usize + 60] ^= 0x40;
    std::fs::write(&path, bytes).unwrap();
}

/// Creates the chat `name` in the root of `class` with `synced`, then `unsynced`, of which a
/// power cut damaged the first record when `damaged`.
async fn seed(
    rig: &Rig,
    class: StorageClass,
    name: &str,
    synced: &[Record],
    unsynced: &[Record],
    damaged: bool,
) -> BindIdentity {
    let key = rig.key(name);
    let store = class.store_root(&rig.root);
    let backend = LocalBackend::for_state_root(store.clone(), &rig.root);
    let mut session = Session::create(&backend, addr(&key), triple(&key), &deployment(), false)
        .await
        .unwrap();
    if !synced.is_empty() {
        session.append(synced, true).await.unwrap();
    }
    let (log, confirmed) = session.open_log();
    session.append(unsynced, false).await.unwrap();
    drop(session);
    if damaged {
        damage(&store, &key, &log, confirmed);
    }
    let view = Session::view(&backend, addr(&key), &triple(&key), &deployment()).await;
    let needs = matches!(
        view,
        Err(broca_session_store::session::SessionError::NeedsRecovery)
    );
    assert_eq!(needs, damaged, "{name}");
    key
}

/// [`seed`] of `records` and a last message that is damaged when `damaged`.
async fn chat(
    rig: &Rig,
    class: StorageClass,
    name: &str,
    records: &[Record],
    damaged: bool,
) -> BindIdentity {
    let ordinal = 1 + records
        .iter()
        .filter(|record| matches!(record, Record::Input(_)))
        .count() as u64;
    let last = message(ordinal, now_ms(), 10);
    seed(rig, class, name, records, &last, damaged).await
}

/// `session.send` as the wire serves it: who asks is checked, then the message is taken.
async fn send(
    rig: &Rig,
    key: &BindIdentity,
    from: &BindPrincipal,
    scope: SendScope,
) -> Result<SendResponse, ServeError> {
    let registry = &rig.registry;
    registry.authorize_session_send(key, Some(from)).await?;
    let mut request = crate::store_actor::move_in_tests::said("hello");
    request.tools = None;
    request.policy_allowed = Default::default();
    request.principal = Some(from.clone());
    request.scope = scope;
    let request = SendRequest {
        list_wait: Default::default(),
        session_class: None,
        retention: None,
        conversation_key: None,
        session: key.clone(),
        run_id: Some(RunId("r2".into())),
        send_id: Some("k2".into()),
        title: None,
        request: Box::new(request),
        skip_materialization: false,
        kind: crate::executor::RunKind::FreshOrResume,
        delivery: Delivery::Queue,
        stop_sequences_named: false,
        plan: None,
        order: None,
    };
    Box::pin(ServeHandler::send(registry, request)).await
}

fn access(from: &BindPrincipal, op: &str) -> ReadAccess {
    ReadAccess {
        principal: Some(from.clone()),
        op: op.into(),
        send: None,
        run: None,
    }
}

/// How often the chat's stored log was repaired.
async fn repairs(rig: &Rig, key: &BindIdentity) -> usize {
    let view = rig.runtime.current_view(key).await.unwrap().unwrap();
    let records = view.records_from(0).await.unwrap();
    records
        .iter()
        .filter(|(_, record)| matches!(record, Record::RecoveryCut(_)))
        .count()
}

async fn answering(name: &str, idle_ttl: Duration) -> Rig {
    let executor = crate::store_actor::move_in_tests::answers(&["an answer", "another"]);
    Rig::with_executor(name, idle_ttl, executor).await
}

/// Waits until no actor holds the chat.
async fn closed(rig: &Rig, key: &BindIdentity) {
    broca_test_support::wait_until("the chat closes", || async {
        match rig.registry.slot_state(key) {
            None => Ok(()),
            Some(state) => Err(state.to_owned()),
        }
    })
    .await;
}

/// The owner's message to a damaged chat is taken, though who may send is asked before anything
/// opens the chat.
#[tokio::test]
async fn a_damaged_chat_takes_its_owners_message() {
    let rig = answering("damaged-owner", Duration::from_secs(600)).await;
    let scope = flow_scope(&flows());
    let records = finished(&flows(), Some(&scope), now_ms());
    for damaged in [false, true] {
        let name = format!("owner, {damaged}");
        let key = chat(&rig, CLASS, &name, &records, damaged).await;
        let sent = send(&rig, &key, &flows(), stamped(scope.clone())).await;
        assert!(
            matches!(
                sent,
                Ok(SendResponse::Active { .. } | SendResponse::Finished { .. })
            ),
            "{name}: {sent:?}"
        );
    }
    assert_eq!(rig.registry.repairs_started(), 1);
    assert!(rig.registry.stop_and_seal().await);
}

/// Whoever isn't allowed something is refused by a damaged chat in the words of an undamaged one,
/// whatever it asks first, and whoever is allowed goes on.
#[tokio::test]
async fn a_damaged_chat_checks_who_asks_as_an_undamaged_one() {
    let rig = answering("damaged-checks", Duration::from_secs(600)).await;
    let scope = SessionScope {
        flow_id: None,
        sender: None,
        ..flow_scope(&owner())
    };
    let records = finished(&owner(), Some(&scope), now_ms());
    let asks = [
        "send", "read", "owner", "cancel", "retract", "bind", "tags", "fork",
    ];
    let mut refused = 0;
    let mut asked = 0;
    for from in [owner(), flows(), module("another")] {
        for ask in asks {
            let mut answers = Vec::new();
            for damaged in [false, true] {
                let name = format!("{ask}, {from:?}, {damaged}");
                let key = chat(&rig, CLASS, &name, &records, damaged).await;
                let registry = &rig.registry;
                let (who, plain) = (Some(&from), SendScope::Unstamped);
                let answer = match ask {
                    "send" => send(&rig, &key, &from, plain).await.map(|_| ()),
                    "read" => {
                        let access = access(&from, "session.read");
                        registry.authorize_session_read(&key, &access).await
                    }
                    "owner" => registry.authorize_session_owner(&key, who, &plain).await,
                    "cancel" => {
                        let at = Some(broca_records::record::RunCancelAt::Now);
                        registry
                            .authorize_session_cancel(&key, who, &plain, at)
                            .await
                    }
                    "retract" => {
                        registry
                            .authorize_session_retract(&key, who, &plain, Some("sub"))
                            .await
                    }
                    "bind" => {
                        let mut other = scope.clone();
                        other.owner = from.clone();
                        let SendScope::Stamped(bind) = stamped(other) else {
                            unreachable!("`stamped` stamps");
                        };
                        let bound = registry.bind_adoption_refusal(&key, who, &bind).await;
                        bound.map(|refusal| assert!(refusal.is_none(), "{name}"))
                    }
                    "fork" => {
                        let forked = registry.fork_prepare(&key, who).await;
                        let refused = |error| ServeError::Transient(format!("{error:?}"));
                        forked.map(|_| ()).map_err(refused)
                    }
                    _ => {
                        let tags = &Default::default();
                        registry.tag_map(&key, tags).await.map(|_| ())
                    }
                };
                answers.push(format!("{answer:?}"));
            }
            asked += 1;
            assert_eq!(answers[0], answers[1], "{ask}, {from:?}");
            assert_eq!(rig.registry.repairs_started(), asked, "{ask}, {from:?}");
            refused += usize::from(answers[0].starts_with("Err"));
        }
    }
    assert!((4..asked - 4).contains(&refused), "{refused} of {asked}");
    assert!(rig.registry.stop_and_seal().await);
}

/// `session.status` of a damaged chat, asked before anything else.
#[tokio::test]
async fn a_damaged_chat_says_what_it_is_doing() {
    let rig = Rig::new("damaged-status", Duration::from_secs(600)).await;
    let running = vec![started(&owner(), None, now_ms())];
    for (name, records) in [
        ("finished", finished(&owner(), None, now_ms())),
        // The repair ends the run, since nothing says how far it got.
        ("running", running),
    ] {
        let key = chat(&rig, CLASS, name, &records, true).await;
        let status = rig.registry.status(&key).await;
        assert!(matches!(status, Ok(StatusResponse::Idle)), "{status:?}");
        assert_eq!(repairs(&rig, &key).await, 1, "{name}");
    }
    assert!(rig.registry.stop_and_seal().await);
}

/// The operator deletes a damaged chat, unless its repaired records name work that would be lost.
#[tokio::test]
async fn an_operator_deletes_a_damaged_chat() {
    let rig = Rig::new("damaged-deletion", Duration::from_secs(600)).await;
    let done = finished(&owner(), None, now_ms());
    let key = chat(&rig, CLASS, "done", &done, true).await;
    let deleted = rig.registry.delete_session(&key, false).await;
    assert!(deleted.unwrap().unwrap().deleted);
    assert_eq!(rig.runtime.class_of(&key).unwrap(), None);

    // What its run spent is in its records alone.
    let owing = &done[..done.len() - 1];
    let key = chat(&rig, CLASS, "owing", owing, true).await;
    let kept = rig.registry.delete_session(&key, false).await;
    assert!(
        matches!(&kept, Err(ServeError::SessionBusy(why)) if why.contains("not exported")),
        "{kept:?}"
    );
    assert_eq!(repairs(&rig, &key).await, 1);
}

/// Requests that meet a damaged chat at the same moment all wait for one repair.
#[tokio::test]
async fn requests_at_the_same_moment_cause_one_repair() {
    let rig = answering("damaged-together", Duration::from_secs(600)).await;
    let scope = flow_scope(&flows());
    for class in [StorageClass::Ordinary, StorageClass::Ephemeral] {
        let before = rig.registry.repairs_started();
        let records = finished(&flows(), Some(&scope), now_ms());
        let key = chat(&rig, class, &format!("{class}"), &records, true).await;
        let from = flows();
        let access = access(&from, "session.read");
        let (sent, status, read, opened) = Box::pin(async {
            tokio::join!(
                send(&rig, &key, &from, stamped(scope.clone())),
                rig.registry.status(&key),
                rig.registry.authorize_session_read(&key, &access),
                rig.registry.actor_for(&key),
            )
        })
        .await;
        assert!(sent.is_ok(), "{class}: {sent:?}");
        assert!(status.is_ok(), "{class}: {status:?}");
        assert!(read.is_ok(), "{class}: {read:?}");
        assert!(opened.is_ok(), "{class}: {:?}", opened.err());
        assert_eq!(rig.registry.repairs_started() - before, 1, "{class}");
        assert_eq!(repairs(&rig, &key).await, 1, "{class}");
    }
    assert!(rig.registry.stop_and_seal().await);
}

/// The checks of an undamaged chat load no view and start no repair, and one asked again reads
/// nothing of the chat's log.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn an_undamaged_chat_costs_nothing_more() {
    use std::sync::atomic::Ordering::Relaxed;
    let rig = Rig::new("damaged-not", Duration::from_secs(600)).await;
    let records = finished(&flows(), None, now_ms());
    for class in [StorageClass::Ordinary, StorageClass::Ephemeral] {
        let key = chat(&rig, class, &format!("{class}"), &records, false).await;
        let mut reads = Vec::new();
        for _ in 0..2 {
            let views = rig.runtime.views().memory(|_| 0);
            let log = rig.runtime.log_reads.load(Relaxed);
            let registry = &rig.registry;
            registry
                .authorize_session_send(&key, Some(&flows()))
                .await
                .unwrap();
            registry
                .authorize_session_read(&key, &access(&flows(), "session.read"))
                .await
                .unwrap();
            let scope = SendScope::Unstamped;
            registry
                .authorize_session_owner(&key, Some(&flows()), &scope)
                .await
                .unwrap();
            let after = rig.runtime.views().memory(|_| 0);
            assert_eq!(
                (after.loads, after.loaded_bytes, after.hits),
                (views.loads, views.loaded_bytes, views.hits),
                "{class}: the checks load no view and are served none"
            );
            reads.push(rig.runtime.log_reads.load(Relaxed) - log);
        }
        // An ephemeral chat's deadline is read once besides its owner.
        let first = if class == StorageClass::Ephemeral {
            2
        } else {
            1
        };
        assert_eq!(reads, [first, 0], "{class}");
    }
    assert_eq!(rig.registry.repairs_started(), 0);
}

/// A caller doesn't wait for a long repair until it gives up: it is told to try again, five
/// seconds after the repair began, and so is everybody who asks later. The repair goes on without
/// them.
#[tokio::test(start_paused = true)]
async fn a_long_repair_answers_try_again_and_goes_on() {
    let rig = Rig::new("damaged-long", Duration::from_secs(600)).await;
    let records = finished(&flows(), None, now_ms());
    let key = chat(&rig, CLASS, "long", &records, true).await;
    // Whoever repairs needs the lease, which a pass of retention holds here.
    let repairing = super::super::Deleting::start(&rig.service.store.repairing, &key);
    let lease = rig.service.lease(&key).unwrap();
    let sentence = "session_needs_recovery: This session is being repaired after an unexpected \
                    shutdown. Try again in a few seconds.";
    let began = tokio::time::Instant::now();
    let access = access(&flows(), "session.read");
    let requests = [
        rig.registry.status(&key).await.map(|_| ()),
        rig.registry
            .authorize_session_send(&key, Some(&flows()))
            .await,
        rig.registry.authorize_session_read(&key, &access).await,
        rig.registry.delete_session(&key, false).await.map(|_| ()),
        rig.registry
            .actor_for(&key)
            .await
            .map(|_| ())
            .map_err(ServeError::from),
    ];
    for answer in requests {
        assert!(
            matches!(&answer, Err(ServeError::Open(said, Some(class)))
                if said == sentence && *class == broca_protocol::ErrorClass::Transient),
            "{answer:?}"
        );
    }
    let waited = began.elapsed();
    let wait = crate::registry::repair::WAIT;
    assert!(
        (wait..wait + Duration::from_secs(1)).contains(&waited),
        "{waited:?}"
    );

    drop(lease);
    drop(repairing);
    while rig.registry.repair_in_flight(&key) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(repairs(&rig, &key).await, 1);
    assert!(rig.registry.status(&key).await.is_ok());
    assert_eq!(rig.registry.repairs_started(), 1);
}

/// A damaged chat that is moving to another computer may not be written to, so nothing repairs it
/// and it is refused as before. It is repaired once the move is given up.
#[tokio::test]
async fn a_damaged_chat_that_moves_isnt_repaired() {
    let rig = Rig::new("damaged-moving", Duration::from_secs(600)).await;
    let records = finished(&flows(), None, now_ms());
    let key = chat(&rig, CLASS, "moving", &records, true).await;
    let fences = rig.root.join("session-store-moves/fences");
    std::fs::create_dir_all(&fences).unwrap();
    let freeze = serde_json::json!({"cutId": "cut-1", "endOffset": 0, "lineage_id": "l"});
    std::fs::write(
        fences.join(format!("{}.moving", addr(&key).0)),
        freeze.to_string(),
    )
    .unwrap();
    let answer = rig
        .registry
        .authorize_session_send(&key, Some(&flows()))
        .await;
    assert!(
        matches!(&answer, Err(ServeError::Open(said, _))
            if said.contains("must be repaired before it can be read")),
        "{answer:?}"
    );
    std::fs::remove_dir_all(&fences).unwrap();
    assert!(rig
        .registry
        .authorize_session_send(&key, Some(&flows()))
        .await
        .is_ok());
}

/// A power cut during a chat's first write can take the record of who started it and leave the
/// message. Nobody reads that message until a run starts again: by the records everybody could.
#[tokio::test]
async fn a_message_whose_owner_was_lost_is_read_by_nobody() {
    let rig = answering("damaged-ownerless", Duration::from_secs(600)).await;
    let Record::RunStart(mut start) = started(&owner(), None, now_ms()) else {
        unreachable!("`started` builds a run start");
    };
    // The id its sender sends it again with.
    start.send_id = Some("k2".into());
    let mut first = vec![Record::RunStart(start)];
    first.extend(said(1));
    let key = seed(&rig, CLASS, "ownerless", &[], &first, true).await;
    let unknown = |answer: Result<(), ServeError>, what: &str| {
        let text = match &answer {
            Err(ServeError::Transient(text)) => text,
            Err(ServeError::Open(text, Some(broca_protocol::ErrorClass::Transient))) => text,
            other => panic!("{what}: {other:?}"),
        };
        let expected = "broca could not check who owns this session. Try again.";
        assert_eq!(text, expected, "{what}");
    };
    let registry = &rig.registry;
    let plain = SendScope::Unstamped;
    for from in [owner(), flows(), BindPrincipal::Direct] {
        for op in ["session.read", "session.subscribe", "session.head"] {
            let access = access(&from, op);
            unknown(registry.authorize_session_read(&key, &access).await, op);
        }
        let who = Some(&from);
        unknown(
            registry.authorize_session_owner(&key, who, &plain).await,
            "warm",
        );
        let cancel = registry.authorize_session_cancel(&key, who, &plain, None);
        unknown(cancel.await, "cancel");
        let retract = registry.authorize_session_retract(&key, who, &plain, None);
        unknown(retract.await, "retract");
        let params = serde_json::json!({});
        let upload = registry.upload(&key, who, &plain, "session.upload_begin", params);
        unknown(upload.await.map(|_| ()), "upload");
    }
    let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
    assert_eq!(view.conversation.placed, 2, "the message and the notice");

    // It is sent to as a new chat is, and belongs to whoever starts the first run. Its creator's
    // repeated send is taken as a new message, since the record of the first one is gone.
    let sent = send(&rig, &key, &owner(), SendScope::Unstamped).await;
    assert!(sent.is_ok(), "{sent:?}");
    let read = async |from| {
        let access = access(&from, "session.read");
        registry.authorize_session_read(&key, &access).await
    };
    assert!(read(owner()).await.is_ok());
    let page = crate::serve::SessionReadRequest::new(key.clone(), None, None);
    let page = registry.read(page).await.unwrap();
    let said: Vec<String> = page
        .messages
        .iter()
        .map(|message| format!("{:?}", message.message.content))
        .collect();
    let times = |text: &str| said.iter().filter(|said| said.contains(text)).count();
    assert_eq!((times("xxxxxxxxxx"), times("hello")), (1, 1), "{said:?}");
    let stranger = read(flows()).await;
    assert!(
        matches!(stranger, Err(ServeError::ScopeRefused(_))),
        "{stranger:?}"
    );
    assert!(rig.registry.stop_and_seal().await);
}

/// A session that may have lost who started it isn't one that nobody has started, whether its
/// first message is still there or not, so no caller with a name may release it.
#[tokio::test]
async fn a_session_whose_owner_was_lost_is_released_by_nobody() {
    use crate::serve::SessionChangeError;
    let rig = answering("damaged-release", Duration::from_secs(600)).await;
    for (name, holds_a_message) in [("message", true), ("nothing", false)] {
        let mut first = vec![started(&owner(), None, now_ms())];
        if holds_a_message {
            first.extend(said(1));
        }
        let key = seed(&rig, CLASS, name, &[], &first, true).await;
        for from in [owner(), flows()] {
            let answer = rig
                .registry
                .session_release(&key, Some(&from), &SendScope::Unstamped, None)
                .await;
            assert!(
                matches!(answer, Err(SessionChangeError::Unsupported(_))),
                "{name}: {answer:?}"
            );
        }
        assert_eq!(rig.runtime.class_of(&key).unwrap(), Some(CLASS), "{name}");
    }
    assert!(rig.registry.stop_and_seal().await);
}

/// A chat that was opened with a plan or imported has an owner without any message of a run, and
/// a repair that lost records of it changes nothing about who reads it.
#[tokio::test]
async fn a_chat_without_a_run_whose_owner_is_known_stays_readable() {
    let rig = Rig::new("damaged-adopted", Duration::from_secs(600)).await;
    let scope = SessionScope {
        flow_id: None,
        sender: None,
        ..flow_scope(&owner())
    };
    let mut parts = rig
        .runtime
        .parts_for(CLASS, Cipher::XChaCha20Poly1305)
        .clone();
    let (setup, manifest) = crate::store_actor::move_in_tests::opening(&mut parts, "plan-1");
    let opened = Record::SessionAdopted(Box::new(SessionAdopted {
        send_id: "adopt-1".into(),
        plan_identity: "plan-1".into(),
        last_ordinal: None,
        opening: Some(SessionOpening {
            principal: serde_json::to_value(owner()).unwrap(),
            scope: serde_json::to_value(&scope).unwrap(),
            setup,
            manifest,
        }),
        retention_policy: None,
        at_ms: Some(now_ms()),
        request_plan_digest: None,
    }));
    let Record::RunStart(mut seed_start) = started(&owner(), Some(&scope), now_ms()) else {
        unreachable!("`started` builds a run start");
    };
    seed_start.seeded = Some(true);
    for (name, first) in [
        ("opened", opened),
        ("imported", Record::RunStart(seed_start)),
    ] {
        let mut later = vec![store_queued(None, now_ms())];
        later.extend(said(1));
        let key = seed(&rig, CLASS, name, &[first], &later, true).await;
        let registry = &rig.registry;
        let plain = SendScope::Unstamped;
        let owns = registry
            .authorize_session_owner(&key, Some(&owner()), &plain)
            .await;
        assert!(owns.is_ok(), "{name}: {owns:?}");
        let access = access(&owner(), "session.read");
        let read = registry.authorize_session_read(&key, &access).await;
        assert!(read.is_ok(), "{name}: {read:?}");
        let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
        assert!(
            view.operations.unattributed_risk,
            "{name}: records may be lost"
        );
        assert_eq!(
            view.conversation.placed, 2,
            "{name}: the message and the notice"
        );
    }
}

/// A chat that was due when it was repaired, and that a message was written to since, is kept for
/// its whole time again: from then on its own records say when it is due.
#[tokio::test]
async fn a_message_after_the_repair_ends_the_old_deadline() {
    let rig = answering("damaged-written", Duration::from_millis(50)).await;
    let at_ms = now_ms() - 2 * DAY_MS;
    let mut records = finished(&owner(), None, at_ms);
    // Its spend isn't exported, so nothing deletes it although it is due.
    records.pop();
    records.push(kept(Keep::days(1)));
    let last = message(3, at_ms, 10);
    let class = StorageClass::Ephemeral;
    let key = seed(&rig, class, "written", &records, &last, true).await;
    let access = access(&owner(), "session.read");
    let read = || rig.registry.authorize_session_read(&key, &access);
    let due = read().await;
    assert!(matches!(due, Err(ServeError::UnknownSession)), "{due:?}");
    assert_eq!(rig.registry.sweep_once(now_ms()).await.unwrap(), 0);
    assert!(rig.holds(&key), "a chat that owes spend is kept");

    let sent = send(&rig, &key, &owner(), SendScope::Unstamped).await;
    assert!(sent.is_ok(), "{sent:?}");
    closed(&rig, &key).await;
    let read = read().await;
    assert!(read.is_ok(), "{read:?}");
    assert_eq!(rig.registry.sweep_once(now_ms()).await.unwrap(), 0);
    assert!(rig.holds(&key));
    assert_eq!(repairs(&rig, &key).await, 1);
    assert!(rig.registry.stop_and_seal().await);
}

/// A chat that was still busy when the power went had no deadline, however old its records are:
/// the pass that repairs it doesn't delete it with the answer still owed to whoever sent.
#[tokio::test]
async fn a_chat_that_had_work_isnt_deleted_by_its_repair() {
    let at_ms = now_ms() - 2 * DAY_MS;
    let released = Record::Retention(Retention {
        event: RetentionEvent::Released,
        at_ms,
        policy: None,
    });
    let running = vec![started(&owner(), None, at_ms)];
    let mut queued = finished(&owner(), None, at_ms);
    queued.push(store_queued(None, at_ms));
    let idle = finished(&owner(), None, at_ms);
    let access = access(&owner(), "session.read");
    let limits = [("kept", kept(Keep::days(1))), ("released", released)];
    for (limit, limited) in limits {
        for (work, records, busy) in [
            ("running", &running, true),
            ("queued", &queued, true),
            ("idle", &idle, false),
        ] {
            let name = format!("{limit}, {work}");
            // Without an export nothing but its deadline keeps a chat whose spend isn't exported.
            let rig = Rig::without_billing("damaged-busy").await;
            let mut records = records.clone();
            records.push(limited.clone());
            let ordinal = if work == "running" { 1 } else { 3 };
            let last = message(ordinal, at_ms, 10);
            let class = StorageClass::Ephemeral;
            let key = seed(&rig, class, &name, &records, &last, true).await;
            let deleted = rig.registry.sweep_once(now_ms()).await.unwrap();
            assert_eq!(deleted, usize::from(!busy), "{name}");
            assert_eq!(rig.holds(&key), busy, "{name}");
            if busy && limit == "kept" {
                // Its day counts from the repair.
                assert_eq!(rig.registry.sweep_once(now_ms()).await.unwrap(), 0);
                let read = rig.registry.authorize_session_read(&key, &access).await;
                assert!(read.is_ok(), "{name}: {read:?}");
            }
        }
    }
}

/// Leaves the chat `key` as a power cut during its repair does: its head says that a repair began,
/// and its log is as damaged as before.
async fn cut_repair(rig: &Rig, class: StorageClass, key: &BindIdentity) {
    use broca_session_store::backend::SessionBackend;
    use broca_session_store::head::{self, Residence};
    let backend = LocalBackend::for_state_root(class.store_root(&rig.root), &rig.root);
    let (stored, version) = backend.read_head(&addr(key)).await.unwrap().unwrap();
    let (mut head, data_key) = head::open(&stored, &deployment()).unwrap();
    head.residence = Residence::Recovering(broca_session_store::keys::random_id());
    backend
        .write_head(
            &addr(key),
            &head::seal(&head, &data_key),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
}

/// Lets nothing load a stored view until it is dropped. A repair started meanwhile stops with the
/// chat's lease held, where it reads the deadline the chat had.
struct NoViews {
    _slots: [closed_view_load::Slot; closed_view_load::MAX_BUILDS],
    _test: tokio::sync::MutexGuard<'static, ()>,
}

impl NoViews {
    async fn start() -> Self {
        let test = closed_view_load::CAPACITY_TEST.lock().await;
        Self {
            _slots: [
                closed_view_load::acquire("held", "test").await,
                closed_view_load::acquire("held", "test").await,
            ],
            _test: test,
        }
    }
}

/// While the module starts, the open of a damaged chat with an unfinished run waits for the repair
/// however long it takes. Given up on, the chat would keep that run until somebody opened it.
#[tokio::test(start_paused = true)]
async fn a_start_waits_for_a_long_repair() {
    for asked in [true, false] {
        let name = format!("damaged-start-{asked}");
        let rig = Rig::new(&name, Duration::from_secs(600)).await;
        let running = [started(&owner(), None, now_ms())];
        let key = chat(&rig, CLASS, &name, &running, true).await;
        // A run registers its chat for the next start.
        let root = CLASS.store_root(&rig.root);
        crate::store_open::recovery_index::insert(&root, &addr(&key)).unwrap();
        // Whoever repairs needs the lease, which a pass of retention holds here.
        let repairing = super::super::Deleting::start(&rig.service.store.repairing, &key);
        let lease = rig.service.lease(&key).unwrap();
        let request = async {
            if asked {
                let answer = rig.registry.status(&key).await;
                assert!(answer.is_err(), "a caller is told to try again: {answer:?}");
            }
        };
        let pass = async {
            tokio::time::sleep(6 * crate::registry::repair::WAIT).await;
            drop(lease);
            drop(repairing);
        };
        let start = rig.registry.recover_store_crash_orphans();
        let ((), swept, ()) = Box::pin(async { tokio::join!(request, start, pass) }).await;
        let swept = swept.unwrap();
        assert!(swept.failed.is_empty(), "{name}: {:?}", swept.failed);
        assert_eq!((swept.recovered, swept.lease_held), (1, 0), "{name}");
        assert_eq!(rig.registry.slot_state(&key), Some("open"), "{name}");
        assert_eq!(repairs(&rig, &key).await, 1, "{name}");
    }
}

/// A person's message that arrives while a request's repair holds the chat waits for it and is
/// then taken: it isn't refused as if another program had the chat, and nobody repairs twice.
#[tokio::test(start_paused = true)]
async fn a_message_waits_for_the_repair_a_request_started() {
    let rig = answering("damaged-message", Duration::from_secs(600)).await;
    let records = finished(&owner(), None, now_ms());
    let key = chat(&rig, CLASS, "message", &records, true).await;
    cut_repair(&rig, CLASS, &key).await;
    let views = NoViews::start().await;
    let message = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(rig.registry.repair_in_flight(&key));
        assert!(rig.service.lease(&key).is_err(), "the repair has the lease");
        send(&rig, &key, &owner(), SendScope::Unstamped).await
    };
    let repaired = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(views);
        // The repair now writes files. On a stopped clock its waiters' time would jump to its end
        // while it does.
        tokio::time::resume();
    };
    let (status, sent, ()) =
        Box::pin(async { tokio::join!(rig.registry.status(&key), message, repaired) }).await;
    assert!(status.is_ok(), "{status:?}");
    assert!(sent.is_ok(), "{sent:?}");
    assert_eq!(rig.registry.repairs_started(), 1);
    assert_eq!(repairs(&rig, &key).await, 1);
    assert!(rig.registry.stop_and_seal().await);
}

/// A person's message that arrives while a pass of retention repairs the chat waits for the pass,
/// which holds the chat's lease, and is then taken.
#[tokio::test(start_paused = true)]
async fn a_message_waits_for_the_pass_that_repairs_its_chat() {
    let rig = answering("damaged-pass", Duration::from_secs(600)).await;
    let class = StorageClass::Ephemeral;
    let mut records = finished(&owner(), None, now_ms());
    records.push(kept(Keep::days(1)));
    let key = chat(&rig, class, "pass", &records, true).await;
    cut_repair(&rig, class, &key).await;
    let views = NoViews::start().await;
    let message = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(rig.service.lease(&key).is_err(), "the pass has the lease");
        assert!(!rig.registry.repair_in_flight(&key));
        send(&rig, &key, &owner(), SendScope::Unstamped).await
    };
    let repaired = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(views);
        // The repair now writes files. On a stopped clock its waiters' time would jump to its end
        // while it does.
        tokio::time::resume();
    };
    let (swept, sent, ()) =
        Box::pin(async { tokio::join!(rig.registry.sweep_once(now_ms()), message, repaired) })
            .await;
    assert_eq!(swept.unwrap(), 0);
    assert!(sent.is_ok(), "{sent:?}");
    assert_eq!(rig.registry.repairs_started(), 0, "the pass repaired it");
    assert_eq!(repairs(&rig, &key).await, 1);
    assert!(rig.registry.stop_and_seal().await);
}

/// A pass of retention that repairs a chat for long keeps a person's message waiting no longer
/// than a request's own repair does.
#[tokio::test(start_paused = true)]
async fn a_long_repair_by_a_pass_answers_try_again_as_soon() {
    let rig = Rig::new("damaged-long-pass", Duration::from_secs(600)).await;
    let records = finished(&owner(), None, now_ms());
    let key = chat(&rig, CLASS, "long-pass", &records, true).await;
    let _repairing = super::super::Deleting::start(&rig.service.store.repairing, &key);
    let _lease = rig.service.lease(&key).unwrap();
    let began = tokio::time::Instant::now();
    let sent = send(&rig, &key, &owner(), SendScope::Unstamped).await;
    let waited = began.elapsed();
    assert!(
        matches!(&sent, Err(ServeError::Open(said, _)) if said.contains("is being repaired")),
        "{sent:?}"
    );
    let wait = crate::registry::repair::WAIT;
    assert!(
        (wait..wait + Duration::from_secs(1)).contains(&waited),
        "{waited:?}"
    );
}

/// The repair of a chat that nothing ever makes due doesn't read its old messages to look for a
/// deadline. So one of them that can't be read any more doesn't keep the chat from being repaired,
/// and a long chat's repair stays as short as its open log.
#[tokio::test]
async fn the_repair_of_a_chat_without_a_time_limit_reads_no_old_message() {
    let rig = Rig::new("damaged-long-chat", Duration::from_secs(600)).await;
    let key = rig.key("long");
    let mut records = vec![started(&owner(), None, now_ms())];
    records.extend((1..=4).flat_map(|ordinal| message(ordinal, now_ms(), 10)));
    records.extend([store_end("r1", now_ms()), store_billed("r1")]);
    let store = CLASS.store_root(&rig.root);
    let backend = LocalBackend::for_state_root(store.clone(), &rig.root);
    let mut session = Session::create(&backend, addr(&key), triple(&key), &deployment(), false)
        .await
        .unwrap();
    session.append(&records, true).await.unwrap();
    let carry = broca_session_store::session::Carry::default();
    let sealed = session.seal_at_entry(4, &carry, now_ms()).await.unwrap();
    assert!(sealed.is_some(), "three messages are sealed");
    let (log, confirmed) = session.open_log();
    let last = message(5, now_ms(), 10);
    session.append(&last, false).await.unwrap();
    drop(session);
    damage(&store, &key, &log, confirmed);
    assert!(remove_messages_in(&rig, CLASS, &key) > 0);

    let status = rig.registry.status(&key).await;
    assert!(matches!(status, Ok(StatusResponse::Idle)), "{status:?}");
    let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
    assert!(
        view.records_from(0).await.is_err(),
        "the old messages can't be read"
    );
}
