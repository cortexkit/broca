//! Leaving a session for good, what a left session refuses and keeps, and deleting it.

use std::collections::BTreeMap;
use std::path::Path;

use super::*;
use crate::actor::SendKey;
use crate::registry::OpenError;
use crate::serve::{ServeError, ServeHandler, SessionChangeError};
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::{BindPrincipal, RunId, SendScope};
use broca_records::move_fence::left::{self, Left};
use broca_records::part_names;
use broca_session_store::head::{EarlierPart, SessionBeginning, SessionStart};
use broca_session_store::record::{EntryFacts, HarnessFrozen, Input, Placement};
use broca_session_store::session::{Carry, PartRef, SealedPart};
use cortexkit_role_llm_runner::sealed::{self, LeaveRequest, ReleasePartRequest};
use cortexkit_role_llm_runner::session_retention::{ReleaseExpect, ReleaseState};

#[path = "leaving/exporting.rs"]
mod exporting;
#[path = "leaving/formats.rs"]
mod formats;
#[path = "leaving/kills.rs"]
mod kills;
#[path = "leaving/moved_away.rs"]
mod moved_away;
#[path = "leaving/moving_in.rs"]
mod moving_in;
#[path = "leaving/nothing_sealed.rs"]
mod nothing_sealed;
#[path = "leaving/parts.rs"]
mod parts;
#[path = "leaving/refusals.rs"]
mod refusals;
#[path = "leaving/unreadable_setup.rs"]
mod unreadable_setup;

const MOVE: &str = "move-one";
const CLASS: StorageClass = StorageClass::Durable;

async fn replace_identity(rig: &Rig, key: &BindIdentity) -> String {
    use broca_session_store::{
        backend::SessionBackend,
        codec::{hex, Id128},
        head,
    };
    let backend = rig.runtime.class_backend(CLASS);
    let addr = addr(key);
    let (bytes, version) = backend.read_stored_head(&addr).unwrap().unwrap();
    let (mut head, encryption) = head::open(&bytes, rig.runtime.deployment()).unwrap();
    let identity = Id128([42; 16]);
    head.history_identity = Some(identity);
    head.features
        .push(broca_records::floor::REPLACED_HISTORY_FEATURE.into());
    head.features.sort_unstable();
    backend
        .write_head(
            &addr,
            &head::seal(&head, &encryption),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
    hex(&identity.0)
}

fn module(id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: id.into(),
    }
}

/// The module that owns every session these tests seed.
fn owner() -> BindPrincipal {
    module("coordinator")
}

fn freeze() -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: MOVE.into(),
        request_key: "freeze-one".into(),
    })
}

fn started(run: &str, retention: Option<u64>) -> Record {
    let Record::RunStart(mut start) = store_start(run, retention, STARTED_MS) else {
        unreachable!("`store_start` builds a run start");
    };
    start.principal = Some(serde_json::to_value(owner()).unwrap());
    start.send_id = Some(format!("send-{run}"));
    Record::RunStart(start)
}

/// A finished run whose spend is exported.
fn finished(retention: Option<u64>) -> Vec<Record> {
    vec![
        started("r1", retention),
        store_end("r1", ENDED_MS),
        store_billed("r1"),
    ]
}

pub(super) fn user_message(ordinal: u64, tag_base: u64) -> [Record; 2] {
    [
        Record::Input(Input {
            media: Vec::new(),
            run_id: "r1".into(),
            placement: Placement::RunInput,
            message: Arc::new(Message::new(
                Role::User,
                vec![ContentBlock::Text {
                    text: format!("message {ordinal}").into(),
                }],
            )),
            written_at_ms: Some(ordinal),
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
        }),
        Record::EntryFacts(Arc::new(EntryFacts {
            ordinal,
            written_at_ms: Some(ordinal),
            tag_base,
            notice: None,
            usage: None,
            generated_under: None,
            native: true,
            render_tags: false,
            clean_reply: false,
            mid: format!("m{ordinal}"),
            run_id: None,
            created_at_ms: None,
            delivery_mode: None,
            delivery_tool_call_id: None,
            client_message_id: None,
            sender: None,
            marks: None,
            no_display_facts: None,
            reasoning_summaries: Vec::new(),
            rich_ui: None,
            reply_method: None,
            imported_display: None,
            changed_by: Vec::new(),
            reply_cleaning: None,
            turn_end_word: None,
            runner_tag_base: None,
            legacy_view_seq: None,
            notices: Vec::new(),
            named_speaker: None,
            send_id: None,
            kept_notice: None,
        })),
    ]
}

/// Creates the session `key` holding four messages of a finished run, the first three of them
/// sealed, then `last`. Returns the reference to the sealed ones.
async fn seed_chat(rig: &Rig, key: &BindIdentity, last: &[Record]) -> PartRef {
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let mut session = Session::create(&backend, addr(key), triple(key), &deployment(), false)
        .await
        .unwrap();
    let mut records = vec![started("r1", None)];
    records.extend((1..=4).flat_map(|ordinal| user_message(ordinal, ordinal - 1)));
    records.extend([store_end("r1", ENDED_MS), store_billed("r1")]);
    session.append(&records, true).await.unwrap();
    session
        .seal_at_entry(4, &Carry::default(), ENDED_MS)
        .await
        .unwrap()
        .expect("three messages are sealed");
    if !last.is_empty() {
        session.append(last, true).await.unwrap();
    }
    let part = session.sealed_part().await.unwrap().unwrap();
    session.close().await.unwrap();
    assert_eq!(part.through.ordinal, 3);
    part
}

/// Creates the session `key`, which continues the chat of `part` after it.
async fn seed_continuing(rig: &Rig, key: &BindIdentity, part: &PartRef) {
    let live = LocalBackend::new(rig.root.join("empty"));
    let empty = Session::create(&live, addr(key), triple(key), &deployment(), false)
        .await
        .unwrap();
    let mut session = empty
        .stage_replacement(
            LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root),
            ENDED_MS,
            Some(SessionBeginning {
                start: SessionStart {
                    first_ordinal: part.through.ordinal + 1,
                    tag_before: part.through.tag_checkpoint,
                },
                earlier: vec![EarlierPart {
                    store: crate::store_open::PART_STORE.into(),
                    part: part.clone(),
                }],
            }),
        )
        .await
        .unwrap();
    session.append(&finished(None), true).await.unwrap();
    session.close().await.unwrap();
}

impl Rig {
    async fn leave_as(
        &self,
        key: &BindIdentity,
        principal: Option<&BindPrincipal>,
        move_id: &str,
        request_key: &str,
    ) -> Result<(), &'static str> {
        self.registry
            .leave_session(
                key,
                principal,
                &SendScope::Internal,
                &LeaveRequest::new(move_id, request_key),
            )
            .await
            .map_err(|error| error.code())
    }

    async fn leave(&self, key: &BindIdentity) -> Result<(), &'static str> {
        self.leave_as(key, Some(&owner()), MOVE, "leave-one").await
    }

    async fn release_part(&self, part: &PartRef) -> Result<bool, &'static str> {
        self.release_part_as(part, Some(&owner())).await
    }

    async fn release_part_as(
        &self,
        part: &PartRef,
        principal: Option<&BindPrincipal>,
    ) -> Result<bool, &'static str> {
        self.registry
            .release_part(principal, &SendScope::Internal, &release_request(part))
            .await
            .map_err(|error| error.code())
    }

    async fn release(&self, key: &BindIdentity) -> Result<ReleaseState, &'static str> {
        self.release_as(key, Some(&owner()), None).await
    }

    async fn release_as(
        &self,
        key: &BindIdentity,
        principal: Option<&BindPrincipal>,
        expect: Option<ReleaseExpect>,
    ) -> Result<ReleaseState, &'static str> {
        self.registry
            .session_release(key, principal, &SendScope::Internal, expect)
            .await
            .map(|reply| reply.state)
            .map_err(|error| error.code())
    }

    async fn billing_owed(&self, key: &BindIdentity) -> usize {
        let view = self.runtime.current_view(key).await.unwrap().unwrap();
        view.operations.billing_owed.len()
    }

    fn mark(&self, key: &BindIdentity) -> Option<Left> {
        left::read_left(&self.root, &addr(key).0).unwrap()
    }

    fn stored(&self, key: &BindIdentity) -> bool {
        self.runtime.class_of(key).unwrap().is_some()
    }

    /// Everything stored under the state root but the lease files, which only say who holds a
    /// session now.
    fn files(&self) -> BTreeMap<PathBuf, String> {
        files_below(&self.root)
    }

    /// The files of the session `key` in every root.
    fn session_files(&self, key: &BindIdentity) -> BTreeMap<PathBuf, String> {
        let address = addr(key).0;
        let mut files = self.files();
        files.retain(|path, _| {
            path.starts_with(CLASS.store_root(Path::new("")))
                && path
                    .components()
                    .any(|part| part.as_os_str() == address.as_str())
                && !path.starts_with(CLASS.store_root(Path::new("")).join("recovery-candidates"))
        });
        assert!(!files.is_empty());
        files
    }

    /// The module started again over the same state root.
    async fn restarted(&self) -> Rig {
        let mut rig = Rig::at(
            self.root.clone(),
            Duration::from_secs(600),
            Arc::new(NoRuns),
        )
        .await;
        rig.borrowed_root = true;
        rig
    }
}

fn files_below(root: &Path) -> BTreeMap<PathBuf, String> {
    let mut files = BTreeMap::new();
    let mut folders = vec![root.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(&folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(root).unwrap().to_owned();
            if name.starts_with("leases") {
                continue;
            }
            if path.is_dir() {
                folders.push(path);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                files.insert(name, broca_records::move_fence::digest(&bytes));
            }
        }
    }
    files
}

fn release_request(part: &PartRef) -> ReleasePartRequest {
    ReleasePartRequest::new(
        sealed::PartRef::new(
            crate::store_open::PART_STORE,
            &part.locator,
            &part.incarnation,
        ),
        "release-one",
    )
}

#[tokio::test]
async fn leaving_marks_the_session_the_move_has_frozen_and_repeating_it_changes_nothing() {
    let rig = Rig::new("leave", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let part = seed_chat(&rig, &key, &[freeze()]).await;
    let before = rig.session_files(&key);
    rig.leave(&key).await.unwrap();
    let mark = rig.mark(&key).unwrap();
    assert_eq!(
        (
            mark.move_id.as_str(),
            mark.request_key.as_str(),
            mark.own_part
        ),
        (MOVE, "leave-one", true)
    );
    assert_eq!(mark.incarnation, part.incarnation);
    assert_eq!(mark.triple.session, "chat");
    assert_eq!(rig.session_files(&key), before);

    let marked = rig.files();
    // The same request again, another request of the same move, and another move's.
    rig.leave(&key).await.unwrap();
    rig.leave_as(&key, Some(&owner()), MOVE, "leave-two")
        .await
        .unwrap();
    assert_eq!(
        rig.leave_as(&key, Some(&owner()), "move-two", "leave-one")
            .await,
        Err("session_not_frozen")
    );
    assert_eq!(rig.files(), marked);
    rig.restarted().await.leave(&key).await.unwrap();
    assert_eq!(rig.files(), marked);
}

#[tokio::test]
async fn a_session_without_closed_messages_is_left_without_a_part_of_its_own() {
    let rig = Rig::new("leave-no-part", Duration::from_secs(600)).await;
    let key = rig.key("short");
    let mut records = finished(None);
    records.push(freeze());
    rig.seed_in(CLASS, &key, &records, true).await;
    rig.leave(&key).await.unwrap();
    assert!(!rig.mark(&key).unwrap().own_part);
}

#[tokio::test]
async fn a_session_this_move_has_not_frozen_or_that_still_works_is_not_left() {
    let rig = Rig::new("leave-refused", Duration::from_secs(600)).await;
    let (live, frozen) = (rig.key("live"), rig.key("frozen"));
    rig.seed_in(CLASS, &live, &finished(None), false).await;
    let mut records = finished(None);
    records.push(freeze());
    rig.seed_in(CLASS, &frozen, &records, false).await;
    let paused = rig.key("paused");
    rig.seed_in(
        CLASS,
        &paused,
        &[
            started("r1", None),
            store_paused_for("r1", ENDED_MS, PauseReason::AuthRequired),
            freeze(),
        ],
        false,
    )
    .await;
    let before = rig.files();
    let me = owner();
    let other = module("somebody-else");
    let long = "x".repeat(257);
    for (key, principal, move_id, request_key, code) in [
        (&live, Some(&me), MOVE, "k", "session_not_frozen"),
        (&frozen, Some(&me), "move-two", "k", "session_not_frozen"),
        (
            &rig.key("nowhere"),
            Some(&me),
            MOVE,
            "k",
            "session_not_frozen",
        ),
        (
            &frozen,
            Some(&other),
            MOVE,
            "k",
            "harness_move_not_permitted",
        ),
        (&frozen, None, MOVE, "k", "harness_move_not_permitted"),
        (
            &frozen,
            Some(&BindPrincipal::Direct),
            MOVE,
            "k",
            "harness_move_not_permitted",
        ),
        (&frozen, Some(&me), "", "k", "invalid_params"),
        (&frozen, Some(&me), MOVE, long.as_str(), "invalid_params"),
        // Its run waits for a sign-in, so it isn't idle.
        (&paused, Some(&me), MOVE, "k", "transient"),
    ] {
        assert_eq!(
            rig.leave_as(key, principal, move_id, request_key).await,
            Err(code),
            "{} {move_id}",
            key.session
        );
        assert_eq!(rig.files(), before, "{} {move_id}", key.session);
    }
}

/// A route stamped for a flow or a run of the owner's agent belongs to a sender in the session.
/// What can't be undone isn't up to it, although it presents the owner's name.
#[tokio::test]
async fn a_route_of_a_flow_or_a_run_neither_leaves_nor_releases() {
    let rig = Rig::new("leave-sender-route", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let part = seed_chat(&rig, &key, &[freeze()]).await;
    let route = |flow: Option<&str>, run: Option<&str>| {
        SendScope::Stamped(broca_protocol::BindScope {
            scope: broca_protocol::SessionScope {
                owner: owner(),
                scope_ref: "agent".into(),
                scope_epoch: 1,
                flow_id: flow.map(Into::into),
                sender: None,
                agent_id: None,
                run_id: run.map(Into::into),
                agent_id_frozen: false,
            },
            kind: broca_protocol::ScopeKind::Head,
            parent: None,
            parent_state: None,
            owner_authorized: true,
        })
    };
    let (own, flow, run) = (
        route(None, None),
        route(Some("f"), None),
        route(None, Some("r")),
    );
    let request = LeaveRequest::new(MOVE, "leave-one");
    let leave = async |scope: &SendScope| {
        rig.registry
            .leave_session(&key, Some(&owner()), scope, &request)
            .await
            .map_err(|error| error.code())
    };
    let release = async |scope: &SendScope| {
        rig.registry
            .release_part(Some(&owner()), scope, &release_request(&part))
            .await
            .map_err(|error| error.code())
    };
    let before = rig.files();
    for scope in [&flow, &run] {
        assert_eq!(leave(scope).await, Err("harness_move_not_permitted"));
    }
    assert_eq!(rig.files(), before);
    leave(&own).await.unwrap();
    let before = rig.files();
    for scope in [&flow, &run] {
        assert_eq!(release(scope).await, Err("harness_move_not_permitted"));
    }
    assert_eq!(rig.files(), before);
    assert_eq!(release(&own).await, Ok(true));
}

/// A queued send that would start a run is work the session still has. One that only waits for a
/// run to ride on is not: the compaction provider's notes stay behind, and hold neither an actor
/// nor the leave.
#[tokio::test]
async fn a_queued_note_without_a_run_of_its_own_does_not_hold_the_leave() {
    let rig = Rig::new("leave-queued", Duration::from_secs(600)).await;
    let (send, note) = (rig.key("send"), rig.key("note"));
    let mut records = finished(None);
    let Record::QueuedSend(mut queued) = store_queued(None, ENDED_MS) else {
        unreachable!("`store_queued` builds a queued send");
    };
    queued.send_id = Some("waiting".into());
    queued.submission_id = "sub-r2".into();
    let mut receipt = queued.receipt.unwrap().parse();
    receipt["principal"] = serde_json::to_value(owner()).unwrap();
    queued.receipt = Some(receipt.into());
    records.push(Record::QueuedSend(queued));
    rig.seed_in(CLASS, &send, &records, false).await;
    records.insert(
        3,
        Record::DeliveryOrdered(broca_session_store::record::DeliveryOrdered {
            submission_id: "sub-r2".into(),
            order: serde_json::json!({"modes": ["tool_result"]}),
            sent_by: None,
        }),
    );
    records.push(freeze());
    rig.seed_in(CLASS, &note, &records, false).await;
    let unfinished = async |key: &BindIdentity| {
        let view = rig.runtime.current_view(key).await.unwrap().unwrap();
        assert_eq!(view.operations.queue.len(), 1);
        crate::store_open::left::unfinished(&view.operations)
    };
    assert_eq!(unfinished(&send).await, Some("send_queued"));
    assert_eq!(unfinished(&note).await, None);
    rig.registry.actor_for(&note).await.unwrap();
    let status_of = async |rig: &Rig, key: &BindIdentity| {
        ServeHandler::send_status(&rig.registry, key, "waiting", Some(&owner())).await
    };
    let status = async |rig: &Rig| status_of(rig, &note).await;
    assert!(matches!(
        status(&rig).await.unwrap().result,
        broca_wire::SendResult::Pending { .. }
    ));
    rig.leave(&note).await.unwrap();
    assert!(rig.registry.open_sessions().is_empty());
    assert_eq!(unfinished(&note).await, None);
    // Its sender learns that it never arrives, so that it can send it to the new session.
    let before = rig.files();
    for rig in [&rig, &rig.restarted().await] {
        for _ in 0..2 {
            let ended = status(rig).await;
            assert!(
                matches!(
                    &ended,
                    Err(ServeError::SendEnded {
                        submission_id,
                        outcome: "not_delivered",
                        reason: Some("session_moved"),
                        ..
                    }) if submission_id == "sub-r2"
                ),
                "{ended:?}"
            );
        }
    }
    assert_eq!(rig.files(), before);

    // A chat that moved as a whole copy releases its old session instead. Only a released
    // session that is also frozen has lost its chat: in any other, a message still gets its turn
    // after a run that waits for the person to sign in.
    records.push(Record::Retention(broca_session_store::record::Retention {
        event: broca_session_store::record::RetentionEvent::Released,
        at_ms: ENDED_MS,
        policy: None,
    }));
    let copied = rig.key("copied");
    rig.seed_in(CLASS, &copied, &records, false).await;
    assert!(matches!(
        status_of(&rig, &copied).await,
        Err(ServeError::SendEnded {
            outcome: "not_delivered",
            reason: Some("session_moved"),
            ..
        })
    ));
    let released = rig.key("released");
    records.retain(|record| {
        !matches!(
            record,
            Record::HarnessFrozen(_) | Record::DeliveryOrdered(_)
        )
    });
    // The run is paused instead of finished. Behind a finished one, the first look at the session
    // would open it and start the message's own run.
    let paused = store_paused_for("r1", ENDED_MS, PauseReason::AuthRequired);
    records.splice(1..3, [paused]);
    rig.seed_in(CLASS, &released, &records, false).await;
    assert!(matches!(
        status_of(&rig, &released).await.unwrap().result,
        broca_wire::SendResult::Pending { .. }
    ));
}

/// What a run spent is known only to its session until it is exported, so the session is opened
/// once more to export it before it is left.
#[tokio::test]
async fn what_a_session_spent_is_exported_before_it_is_left() {
    let rig = Rig::new("leave-billing", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let Record::RunStart(mut start) = started("r1", None) else {
        unreachable!("`started` builds a run start");
    };
    start.run_choices = Some(serde_json::json!({"config": {
        "tools": [], "tool_choice": {"type": "auto"}, "generation": {},
        "response_format": broca_protocol::request::ResponseFormat::default(),
        "context_epoch": 0,
    }}));
    let Record::RunEnd(mut end) = store_end("r1", ENDED_MS) else {
        unreachable!("`store_end` builds a run end");
    };
    end.usage = Some(Default::default());
    let owed = [Record::RunStart(start), Record::RunEnd(end), freeze()];
    rig.seed_in(CLASS, &key, &owed, false).await;
    assert_eq!(rig.billing_owed(&key).await, 1);
    rig.leave(&key).await.unwrap();
    assert_eq!(rig.billing_owed(&key).await, 0);
}

/// A run whose own records don't build its spend facts is owed forever. It must not keep the
/// chat from going on elsewhere.
#[tokio::test]
async fn a_run_whose_spend_can_never_be_exported_does_not_hold_the_leave() {
    let rig = Rig::new("leave-unbillable", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    // The start names no tools or generation settings, and the end no usage.
    let owed = [started("r1", None), store_end("r1", ENDED_MS), freeze()];
    rig.seed_in(CLASS, &key, &owed, false).await;
    rig.leave(&key).await.unwrap();
    assert_eq!(rig.billing_owed(&key).await, 1);
}

/// An actor that serves the session gives it and its lease up, and none opens again.
#[tokio::test]
async fn an_open_actor_gives_the_session_up_when_it_is_left() {
    let rig = Rig::new("leave-open", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed_chat(&rig, &key, &[freeze()]).await;
    let actor = rig.registry.actor_for(&key).await.unwrap();
    assert!(rig.registry.open_sessions().contains(&key));
    assert!(rig.service.lease(&key).is_err());
    rig.leave(&key).await.unwrap();
    assert!(actor.tx.is_closed());
    assert!(rig.registry.open_sessions().is_empty());
    drop(rig.service.lease(&key).unwrap());
    assert!(matches!(
        rig.registry.actor_for(&key).await,
        Err(OpenError::SessionLeft)
    ));
}

/// Whatever the policy says, and whoever asks: the session that was left stays, and one whose
/// mark can't be read does too.
#[tokio::test]
async fn a_left_session_never_comes_due() {
    let rig = Rig::new("left-retention", Duration::from_secs(600)).await;
    let class = StorageClass::Ephemeral;
    let (kept, unknown, control) = (rig.key("kept"), rig.key("unknown"), rig.key("control"));
    for key in [&kept, &unknown, &control] {
        // Not frozen, so that only the mark keeps it.
        rig.seed_in(class, key, &finished(Some(SECONDS)), true)
            .await;
    }
    mark_as_left(&rig, &kept, false);
    mark_as_left(&rig, &unknown, false);
    let path = left::left_path(&rig.root, &addr(&unknown).0);
    let mut later: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    later["version"] = 2.into();
    std::fs::write(&path, later.to_string()).unwrap();

    let view = rig.runtime.current_view(&kept).await.unwrap().unwrap();
    assert_eq!(
        rig.runtime.deadline_of(&kept, &view, None).await.unwrap(),
        None
    );
    // Counted, because a pass that takes a session's lease keeps others from it.
    let mut service = RetentionService::new(
        &rig.root,
        Arc::new(FileLeaseStore::new(rig.root.join("leases"))),
    )
    .unwrap();
    let leases = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (acquire, count) = (Arc::clone(&service.acquire), Arc::clone(&leases));
    service.acquire = Arc::new(move |key| {
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        acquire(key)
    });
    assert_eq!(
        service.sweep_store(&rig.runtime, DEADLINE_MS, true).await,
        [control]
    );
    assert_eq!(
        leases.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "only the control's lease is taken"
    );
    assert!(rig
        .service
        .sweep_due_store(&rig.runtime, DEADLINE_MS)
        .await
        .is_empty());
    {
        let _lease = rig.service.lease(&kept).unwrap();
        assert!(!rig
            .service
            .delete_store_under_lease(&rig.runtime, &kept, DEADLINE_MS)
            .await
            .unwrap());
        let _lease = rig.service.lease(&unknown).unwrap();
        assert!(rig
            .service
            .delete_store_under_lease(&rig.runtime, &unknown, DEADLINE_MS)
            .await
            .is_err());
    }
    for paused_run in [false, true] {
        assert!(matches!(
            rig.service
                .delete_store_session_for_operator(&rig.runtime, &kept, DEADLINE_MS, paused_run)
                .await
                .unwrap(),
            crate::retention::store::OperatorDeletion::Busy(_)
        ));
    }
    assert!(rig.stored(&kept) && rig.stored(&unknown));
}

/// Writes the mark of the session `key` without asking whether it may be left.
pub(super) fn mark_as_left(rig: &Rig, key: &BindIdentity, own_part: bool) {
    let incarnation = rig.runtime.stored_incarnation(&addr(key)).unwrap().unwrap();
    write_mark(rig, key, &incarnation, own_part);
}

fn write_mark(rig: &Rig, key: &BindIdentity, incarnation: &str, own_part: bool) {
    let triple = triple(key);
    left::write_left(
        &rig.root,
        &addr(key).0,
        &Left::new(
            left::LeftSession {
                project_root: triple.project_root,
                harness: triple.harness,
                session: triple.session,
            },
            MOVE,
            "leave-one",
            ENDED_MS,
            incarnation,
            own_part,
        ),
    )
    .unwrap();
}

/// A mark that outlived its session says nothing about a session created at the address since.
#[tokio::test]
async fn a_mark_of_a_deleted_session_does_not_bind_its_successor() {
    let rig = Rig::new("left-stale", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    rig.seed_in(CLASS, &key, &finished(None), false).await;
    write_mark(&rig, &key, &"0".repeat(32), true);
    rig.registry.check_move(&key, true).unwrap();
    rig.registry.actor_for(&key).await.unwrap();
}
