//! Views and undo at the border of a chat whose older messages are in earlier parts: the first
//! view after the import, later views, the requests under them, and an undo that would go behind
//! the border.
//!
//! The session holds the four exchanges of [`exchanges`], numbered after the border. Where a rule
//! depends on what a part holds, the parts are real ones, one written by this module's own runs
//! and one imported as another module writes its closed messages. Everywhere else the head names
//! parts that don't exist, so a test that passes has also shown that nobody opened them.

use std::sync::atomic::{AtomicUsize, Ordering};

use broca_core::compaction_v2::protocol::view::View;
use broca_session_store::backend::SessionBackend as _;
use broca_session_store::head::{EarlierPart, SessionBeginning, SessionStart};
use broca_session_store::record::{EntryFacts, Input, Placement};
use broca_session_store::session::{
    Carry, PartError, PartRef, PartThrough, RevertRefusal, Reverted, SealedPart, GRACE_MS,
};
use cortexkit_role_llm_runner::errors::SealedHistoryRefusal;
use serde_json::{json, Value};

use super::*;
use crate::chat_border::{self, EarlierMessages, UndoRefusal};
use crate::chat_start;

/// The store name of the parts this module writes, and of those another module writes.
const OWN: &str = "broca";
const OTHER: &str = "thalamus-harness";

/// How many messages this module's own part of a chat holds.
const OWN_ROWS: u64 = 20;

/// The highest part number [`exchanges`] takes in a chat of its own: one for each question and two
/// for each answer.
const OWN_TAGS: u64 = 12;

/// The stores holding a chat's earlier parts, and how often somebody asked them for a message.
#[derive(Default)]
struct Stores {
    kept: Vec<(&'static str, &'static MemoryBackend, u16)>,
    asked: AtomicUsize,
}

impl Stores {
    fn asked(&self) -> usize {
        self.asked.swap(0, Ordering::SeqCst)
    }
}

fn key_of(id: u16) -> DeploymentKey {
    DeploymentKey::new(id, &[id as u8; 32])
}

#[async_trait::async_trait]
impl EarlierMessages for Stores {
    async fn message_by_id(
        &self,
        parts: &[EarlierPart],
        mid: &str,
    ) -> Result<Option<u64>, SealedHistoryRefusal> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        for EarlierPart { store, part } in parts.iter().rev() {
            let refused = |error| chat_border::unreadable(&part.through, error);
            let (_, backend, key) = self.kept.iter().find(|(name, ..)| name == store).unwrap();
            let opened = SealedPart::open(*backend, &key_of(*key), part)
                .await
                .map_err(refused)?;
            if let Some(entry) = opened.entry_by_mid(mid).await.map_err(refused)? {
                return Ok(Some(entry.ordinal));
            }
        }
        Ok(None)
    }

    async fn formats(
        &self,
        parts: &[EarlierPart],
    ) -> Result<cortexkit_role_llm_runner::sealed::Formats, PartError> {
        chat_border::OnlyFormats.formats(parts).await
    }
}

/// Where a chat's older messages are, with an id of one in the newest part that isn't its last,
/// and one in the oldest part.
struct Older {
    beginning: SessionBeginning,
    stores: Arc<Stores>,
    ids: Vec<String>,
}

impl Older {
    fn border(&self) -> &PartThrough {
        &self.beginning.earlier.last().unwrap().part.through
    }

    fn start(&self) -> chat_start::Start {
        chat_start::Start {
            first: self.beginning.start.first_ordinal,
            tag_before: self.beginning.start.tag_before,
        }
    }

    /// The same chat, with every part's store as `kept`.
    fn kept_in(&self, backend: &'static MemoryBackend, key: u16) -> Arc<Stores> {
        Arc::new(Stores {
            kept: [OWN, OTHER].map(|store| (store, backend, key)).to_vec(),
            asked: AtomicUsize::new(0),
        })
    }
}

fn beginning(earlier: Vec<EarlierPart>) -> SessionBeginning {
    let through = &earlier.last().unwrap().part.through;
    SessionBeginning {
        start: SessionStart {
            first_ordinal: through.ordinal + 1,
            tag_before: through.tag_checkpoint,
        },
        earlier,
    }
}

/// A chat whose one earlier part exists nowhere: only the head knows its last message.
fn nowhere() -> Older {
    let part = PartRef {
        locator: format!("p1.fedcba9876543210.{}", "c".repeat(64)),
        incarnation: "d".repeat(32),
        position: "s1.9".into(),
        first: 1,
        tag_before: 0,
        through: PartThrough {
            ordinal: 1_400,
            mid: "old-1400".into(),
            tag_checkpoint: 311,
        },
    };
    let store = OTHER.into();
    Older {
        beginning: beginning(vec![EarlierPart { store, part }]),
        stores: Arc::default(),
        ids: Vec::new(),
    }
}

/// The records an import of one question writes, and its receipt: what [`archive`] copies.
async fn one_import() -> (Vec<Record>, broca_session_store::record::ImportReceipt) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let export = json!({"info": {"id": "ses_head"}, "messages": [
        {"id": "msg_u1", "type": "user", "time": {"created": 1000}, "text": "Question."},
    ]});
    let source = Source::of("border-row", serde_json::to_vec(&export).unwrap(), None);
    let (commands, served) = serve(create(backend).await.unwrap());
    imported(ask(&commands, source.import(source.params("imp-row"))).await);
    drop(commands);
    let session = served.await.unwrap();
    let records = session.records_from(1).await.unwrap();
    let records = records.into_iter().map(|(_, record)| record);
    let receipt = session.import_receipt().await.unwrap().unwrap();
    (records.collect(), receipt)
}

/// Messages `first` to `last` as another module stores its closed messages: imported, under ids
/// of its own, and sealed. Each has one numbered text.
async fn archive(first: u64, tag_before: u64, last: u64) -> (&'static MemoryBackend, PartRef) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = Session::create_at_ordinal(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &key_of(2),
        false,
        first,
        tag_before,
    )
    .await
    .unwrap();
    let (records, receipt) = one_import().await;
    let mut group: Vec<Record> = Vec::new();
    let (mut input, mut facts, mut end) = (None::<Input>, None::<EntryFacts>, None);
    for record in records {
        match record {
            Record::RunStart(start) => group.push(Record::RunStart(start)),
            Record::Input(row) => input = Some(row),
            Record::EntryFacts(row) => facts = Some((*row).clone()),
            Record::RunEnd(row) => end = Some(Record::RunEnd(row)),
            _ => {}
        }
    }
    let (input, facts) = (input.unwrap(), facts.unwrap());
    let mut ids = Vec::new();
    for ordinal in first..=last {
        let mid = format!("old-{ordinal}");
        group.push(Record::Input(input.clone()));
        group.push(Record::EntryFacts(Arc::new(EntryFacts {
            ordinal,
            mid: mid.clone(),
            tag_base: tag_before + ordinal - first,
            runner_tag_base: None,
            ..facts.clone()
        })));
        ids.push((mid, ordinal));
    }
    group.push(end.unwrap());
    session
        .append_import(&group, Vec::new(), ids, &receipt)
        .await
        .unwrap();
    session.seal_import_end(1).await.unwrap();
    let part = session.sealed_part().await.unwrap().unwrap();
    session.close().await.unwrap();
    (backend, part)
}

/// [`OWN_ROWS`] messages of this module's own runs from `first` on, sealed, in the store of a
/// session that goes on after them. Gives the first one's id too.
async fn own_part(first: u64, tag_before: u64) -> (&'static MemoryBackend, PartRef, String) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let address = SessionAddr(ADDR.into());
    let mut session = if first == 1 {
        Session::create(backend, address, triple(), &key_of(1), false).await
    } else {
        let key = key_of(1);
        Session::create_at_ordinal(backend, address, triple(), &key, false, first, tag_before).await
    }
    .unwrap();
    let mut parts = MemoryParts::default();
    let compactor = Compactor::default();
    for run in 0..=OWN_ROWS / 2 {
        let run = format!("own-{run}");
        let asked = (run.as_str(), "m");
        run_once(&mut session, &mut parts, &compactor, asked, &run).await;
    }
    session
        .seal_at_entry(first + OWN_ROWS, &Carry::default(), 1)
        .await
        .unwrap()
        .unwrap();
    let part = session.sealed_part().await.unwrap().unwrap();
    let mid = mids_at(&session, &[first]).await.remove(0);
    session.close().await.unwrap();
    (backend, part, mid)
}

/// A chat with two earlier parts, one of each writer, whose border is message `last` and is in a
/// part of `newest`.
async fn older(newest: &str, last: u64) -> Older {
    let (parts, kept, ids);
    if newest == OWN {
        let before = last - OWN_ROWS;
        let (theirs, first) = archive(1, 0, before).await;
        let (ours, second, mid) = own_part(before + 1, first.through.tag_checkpoint).await;
        parts = [(OTHER, first), (OWN, second)];
        kept = vec![(OTHER, theirs, 2), (OWN, ours, 1)];
        ids = vec![mid, "old-7".into()];
    } else {
        let (ours, first, mid) = own_part(1, 0).await;
        let tags = first.through.tag_checkpoint;
        let (theirs, second) = archive(OWN_ROWS + 1, tags, last).await;
        parts = [(OWN, first), (OTHER, second)];
        kept = vec![(OWN, ours, 1), (OTHER, theirs, 2)];
        ids = vec![format!("old-{}", last - 1), mid];
    }
    let earlier = parts.map(|(store, part)| EarlierPart {
        store: store.into(),
        part,
    });
    let older = Older {
        beginning: beginning(earlier.to_vec()),
        stores: Arc::new(Stores {
            kept,
            asked: AtomicUsize::new(0),
        }),
        ids,
    };
    assert_eq!(older.border().ordinal, last);
    older
}

/// An empty session in `backend` that continues the chat after `older`, as the import that names
/// the parts leaves it.
async fn continuing(
    backend: &'static MemoryBackend,
    older: &Older,
) -> Session<&'static MemoryBackend> {
    let elsewhere: &'static MemoryBackend = Box::leak(Box::default());
    let empty = create(elsewhere).await.unwrap();
    let mut session = empty
        .stage_replacement(backend, 7, Some(older.beginning.clone()))
        .await
        .unwrap();
    // The head names the log it replaced for deletion until the grace period is over.
    session.collect(8 + 2 * GRACE_MS).await.unwrap();
    session
}

/// `session` once it has imported [`exchanges`].
async fn with_exchanges(
    session: Session<&'static MemoryBackend>,
) -> Session<&'static MemoryBackend> {
    let source = Source::of("border", exchanges(), None);
    let (commands, served) = serve(session);
    let mut params = source.params("imp-1");
    params.tag_floor = None;
    imported(ask(&commands, source.import(params)).await);
    drop(commands);
    served.await.unwrap()
}

type Commands = mpsc::UnboundedSender<LineageCmd>;

/// The session's actor, finding older messages in `stores`.
fn finding(
    session: Session<&'static MemoryBackend>,
    parts: &MemoryParts,
    stores: &Arc<Stores>,
) -> StoreActor<&'static MemoryBackend> {
    let parts = MemoryParts {
        parts: parts.parts.clone(),
    };
    StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::new(SharedParts::new(Box::new(parts))),
    )
    .with_earlier_messages(Arc::clone(stores) as Arc<dyn EarlierMessages>)
}

/// [`serve_with`], finding older messages in `stores`.
fn serve_finding(
    session: Session<&'static MemoryBackend>,
    parts: &MemoryParts,
    stores: &Arc<Stores>,
) -> (Commands, Served) {
    let actor = finding(session, parts, stores);
    let (commands, receiver) = mpsc::unbounded_channel();
    (commands, tokio::spawn(actor.serve(receiver)))
}

fn cut(version: u64, through: &str) -> View {
    let through = through.into();
    view_of(version, vec![(version, EditOp::Cut { through })])
}

/// What the actor answers an install of `view`: the refusal's code and detail, or the view.
async fn install(commands: &Commands, view: &View, tag_checkpoint: Option<u64>) -> Value {
    let command = StoreCommand::InstallView(Box::new(InstallViewCommand {
        tag_checkpoint,
        view: serde_json::value::to_raw_value(view).unwrap(),
        principal: core(),
    }));
    match ask(commands, command).await {
        StoreOutcome::ViewInstalled(reply) => serde_json::to_value(reply).unwrap(),
        StoreOutcome::Refused(refusal) => json!({refusal.code: refusal.detail}),
        other => panic!("{other:?}"),
    }
}

/// What the actor answers `session.apply_view` of `view`.
async fn apply(commands: &Commands, view: &View) -> Value {
    let command = StoreCommand::ApplyView(Box::new(ApplyViewCommand {
        view: serde_json::value::to_raw_value(view).unwrap(),
        caller: Some("compactor".into()),
    }));
    match ask(commands, command).await {
        StoreOutcome::ViewApplied(answer) => {
            let answer: Value = serde_json::from_str(&answer).unwrap();
            answer.get("refusal").unwrap_or(&answer["answer"]).clone()
        }
        StoreOutcome::Refused(refusal) => json!({refusal.code: refusal.detail}),
        other => panic!("{other:?}"),
    }
}

fn installed(view: &View) -> Value {
    json!({"version": view.version, "checksum": view.checksum})
}

/// The records of an undo's resend: a run `id` with the newest run's start and the text of its
/// input.
async fn resend(session: &Session<&'static MemoryBackend>, id: &str) -> (Vec<Record>, u64) {
    let high =
        broca_session_loop::entries::lifetime_tag_high(&session.conversation, &session.operations)
            .unwrap();
    let mut start = session.operations.run.as_ref().unwrap().start.clone();
    let mut input = None;
    let mut facts = None;
    for (_, record) in session.records_from(1).await.unwrap() {
        match record {
            Record::Input(row) if row.placement == Placement::RunInput => input = Some(row),
            Record::EntryFacts(row) => facts = Some((*row).clone()),
            _ => {}
        }
    }
    let start_of = start.as_mut().unwrap();
    start_of.run_id = id.into();
    start_of.send_id = Some(format!("send-{id}"));
    let (mut input, mut facts) = (input.unwrap(), facts.unwrap());
    input.run_id = id.into();
    facts.run_id = Some(id.into());
    facts.tag_base = high;
    let records = vec![
        Record::RunStart(Box::new(start.unwrap())),
        Record::Input(input),
        Record::EntryFacts(Arc::new(facts)),
    ];
    (records, high)
}

/// The end of the run `id`.
fn ended(id: &str) -> Record {
    Record::RunEnd(broca_session_store::record::RunEnd {
        run_id: id.into(),
        reason: broca_protocol::RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

/// What an undo to `target` is refused with, as the contract's refusal, or by the store's name.
async fn undo_refused(
    session: &mut Session<&'static MemoryBackend>,
    target: &str,
    stores: &Stores,
) -> Value {
    let (records, high) = resend(session, "undo").await;
    let undone = chat_border::revert(
        session,
        &bind(),
        target,
        records,
        Some(high),
        2,
        Some(stores),
    )
    .await;
    match undone {
        Err(UndoRefusal::Sealed(refusal)) => json!({refusal.code: refusal.detail}),
        Err(UndoRefusal::Session(SessionError::RevertRefused(refusal))) => {
            json!(format!("{refusal:?}"))
        }
        other => panic!("{other:?}"),
    }
}

/// Every rule about the border, for a chat whose border is message `last` in a part of `newest`.
async fn the_rules(newest: &str, last: u64) {
    let older = older(newest, last).await;
    let border = older.border().clone();
    let stores = &older.stores;
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = with_exchanges(continuing(backend, &older).await).await;
    let first = border.ordinal + 1;
    assert_eq!(session.first_ordinal(), first);
    assert_eq!(session.conversation.placed, last + 8);
    let before = session.next_seq();
    let whole = border.tag_checkpoint + OWN_TAGS;
    let kept = &stores.kept;
    let part_reads = || kept.iter().map(|(_, kept, _)| kept.object_reads()).sum();
    let unread: usize = part_reads();
    let mut parts = MemoryParts::default();
    let at_border = cut(1, &border.mid);
    let moved = json!({"cut_before_move": {"moved_through": border.mid}});

    // The first view. Nothing is written by a refusal, and a part is asked only for an id that
    // neither the session nor its head knows.
    let (commands, served) = serve_finding(session, &parts, stores);
    let version_two = install(&commands, &cut(2, &border.mid), None).await;
    assert!(version_two.get("invalid_params").is_some());
    for sent in [0, OWN_TAGS, border.tag_checkpoint, whole + 1] {
        assert_eq!(
            install(&commands, &at_border, Some(sent)).await,
            json!({"tag_checkpoint_mismatch": {"expected": whole, "sent": sent}})
        );
    }
    let no_cut = view_of(1, Vec::new());
    assert_eq!(install(&commands, &no_cut, None).await, moved);
    assert_eq!((stores.asked(), part_reads()), (0, unread));
    for id in &older.ids {
        let before = part_reads();
        assert_eq!(install(&commands, &cut(1, id), None).await, moved, "{id}");
        assert_eq!(stores.asked(), 1);
        // The parts' indexes lead to the message, whatever the parts' length.
        let read = part_reads() - before;
        assert!((1..=24).contains(&read), "{read} reads for {id}");
    }
    let unknown = install(&commands, &cut(1, "nobody"), None).await;
    assert!(unknown.get("invalid_params").is_some(), "{unknown}");
    assert_eq!(stores.asked(), 1);
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(session.next_seq(), before, "a refusal writes nothing");

    let (commands, served) = serve_finding(session, &parts, stores);
    let answer = install(&commands, &at_border, Some(whole)).await;
    assert_eq!(answer, installed(&at_border));
    drop(commands);
    let session = served.await.unwrap();
    let written = session.next_seq();
    let marker = session.conversation.marker.clone().unwrap();
    assert_eq!(
        (marker.first_kept_mid.as_str(), marker.first_kept_ordinal),
        ("msg_u1", first)
    );
    assert_eq!(marker.checkpoint, border.tag_checkpoint);
    assert_eq!(session.conversation.window_start(), first);
    let (commands, served) = serve_finding(session, &parts, stores);
    for tag_checkpoint in [None, Some(whole)] {
        let again = install(&commands, &at_border, tag_checkpoint).await;
        assert_eq!(again, answer, "the same view answers the same");
    }
    let another = install(&commands, &cut(1, "msg_a1"), None).await;
    assert!(another.get("install_view_refused").is_some(), "{another}");
    assert_eq!(stores.asked(), 0);
    let unread = part_reads();
    drop(commands);
    let mut session = served.await.unwrap();
    assert_eq!(session.next_seq(), written);

    // Later views.
    let compactor = Compactor::default();
    let run = ("r1", "m");
    run_once(&mut session, &mut parts, &compactor, run, "Question 5.").await;
    let (commands, served) = serve_finding(session, &parts, stores);
    let late = install(&commands, &at_border, None).await;
    assert!(late.get("install_view_refused").is_some(), "{late}");
    let before_move = json!({"code": "cut_before_move", "moved_through": border.mid});
    assert_eq!(
        apply(&commands, &view_of(2, Vec::new())).await,
        before_move,
        "a view that cuts nothing shows what lies before the border"
    );
    assert_eq!(apply(&commands, &cut(2, &border.mid)).await, "accepted");
    assert_eq!(apply(&commands, &cut(3, "msg_a2")).await, "accepted");
    assert_eq!(apply(&commands, &cut(4, &border.mid)).await, "accepted");
    assert_eq!((stores.asked(), part_reads()), (0, unread));
    for id in &older.ids {
        assert_eq!(apply(&commands, &cut(5, id)).await, before_move, "{id}");
        assert_eq!(stores.asked(), 1);
    }
    assert_eq!(
        apply(&commands, &cut(5, "nobody")).await,
        json!({"code": "unknown_message", "mid": "nobody"})
    );
    assert_eq!(stores.asked(), 1);
    drop(commands);
    let mut session = served.await.unwrap();
    assert_eq!(
        session.operations.view_accepted.as_ref().unwrap().version,
        4
    );

    // Undo.
    let written = session.next_seq();
    let through = json!({
        "ordinal": border.ordinal, "mid": border.mid, "tag_checkpoint": border.tag_checkpoint,
    });
    let past = json!({"undo_past_sealed": {"through": through}});
    assert_eq!(undo_refused(&mut session, &border.mid, stores).await, past);
    assert_eq!(stores.asked(), 0);
    for id in &older.ids {
        assert_eq!(undo_refused(&mut session, id, stores).await, past, "{id}");
    }
    assert_eq!(
        undo_refused(&mut session, "nobody", stores).await,
        "UnknownMessage"
    );
    assert_eq!(session.next_seq(), written, "a refusal writes nothing");
    // The store refuses by itself too, so no caller can pass it by.
    let (records, high) = resend(&session, "undo").await;
    let refused = session.revert(&border.mid, records, Some(high), 2).await;
    assert!(matches!(
        refused,
        Err(SessionError::RevertRefused(RevertRefusal::PastBorder(at))) if at == border
    ));
    let (records, high) = resend(&session, "undo").await;
    let refused = session.revert("nobody", records, Some(high), 2).await;
    assert!(matches!(
        refused,
        Err(SessionError::RevertRefused(RevertRefusal::NotInSession(at))) if at == border
    ));

    // A part that can't be read holds up only a question that it alone can answer.
    let empty: &'static MemoryBackend = Box::leak(Box::default());
    let newest = stores.kept[1].1;
    for (stores, reason) in [
        (older.kept_in(empty, 1), "missing"),
        (older.kept_in(newest, 9), "key_unavailable"),
    ] {
        let unreadable = json!({"sealed_part_unreadable": {"through": through, "reason": reason}});
        let undo = undo_refused(&mut session, &older.ids[0], &stores).await;
        assert_eq!(undo, unreadable);
        assert_eq!(undo_refused(&mut session, &border.mid, &stores).await, past);
        let (commands, served) = serve_finding(session, &parts, &stores);
        for id in [&older.ids[0], "nobody"] {
            assert_eq!(apply(&commands, &cut(9, id)).await, unreadable, "{id}");
        }
        drop(commands);
        session = served.await.unwrap();
        let mut actor = finding(session, &parts, &stores);
        assert!(in_earlier_part(&mut actor, "nobody").await, "it may be");
        session = actor.session;
    }
    let mut actor = finding(session, &parts, stores);
    for id in &older.ids {
        assert!(in_earlier_part(&mut actor, id).await, "{id}");
    }
    assert!(!in_earlier_part(&mut actor, "nobody").await);
}

/// After a cut was sealed, a view that cuts at the border sends every message the session has. So
/// a send can name the numbers of all of them, and a note about a plan change that stands after
/// one counts as shown.
#[tokio::test]
async fn a_view_that_goes_back_to_the_border_shows_every_message_of_the_session() {
    let older = nowhere();
    let border = older.border().clone();
    let first = border.ordinal + 1;
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = with_exchanges(continuing(backend, &older).await).await;
    let mut parts = MemoryParts::default();
    let compactor = Compactor::default();
    for (at, through) in [border.mid.as_str(), "msg_a3"].into_iter().enumerate() {
        compactor.answer_next_ride(cut(at as u64 + 1, through));
        let (run, model) = (format!("r{at}"), format!("m{at}"));
        let run = (run.as_str(), model.as_str());
        run_once(&mut session, &mut parts, &compactor, run, "Go on.").await;
    }
    assert_eq!(session.conversation.window_start(), first + 6);
    let newest = session.conversation.placed;
    for (version, through, from) in [(3, "msg_a2", first + 4), (4, border.mid.as_str(), first)] {
        let (commands, served) = serve_finding(session, &parts, &older.stores);
        assert_eq!(apply(&commands, &cut(version, through)).await, "accepted");
        drop(commands);
        let actor = finding(served.await.unwrap(), &parts, &older.stores);
        // The applied view names the message before the window, and the accepted one its own cut.
        let named = if version == 3 { from - 1 } else { from };
        assert_eq!(
            cut_back::numbered(&actor).await,
            (named..=newest).collect::<Vec<_>>()
        );
        assert_eq!(
            actor.first_sent(&cut_back::noted(first)).await.unwrap(),
            from
        );
        session = actor.session;
    }
    assert_eq!(older.stores.asked(), 0, "no earlier part was opened");
}

/// What the actor answers a run that asks whether the message `mid`, which the session doesn't
/// hold, is an older one of the chat.
async fn in_earlier_part(actor: &mut StoreActor<&'static MemoryBackend>, mid: &str) -> bool {
    let (reply, answer) = oneshot::channel();
    let mid = mid.to_owned();
    actor
        .serve_request(broca_session_loop::shared::Request::InEarlierPart { mid, reply })
        .await;
    answer.await.unwrap().unwrap()
}

#[tokio::test]
async fn the_border_at_1000_in_a_part_of_this_module() {
    the_rules(OWN, 1_000).await;
}

#[tokio::test]
async fn the_border_at_1000_in_a_part_of_another_module() {
    the_rules(OTHER, 1_000).await;
}

#[tokio::test]
async fn the_border_at_200000_in_a_part_of_this_module() {
    the_rules(OWN, 200_000).await;
}

#[tokio::test]
async fn the_border_at_200000_in_a_part_of_another_module() {
    the_rules(OTHER, 200_000).await;
}

/// While no part can be read, the first view and later ones at the border or after it work, and a
/// cut that only a part knows is refused as one to ask again.
#[tokio::test]
async fn a_view_at_the_border_needs_no_part() {
    let older = nowhere();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let border = older.border().mid.clone();
    let session = with_exchanges(continuing(backend, &older).await).await;
    // Served without anyone who could open a part.
    let (commands, served) = serve(session);
    let through = json!({"ordinal": 1_400, "mid": border, "tag_checkpoint": 311});
    assert_eq!(
        install(&commands, &cut(1, "nobody"), None).await,
        json!({"sealed_part_unreadable": {"through": through, "reason": "io"}})
    );
    let view = cut(1, &border);
    assert_eq!(install(&commands, &view, None).await, installed(&view));
    drop(commands);
    let mut session = served.await.unwrap();
    let mut parts = MemoryParts::default();
    let compactor = Compactor::default();
    let run = ("r1", "m");
    run_once(&mut session, &mut parts, &compactor, run, "Question 5.").await;
    let parts = MemoryParts { parts: parts.parts };
    let (commands, served) = serve_with(session, parts);
    assert_eq!(apply(&commands, &cut(2, &border)).await, "accepted");
    assert_eq!(apply(&commands, &cut(3, "msg_a1")).await, "accepted");
    assert_eq!(
        apply(&commands, &cut(4, "nobody")).await,
        json!({"sealed_part_unreadable": {"through": through, "reason": "io"}})
    );
    drop(commands);
    served.await.unwrap();
}

/// The request the model read at a border, as [`as_read`] gives it, with its numbers moved back to
/// a chat of its own.
async fn moved_back(
    start: chat_start::Start,
    sent: broca_protocol::request::CallOptions,
) -> (Value, String) {
    chat_start::beginning_at(start, async { as_read(&chat_start::request(sent)) }).await
}

/// Requests under a view at the border, under a cut of the session's own messages after it, under
/// a view that goes back to the border, and before any view, are those of a session that holds only the same messages, with nothing cut
/// where the other cuts at the border. The compaction provider never hears of a message before
/// the border, and a request rebuilt later from the records is the one that was sent.
#[tokio::test]
async fn requests_at_the_border_are_those_of_a_session_of_its_own() {
    let older = nowhere();
    let border = older.border().mid.clone();
    for viewed in [false, true] {
        let mut requests = Vec::new();
        for continues in [false, true] {
            let backend: &'static MemoryBackend = Box::leak(Box::default());
            let session = if continues {
                continuing(backend, &older).await
            } else {
                create(backend).await.unwrap()
            };
            let mut session = with_exchanges(session).await;
            let first_view = |version| {
                if continues {
                    cut(version, &border)
                } else {
                    view_of(version, Vec::new())
                }
            };
            if viewed {
                let (commands, served) = serve(session);
                let view = first_view(1);
                assert_eq!(install(&commands, &view, None).await, installed(&view));
                drop(commands);
                session = served.await.unwrap();
            }
            let mut parts = MemoryParts::default();
            let compactor = Compactor::default();
            let mut sent = Vec::new();
            // Each run changes the model, so the provider is asked for a view at its start.
            let views = [
                None,
                Some(first_view(2)),
                Some(cut(3, "msg_a2")),
                None,
                Some(first_view(4)),
                None,
            ];
            for (at, view) in views.into_iter().enumerate() {
                let version = view.as_ref().map(|view| view.version);
                if let Some(view) = view {
                    compactor.answer_next_ride(view);
                }
                let (run, model) = (format!("r{at}"), format!("m{at}"));
                let run = (run.as_str(), model.as_str());
                let (writer, text) = (&mut session, "Another question.");
                sent.push(run_once_with(writer, &mut parts, &compactor, run, text, true).await);
                if version.is_some() {
                    let applied = session.operations.view_applied.as_ref();
                    assert_eq!(applied.map(|applied| applied.view.version), version);
                }
            }
            let history = session.stored_records(backend);
            let history = history.records_between(1, session.next_seq() - 1);
            let history = history.await.unwrap();
            for (at, sent) in sent.iter().enumerate() {
                let run = format!("r{at}");
                let rebuilt = Box::pin(super::super::recorded_warm::request_as_of(
                    &session,
                    &history,
                    &parts,
                    &bind(),
                    &run,
                    1,
                ))
                .await
                .unwrap();
                assert_eq!(as_read(&rebuilt.opts), as_read(sent), "{run} rebuilt");
            }
            for (method, params) in compactor.calls.lock().unwrap().iter() {
                assert!(!params.to_string().contains(&border), "{method}: {params}");
            }
            requests.push(sent);
        }
        let at_border = requests.pop().unwrap();
        for (at, (own, sent)) in requests.remove(0).iter().zip(at_border).enumerate() {
            let sent = moved_back(older.start(), sent).await;
            assert_eq!(sent, as_read(own), "request {at}, installed: {viewed}");
        }
    }
}

/// When a run's step applies a view, the marker of its cut says after which part number the
/// provider's numbering goes on. Up to a cut at the border no message of the session has such a
/// number, so the marker names the border's own checkpoint, as after `session.install_view`. That
/// holds for a view the provider answers the step with, and for one accepted before the run. After
/// a cut among the session's messages it goes on after their numbers.
#[tokio::test]
async fn a_step_that_cuts_at_the_border_keeps_the_borders_checkpoint() {
    let older = nowhere();
    let (border, first) = (older.border().clone(), older.start().first);
    let at_border = ("msg_u1", first, border.tag_checkpoint);
    // `msg_u1` has one part number and `msg_a1` two.
    let after_it = ("msg_u2", first + 2, border.tag_checkpoint + 3);
    for (through, expected) in [(border.mid.as_str(), at_border), ("msg_a1", after_it)] {
        for accepted_before in [false, true] {
            let case = format!("through {through}, accepted before: {accepted_before}");
            let backend: &'static MemoryBackend = Box::leak(Box::default());
            let mut session = with_exchanges(continuing(backend, &older).await).await;
            let mut parts = MemoryParts::default();
            let compactor = Compactor::default();
            let run = ("r0", "m0");
            run_once(&mut session, &mut parts, &compactor, run, "First.").await;
            if accepted_before {
                let held = MemoryParts {
                    parts: parts.parts.clone(),
                };
                let (commands, served) = serve_with(session, held);
                assert_eq!(apply(&commands, &cut(1, through)).await, "accepted");
                drop(commands);
                session = served.await.unwrap();
            } else {
                compactor.answer_next_ride(cut(1, through));
            }
            assert!(session.operations.view_applied.is_none(), "{case}");
            assert!(session.conversation.marker.is_none(), "{case}");
            // Another model, so that the step asks the provider for a view.
            let run = ("r1", "m1");
            run_once(&mut session, &mut parts, &compactor, run, "Next.").await;
            assert!(session.operations.view_applied.is_some(), "{case}");
            let marker = session.conversation.marker.as_ref().unwrap();
            let kept = (marker.first_kept_mid.as_str(), marker.first_kept_ordinal);
            assert_eq!((kept.0, kept.1, marker.checkpoint), expected, "{case}");
        }
    }
}

/// A provider may go back from a cut of the session's own messages to the border. The messages
/// between the two cuts are sealed by then, and the request holds them again: every message from
/// the session's first one on.
#[tokio::test]
async fn a_cut_that_goes_back_to_the_border_brings_every_own_message_back() {
    let older = nowhere();
    let border = older.border().mid.clone();
    let first = older.start().first;
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = with_exchanges(continuing(backend, &older).await).await;
    let mut parts = MemoryParts::default();
    let compactor = Compactor::default();
    let mut held = Vec::new();
    let views = [cut(1, &border), cut(2, "msg_a2"), cut(3, &border)];
    for (at, view) in views.into_iter().enumerate() {
        let version = view.version;
        compactor.answer_next_ride(view);
        // Only a run after another one asks the provider for a view, when it changes the model.
        let runs = if at == 0 { 0..2 } else { at + 1..at + 2 };
        for run in runs {
            let (run, model) = (format!("r{run}"), format!("m{run}"));
            let run = (run.as_str(), model.as_str());
            let sent = run_once(&mut session, &mut parts, &compactor, run, "Next.").await;
            held = sent.prompt.iter().filter_map(|at| at.ordinal).collect();
        }
        let applied = session.operations.view_applied.as_ref();
        assert_eq!(applied.unwrap().view.version, version);
    }
    // A message's position in the request counts from 0.
    let all: Vec<u64> = (first - 1..session.conversation.placed).collect();
    held.dedup();
    assert!(
        held.len() > 5 && all.starts_with(&held),
        "{held:?} of {all:?}"
    );
}

/// A view that a provider answers a step with is held to the border too. The run goes on under the
/// view already applied, and the provider hears why.
#[tokio::test]
async fn a_ride_that_cuts_before_the_border_is_refused_and_the_run_goes_on() {
    let older = nowhere();
    let border = older.border().mid.clone();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = with_exchanges(continuing(backend, &older).await).await;
    let mut parts = MemoryParts::default();
    let compactor = Compactor::default();
    let run = ("r0", "m0");
    run_once(&mut session, &mut parts, &compactor, run, "First.").await;
    let refusal = json!({"code": "cut_before_move", "moved_through": border}).to_string();
    // No part can be read here, so what an unknown id names can't be told, and a run never waits
    // for a part: the provider learns where its cut may go.
    let views = [cut(1, "old-3"), view_of(1, Vec::new())];
    for (at, view) in views.into_iter().enumerate() {
        compactor.calls.lock().unwrap().clear();
        compactor.answer_next_ride(view);
        let (run, model) = (format!("r{}", at + 1), format!("m{}", at + 1));
        let run = (run.as_str(), model.as_str());
        run_once(&mut session, &mut parts, &compactor, run, "Next.").await;
        assert!(session.operations.view_applied.is_none());
        let calls = compactor.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|(method, params)| method == "compaction.notice"
                    && params.to_string().contains(&refusal)),
            "{calls:?}"
        );
    }
}

/// A stop at every write of an install, for a cut at the border and one after it: the same call
/// then answers as if nothing had happened, and the next request is the same.
#[tokio::test]
async fn an_install_that_a_crash_interrupts_is_finished_by_the_same_call() {
    let older = nowhere();
    let border = older.border().mid.clone();
    for through in [border.as_str(), "msg_a2"] {
        let view = cut(1, through);
        let mut requests: Vec<(Value, String)> = Vec::new();
        for writes in 0.. {
            assert!(writes < 100, "the install never finished");
            let backend: &'static MemoryBackend = Box::leak(Box::default());
            let session = with_exchanges(continuing(backend, &older).await).await;
            let (commands, served) = serve(session);
            backend.crash_after(Some(writes));
            let answer = install(&commands, &view, None).await;
            // A seal that fails is left to the first step, so the answer alone doesn't tell.
            let interrupted = backend.put_setup("probe", b"probe").await.is_err();
            backend.crash_after(None);
            drop(commands);
            drop(served.await);

            let session = load(backend).await.unwrap();
            let (commands, served) = serve(session);
            let again = install(&commands, &view, None).await;
            assert_eq!(again, installed(&view), "{through} after {writes} writes");
            drop(commands);
            let mut session = served.await.unwrap();
            let mut parts = MemoryParts::default();
            let compactor = Compactor::default();
            let run = ("r1", "m");
            let sent = run_once(&mut session, &mut parts, &compactor, run, "Next.").await;
            requests.push(as_read(&sent));
            if !interrupted {
                assert_eq!(answer, installed(&view));
                break;
            }
        }
        assert!(requests.len() > 1, "{through}: nothing was interrupted");
        for request in &requests {
            assert_eq!(request, requests.last().unwrap(), "{through}");
        }
    }
}

/// An undo within the session's own messages, also of its very first one: what stays keeps its
/// numbers, and what the undo took away is gone.
#[tokio::test]
async fn an_undo_within_the_session_works_up_to_its_first_message() {
    let older = nowhere();
    let first = older.start().first;
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = continuing(backend, &older).await;
    let mut parts = MemoryParts::default();
    let compactor = Compactor::default();
    for run in ["r1", "r2", "r3"] {
        run_once(&mut session, &mut parts, &compactor, (run, "m"), run).await;
    }
    let mids = mids_at(
        &session,
        &[first, first + 1, first + 2, first + 3, first + 4],
    )
    .await;
    for (target, ordinal) in [(4, first + 4), (2, first + 2), (0, first)] {
        let (records, high) = resend(&session, &format!("undo-{target}")).await;
        // Nobody is there to ask for older messages, and nobody needs to be.
        let (writer, mid, high) = (&mut session, &mids[target], Some(high));
        let undone = chat_border::revert(writer, &bind(), mid, records, high, 2, None).await;
        let Ok(Reverted::Applied { ordinal: at, .. }) = undone else {
            panic!("{undone:?}");
        };
        assert_eq!(at, ordinal);
        let end = ended(&format!("undo-{target}"));
        session.append(&[end], true).await.unwrap();
        let entries = session.entries(first, 100).await.unwrap();
        let held: Vec<u64> = entries.iter().map(|entry| entry.ordinal).collect();
        assert_eq!(held, (first..=ordinal).collect::<Vec<_>>());
        for (entry, mid) in entries.iter().zip(&mids[..target]) {
            assert_eq!(&entry.state.facts.as_ref().unwrap().mid, mid);
        }
        assert_eq!(session.find_message(&mids[target]).await.unwrap(), None);
        assert_eq!(session.border(), Some(older.border()));
    }
}

/// A view at the border, or after it, a few turns, a later view with a cut among them, an undo and
/// another turn. The later view goes on when the undo leaves the message it cuts through, and
/// otherwise the first one does. Every request is that of a session that holds only the same
/// messages, and under a view at the border it shows every message that is left.
#[tokio::test]
async fn a_turn_after_an_undo_goes_on_under_the_views_that_are_left() {
    let older = nowhere();
    let border = older.border().mid.clone();
    // What the undo goes back to, counted from the newest question; the version of the view that
    // applies afterwards; and whether the first view cuts at a message of the session.
    for (back, applies, own_cut) in [(0, 2, false), (1, 1, false), (2, 1, false), (1, 1, true)] {
        let case = format!("{back} back, own cut: {own_cut}");
        let mut requests = Vec::new();
        for continues in [false, true] {
            let backend: &'static MemoryBackend = Box::leak(Box::default());
            let session = if continues {
                continuing(backend, &older).await
            } else {
                create(backend).await.unwrap()
            };
            let mut session = with_exchanges(session).await;
            let first = match (own_cut, continues) {
                (true, _) => cut(1, "msg_a1"),
                (false, true) => cut(1, &border),
                (false, false) => view_of(1, Vec::new()),
            };
            let (commands, served) = serve(session);
            assert_eq!(install(&commands, &first, None).await, installed(&first));
            drop(commands);
            session = served.await.unwrap();
            let mut parts = MemoryParts::default();
            let compactor = Compactor::default();
            let mut sent = Vec::new();
            let mut questions = Vec::new();
            for run in ["r1", "r2", "r3"] {
                questions.push(session.conversation.placed + 1);
                let asked = (run, "m");
                sent.push(run_once(&mut session, &mut parts, &compactor, asked, run).await);
            }
            let questions = mids_at(&session, &questions).await;
            // Accepted while the session is idle: the next step would apply it.
            let (commands, served) = serve_with(
                session,
                MemoryParts {
                    parts: parts.parts.clone(),
                },
            );
            assert_eq!(apply(&commands, &cut(2, &questions[1])).await, "accepted");
            drop(commands);
            session = served.await.unwrap();

            let target = &questions[questions.len() - 1 - back];
            let (records, high) = resend(&session, "undo").await;
            let (writer, high) = (&mut session, Some(high));
            let undone = chat_border::revert(writer, &bind(), target, records, high, 2, None).await;
            assert!(
                matches!(undone, Ok(Reverted::Applied { .. })),
                "{case}: {undone:?}"
            );
            session.append(&[ended("undo")], true).await.unwrap();
            session.close().await.unwrap();
            let mut session = load(backend).await.unwrap();
            let asked = ("r4", "m");
            sent.push(run_once(&mut session, &mut parts, &compactor, asked, "Next.").await);
            let applied = session.operations.view_applied.as_ref().unwrap();
            assert_eq!(applied.view.version, applies, "{case}");
            requests.push(sent);
        }
        let at_border = requests.pop().unwrap();
        for (at, (own, sent)) in requests.remove(0).iter().zip(at_border).enumerate() {
            let sent = moved_back(older.start(), sent).await;
            assert_eq!(sent, as_read(own), "{case}: request {at}");
            if at == 3 && !own_cut && applies == 1 {
                // The imported exchanges, the runs that are left, the resent and the new question.
                let left = 8 + 2 * (2 - back) + 2;
                assert_eq!(sent.0.as_array().unwrap().len(), left + 1, "{case}");
            }
        }
    }
}

/// A freeze for a move to another harness, asking for the chat's closed parts.
fn freeze() -> cortexkit_role_llm_runner::sealed::FreezeRequest {
    use cortexkit_role_llm_runner::harness_move::Model;
    use cortexkit_role_llm_runner::sealed::{
        FreezeDestination, FreezeRequest, FreezeSealedRequest,
    };
    let to = FreezeDestination::new("opencode2", Model::new("openai".into(), "gpt".into()));
    let mut request = FreezeRequest::new("move", "freeze");
    request.sealed = Some(FreezeSealedRequest::new(to, None));
    request
}

/// A view that waits when the chat is frozen for a move is applied with no run going. One that cuts
/// at the border leaves nothing to seal, and the chat's only closed part is then the earlier one.
/// One that cuts among the session's messages seals those before its cut. The freeze asked again
/// writes nothing, and after an abort the next request is that of a session of its own.
#[tokio::test]
async fn a_freeze_applies_a_waiting_view_at_the_border_or_after_it() {
    let older = nowhere();
    let border = older.border().mid.clone();
    let first = older.start().first;
    for own_cut in [false, true] {
        let mut requests = Vec::new();
        for continues in [false, true] {
            let backend: &'static MemoryBackend = Box::leak(Box::default());
            let session = if continues {
                continuing(backend, &older).await
            } else {
                create(backend).await.unwrap()
            };
            let mut session = with_exchanges(session).await;
            let mut parts = MemoryParts::default();
            let compactor = Compactor::default();
            let run = ("r1", "m");
            run_once(&mut session, &mut parts, &compactor, run, "First.").await;
            let view = match (own_cut, continues) {
                (true, _) => cut(1, "msg_a2"),
                (false, true) => cut(1, &border),
                (false, false) => view_of(1, Vec::new()),
            };
            let served_parts = MemoryParts {
                parts: parts.parts.clone(),
            };
            let (commands, served) = serve_with(session, served_parts);
            assert_eq!(apply(&commands, &view).await, "accepted");
            drop(commands);
            session = served.await.unwrap();
            assert!(session.operations.view_applied.is_none(), "it waits");

            // No message of a part can be read, and none has to be.
            let mut actor = finding(session, &parts, &older.stores);
            let answer = actor.freeze_for_move(freeze()).await.unwrap();
            assert!(answer.idle, "{answer:?}");
            let applied = actor.session.operations.view_applied.as_ref().unwrap();
            assert_eq!(applied.view.version, 1);
            if continues {
                let kept = if own_cut { first + 4 } else { first };
                let marker = actor.session.conversation.marker.as_ref().unwrap();
                assert_eq!(marker.first_kept_ordinal, kept);
                assert_eq!(actor.session.conversation.window_start(), kept);
                let closed = answer.sealed.as_ref().unwrap().parts.len();
                assert_eq!(closed, 1 + usize::from(own_cut));
            }
            let written = actor.session.next_seq();
            assert_eq!(actor.freeze_for_move(freeze()).await.unwrap(), answer);
            assert_eq!(actor.session.next_seq(), written, "asked again");
            let abort = crate::harness_move::AbortRequest {
                move_id: "move".into(),
                request_key: "abort".into(),
            };
            assert!(actor.thaw(abort).await.unwrap());
            session = actor.session;
            assert_eq!(older.stores.asked(), 0);

            let run = ("r2", "m");
            requests.push(run_once(&mut session, &mut parts, &compactor, run, "Next.").await);
        }
        let at_border = moved_back(older.start(), requests.pop().unwrap()).await;
        assert_eq!(at_border, as_read(&requests[0]), "own cut: {own_cut}");
    }
}

/// A waiting view that shows what lies before the border doesn't apply on a freeze either. No
/// provider can hand one over any more, so the test writes its record itself.
#[tokio::test]
async fn a_freeze_applies_no_view_from_before_the_border() {
    let older = nowhere();
    for view in [cut(1, "old-3"), view_of(1, Vec::new())] {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let mut session = with_exchanges(continuing(backend, &older).await).await;
        let mut parts = MemoryParts::default();
        let compactor = Compactor::default();
        let run = ("r1", "m");
        run_once(&mut session, &mut parts, &compactor, run, "First.").await;
        let view = broca_core::compaction_v2::received::ReceivedView::from(view);
        let waiting =
            broca_session_loop::compaction::view_record(None, &view, Some("compactor")).unwrap();
        session.append(&[waiting], true).await.unwrap();

        let mut actor = finding(session, &parts, &older.stores);
        let answer = actor.freeze_for_move(freeze()).await.unwrap();
        assert!(answer.idle, "{answer:?}");
        assert!(actor.session.operations.view_applied.is_none());
        assert!(actor.session.conversation.marker.is_none());
        assert_eq!(
            actor.session.conversation.window_start(),
            older.start().first
        );
        assert_eq!(answer.sealed.unwrap().parts.len(), 1);
    }
}
