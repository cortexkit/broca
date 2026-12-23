//! A chat with a compaction provider is frozen for a move to another harness: what the answer
//! names, what the freeze still applies and seals, and what the chat does after an abort.

use super::*;
use crate::actor::LineageCmd;
use crate::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRefusal, MoveRequest};
use broca_session_store::backend::{LocalBackend, SessionBackend};
use broca_session_store::session::{
    PageDirection, PartRef, PartThrough, SealedPart as OpenPart, Session,
};
use cortexkit_role_llm_runner::sealed::{
    FreezeAnswer, FreezeDestination, FreezeRequest, FreezeSealedRequest, SealedPart,
};

mod crashes;
mod earlier;
mod fits;
mod keys;
mod leaving;
mod waiting;

type Sender = mpsc::Sender<LineageCmd>;

fn coordinator() -> MoveCaller {
    MoveCaller {
        principal: Some(core()),
        scope: broca_protocol::SendScope::Unstamped,
    }
}

/// The freeze request of the move `name`, asking for closed parts and whether the chat fits
/// `limit` tokens.
fn sealed(name: &str, limit: Option<u64>) -> FreezeRequest {
    let model = cortexkit_role_llm_runner::harness_move::Model::new("openai".into(), "gpt".into());
    let mut request = plain(name);
    request.sealed = Some(FreezeSealedRequest::new(
        FreezeDestination::new("opencode2", model),
        limit,
    ));
    request
}

fn plain(name: &str) -> FreezeRequest {
    FreezeRequest::new(format!("move-{name}"), format!("freeze-{name}"))
}

async fn ask_as(
    commands: &Sender,
    caller: MoveCaller,
    request: MoveRequest,
) -> Result<MoveAnswer, MoveRefusal> {
    let (reply, answer) = oneshot::channel();
    let command = LineageCmd::HarnessMove {
        caller,
        request: Box::new(request),
        reply,
    };
    assert!(commands.send(command).await.is_ok());
    guarded(answer).await.unwrap().expect("the actor is open")
}

async fn try_freeze(
    commands: &Sender,
    request: FreezeRequest,
) -> Result<FreezeAnswer, MoveRefusal> {
    match ask_as(commands, coordinator(), MoveRequest::Freeze(request)).await? {
        MoveAnswer::Freeze(answer) => Ok(answer),
        MoveAnswer::Aborted => panic!("a freeze is answered as one"),
    }
}

async fn try_abort(commands: &Sender, name: &str) -> Result<(), MoveRefusal> {
    let request = AbortRequest {
        move_id: format!("move-{name}"),
        request_key: format!("abort-{name}"),
    };
    let answer = ask_as(commands, coordinator(), MoveRequest::Abort(request)).await?;
    assert_eq!(answer, MoveAnswer::Aborted);
    Ok(())
}

/// Repeats `request` as a coordinator does, until the chat is idle.
async fn freeze(commands: &Sender, request: FreezeRequest) -> FreezeAnswer {
    broca_test_support::wait_until("the frozen chat is idle", || async {
        let answer = try_freeze(commands, request.clone()).await.unwrap();
        if answer.idle {
            Ok(answer)
        } else {
            Err(format!("{answer:?}"))
        }
    })
    .await
}

fn parts(answer: &FreezeAnswer) -> &[SealedPart] {
    answer
        .sealed
        .as_ref()
        .map_or(&[], |sealed| sealed.parts.as_slice())
}

/// The session's actor, served as after an open, with a provider that answers `steps`.
struct Serving {
    commands: Sender,
    serving: tokio::task::JoinHandle<LocalSession>,
    executor: Arc<LoopExecutor>,
}

impl Serving {
    async fn open(module: &Module, steps: Vec<Vec<NormalizedEvent>>) -> Self {
        Self::on(module, claude(steps)).await
    }

    async fn on(module: &Module, mut executor: LoopExecutor) -> Self {
        executor.planes.compaction = Some(Arc::new(in_place::Compactor));
        let executor = Arc::new(executor);
        let actor = with_executor(module, module.load().await, executor.clone());
        let (commands, receiver) = mpsc::channel(1);
        let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
        Self {
            commands,
            serving,
            executor,
        }
    }

    async fn close(self) -> LocalSession {
        until_idle(&self.commands).await;
        drop(self.commands);
        guarded(self.serving).await.unwrap()
    }
}

/// Opens `part` as another runner would, and checks that it holds exactly the messages the answer
/// says, down to the last one's id and part number.
async fn holds_what_it_names(module: &Module, part: &SealedPart) {
    let runtime = module.registry.store_runtime().unwrap();
    let reference = PartRef {
        locator: part.locator.clone(),
        incarnation: part.incarnation.clone(),
        position: part.position.clone(),
        first: part.first,
        tag_before: part.tag_before,
        through: PartThrough {
            ordinal: part.through.ordinal,
            mid: part.through.mid.clone(),
            tag_checkpoint: part.through.tag_checkpoint,
        },
    };
    let backend: LocalBackend = runtime.backend(StorageClass::Ordinary);
    let open = OpenPart::open(backend, &runtime.deployment_shared(), &reference)
        .await
        .unwrap();
    let last = part.through.ordinal;
    let entries = open
        .entries(part.first, PageDirection::Forward, 1_000)
        .await
        .unwrap();
    assert_eq!(entries.first().unwrap().ordinal, part.first);
    let newest = entries.last().unwrap();
    assert_eq!(newest.ordinal, last);
    assert_eq!(newest.state.facts.as_ref().unwrap().mid, part.through.mid);
    assert!(open.entry(last + 1).await.unwrap().is_none());
}

/// A view that keeps everything after message `ordinal`.
async fn cut_after(session: &LocalSession, ordinal: u64, version: u64) -> View {
    let entry = session.entries(ordinal, 1).await.unwrap().pop().unwrap();
    let through = entry.state.facts.unwrap().mid.clone();
    View::seal(version, vec![Edit::new(version, EditOp::Cut { through })])
}

/// Two finished turns, four messages, and a view that cuts after the first turn.
async fn two_turns() -> (Module, View) {
    let (module, _) = seeded_session().await;
    let session = module.load().await;
    let view = cut_after(&session, 2, 1).await;
    (module, view)
}

fn count(records: &[Record], wanted: impl Fn(&Record) -> bool) -> usize {
    records.iter().filter(|record| wanted(record)).count()
}

/// A chat that was never cut has no closed messages, so the answer names no parts and the whole
/// chat moves. Only the first request writes.
#[tokio::test]
async fn a_chat_without_a_cut_names_no_parts() {
    let (module, _) = two_turns().await;
    let before = all_records(&module).await.len();
    let chat = Serving::open(&module, Vec::new()).await;
    let answer = freeze(&chat.commands, sealed("one", Some(u64::MAX))).await;
    assert_eq!((answer.queued, &answer.paused), (0, &None));
    assert!(answer.sealed.is_none() && answer.sealing.is_none());
    assert_eq!(answer.through.as_ref().unwrap().source_entry, 4);
    assert_eq!(
        freeze(&chat.commands, sealed("one", Some(u64::MAX))).await,
        answer
    );
    let session = chat.close().await;
    let newest = session.entries(4, 1).await.unwrap().pop().unwrap();
    assert_eq!(newest.state.facts.unwrap().mid, answer.through.unwrap().mid);
    drop(session);
    let records = all_records(&module).await;
    let written: Vec<_> = records[before..]
        .iter()
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect();
    assert!(
        matches!(written[..], [Record::HarnessFrozen(_)]),
        "{written:?}"
    );
}

/// The provider handed over a view between two turns, and no step will apply it any more. The
/// freeze does what the next step would have done: it applies the view and seals the history
/// before its cut. The part ends at that seal's border and can be opened.
#[tokio::test]
async fn a_view_nobody_applied_yet_is_applied_and_its_cut_sealed() {
    let (module, view) = two_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &view).await;
    let answer = freeze(&chat.commands, sealed("one", None)).await;
    let [part] = parts(&answer) else {
        panic!("the chat has one closed part: {answer:?}")
    };
    assert_eq!(
        (part.store.as_str(), part.first, part.tag_before),
        ("broca", 1, 0)
    );
    assert_eq!(part.through.ordinal, 2);
    holds_what_it_names(&module, part).await;
    assert_eq!(freeze(&chat.commands, sealed("one", None)).await, answer);

    let session = chat.close().await;
    assert_eq!(session.conversation.window_start(), 3);
    let applied = session.operations.view_applied.as_ref().unwrap();
    assert_eq!(applied.view.checksum, view.checksum.to_string());
    drop(session);
    assert_eq!(seals(&all_records(&module).await).len(), 1);
}

/// A request that doesn't ask for closed parts leaves the views and the history as they are.
#[tokio::test]
async fn a_freeze_that_asks_for_no_parts_applies_and_seals_nothing() {
    let (module, view) = two_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &view).await;
    let answer = freeze(&chat.commands, plain("one")).await;
    assert!(answer.sealed.is_none());
    let session = chat.close().await;
    assert!(session.operations.view_applied.is_none());
    assert_eq!(session.conversation.window_start(), 1);
}

/// The view that comes after the parts were named is applied as well, but its cut isn't sealed,
/// though it would close another turn: the coordinator already has the border.
#[tokio::test]
async fn a_freeze_seals_once() {
    let (module, view) = two_turns().await;
    let chat = Serving::open(&module, vec![confirmed(text_step("a3", "done"))]).await;
    waiting::send(
        &chat.commands,
        "third",
        broca_protocol::Delivery::Queue,
        None,
    )
    .await;
    let session = chat.close().await;
    let later = cut_after(&session, 4, 2).await;
    drop(session);
    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &view).await;
    let answer = freeze(&chat.commands, sealed("one", None)).await;
    assert_eq!(parts(&answer)[0].through.ordinal, 2);
    accept_view(&chat.commands, &later).await;
    let again = freeze(&chat.commands, sealed("one", None)).await;
    assert_eq!(parts(&again), parts(&answer));
    let session = chat.close().await;
    let applied = session.operations.view_applied.as_ref().unwrap();
    assert_eq!(applied.view.version, 2);
    drop(session);
    assert_eq!(seals(&all_records(&module).await).len(), 1);
}

/// The first move was called off, and the provider cut further before the second one. Nobody spoke
/// in between, so only the second freeze is newer than the last seal. It seals the new cut.
#[tokio::test]
async fn a_second_move_without_a_new_turn_still_closes_a_later_cut() {
    let (module, view) = two_turns().await;
    let chat = Serving::open(&module, vec![confirmed(text_step("a3", "done"))]).await;
    waiting::send(
        &chat.commands,
        "third",
        broca_protocol::Delivery::Queue,
        None,
    )
    .await;
    let session = chat.close().await;
    let later = cut_after(&session, 4, 2).await;
    drop(session);
    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &view).await;
    let first = freeze(&chat.commands, sealed("one", None)).await;
    assert_eq!(parts(&first)[0].through.ordinal, 2);
    try_abort(&chat.commands, "one").await.unwrap();
    accept_view(&chat.commands, &later).await;
    let second = freeze(&chat.commands, sealed("two", None)).await;
    let [part] = parts(&second) else {
        panic!("the chat has one closed part: {second:?}")
    };
    assert_eq!(part.through.ordinal, 4);
    holds_what_it_names(&module, part).await;
    drop(chat.close().await);
}

/// The freeze came during a turn, and the turn sealed a cut of its own between two of its steps.
/// Only the turn's end is newer than that seal, and it is enough for the freeze to seal the cut
/// that came after the turn.
#[tokio::test]
async fn a_cut_after_the_turn_that_outlived_the_freeze_is_still_closed() {
    let (module, view) = two_turns().await;
    let later = cut_after(&module.load().await, 4, 2).await;
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(crate::store_actor::tests::Hold::default());
    let mut executor = claude(vec![
        confirmed(read_step("a3")),
        confirmed(read_step("a4")),
        confirmed(text_step("a5", "done")),
    ]);
    executor.provider.gate = Some(Arc::clone(&gate));
    executor.provider.hold = Some(Arc::clone(&hold));
    let chat = Serving::on(&module, executor).await;
    mid_run_preview::start_run_keyed(
        &chat.commands,
        Some(200_000),
        3,
        crate::actor::SendKey::Minted,
    )
    .await;
    guarded(hold.reached.notified()).await;
    accept_view(&chat.commands, &view).await;
    let running = try_freeze(&chat.commands, sealed("one", None)).await;
    assert_eq!(running, Ok(FreezeAnswer::new(false, 0)));
    for _ in 0..2 {
        gate.notify_one();
        guarded(hold.reached.notified()).await;
    }
    gate.notify_one();
    drop(chat.close().await);
    let records = all_records(&module).await;
    let [sealed_in_turn] = seals(&records)[..] else {
        panic!("the turn sealed its own cut")
    };
    let frozen = position(&records, |record| {
        matches!(record, Record::HarnessFrozen(_))
    });
    assert!(frozen < sealed_in_turn);

    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &later).await;
    let answer = freeze(&chat.commands, sealed("one", None)).await;
    let [part] = parts(&answer) else {
        panic!("the chat has one closed part: {answer:?}")
    };
    assert_eq!(part.through.ordinal, 4);
    holds_what_it_names(&module, part).await;
    drop(chat.close().await);
}

/// The newest view names a message the chat doesn't have. The chat is told so, rather than that
/// the view applies, and it keeps every message.
#[tokio::test]
async fn a_view_that_no_longer_fits_is_reported_and_leaves_the_chat_whole() {
    let (module, _) = two_turns().await;
    let mut session = module.load().await;
    let through = "not-in-this-chat".into();
    let view = View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]);
    let accepted =
        broca_session_loop::compaction::view_record(None, &ReceivedView::from(view), None);
    session.append(&[accepted.unwrap()], true).await.unwrap();
    let mut actor = with_executor(&module, session, Arc::new(claude(Vec::new())));
    let fits = broca_session_loop::compaction::apply_between_runs(
        &mut actor.session,
        &actor.parts,
        &module.key,
        &actor.compaction_session,
    );
    assert!(!fits.await.unwrap());
    assert!(actor.session.operations.view_applied.is_none());
    assert_eq!(actor.session.conversation.window_start(), 1);
}

/// The chat was cut and sealed by its last run, so the freeze has nothing left to seal and
/// writes only its own record.
#[tokio::test]
async fn a_freeze_right_after_a_cut_names_the_part_it_finds() {
    let (module, session, through, view) = seed_for_cut().await;
    let (_, session) = send_with_live_view(&module, session, view, AfterSend::Finish).await;
    drop(session);
    let sealed_before = seals(&all_records(&module).await).len();
    let chat = Serving::open(&module, Vec::new()).await;
    let answer = freeze(&chat.commands, sealed("one", None)).await;
    let [part] = parts(&answer) else {
        panic!("the chat has one closed part: {answer:?}")
    };
    assert_eq!(part.through.ordinal, through);
    holds_what_it_names(&module, part).await;
    drop(chat.close().await);
    assert_eq!(seals(&all_records(&module).await).len(), sealed_before);
}

/// The last run applied a cut, but the disk was full when it wanted to seal. The freeze seals it.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_cut_that_still_waits_for_its_seal_is_sealed_by_the_freeze() {
    let (module, session, through, view) = seed_for_cut().await;
    let (_, session) =
        send_with_live_view(&module, session, view, AfterSend::FinishWithDiskFull).await;
    assert_eq!(session.conversation.window_start(), 1);
    drop(session);
    let chat = Serving::open(&module, Vec::new()).await;
    let answer = freeze(&chat.commands, sealed("one", None)).await;
    let [part] = parts(&answer) else {
        panic!("the chat has one closed part: {answer:?}")
    };
    assert_eq!(part.through.ordinal, through);
    holds_what_it_names(&module, part).await;
    assert_eq!(chat.close().await.conversation.window_start(), through + 1);
}

/// The freeze arrives while a step's call is in flight, and a view with a cut is waiting for the
/// next step. The turn finishes, and the answer follows it.
#[tokio::test]
async fn a_freeze_in_the_middle_of_a_step_waits_for_the_turn() {
    let (module, view) = two_turns().await;
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(crate::store_actor::tests::Hold::default());
    let mut executor = claude(vec![
        confirmed(read_step("a3")),
        confirmed(text_step("a4", "done")),
    ]);
    executor.provider.gate = Some(Arc::clone(&gate));
    executor.provider.hold = Some(Arc::clone(&hold));
    let chat = Serving::on(&module, executor).await;
    mid_run_preview::start_run_keyed(
        &chat.commands,
        Some(200_000),
        3,
        crate::actor::SendKey::Minted,
    )
    .await;
    guarded(hold.reached.notified()).await;
    accept_view(&chat.commands, &view).await;
    let first = try_freeze(&chat.commands, sealed("one", Some(120)))
        .await
        .unwrap();
    assert_eq!(first, FreezeAnswer::new(false, 0));
    gate.notify_one();
    guarded(hold.reached.notified()).await;
    gate.notify_one();

    let answer = freeze(&chat.commands, sealed("one", Some(120))).await;
    assert_eq!(answer.through.as_ref().unwrap().source_entry, 8);
    assert_eq!(parts(&answer).len(), 1);
    assert!(
        answer.sealed.as_ref().unwrap().fits,
        "the last step sent 100 tokens"
    );
    let calls = chat.executor.provider.inner.calls();
    assert_eq!(calls.len(), 2, "the turn's second step ran");
    drop(chat.close().await);
}

/// An aborted freeze leaves no trace in what the chat sends next. The chat is compared with one
/// that got the same view and was never frozen.
#[tokio::test]
async fn an_aborted_chat_sends_what_one_that_was_never_frozen_sends() {
    let mut sent = Vec::new();
    for frozen in [false, true] {
        let (module, view) = two_turns().await;
        let steps = vec![confirmed(text_step("a3", "done"))];
        let chat = Serving::open(&module, steps).await;
        let config =
            serde_json::from_value(chat.executor.provider.render_config.clone().unwrap()).unwrap();
        accept_view(&chat.commands, &view).await;
        if frozen {
            assert_eq!(
                parts(&freeze(&chat.commands, sealed("one", None)).await).len(),
                1
            );
            try_abort(&chat.commands, "one").await.unwrap();
        }
        mid_run_preview::start_run_keyed(
            &chat.commands,
            Some(200_000),
            3,
            crate::actor::SendKey::Minted,
        )
        .await;
        until_idle(&chat.commands).await;
        let [call] = &chat.executor.provider.inner.calls()[..] else {
            panic!("one step ran")
        };
        assert_eq!(call.applied_view_version, 1);
        let rebuilds = chat.executor.rebuild_points.lock().unwrap().clone();
        assert_eq!(rebuilds, [true], "the new view rewrites the prompt");
        sent.push(body(&config, call));
        let session = chat.close().await;
        assert_eq!(session.conversation.window_start(), 3);
    }
    let text = |body: &[u8]| String::from_utf8_lossy(body).into_owned();
    assert_eq!(text(&sent[0]), text(&sent[1]));
}
