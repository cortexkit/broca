//! `session.subscribe` on a session kept in the session store, through the store actor: what a
//! subscriber sees live, catching up and resuming at every unit, each refusal of a resume
//! cursor, and resuming across a seal and a revert.

use std::sync::Arc;
use std::time::Duration;

use broca_core::Cursor;
use broca_protocol::caller::ControlUnit;
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::MemoryBackend;
use broca_session_store::record::Record;
use broca_session_store::session::{Carry, Session};
use tokio::sync::{mpsc, oneshot};

use super::tests::{actor_with, executor, idle, read_step, reopen, send, text_step, Commands};
use crate::actor::{LineageCmd, SubscribeOutcome};
use crate::fanout::{ControlEvent, Delivery, FromCursor, ResumeCursorProof};

/// A store actor's command channel, as the subscribe and read helpers use it.
type Sender = mpsc::UnboundedSender<LineageCmd>;

pub(super) async fn subscribe(
    commands: &Sender,
    from: FromCursor,
    live: bool,
) -> mpsc::Receiver<Delivery> {
    let (sink, deliveries) = mpsc::channel(4096);
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Subscribe {
            from,
            live,
            mode: crate::fanout::SubscribeMode::Both,
            sink,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), SubscribeOutcome::Attached);
    deliveries
}

/// A resume from `cursor` as a client sends it back: its wire form, parsed again.
pub(super) fn resume(cursor: Cursor) -> FromCursor {
    let wire = broca_wire::CursorWire::from(cursor);
    resume_wire(&wire)
}

/// A resume from the cursor a read or a stream served.
pub(super) fn resume_wire(wire: &broca_wire::CursorWire) -> FromCursor {
    FromCursor::Resume {
        cursor: Cursor::new(wire.wal_seq, wire.sub_index),
        proof: ResumeCursorProof::new(
            wire.incarnation
                .as_deref()
                .expect("a store cursor has an incarnation"),
            wire.digest.as_deref().expect("a store cursor has a digest"),
        )
        .expect("a minted cursor parses"),
    }
}

/// Every non-display delivery until the stream stays quiet or ends.
async fn quiet(deliveries: &mut mpsc::Receiver<Delivery>) -> Vec<Delivery> {
    let mut out = Vec::new();
    while let Ok(Some(delivery)) =
        tokio::time::timeout(Duration::from_millis(300), deliveries.recv()).await
    {
        if !matches!(delivery, Delivery::Display(_)) {
            out.push(delivery);
        }
    }
    out
}

/// The next `count` non-display deliveries, however long a loaded machine takes for them, and any
/// that follow until the stream stays quiet.
async fn at_least(count: usize, deliveries: &mut mpsc::Receiver<Delivery>) -> Vec<Delivery> {
    let mut out = Vec::new();
    while out.len() < count {
        match tokio::time::timeout(Duration::from_secs(30), deliveries.recv()).await {
            Ok(Some(Delivery::Display(_))) => {}
            Ok(Some(delivery)) => out.push(delivery),
            Ok(None) | Err(_) => return out,
        }
    }
    out.extend(quiet(deliveries).await);
    out
}

/// The control units of `deliveries`, refusing anything else.
fn units(deliveries: Vec<Delivery>) -> Vec<Arc<ControlEvent>> {
    deliveries
        .into_iter()
        .map(|delivery| match delivery {
            Delivery::Control(event) => event,
            other => panic!("expected only control units, got {other:?}"),
        })
        .collect()
}

/// A unit as a client compares it: its whole wire cursor, its unit and its lifecycle event.
fn wire(event: &ControlEvent) -> serde_json::Value {
    serde_json::json!({
        "cursor": broca_wire::CursorWire::from(event.0),
        "unit": event.1,
        "event": event.2,
    })
}

fn wires(events: &[Arc<ControlEvent>]) -> Vec<serde_json::Value> {
    events.iter().map(|event| wire(event)).collect()
}

fn finished_runs(events: &[Arc<ControlEvent>]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event.1, Some(ControlUnit::RunFinished { .. })))
        .count()
}

/// Two runs, the first calling a tool, then a third run's answer for a later send.
fn script() -> Vec<Vec<broca_protocol::NormalizedEvent>> {
    vec![
        read_step("a1"),
        text_step("a2", "done"),
        text_step("a3", "second"),
        text_step("a4", "third"),
    ]
}

/// The session after two runs, with a subscriber that attached before the first.
async fn two_runs() -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
    &'static MemoryBackend,
    SharedParts,
    Vec<Arc<ControlEvent>>,
) {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) = actor_with(executor(script(), None), parts.clone()).await;
    let mut live = subscribe(&commands, FromCursor::Start, false).await;
    send(&commands, "r1", "one").await;
    idle(&commands).await;
    send(&commands, "r2", "two").await;
    idle(&commands).await;
    let live = units(at_least(1, &mut live).await);
    assert_eq!(finished_runs(&live), 2, "{:#?}", wires(&live));
    (commands, served, backend, parts, live)
}

/// Every resume cursor in `stream` resumes with exactly the units after it.
async fn resumes_at_every_unit(commands: &Sender, stream: &[Arc<ControlEvent>]) {
    for (at, event) in stream.iter().enumerate() {
        let mut resumed = subscribe(commands, resume(event.0), false).await;
        let expected = &stream[at + 1..];
        assert_eq!(
            wires(&units(at_least(expected.len(), &mut resumed).await)),
            wires(expected),
            "resuming after unit {at}"
        );
    }
}

/// Every unit a subscriber from the session's start gets resumes with exactly the units after
/// it, for the other scenarios that drive a store actor.
pub(super) async fn every_unit_resumes(commands: &Sender) {
    let mut from_start = subscribe(commands, FromCursor::Start, false).await;
    let stream = units(at_least(1, &mut from_start).await);
    assert!(!stream.is_empty(), "the session's stream has units");
    resumes_at_every_unit(commands, &stream).await;
}

/// The stream a subscriber sees live is the one a catch-up from the start delivers, and a
/// resume at any unit delivers exactly the units after it.
#[tokio::test]
async fn the_live_stream_is_the_caught_up_one_and_resumes_at_every_unit() {
    let (commands, _served, _backend, _parts, live) = two_runs().await;
    let mut from_start = subscribe(&commands, FromCursor::Start, false).await;
    assert_eq!(
        wires(&units(at_least(live.len(), &mut from_start).await)),
        wires(&live),
        "a catch-up from the start delivers the live stream"
    );
    resumes_at_every_unit(&commands, &live).await;
    // Units after the session's last record arrive live, after the last one caught up.
    let mut after = subscribe(&commands, resume(live.last().unwrap().0), false).await;
    let mut future = subscribe(&commands, FromCursor::Start, true).await;
    send(&commands, "r3", "three").await;
    idle(&commands).await;
    let after = units(at_least(1, &mut after).await);
    assert_eq!(finished_runs(&after), 1);
    let future = at_least(after.len(), &mut future).await;
    assert_eq!(wires(&units(future)), wires(&after));
    assert!(after[0].0 > live.last().unwrap().0);
}

/// A tool step's stored assistant message, as a subscriber's control lane carries it: the
/// message ends with `message_finished`, and the step's call and its end follow with no live
/// event. A `display_reset` there would tell a reader to drop words already stored (the phone
/// and desktop live views blanked at every tool call). With `BROCA_CONTROL_FRAME_SAMPLES` naming a folder, the first
/// run's control frames are written there as wire samples, one file per frame.
#[tokio::test]
async fn a_tool_steps_call_and_end_carry_no_display_reset() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    let (_commands, _served, _backend, _parts, live) = two_runs().await;
    let first_run_end = live
        .iter()
        .position(|event| matches!(event.1, Some(ControlUnit::RunFinished { .. })))
        .expect("the first run finishes");
    if let Some(folder) = std::env::var_os("BROCA_CONTROL_FRAME_SAMPLES") {
        let folder = std::path::PathBuf::from(folder);
        std::fs::create_dir_all(&folder).unwrap();
        for (index, event) in live[..=first_run_end].iter().enumerate() {
            let bytes = broca_wire::encode_live_subscribe_control_with_cursor(
                event.0.into(),
                event.1.as_ref().expect("these frames have units"),
                index as u64 + 1,
                event.2.as_ref(),
            )
            .unwrap();
            let kind = serde_json::to_value(&event.1).unwrap()["type"]
                .as_str()
                .unwrap_or("unit")
                .to_owned();
            std::fs::write(folder.join(format!("{index:02}-{kind}.json")), bytes).unwrap();
        }
    }
    let of = |wanted: fn(&ControlUnit) -> bool| -> Vec<Option<LiveEvent>> {
        live[..first_run_end]
            .iter()
            .filter(|event| event.1.as_ref().is_some_and(wanted))
            .map(|event| event.2.clone())
            .collect()
    };
    assert_eq!(
        of(|unit| matches!(unit, ControlUnit::ToolCall { .. })),
        vec![None],
        "{:#?}",
        wires(&live)
    );
    assert!(
        of(|unit| matches!(unit, ControlUnit::StepFinished { .. }))
            .iter()
            .all(Option::is_none),
        "{:#?}",
        wires(&live)
    );
    assert!(
        !live
            .iter()
            .any(|event| matches!(event.2, Some(LiveEvent::DisplayReset))),
        "no control unit carries a display reset: {:#?}",
        wires(&live)
    );
}

/// A position-only cursor resumes after its position, unchecked, as today.
#[tokio::test]
async fn a_position_only_cursor_resumes_after_its_position() {
    let (commands, _served, _backend, _parts, live) = two_runs().await;
    let at = live.len() / 2;
    let position = Cursor::new(live[at].0.wal_seq, live[at].0.sub_index);
    let mut resumed = subscribe(&commands, FromCursor::After(position), false).await;
    let expected = &live[at + 1..];
    assert_eq!(
        wires(&units(at_least(expected.len(), &mut resumed).await)),
        wires(expected)
    );
}

async fn expired(commands: &Sender, from: FromCursor) -> Vec<Delivery> {
    let mut deliveries = subscribe(commands, from, false).await;
    at_least(1, &mut deliveries).await
}

fn is_expired(deliveries: &[Delivery]) -> bool {
    matches!(deliveries, [Delivery::CursorExpired])
}

/// A resume cursor is refused `cursor_expired` when it names another incarnation, a seq past
/// the durable end, a record with another digest, or a unit its record doesn't yield.
#[tokio::test]
async fn a_resume_cursor_is_refused_unless_it_names_a_unit_as_recorded() {
    let (commands, _served, _backend, _parts, live) = two_runs().await;
    let named = live[live.len() / 2].0;
    let good = broca_wire::CursorWire::from(named);
    assert!(!is_expired(&expired(&commands, resume_wire(&good)).await));

    let mut other_incarnation = good.clone();
    other_incarnation.incarnation = Some("0".repeat(32));
    assert!(is_expired(
        &expired(&commands, resume_wire(&other_incarnation)).await
    ));

    let mut past_the_end = good.clone();
    past_the_end.wal_seq = live.last().unwrap().0.wal_seq + 100;
    assert!(is_expired(
        &expired(&commands, resume_wire(&past_the_end)).await
    ));

    let mut other_digest = good.clone();
    let digest = u64::from_str_radix(good.digest.as_deref().unwrap(), 16).unwrap();
    other_digest.digest = Some(format!("{:016x}", digest ^ 1));
    assert!(is_expired(
        &expired(&commands, resume_wire(&other_digest)).await
    ));

    let yielded = live
        .iter()
        .filter(|event| event.0.wal_seq == named.wal_seq)
        .count() as u32;
    let mut no_such_unit = good.clone();
    no_such_unit.sub_index = yielded + 5;
    assert!(is_expired(
        &expired(&commands, resume_wire(&no_such_unit)).await
    ));
}

/// A seal moves the history into sealed logs: every cursor minted before it still resumes with
/// the same units, caught up from the sealed log holding it.
#[tokio::test]
async fn cursors_resume_across_a_seal() {
    let (commands, served, backend, parts, live) = two_runs().await;
    drop(commands);
    let mut session = served.await.unwrap();
    // The second run's messages stay in the new open log: a seal at its input.
    let second_input = session.conversation.placed - 1;
    session
        .seal_at_entry(
            second_input,
            &Carry {
                records: &[],
                window_repetition: None,
            },
            1,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    let (commands, _served) = reopen(backend, Arc::new(executor(Vec::new(), None)), &parts).await;
    let mut from_start = subscribe(&commands, FromCursor::Start, false).await;
    let from_start = at_least(live.len(), &mut from_start).await;
    assert_eq!(wires(&units(from_start)), wires(&live));
    resumes_at_every_unit(&commands, &live).await;
}

/// A revert ends the branch before a message: a cursor naming a unit of a record the revert
/// removed is refused, and one before the cut resumes with the units the session holds now.
#[tokio::test]
async fn cursors_resume_across_a_revert() {
    let (commands, served, backend, parts, live) = two_runs().await;
    drop(commands);
    let mut session = served.await.unwrap();
    let records = session.open_log_records().await.unwrap();
    // The second run's start, input and the input's facts, resent as a third run.
    let second_start = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) if start.run_id == "r2" => Some(start.clone()),
            _ => None,
        })
        .unwrap();
    let input_facts = records
        .iter()
        .skip_while(
            |(_, record)| !matches!(record, Record::RunStart(start) if start.run_id == "r2"),
        )
        .find_map(|(seq, record)| match record {
            Record::EntryFacts(facts) => Some((*seq, facts.clone())),
            _ => None,
        })
        .unwrap();
    let input = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::Input(input) if input.run_id == "r2" => Some(input.clone()),
            _ => None,
        })
        .unwrap();
    let mut start = second_start;
    start.run_id = "r3".into();
    start.send_id = Some("k3".into());
    let mut resent_input = input;
    resent_input.run_id = "r3".into();
    let mut facts = (*input_facts.1).clone();
    facts.ordinal = 0;
    facts.mid = String::new();
    session
        .revert(
            &input_facts.1.mid,
            vec![
                Record::RunStart(start),
                Record::Input(resent_input),
                Record::EntryFacts(std::sync::Arc::new(facts)),
            ],
            None,
            2,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    let (commands, _served) = reopen(
        backend,
        Arc::new(executor(vec![text_step("a5", "again")], None)),
        &parts,
    )
    .await;
    idle(&commands).await;
    let mut from_start = subscribe(&commands, FromCursor::Start, false).await;
    let now = units(at_least(1, &mut from_start).await);
    // The first run's units are kept; resuming at each of them gives what the session holds.
    let kept = now
        .iter()
        .zip(&live)
        .take_while(|(now, then)| wire(now) == wire(then))
        .count();
    assert!(kept > 0 && kept < live.len(), "{kept} of {}", live.len());
    resumes_at_every_unit(&commands, &now).await;
    // A unit on the removed input's facts names a record the revert removed.
    let removed = live
        .iter()
        .find(|event| event.0.wal_seq == input_facts.0)
        .expect("the removed input's facts yield units");
    assert!(is_expired(&expired(&commands, resume(removed.0)).await));
}

/// `session.read` serves the cursor at its durable end as `head` (`store_fanout::last_cursor`
/// over the same view the page is read from): a subscribe from it, after another run appended
/// more, delivers exactly the units after what the read covered, the first of them first.
#[tokio::test]
async fn a_subscribe_from_a_reads_head_misses_and_repeats_nothing() {
    use super::tests::{deployment, triple, ADDR};
    let (commands, _served, backend, _parts, live) = two_runs().await;
    let view = Session::view(
        backend,
        broca_session_store::backend::SessionAddr(ADDR.into()),
        &triple(),
        &deployment(),
    )
    .await
    .unwrap();
    let head = crate::store_fanout::last_cursor(&view)
        .await
        .unwrap()
        .expect("the read covers units");
    assert_eq!(
        broca_wire::CursorWire::from(head),
        broca_wire::CursorWire::from(live.last().unwrap().0)
    );
    // Another run appends before the subscribe arrives.
    send(&commands, "r3", "three").await;
    idle(&commands).await;
    let mut from_head = subscribe(&commands, resume(head), false).await;
    let after = units(at_least(1, &mut from_head).await);
    let mut from_start = subscribe(&commands, FromCursor::Start, false).await;
    let all = units(at_least(1, &mut from_start).await);
    assert_eq!(finished_runs(&after), 1);
    assert_eq!(wires(&after), wires(&all[live.len()..]));
}

/// A session whose first run's tool result carries two notes, as a run that delivered sends
/// with that result records them: a ride from the module `occi` under the send id `ride-1`, with
/// its envelope, and text delivered before envelopes existed, as a converted session holds it
/// (no envelope, no send id). Built from the records a store actor wrote
/// for [`script`]'s two runs, the notes put after the tool batch's end, written to a session of
/// its own. Returns that session's backend, the seq of the ride (the other note follows it), and
/// the session.
async fn ridden_session() -> (&'static MemoryBackend, u64, Session<&'static MemoryBackend>) {
    use super::tests::{deployment, triple, ADDR};
    use broca_session_store::record::{Notice, ResultAppend, RideEnvelope, RideForm};
    let (commands, served, _backend, _parts, _live) = two_runs().await;
    drop(commands);
    let ran = served.await.unwrap();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = Session::create(
        backend,
        broca_session_store::backend::SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    // Both sessions were created alike, so the new one already holds what creation wrote.
    let mut records: Vec<Record> = ran
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter(|(seq, _)| *seq >= session.next_seq())
        .map(|(_, record)| record)
        .collect();
    let batch_end = records
        .iter()
        .position(|record| matches!(record, Record::BatchEnd(_)))
        .expect("the first run's tool batch ends");
    let call = records
        .iter()
        .find_map(|record| match record {
            Record::ToolOutcome(outcome) => Some(outcome.tool_call_id.clone()),
            _ => None,
        })
        .expect("the first run's call has an outcome");
    let note = |text: &str, send_id: Option<&str>| {
        Record::ResultAppend(ResultAppend {
            run_id: "r1".into(),
            tool_call_id: call.clone(),
            text: format!("\n\n{text}"),
            // The notice record names whoever its order says sent it; a ride's envelope names
            // the sender a notice is delivered under.
            notice: Some(Notice {
                sender: "ordered-by".into(),
                template: None,
                answer_check: None,
            }),
            written_at_ms: Some(1),
            send_id: send_id.map(str::to_owned),
            ride: send_id.map(|_| RideEnvelope {
                call_key: "key-1".into(),
                sender: "occi".into(),
                forms: vec!["tool_result".into()],
                form: RideForm::Append,
                speaks_for: None,
                named_speaker: None,
            }),
        })
    };
    records.insert(batch_end + 1, note("joined", None));
    records.insert(batch_end + 1, note("ridden", Some("ride-1")));
    let first = session.append(&records, true).await.unwrap();
    (backend, first + batch_end as u64 + 1, session)
}

/// A ride is one notice, under the send id, sender and call key its envelope recorded. Text
/// delivered before envelopes existed is no notice: its record yields no unit at all, as
/// today's stream yields none for it. Every delivered unit resumes.
#[tokio::test]
async fn a_ride_is_one_notice_and_text_without_an_envelope_is_none() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    let (backend, ride_seq, session) = ridden_session().await;
    let joined_seq = ride_seq + 1;
    let actor = super::StoreActor::new(
        super::tests::bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::new(MemoryParts::default()),
    )
    .with_readers(Arc::new(move || backend));
    let (commands, receiver) = mpsc::unbounded_channel();
    let commands = Commands::over(commands, backend);
    let _served = tokio::spawn(actor.serve(receiver));

    let mut from_start = subscribe(&commands, FromCursor::Start, false).await;
    let stream = units(at_least(1, &mut from_start).await);
    let notices: Vec<(String, String, String, u64)> = stream
        .iter()
        .filter_map(|event| match &event.2 {
            Some(LiveEvent::NoticeDelivered(notice)) => Some((
                notice.send_id.clone(),
                notice.sender.clone(),
                notice.call_key.clone(),
                event.0.wal_seq,
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        notices,
        [(
            "ride-1".to_owned(),
            "occi".to_owned(),
            "key-1".to_owned(),
            ride_seq
        )],
        "{:#?}",
        wires(&stream)
    );
    assert!(
        stream.iter().all(|event| event.0.wal_seq != joined_seq),
        "text without an envelope yields no unit"
    );
    resumes_at_every_unit(&commands, &stream).await;
}

/// Asks the actor to read `request` from what it holds.
async fn read(
    commands: &Sender,
    request: crate::store_reads::StoreReadRequest,
) -> crate::store_reads::StoreReadOutcome {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::StoreRead {
            request: Box::new(request),
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// `session.read`'s `head` on a page the actor serves from memory is the head a fresh view of
/// the session computes from storage, and the last unit a subscriber gets. While the live
/// projection is still seeding, the actor leaves such a read to a view instead of waiting; once
/// seeded, it serves the head from memory.
#[tokio::test]
async fn an_actor_served_reads_head_is_the_head_a_fresh_view_computes() {
    use super::tests::{bind, deployment, triple, ADDR};
    use crate::store_reads::{PageRequest, StoreReadOutcome, StoreReadReply, StoreReadRequest};
    use broca_session_store::backend::SessionAddr;
    let gate = Arc::new(tokio::sync::Notify::new());
    // Shared with the view read below, which reads the runs' setup parts the actor stored.
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(MemoryParts::default()));
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let actor = super::StoreActor::new(
        bind(),
        session,
        Arc::new(executor(script(), None)),
        Box::new(parts.clone()),
    )
    .with_readers_held(Arc::new(move || backend), Arc::clone(&gate));
    let (commands, receiver) = mpsc::unbounded_channel();
    let commands = Commands::over(commands, backend);
    let _served = tokio::spawn(actor.serve(receiver));
    send(&commands, "r1", "one").await;
    idle(&commands).await;
    send(&commands, "r2", "two").await;
    idle(&commands).await;

    let view = Session::view(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let fresh = crate::store_fanout::last_cursor(&view)
        .await
        .unwrap()
        .expect("the session's stream has units");
    let mut from_start = subscribe(&commands, FromCursor::Start, false).await;
    let stream = units(at_least(1, &mut from_start).await);
    assert_eq!(wire(stream.last().unwrap())["cursor"], json_of(fresh));

    let page = || StoreReadRequest::Page(PageRequest::default());
    let StoreReadOutcome::Stored { position, .. } = read(&commands, page()).await else {
        panic!("before the projection is seeded, a page is left to a view");
    };
    // The view the module reads at the position the actor names carries the same head.
    let at = Session::view_at(
        backend,
        SessionAddr(ADDR.into()),
        &triple(),
        &deployment(),
        &position,
    )
    .await
    .unwrap();
    let context = crate::store_reads::ReadContext {
        deletion_generation: 0,
        labels: Default::default(),
        token_counts: None,
        parts: &parts,
        held: true,
        open: true,
        settled: None,
        heads: None,
        session_name: "s",
        live_step: None,
        stream_head: None,
        entry_speaks_for: crate::store_entries::EntryAttribution::Known(false),
        class: None,
        store: None,
        cache: None,
    };
    let answer = match crate::store_reads::execute(&at, &context, &page()).await {
        StoreReadReply::Page(Ok(answer)) => answer,
        StoreReadReply::Page(Err(error)) => panic!("a view refuses the page: {error:?}"),
        _ => panic!("a view answers a page read with a page"),
    };
    assert_eq!(
        answer.response.head,
        Some(broca_wire::CursorWire::from(fresh))
    );
    gate.notify_one();
    let served = broca_test_support::wait_until("the actor serving a page from memory", || {
        let commands = commands.clone();
        async move {
            match read(&commands, page()).await {
                StoreReadOutcome::Served(reply) => Ok(reply),
                _ => Err("the actor left the page to storage".to_owned()),
            }
        }
    })
    .await;
    let StoreReadReply::Page(Ok(answer)) = *served else {
        panic!("the actor answers with a page");
    };
    assert_eq!(
        answer.response.head,
        Some(broca_wire::CursorWire::from(fresh))
    );
}

fn json_of(cursor: Cursor) -> serde_json::Value {
    serde_json::to_value(broca_wire::CursorWire::from(cursor)).unwrap()
}
