//! Polls of a send's status in a chat whose run goes on: answered from the ledger at the position
//! the actor names, as a whole view answers them, and then from what those reads kept.

use broca_session_store::record::DeliveredMessage;
use broca_session_store::synthetic::{self, Shape};

use super::delivered_message::{delivery, steer};
use super::*;

#[path = "ledger_guards.rs"]
mod ledger_guards;

const SEALED_MS: u64 = 1_800_000_000_000;

fn module_id(id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: id.into(),
    }
}

/// What a closed chat's log goes on with after its first run: runs of a tool batch each, with
/// sends that joined the first of them while its batch was out, in the two parts before and
/// after the batch's results. `m`'s chat is closed after one run.
async fn later_runs(m: &Module) -> (Vec<Record>, Vec<Record>) {
    let writer = m.writer().await;
    let first: Vec<_> = writer
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect();
    writer.close().await.unwrap();
    let mut template = Session::create(
        MemoryBackend::default(),
        m.addr(),
        m.triple(),
        &deployment_key(),
        false,
    )
    .await
    .unwrap();
    template.append(&first, true).await.unwrap();
    let from = template.next_seq();
    let mut shape = Shape::production(18);
    shape.runs = 3;
    synthetic::write(&mut template, &shape).await.unwrap();
    let mut before: Vec<_> = template
        .records_from(from)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    let call = before
        .iter()
        .find_map(|record| match record {
            Record::BatchStart(batch) => Some(batch.planned[0].0.clone()),
            _ => None,
        })
        .unwrap();
    let answered = before
        .iter()
        .position(|record| matches!(record, Record::ToolReply(_)))
        .unwrap();
    let rest = before.split_off(answered);
    let message = |mid: Option<&str>, call_key: Option<&str>| {
        Some(DeliveredMessage {
            mid: mid.map(Into::into),
            call_key: call_key.map(Into::into),
        })
    };
    for (id, mode, call, message) in [
        ("step", "steer", None, message(Some("its-message"), None)),
        ("old-step", "steer", None, None),
        (
            "ride",
            "tool_result",
            Some(&*call),
            message(None, Some("ride-key")),
        ),
        ("old-ride", "tool_result", Some(&*call), None),
    ] {
        before.extend([
            ordered(id, None),
            queued(id, json!({})),
            delivery(id, mode, call, message),
        ]);
    }
    (before, rest)
}

/// Sends that never joined a run, and one of a plan's sender that interrupted a turn: it ran
/// under the chat's own principal, and its receipt names its sender beside that one.
fn sends_apart(rest: &[Record]) -> Vec<Record> {
    let (owner, sender) = (module_id("m-core"), module_id("m-phone"));
    let mut start = rest
        .iter()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start.clone()),
            _ => None,
        })
        .expect("a later run's start");
    let mut end = rest
        .iter()
        .find_map(|record| match record {
            Record::RunEnd(end) => Some(end.clone()),
            _ => None,
        })
        .expect("a run's end");
    start.run_id = "cut-in".into();
    start.submission_id = Some("sub-cut-in".into());
    start.send_id = Some("cut-in".into());
    start.principal = Some(serde_json::to_value(&owner).unwrap());
    start.run_choices = Some(json!({"record": {"sent_by": sender}}));
    end.run_id = "cut-in".into();
    vec![
        queued("taken-back", json!({})),
        retracted("taken-back"),
        queued("expired", json!({})),
        ended("expired", SendEndReason::Expired),
        steer("legacy"),
        ordered("cut-in", Some(&sender)),
        queued("cut-in", json!({"principal": owner, "sent_by": sender})),
        Record::RunStart(start),
        Record::RunEnd(end),
    ]
}

/// A chat with that history, its ledger sealed or not, whose run `r2` waits in its first step.
async fn running(sealed: bool) -> Module {
    running_after(sealed, Vec::new()).await
}

async fn running_after(sealed: bool, mut extra_history: Vec<Record>) -> Module {
    let m = module_with_runtime(
        |gate| {
            let steps = vec![
                text_step("a1", "one"),
                read_step("b1"),
                text_step("b2", "two"),
                text_step("c1", "three"),
            ];
            Arc::new(executor(steps, Some(gate)))
        },
        |runtime| runtime,
    )
    .await;
    let keyed = |key: &str| SendKey::SendId(key.into());
    active(m.send_keyed("r1", "hello", keyed("k1")).await);
    m.gate.notify_one();
    m.ended("r1", "completed").await;
    m.close().await;
    let (mut records, rest) = later_runs(&m).await;
    let apart = sends_apart(&rest);
    records.extend(rest);
    records.extend(apart);
    let mut writer = m.writer().await;
    extra_history.extend(records);
    writer.append(&extra_history, true).await.unwrap();
    if sealed {
        writer.seal(None, SEALED_MS).await.unwrap();
    }
    writer.close().await.unwrap();
    active(m.send_keyed("r2", "again", keyed("k2")).await);
    m.in_step("r2", 1).await;
    m
}

/// Every kind of send reads from the ledger, byte for byte, as from a whole view, and is served
/// so without one, whoever asks.
#[tokio::test]
async fn an_open_chats_send_status_from_its_ledger_is_a_views() {
    for sealed in [false, true] {
        let m = running(sealed).await;
        let queued = m
            .send_keyed("r3", "later", SendKey::SendId("k3".into()))
            .await;
        assert!(matches!(queued, SendOutcome::Pending { .. }));
        let phone = || Some(module_id("m-phone"));
        for (what, request, state) in [
            ("the run that goes on", send("r2", "k2", None), "active"),
            ("the first run", send("r1", "k1", None), "finished"),
            (
                "an earlier run",
                send("run-0001", "run-0001", None),
                "finished",
            ),
            ("queued", send("r3", "k3", None), "pending"),
            ("joined as a step", send("step", "step", None), "finished"),
            (
                "joined as a step, by an older build",
                send("old-step", "old-step", None),
                "finished",
            ),
            ("with a tool result", send("ride", "ride", None), "finished"),
            (
                "with a tool result, by an older build",
                send("old-ride", "old-ride", None),
                "finished",
            ),
            ("a steer", send("legacy", "legacy", None), "finished"),
            (
                "taken back",
                send("taken-back", "taken-back", None),
                "retracted",
            ),
            (
                "never delivered",
                send("expired", "expired", None),
                "expired",
            ),
            ("unknown", send("nope", "nope", None), "unknown_send"),
            (
                "an interrupt, asked by its sender",
                send("cut-in", "cut-in", phone()),
                "finished",
            ),
            (
                "an interrupt, asked by another",
                send("cut-in", "cut-in", Some(module_id("m-other"))),
                "unknown_send",
            ),
        ] {
            let what = format!("{what}, sealed {sealed}");
            let at = Session::stored_position(&m.backend(), &m.addr(), &deployment_key())
                .await
                .unwrap()
                .unwrap();
            let expected = bytes(m.fresh(&request).await);
            let reply: Value = serde_json::from_slice(&expected).unwrap();
            assert_eq!(reply["state"], state, "{what}: {reply}");
            let class = broca_records::session_storage::StorageClass::Ordinary;
            let short = m
                .runtime()
                .read_open_send_status(&m.key, class, at, &request, 0)
                .await
                .unwrap_or_else(|| panic!("{what}: the ledger can't tell"));
            assert_eq!(bytes(short), expected, "{what}: from the ledger");
            for poll in 0..2 {
                assert_eq!(bytes(m.served(&request).await), expected, "{what}: {poll}");
            }
        }
        assert_eq!(loads(&m), 0, "a view was loaded, sealed {sealed}");
    }
}

/// A sender that goes on polling a send delivered with a tool result costs one read of the log,
/// however often it asks and while the run that goes on writes more.
#[tokio::test]
async fn polls_of_a_send_delivered_with_a_tool_result_read_the_log_once() {
    for sealed in [false, true] {
        for id in ["ride", "old-ride"] {
            let m = running(sealed).await;
            let request = send(id, id, None);
            let expected = bytes(m.fresh(&request).await);
            let reply: Value = serde_json::from_slice(&expected).unwrap();
            assert!(reply["delivered"]["call_key"].is_string(), "{reply}");
            let runtime = m.runtime();
            let reads = || runtime.log_reads.load(Ordering::Relaxed);
            let before = reads();
            assert_eq!(bytes(m.served(&request).await), expected);
            let first = reads() - before;
            for _ in 0..4 {
                assert_eq!(bytes(m.served(&request).await), expected);
            }
            m.gate.notify_one();
            m.in_step("r2", 2).await;
            let mut later = 0;
            for _ in 0..5 {
                let before = reads();
                assert_eq!(bytes(m.served(&request).await), expected);
                later += reads() - before;
            }
            println!("POLLS {id} sealed {sealed}: first {first}, later {later}");
            assert_eq!((first, later), (1, 0), "{id}, sealed {sealed}");
            assert_eq!(loads(&m), 0, "{id}, sealed {sealed}");
        }
    }
}

/// The answer to `request` over `session`, with what earlier answers left in `settled`.
async fn asked<B: broca_session_store::backend::SessionBackend>(
    m: &Module,
    session: &Session<B>,
    settled: &SettledRuns,
    request: &StoreReadRequest,
) -> Value {
    let (runtime, addr) = (m.runtime(), m.addr().0);
    let context = ReadContext {
        deletion_generation: 0,
        labels: Default::default(),
        token_counts: None,
        parts: runtime.parts_for(
            broca_records::session_storage::StorageClass::Ordinary,
            session.head().cipher(),
        ),
        held: true,
        open: true,
        settled: Some((settled, &addr)),
        heads: None,
        session_name: &m.key.session,
        live_step: None,
        stream_head: None,
        entry_speaks_for: crate::store_entries::EntryAttribution::Known(false),
        class: None,
        store: None,
        cache: None,
    };
    serde_json::from_slice(&bytes(execute(session, &context, request).await)).unwrap()
}

/// A receipt is kept only once nothing can change it and its delivery is durable, and only for
/// the history it was read from.
#[tokio::test]
async fn a_receipt_is_kept_only_while_it_stands() {
    let m = closed_run().await;
    let (before, rest) = later_runs(&m).await;
    let settled = SettledRuns::default();
    let ride = send("ride", "ride", None);
    let mut writer = m.writer().await;
    writer.append(&before, true).await.unwrap();
    // The message holding the result isn't stored yet, so the receipt has still to name it.
    let reply = asked(&m, &writer, &settled, &ride).await;
    assert_eq!(
        reply["delivered"],
        json!({"as": "step", "call_key": "ride-key"})
    );
    assert_eq!(settled.kept_receipts(), 0);
    writer.append(&rest, true).await.unwrap();
    let reply = asked(&m, &writer, &settled, &ride).await;
    assert!(reply["delivered"]["ref"].is_string(), "{reply}");
    assert_eq!(settled.kept_receipts(), 1);

    let late = [
        ordered("late", None),
        queued("late", json!({})),
        delivery("late", "steer", None, None),
    ];
    let request = send("late", "late", None);
    writer.append(&late, false).await.unwrap();
    assert!(writer.unsynced());
    let reply = asked(&m, &writer, &settled, &request).await;
    assert_eq!(reply["delivered"]["ref"], "run-0000");
    assert_eq!(settled.kept_receipts(), 1, "the delivery isn't durable");
    writer.sync().await.unwrap();
    assert_eq!(asked(&m, &writer, &settled, &request).await, reply);
    assert_eq!(settled.kept_receipts(), 2);

    // An undo gives the chat another history, and its receipts are read again.
    let records = writer.records_from(0).await.unwrap();
    let of_r1 = |found: &mut Vec<Record>, record: &Record| match (found.len(), record) {
        (0, Record::RunStart(start)) => {
            let mut start = start.clone();
            start.run_id = "r9".into();
            start.send_id = Some("again".into());
            found.push(Record::RunStart(start));
        }
        (1, Record::Input(input)) => {
            let mut input = input.clone();
            input.run_id = "r9".into();
            found.push(Record::Input(input));
        }
        (2, Record::EntryFacts(facts)) => {
            let mut facts = facts.clone();
            Arc::make_mut(&mut facts).run_id = Some("r9".into());
            found.push(Record::EntryFacts(facts));
        }
        _ => {}
    };
    let mut resend = Vec::new();
    for (_, record) in &records {
        of_r1(&mut resend, record);
    }
    let Some(Record::EntryFacts(facts)) = resend.last() else {
        panic!("the first run's input has its facts");
    };
    let target = facts.mid.clone();
    writer
        .revert(&target, resend, None, SEALED_MS)
        .await
        .unwrap();
    asked(&m, &writer, &settled, &request).await;
    assert_eq!(settled.kept_receipts(), 3, "read again after the undo");
    writer.close().await.unwrap();

    // The same send in a chat created again at the address was delivered otherwise.
    let mut again = Session::create(
        MemoryBackend::default(),
        m.addr(),
        m.triple(),
        &deployment_key(),
        false,
    )
    .await
    .unwrap();
    let mut shape = Shape::production(6);
    shape.runs = 1;
    synthetic::write(&mut again, &shape).await.unwrap();
    let placed = Some(DeliveredMessage {
        mid: Some("another-message".into()),
        call_key: None,
    });
    let late = [
        ordered("late", None),
        queued("late", json!({})),
        delivery("late", "steer", None, placed),
    ];
    again.append(&late, true).await.unwrap();
    let reply = asked(&m, &again, &settled, &request).await;
    assert_eq!(reply["delivered"]["ref"], "another-message");
}
