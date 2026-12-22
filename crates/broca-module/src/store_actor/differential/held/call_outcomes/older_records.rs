//! A session an older build stored, whose calls' ends have no outcome, size or mark of their
//! own, reads as that build served it, before and after this build closes, seals and opens it.

use super::super::super::super::tests::{deployment, idle, triple, ADDR};
use super::one_barrier::{step_count, Direct};
use super::outcomes::without_ends;
use super::*;
use broca_session_store::backend::SessionAddr;
use broca_session_store::record::Unanswered;

/// A session holding `records` as they are, at the address a [`Direct`] session has.
async fn holding(records: &[(u64, Record)]) -> Session<&'static MemoryBackend> {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    // A new session writes its writer's opening record itself; the rest keep their places.
    let (opening, rest) = records.split_first().unwrap();
    assert!(matches!(opening, (1, Record::WriterOpened(_))));
    assert_eq!(session.next_seq(), rest[0].0);
    let records: Vec<_> = rest.iter().map(|(_, record)| record.clone()).collect();
    session.append(&records, true).await.unwrap();
    session
}

/// What both reads say about each call of the step besides who it is and when it was sent, which
/// they must agree on, and how far past `T` the head says the session last changed.
async fn told(run: &Direct, session: &Session<&'static MemoryBackend>) -> (Vec<Value>, u64) {
    let page = crate::store_read::serve_view(session, &run.parts, &Direct::opted())
        .await
        .unwrap();
    let (step, row) = page
        .messages
        .iter()
        .find(|message| !message.tool_times.is_empty())
        .map(|message| (message, crate::history::project(message, None)))
        .expect("the step that made the calls is served");
    let end = |value: &Value| {
        let mut told = json!({"id": value["tool_call_id"]});
        for member in ["finished_at", "outcome", "output_bytes", "unanswered"] {
            if let Some(value) = value.get(member) {
                told[member] = value.clone();
            }
        }
        told
    };
    let read = serde_json::to_value(&step.tool_times).unwrap();
    let read: Vec<_> = read.as_array().unwrap().iter().map(end).collect();
    let row = serde_json::to_value(row).unwrap();
    let display: Vec<_> = row["parts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|part| part["type"] == "tool_call")
        .map(end)
        .collect();
    assert_eq!(read, display, "both reads tell the same ends");
    let head = crate::store_head::build(session, &run.parts, true)
        .await
        .unwrap();
    (read, head.reply.updated_at.unwrap() - T)
}

/// An older build stored a finish time for every call that ended, but served none for a call
/// that got no answer. Reads still serve none for it, and no outcome or size for any call, while
/// the step is open, once it is closed, and once the session is sealed and opened again. The
/// head says the session changed at the newest time a record carries. A step's facts stored with
/// a finish time beside such a call still serve it.
#[tokio::test]
async fn older_ends_read_as_they_did() {
    let mut run = Direct::run(
        Script::new(
            &[
                ("slow", Answer::Text("done slowly")),
                ("answered", Answer::Text("quick")),
                ("refused", Answer::Denied("not today")),
                ("lost", Answer::Lost),
            ],
            &["slow"],
        ),
        &[
            ("slow", "read"),
            ("answered", "read"),
            ("refused", "read"),
            ("lost", "read"),
            ("forbidden", "forbidden"),
        ],
        step_count(9),
        None,
    )
    .await;
    let script = run.script();
    script
        .all_sent(&["slow", "answered", "refused", "lost"])
        .await;
    broca_test_support::wait_until("the quick calls end", || async {
        match run
            .landed
            .lock()
            .unwrap()
            .iter()
            .map(|(ids, _)| ids.len())
            .sum::<usize>()
        {
            4 => Ok(()),
            ended => Err(format!("{ended} ended")),
        }
    })
    .await;
    script.at(30);
    script.let_answer("slow");
    idle(&run.commands).await;

    let stored = run.stops().await;
    let mut records = stored.records_from(0).await.unwrap();
    let (new, updated) = told(&run, &stored).await;
    assert_eq!(updated, 31);
    assert!(
        new.iter().all(|call| call["outcome"].is_string()),
        "{new:?}"
    );
    without_ends(&mut records);
    let recorded: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ToolOutcome(outcome) => outcome.finished_at_ms,
            _ => None,
        })
        .collect();
    assert_eq!(recorded, [T, T, T, T, T + 30], "every end has its time");

    let last = records
        .iter()
        .rposition(|(_, record)| matches!(record, Record::ToolReply(_)))
        .unwrap();
    let ids = ["slow", "answered", "refused", "lost", "forbidden"];
    let open: Vec<_> = ids.iter().map(|id| json!({"id": id})).collect();
    let session = holding(&records[..last]).await;
    assert_eq!(told(&run, &session).await, (open, 0), "while one call runs");

    let closed = [
        json!({"id": "slow", "finished_at": T + 30}),
        json!({"id": "answered", "finished_at": T}),
        json!({"id": "refused", "unanswered": "denied"}),
        json!({"id": "lost", "unanswered": "interrupted"}),
        json!({"id": "forbidden", "unanswered": "denied"}),
    ];
    let mut session = holding(&records).await;
    assert_eq!(told(&run, &session).await, (closed.to_vec(), 30), "closed");
    session.seal(None, 1).await.unwrap();
    assert_eq!(told(&run, &session).await, (closed.to_vec(), 30), "sealed");
    let backend = *session.backend();
    session.close().await.unwrap();
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    assert_eq!(told(&run, &session).await, (closed.to_vec(), 30), "opened");
    assert_eq!(session.operations.activity_watermark_ms, None);

    for (_, record) in &mut records {
        if let Record::TurnFacts(facts) = record {
            let lost = Arc::make_mut(facts)
                .calls
                .iter_mut()
                .find(|call| call.tool_call_id.0 == "lost")
                .unwrap();
            assert_eq!(lost.unanswered, Some(Unanswered::Interrupted));
            lost.finished_at_ms = Some(T + 7);
        }
    }
    let mut kept = closed.to_vec();
    kept[3]["finished_at"] = json!(T + 7);
    let mut session = holding(&records).await;
    assert_eq!(told(&run, &session).await.0, kept, "a stored time is kept");
    session.seal(None, 1).await.unwrap();
    assert_eq!(told(&run, &session).await.0, kept, "and through a seal");
}
