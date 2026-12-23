use super::*;
use broca_core::compaction_v2::protocol::read::{Detail, Entry, ReadPage, ReadRequest, Select};
use serde_json::{json, Value};

const USER: &str = "f1000001";
const ASSISTANT: &str = "f1000002";
const RESULT_B: &str = "f1000003";
const RESULT_A: &str = "f1000004";
const FOLLOWUP: &str = "f1000005";
const IDS: [&str; 5] = [USER, ASSISTANT, RESULT_B, RESULT_A, FOLLOWUP];

async fn import_split_results() -> &'static MemoryBackend {
    let rows = [
        json!({"type":"session", "version":3, "id":"split-results", "cwd":"/synthetic", "timestamp":"2025-01-01T00:00:00.000Z"}),
        pi_row(
            USER,
            None,
            1,
            json!({"role":"user", "content":"Synthetic question."}),
        ),
        pi_row(
            ASSISTANT,
            Some(USER),
            2,
            json!({"role":"assistant", "stopReason":"toolUse", "content":[
                {"type":"text", "text":"Ask both probes."},
                {"type":"toolCall", "id":"a", "name":"probe", "arguments":{"probe":"a"}},
                {"type":"toolCall", "id":"b", "name":"probe", "arguments":{"probe":"b"}}
            ]}),
        ),
        pi_row(
            RESULT_B,
            Some(ASSISTANT),
            3,
            json!({"role":"toolResult", "toolCallId":"b", "toolName":"probe", "isError":false, "content":[
                {"type":"text", "text":"Result for b."}, {"type":"image", "data":PNG, "mimeType":"image/png"}
            ]}),
        ),
        pi_row(
            RESULT_A,
            Some(RESULT_B),
            4,
            json!({"role":"toolResult", "toolCallId":"a", "toolName":"probe", "isError":false, "content":[
                {"type":"text", "text":"Result for a."}
            ]}),
        ),
        pi_row(
            FOLLOWUP,
            Some(RESULT_A),
            5,
            json!({"role":"assistant", "stopReason":"stop", "content":[{"type":"text", "text":"Archived answer."}]}),
        ),
    ];
    let export = rows
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    let source = Source::of("pi-split-results", export.into_bytes(), None);
    let mut params = source.params("imp-pi-split-results");
    params.source.harness = ImportHarness::Pi;
    params.source.session = "split-results".into();
    params.tag_floor = Some(501);
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let (commands, served) = serve(create(backend).await.unwrap());
    let reply = imported(ask(&commands, source.import(params)).await);
    drop(commands);
    served.await.unwrap();
    every_ordinal_once(&reply);
    assert_eq!(reply.imported_messages, 5);
    backend
}

fn pi_row(id: &str, parent: Option<&str>, second: u8, message: Value) -> Value {
    json!({"type":"message", "id":id, "parentId":parent,
        "timestamp":format!("2025-01-01T00:00:{second:02}.000Z"), "message":message})
}

async fn page(session: &Session<&MemoryBackend>, detail: Detail, select: Select) -> ReadPage {
    crate::store_entries::entries_page(session, &ReadRequest::new(select, detail))
        .await
        .unwrap()
}

const ASSISTANT_PAGE: Select = Select::After {
    after_ordinal: Some(1),
    limit: Some(1),
};

async fn assert_cold_pair(backend: &'static MemoryBackend) -> Entry {
    let full = page(&load(backend).await.unwrap(), Detail::Full, ASSISTANT_PAGE).await;
    assert_eq!(full.next_after, Some(2));
    let [turn] = full.entries.as_slice() else {
        panic!("expected one assistant: {full:?}")
    };
    assert_eq!((turn.ordinal, turn.mid.as_str()), (2, ASSISTANT));
    let parts: Value = serde_json::to_value(&turn.parts).unwrap();
    for (index, call, output) in [(1, "a", "Result for a."), (2, "b", "Result for b.")] {
        assert_eq!(parts[index]["id"], index.to_string());
        assert_eq!(parts[index]["call_id"], call);
        assert_eq!(parts[index]["status"], "completed", "call {call}: {parts}");
        assert_eq!(parts[index]["output"], output);
        assert_eq!(parts[index]["tag"], 503 + index);
    }
    assert_eq!(
        parts[2]["attachments"],
        json!([
            {"id":"1", "kind":"file", "mime":"image/png", "transport":"reference", "size":70, "width":1, "height":1}
        ])
    );
    let compact = page(
        &load(backend).await.unwrap(),
        Detail::Compact,
        ASSISTANT_PAGE,
    )
    .await;
    assert_eq!(
        compact.entries,
        vec![broca_core::compaction_v2::entries::compact(turn)]
    );
    let by_tag = page(
        &load(backend).await.unwrap(),
        Detail::Full,
        Select::Tags { tags: vec![504] },
    )
    .await;
    assert_eq!(by_tag.entries, full.entries);
    let by_mid = page(
        &load(backend).await.unwrap(),
        Detail::Full,
        Select::Mids {
            mids: vec![ASSISTANT.into()],
        },
    )
    .await;
    assert_eq!(by_mid.entries, full.entries);
    turn.clone()
}

#[tokio::test]
async fn imported_split_tool_results_read_cold_with_original_rows() {
    let backend = import_split_results().await;
    let session = load(backend).await.unwrap();
    let raw = session.entries(1, 5).await.unwrap();
    assert_eq!(
        raw.iter()
            .map(|row| row.state.facts.as_ref().unwrap().mid.as_str())
            .collect::<Vec<_>>(),
        IDS
    );
    for (row, id) in raw[2..4].iter().zip(["b", "a"]) {
        assert!(
            matches!(row.message.content.as_slice(), [ContentBlock::ToolResult(result)] if result.tool_call_id.0 == id)
        );
    }
    drop(session);

    let turn = assert_cold_pair(backend).await;
    let previous = crate::store_entries::project(&raw[1]).unwrap();
    assert_ne!(turn.digest, previous.digest);
    assert_eq!(turn.parts[0], previous.parts[0]);
    assert_eq!(turn.parts[2], previous.parts[2]);
    assert_ne!(turn.parts[1].digest, previous.parts[1].digest);

    let session = load(backend).await.unwrap();
    assert_eq!(session.entries(1, 5).await.unwrap(), raw);
    let whole = page(
        &session,
        Detail::Full,
        Select::After {
            after_ordinal: None,
            limit: None,
        },
    )
    .await;
    assert_eq!(
        whole
            .entries
            .iter()
            .map(|row| row.mid.as_str())
            .collect::<Vec<_>>(),
        IDS
    );
    assert_eq!(whole.entries[1], turn);
    assert!(whole.entries[2..4].iter().all(|row| row.parts.is_empty()));
}

#[tokio::test]
async fn imported_split_tool_results_cross_window_seam_and_sealed_blocks() {
    use broca_session_store::session::Carry;

    let backend = import_split_results().await;
    let mut session = load(backend).await.unwrap();
    let raw = session.entries(1, 5).await.unwrap();
    // Keep result a in the open window but seal the assistant and result b.
    let first = session
        .seal_at_entry(4, &Carry::default(), 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.conversation.window_start(), 4);
    drop(session);
    let at_seam = assert_cold_pair(backend).await;

    let mut session = load(backend).await.unwrap();
    // Seal result a by itself, in a different segment (and block) from the assistant.
    let second = session
        .seal_at_entry(5, &Carry::default(), 2)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first.change, second.change);
    assert_eq!(second.transcript_records, 2);
    assert_eq!(session.conversation.window_start(), 5);
    drop(session);
    assert_eq!(assert_cold_pair(backend).await, at_seam);
    assert_eq!(
        load(backend).await.unwrap().entries(1, 5).await.unwrap(),
        raw
    );
}

#[tokio::test]
async fn imported_grouped_tool_results_are_unchanged() {
    let tool = |id: &str| {
        json!({"type":"tool", "id":id, "name":"probe",
        "state":{"status":"completed", "input":{}, "content":[{"type":"text", "text":id}]}})
    };
    let export = json!({"info":{"id":"ses_head"}, "messages":[
        {"id":"prompt", "type":"user", "time":{"created":1}, "text":"Use both tools."},
        {"id":"turn", "type":"assistant", "time":{"created":2, "completed":3},
            "content":[tool("a"), tool("b")]},
        {"id":"reply", "type":"assistant", "time":{"created":4},
            "content":[{"type":"text", "text":"Done."}]}
    ]});
    let source = Source::of(
        "grouped-results",
        serde_json::to_vec(&export).unwrap(),
        None,
    );
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let (commands, served) = serve(create(backend).await.unwrap());
    imported(
        ask(
            &commands,
            source.import(source.params("imp-grouped-results")),
        )
        .await,
    );
    drop(commands);
    served.await.unwrap();

    let session = load(backend).await.unwrap();
    let raw = session.entries(2, 1).await.unwrap();
    assert_eq!(raw[0].next.as_ref().unwrap().content.len(), 2);
    let before = crate::store_entries::project(&raw[0]).unwrap();
    let parts = serde_json::to_value(&before.parts).unwrap();
    assert_eq!(parts[0]["output"], "a");
    assert_eq!(parts[1]["output"], "b");
    assert_eq!(
        page(&session, Detail::Full, ASSISTANT_PAGE).await.entries,
        vec![before]
    );
}

#[tokio::test]
async fn imported_split_tool_results_stop_at_a_nonmatching_row() {
    use broca_session_store::fold::conversation::WindowMessage;

    let backend = import_split_results().await;
    let mut session = load(backend).await.unwrap();
    let before = crate::store_entries::project(&session.entries(2, 1).await.unwrap()[0]).unwrap();
    let later = session.conversation.messages[3].clone();
    let mixed = {
        let mut row = later.held().unwrap().as_ref().clone();
        let mut other = row.content[0].clone();
        let ContentBlock::ToolResult(result) = &mut other else {
            panic!("expected a result row");
        };
        result.tool_call_id.0 = "foreign".into();
        row.content.push(other);
        WindowMessage::new(Arc::new(row))
    };
    // Admission would reject these shapes. Alter only this in-memory read to check that a
    // foreign or non-tool row stops the join, even with a matching id on the next row.
    let non_tool = session.conversation.messages[4].clone();
    session.conversation.messages[4] = later;
    for boundary in [mixed, non_tool] {
        session.conversation.messages[3] = boundary;
        let read = page(&session, Detail::Full, ASSISTANT_PAGE).await;
        assert_eq!(read.entries, vec![before.clone()]);
    }
}
