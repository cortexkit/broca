use super::{call, frame_values, result, stored_message, Rig, Step};
use broca_protocol::display::block_kind;
use broca_session_store::record::Record;
use cortexkit_role_llm_runner_conformance::block_order::{check_announcement_order, check_storage};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const TEXT: &str = "Answer text.";
const THOUGHT: &str = "Consider the task.";

fn chat(deltas: &[Value], calls: bool) -> Step {
    let mut body = String::new();
    use std::fmt::Write;
    for delta in deltas {
        writeln!(
            body,
            "data: {}\n",
            json!({"id":"chat-reply","choices":[{"delta":delta}]})
        )
        .unwrap();
    }
    let reason = if calls { "tool_calls" } else { "stop" };
    writeln!(
        body,
        "data: {}\n",
        json!({"id":"chat-reply","choices":[{"delta":{},"finish_reason":reason}]})
    )
    .unwrap();
    body.push_str("data: [DONE]\n\n");
    Step::Chat(body)
}

fn text() -> Value {
    json!({"content":TEXT})
}

fn reasoning() -> Value {
    json!({"reasoning_content":THOUGHT})
}

fn tool(id: &str) -> Value {
    json!({"tool_calls":[{"index":0,"id":id,"function":{"name":"work","arguments":"{}"}}]})
}

fn freeze_chat(rig: &Rig, marked: bool) {
    let mut frozen =
        serde_json::to_value(broca_provider::families::openai_chat_frozen_config("fake")).unwrap();
    if marked {
        frozen["arrival_order"] = json!(true);
    }
    *rig.script.chat_frozen.lock().unwrap() = Some(frozen);
}

fn stored_kinds(records: &[Record]) -> Vec<Vec<&'static str>> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::Assistant(row) => Some(row.message.content.iter().map(block_kind).collect()),
            _ => None,
        })
        .collect()
}

async fn live_case(
    name: &str,
    deltas: &[Value],
    expected: &[&str],
    resets: usize,
    marked: bool,
) -> Vec<(String, Vec<u8>)> {
    let mut rig = Rig::start(name).await;
    freeze_chat(&rig, marked);
    rig.script
        .push(&[chat(deltas, true), chat(&[text()], false)]);
    rig.script.hold_model(true);
    let _ = result(&rig.send("chat-order", "Please do the work.", None).await);
    rig.wait_entered().await;
    let frames = rig.subscribe_live_chat(20).await;
    let records = rig.wait_for_finished(1).await;
    rig.wait_idle().await;

    assert_eq!(
        stored_kinds(&records),
        [expected.to_vec(), vec!["text"]],
        "{name}"
    );
    let values = frame_values(&frames);
    let assistant = stored_message(&mut rig, 2).await;
    let actual_resets = values
        .iter()
        .filter(|v| v["kind"] == "display" && v["event"]["type"] == "display_reset")
        .count();
    assert_eq!(actual_resets, 1 + resets, "{name}: {values:#?}");
    if marked {
        check_announcement_order(&values, 0).unwrap();
        check_storage(&values, &assistant).unwrap();
        let orders: Vec<_> = assistant
            .entry
            .part_orders
            .iter()
            .map(|fact| fact.order)
            .collect();
        assert_eq!(
            orders,
            (0..expected.len() as u32).collect::<Vec<_>>(),
            "{name}"
        );
        assert!(
            values.iter().any(|v| v["event"]["type"] == "tool_started"
                && v["event"]["order"] == expected.len() - 1),
            "{name}: {values:#?}"
        );
    } else {
        assert!(assistant.entry.part_orders.is_empty());
        assert!(values.iter().all(|v| v["event"]["type"] != "block_started"));
    }

    let read = call(
        &mut rig,
        "session.read",
        json!({"include_display_facts":true}),
    )
    .await;
    let history = call(&mut rig, "session.history", json!({"form":"display"})).await;
    let subscribe: Vec<u8> = frames
        .into_iter()
        .flat_map(|mut frame| {
            frame.body.push(b'\n');
            frame.body
        })
        .collect();
    rig.finish().await;
    vec![
        (format!("{name}.session-read.json"), read.body),
        (format!("{name}.session-history.json"), history.body),
        (format!("{name}.subscribe.jsonl"), subscribe),
    ]
}

#[tokio::test]
async fn marked_chat_orders_live_blocks_and_serves_their_stored_positions() {
    let mut samples = live_case(
        "text-first",
        &[text(), reasoning(), tool("call-1")],
        &["text", "reasoning", "tool_call"],
        0,
        true,
    )
    .await;
    samples.extend(
        live_case(
            "reasoning-first",
            &[reasoning(), text(), tool("call-1")],
            &["reasoning", "text", "tool_call"],
            0,
            true,
        )
        .await,
    );
    samples.extend(live_case("call-only", &[tool("call-1")], &["tool_call"], 0, true).await);
    samples.extend(
        live_case(
            "call-before-text",
            &[tool("call-1"), text()],
            &["text", "tool_call"],
            1,
            true,
        )
        .await,
    );
    live_case(
        "call-before-text-and-reasoning",
        &[tool("call-1"), text(), reasoning()],
        &["text", "reasoning", "tool_call"],
        2,
        true,
    )
    .await;
    if let Some(dir) = std::env::var_os("BROCA_CHAT_ARRIVAL_SAMPLE_DIR") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        samples.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut sums = String::new();
        for (name, bytes) in samples {
            use std::fmt::Write;
            writeln!(sums, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
            std::fs::write(dir.join(name), bytes).unwrap();
        }
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    }
}

#[tokio::test]
async fn unmarked_chat_keeps_legacy_order_without_part_orders() {
    live_case(
        "unmarked",
        &[text(), reasoning(), tool("call-1")],
        &["reasoning", "text", "tool_call"],
        1,
        false,
    )
    .await;
}

#[tokio::test]
async fn chat_arrival_order_survives_restart_and_the_next_step_boundary() {
    for marked in [false, true] {
        let mut rig = Rig::start("chat-order-restart").await;
        freeze_chat(&rig, marked);
        rig.script
            .push(&[chat(&[text(), reasoning(), tool("before-restart")], true)]);
        rig.script.hold_tool(true);
        let _ = result(
            &rig.send_with(
                "restart",
                "Please do the work.",
                None,
                json!({"on_restart":"resume"}),
            )
            .await,
        );
        rig.wait_entered().await;
        let rig = rig.restart_at_tool_boundary().await;
        rig.script.push(&[
            chat(&[text(), reasoning(), tool("after-restart")], true),
            chat(&[reasoning(), text()], false),
        ]);
        rig.registry().enable_restart_resumes();
        let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
        assert_eq!((sweep.recovered, sweep.failed.len()), (1, 0), "{sweep:?}");
        let records = rig.wait_for_finished(2).await;
        let first = if marked {
            vec!["text", "reasoning", "tool_call"]
        } else {
            vec!["reasoning", "text", "tool_call"]
        };
        assert_eq!(
            stored_kinds(&records),
            [first.clone(), first, vec!["reasoning", "text"]]
        );
        rig.finish().await;
    }
}

#[tokio::test]
async fn chat_arrival_order_fences_only_marked_admissions() {
    use broca_records::floor::{read_floor, CHAT_ARRIVAL_ORDER_FEATURE, FEATURE_FLOOR_FILENAME};

    for marked in [false, true] {
        let mut rig = Rig::start("chat-arrival-order-floor").await;
        freeze_chat(&rig, marked);
        let floor = rig.dir.join(FEATURE_FLOOR_FILENAME);
        assert!(!read_floor(&floor)
            .unwrap()
            .contains(CHAT_ARRIVAL_ORDER_FEATURE));
        rig.script.push(&[chat(&[text(), reasoning()], false)]);
        rig.script.hold_model(true);
        let _ = result(&rig.send("floor", "Please do the work.", None).await);
        rig.wait_entered().await;
        assert_eq!(
            read_floor(&floor)
                .unwrap()
                .contains(CHAT_ARRIVAL_ORDER_FEATURE),
            marked
        );
        let view = rig
            .registry()
            .store_runtime()
            .unwrap()
            .current_view(&rig.session)
            .await
            .unwrap()
            .expect("the run start is durable before the model is called");
        assert_eq!(
            view.head()
                .features
                .iter()
                .any(|name| name == CHAT_ARRIVAL_ORDER_FEATURE),
            marked
        );
        assert!(view
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .any(|(_, record)| matches!(record, Record::RunStart(_))));
        rig.script.hold_model(false);
        rig.wait_for_finished(1).await;
        rig.finish().await;
    }
}
