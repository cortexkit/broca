//! Raw Model Runner replies for opening a chat around either turn's first assistant entry.
//!
//! Recording is opt-in because it starts the real daemon and supervised runner. The ordinary
//! sample check only reads the committed capture.

use super::*;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

const SESSION: &str = "around-message-sample";
const FIRST_PROMPT: &str = "Prepare the synthetic sample inventory.";
const SECOND_PROMPT: &str = "Give the second synthetic reply.";
const FIRST_STEP_TEXT: &str = "I will check the sample inventory.";
const FIRST_FINAL_TEXT: &str = "The sample inventory has two entries.";
const SECOND_REPLY_TEXT: &str = "The second reply is ready.";
const CALL_ID: &str = "around-message-inventory";

const FILES: &[&str] = &[
    "README.md",
    "role.describe.reply.json",
    "role.describe.request.json",
    "session.head.reply.json",
    "session.head.request.json",
    "session.history.turn-1.reply.json",
    "session.history.turn-1.request.json",
    "session.history.turn-2.reply.json",
    "session.history.turn-2.request.json",
    "session.history.unknown-mid.reply.json",
    "session.history.unknown-mid.request.json",
    "session.read.reply.json",
    "session.read.request.json",
];

type Samples = BTreeMap<String, Vec<u8>>;

fn sample_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples/around-message-v1")
}

fn load(name: &str) -> Value {
    serde_json::from_slice(&fs::read(sample_dir().join(name)).unwrap()).unwrap()
}

fn checksums() -> String {
    FILES
        .iter()
        .map(|name| {
            format!(
                "{:x}  {name}\n",
                Sha256::digest(fs::read(sample_dir().join(name)).unwrap())
            )
        })
        .collect()
}

fn turn_mids(read: &Value) -> [String; 2] {
    let assistant: Vec<_> = read["result"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["message"]["role"] == "assistant")
        .collect();
    assert_eq!(assistant.len(), 3, "{read}");
    assert_eq!(
        assistant[0]["run"]["run_id"], assistant[1]["run"]["run_id"],
        "the call and final text belong to turn one"
    );
    assert_ne!(
        assistant[0]["run"]["run_id"], assistant[2]["run"]["run_id"],
        "the last assistant entry belongs to turn two"
    );
    [
        assistant[0]["mid"].as_str().unwrap().to_owned(),
        assistant[2]["mid"].as_str().unwrap().to_owned(),
    ]
}

/// Use the capture's own mid vocabulary and an ordinal this two-turn chat cannot contain.
fn unknown_mid(known_mid: &str) -> String {
    if let Some((prefix, _)) = known_mid.rsplit_once('.') {
        format!("{prefix}.{}", u64::MAX)
    } else if known_mid.starts_with('m') {
        format!("m{}", u64::MAX)
    } else {
        panic!("unrecognized recorded mid shape: {known_mid}")
    }
}

fn history_request(mid: &str) -> Value {
    json!({"method":"session.history", "params":{"from_mid":mid, "limit":1}})
}

fn assert_history_starts_at(reply: &Value, read: &Value, mid: &str) {
    let messages = reply["result"]["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1, "{reply}");
    assert_eq!(messages[0]["mid"], mid, "{reply}");
    let read_entry = read["result"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap();
    assert_eq!(messages[0]["ordinal"], read_entry["ordinal"]);
}

fn check_samples() {
    assert_eq!(
        fs::read_to_string(sample_dir().join("SHA256SUMS")).unwrap(),
        checksums()
    );
    for name in FILES.iter().filter(|name| name.ends_with(".json")) {
        load(name);
    }

    let read = load("session.read.reply.json");
    let mids = turn_mids(&read);
    for (turn, mid) in [("turn-1", &mids[0]), ("turn-2", &mids[1])] {
        assert_eq!(
            load(&format!("session.history.{turn}.request.json")),
            history_request(mid)
        );
        assert_history_starts_at(
            &load(&format!("session.history.{turn}.reply.json")),
            &read,
            mid,
        );
    }

    let absent = unknown_mid(&mids[0]);
    assert_eq!(
        load("session.history.unknown-mid.request.json"),
        history_request(&absent)
    );
    assert_eq!(
        load("session.history.unknown-mid.reply.json")["code"],
        "unknown_mid"
    );
}

#[test]
fn around_message_samples_decode_and_seek_to_the_requested_mids() {
    check_samples();
}

async fn capture(
    route: &BrocaRoute,
    label: &str,
    method: &'static str,
    params: Value,
    samples: &mut Samples,
) -> Vec<u8> {
    let request = json!({"method":method, "params":params});
    let request = serde_json::to_vec(&request).unwrap();
    let reply = route
        .connection
        .route_request_terminal_with_deadline(
            &route.route,
            request.clone(),
            send_reply::deadline(method),
        )
        .await
        .unwrap();
    // A refusal's bytes are the sample too; do not decode and re-encode either terminal kind.
    let reply = match reply {
        Ok(reply) | Err(reply) => reply,
    };
    samples.insert(format!("{label}.request.json"), request);
    samples.insert(format!("{label}.reply.json"), reply.clone());
    reply
}

async fn send_turn(
    subject: &BrocaSubject,
    route: &BrocaRoute,
    first: bool,
    prompt: &str,
    send_id: &str,
) -> Value {
    let mut fields = subject.send_fields(SESSION, first);
    fields.insert("prompt".into(), json!(prompt));
    fields.insert("send_id".into(), json!(send_id));
    match route
        .request("session.send", Value::Object(fields))
        .await
        .unwrap()
    {
        Reply::Response(sent) => {
            assert!(sent["run_id"].is_string(), "{sent}");
            sent
        }
        other => panic!("around-message send was refused: {other:?}"),
    }
}

async fn await_completion(route: &BrocaRoute, run_id: &Value) {
    broca_test_support::wait_until("around-message turn completed", || async {
        match route
            .request("run.status", json!({"run_id":run_id}))
            .await
            .unwrap()
        {
            Reply::Response(status) if status["state"] == "completed" => Ok(()),
            Reply::Response(status)
                if matches!(
                    status["state"].as_str(),
                    Some("active" | "paused" | "pending")
                ) =>
            {
                Err(format!("the run is not terminal: {status}"))
            }
            other => panic!("around-message run did not complete: {other:?}"),
        }
    })
    .await;
}

fn assert_chat(read: &Value) {
    let entries = read["result"]["messages"].as_array().unwrap();
    let conversation: Vec<_> = entries
        .iter()
        .filter(|entry| entry["message"]["role"] != "system")
        .collect();
    let roles: Vec<_> = conversation
        .iter()
        .map(|entry| entry["message"]["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        roles,
        [
            "user",
            "assistant",
            "tool",
            "assistant",
            "user",
            "assistant"
        ],
        "{read}"
    );
    assert_eq!(
        conversation[0]["message"]["content"][0]["text"],
        FIRST_PROMPT
    );
    assert_eq!(
        conversation[4]["message"]["content"][0]["text"],
        SECOND_PROMPT
    );
    let first = &conversation[1]["message"]["content"];
    assert_eq!(first[0]["text"], FIRST_STEP_TEXT);
    assert!(first
        .as_array()
        .unwrap()
        .iter()
        .any(|part| { part["type"] == "tool_call" && part["tool_call_id"] == CALL_ID }));
    assert!(conversation[2]["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .any(|part| { part["type"] == "tool_result" && part["tool_call_id"] == CALL_ID }));
    assert_eq!(
        conversation[3]["message"]["content"][0]["text"],
        FIRST_FINAL_TEXT
    );
    assert_eq!(
        conversation[5]["message"]["content"][0]["text"],
        SECOND_REPLY_TEXT
    );
}

fn write_samples(mut samples: Samples) {
    let dir = sample_dir();
    samples.insert("README.md".into(), fs::read(dir.join("README.md")).unwrap());
    let mut sums = String::new();
    for (name, body) in samples {
        use std::fmt::Write;
        writeln!(sums, "{:x}  {name}", Sha256::digest(&body)).unwrap();
        if name != "README.md" {
            fs::write(dir.join(name), body).unwrap();
        }
    }
    fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn record_around_message_samples() {
    if std::env::var_os("BROCA_RECORD_AROUND_MESSAGE").is_none() {
        return;
    }
    let daemon = sibling_bin("ck-subc", "SUBC_CORE_BIN");
    let stand_in = sibling_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN");
    assert!(daemon.exists(), "real daemon missing: {}", daemon.display());
    assert!(
        stand_in.exists(),
        "real caller stand-in missing: {}",
        stand_in.display()
    );

    let scratch = broca_test_support::scratch_root()
        .join(format!("around-message-samples-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    fs::create_dir_all(&scratch).unwrap();
    let mut subject = BrocaSubject::new(&scratch).await;
    // Record the shipping declaration, without the conformance-only tool-routes capability.
    subject.test_tool_routes = false;
    let call = ScriptedToolCall {
        tool_call_id: CALL_ID.into(),
        tool: SCRIPTED_TOOL.into(),
        arguments: json!({"sample":"around-message-v1"}),
        result: json!({"entries":["synthetic-alpha","synthetic-beta"]}),
        hold: false,
    };
    subject
        .install_script(
            SESSION,
            Script {
                turns: vec![
                    ScriptedTurn::new(vec![
                        ScriptedPart::Text(FIRST_STEP_TEXT.into()),
                        ScriptedPart::ToolCall(call),
                    ]),
                    ScriptedTurn::new(vec![ScriptedPart::Text(FIRST_FINAL_TEXT.into())]),
                    ScriptedTurn::new(vec![ScriptedPart::Text(SECOND_REPLY_TEXT.into())]),
                ],
            },
        )
        .await
        .unwrap();
    let root = scratch.join("root");
    fs::create_dir_all(&root).unwrap();
    let live = subject.start(&root).await.unwrap();
    let route = subject
        .session_route(&live, SESSION, &subject.owner_stamp())
        .await
        .unwrap();

    let first = send_turn(&subject, &route, true, FIRST_PROMPT, "around-message-first").await;
    await_completion(&route, &first["run_id"]).await;
    let second = send_turn(
        &subject,
        &route,
        false,
        SECOND_PROMPT,
        "around-message-second",
    )
    .await;
    await_completion(&route, &second["run_id"]).await;

    let mut samples = Samples::new();
    let describe = capture(
        &route,
        "role.describe",
        "role.describe",
        json!({}),
        &mut samples,
    )
    .await;
    assert!(serde_json::from_slice::<Value>(&describe).unwrap()["result"].is_object());
    let head = capture(
        &route,
        "session.head",
        "session.head",
        json!({}),
        &mut samples,
    )
    .await;
    assert!(serde_json::from_slice::<Value>(&head).unwrap()["result"].is_object());
    let read = capture(
        &route,
        "session.read",
        "session.read",
        json!({
            "from_ordinal":1,
            "include_display_facts":true,
            "include_rich_ui":true
        }),
        &mut samples,
    )
    .await;
    let read: Value = serde_json::from_slice(&read).unwrap();
    assert_chat(&read);
    let mids = turn_mids(&read);

    // Keep every reply in memory until all seek and refusal checks pass. A bad seek must not
    // replace a previously validated capture on disk.
    for (turn, mid) in [("turn-1", &mids[0]), ("turn-2", &mids[1])] {
        let request = history_request(mid);
        let reply = capture(
            &route,
            &format!("session.history.{turn}"),
            "session.history",
            request["params"].clone(),
            &mut samples,
        )
        .await;
        assert_history_starts_at(&serde_json::from_slice(&reply).unwrap(), &read, mid);
    }
    let absent = unknown_mid(&mids[0]);
    assert!(read["result"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|entry| entry["mid"] != absent));
    let unknown = capture(
        &route,
        "session.history.unknown-mid",
        "session.history",
        json!({"from_mid":absent, "limit":1}),
        &mut samples,
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(&unknown).unwrap()["code"],
        "unknown_mid"
    );

    write_samples(samples);
    check_samples();
    eprintln!(
        "around-message mids: turn-1={} turn-2={} unknown={absent}",
        mids[0], mids[1]
    );
    drop(route);
    drop(live);
    broca_test_support::remove_rig_dir(&scratch);
}
