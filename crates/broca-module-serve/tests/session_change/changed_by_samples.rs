//! What an app reads about a message that modules changed: recorded for the readers of
//! `changed_by`, and checked against the code on every run.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use broca_core::hooks::{HookAnswer, HookCall, Subject};
use broca_core::{HookPlane, HookUnavailable};
use broca_fetch_plan::admit::{Admitted, DescribeAnswer, FetchError, Fetcher};
use broca_fetch_plan::{Plan, PlanAdmitter, Refusal};
use broca_protocol::{BindIdentity, ContentBlock, SessionScope};
use cortexkit_role_step_transform_provider::subscription::DeclareRequest;
use cortexkit_role_tool_provider::catalog::{composition_digest, CatalogRequest};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{result, FrameType, Principal, Rig, Step};

/// The two modules of the samples, in the plan's order, and what each replaces.
const MODULES: [(&str, &str, &str); 2] = [
    ("hide-phones", "555-0100", "[phone]"),
    ("translate", "good morning", "guten Morgen"),
];

/// The messages: the app's id, what the person wrote, what is stored, and who changed it.
const MESSAGES: [(&str, &str, &str, &[&str]); 3] = [
    (
        "app-one",
        "Please call 555-0100.",
        "Please call [phone].",
        &["hide-phones"],
    ),
    (
        "app-two",
        "Say good morning to 555-0100.",
        "Say guten Morgen to [phone].",
        &["hide-phones", "translate"],
    ),
    ("app-none", "Thank you.", "Thank you.", &[]),
];

fn subscriptions() -> Value {
    json!([{"hook": "pre_user", "ops": ["replace"], "on_unavailable": "refuse", "budget_ms": 1_000}])
}

fn plan() -> Value {
    let items: Vec<_> = MODULES
        .iter()
        .map(|(module, _, _)| {
            json!({"provider": module, "preset": "default", "params": {},
                "subscriptions": subscriptions()})
        })
        .collect();
    let providers: Vec<_> = MODULES
        .iter()
        .map(|(module, _, _)| json!({"provider": module, "tools": []}))
        .collect();
    let grants: Vec<_> = MODULES
        .iter()
        .map(|(module, _, _)| json!({"module": module, "hook": "pre_user"}))
        .collect();
    let composition = json!({"providers": providers, "step_transform_items": items});
    json!({
        "tool_items": [], "system_text_items": [], "step_transform_items": items,
        "user_grants": grants,
        "composition_digest": composition_digest(&composition).unwrap(),
        "composition": composition,
    })
}

struct Modules;

#[async_trait]
impl PlanAdmitter for Modules {
    async fn admit(
        &self,
        plan: &Plan,
        bind: &BindIdentity,
        _: Option<&SessionScope>,
    ) -> Result<Admitted, Refusal> {
        broca_fetch_plan::admit::admit(plan, self, bind, Duration::from_secs(2)).await
    }
}

#[async_trait]
impl Fetcher for Modules {
    async fn catalog(&self, _: &str, _: &CatalogRequest) -> Result<Value, FetchError> {
        unreachable!("the plan has no tools")
    }

    async fn declare(&self, _: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
        Ok(json!({"subscriptions": subscriptions()}))
    }

    async fn describe_compaction(&self, _: &str) -> Result<DescribeAnswer, FetchError> {
        unreachable!("the plan has no compaction item")
    }
}

#[async_trait]
impl HookPlane for Modules {
    async fn hook(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        let (_, find, put) = MODULES.iter().find(|module| module.0 == provider).unwrap();
        let Subject::PreUser { blocks, .. } = &call.subject else {
            return Err(HookUnavailable);
        };
        let ops: Vec<_> = blocks
            .iter()
            .enumerate()
            .filter(|(_, text)| text.contains(find))
            .map(|(at, text)| {
                json!({"op": "replace", "block": at, "value": text.replace(find, put)})
            })
            .collect();
        Ok(match ops.is_empty() {
            true => HookAnswer::Pass,
            false => HookAnswer::Ops {
                ops: serde_json::from_value(json!(ops)).unwrap(),
            },
        })
    }
}

type Samples = BTreeMap<String, Vec<u8>>;

async fn events_until_a_run_ends(rig: &mut Rig, corr: u64, frames: &mut Vec<u8>) {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            let frame = rig.reply_to(corr).await;
            assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
            frames.extend_from_slice(&frame.body);
            frames.push(b'\n');
            let data: Value = serde_json::from_slice(&frame.body).unwrap();
            if data["event"]["type"] == "run_finished" {
                break;
            }
        }
    })
    .await
    .expect("the run ends");
}

fn folder() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/samples/broca-changed-by-v1")
}

/// Checks what the samples say, whether they were just made or are the recorded files.
fn check(samples: &Samples) {
    let body = |name: &str| -> Value { serde_json::from_slice(&samples[name]).unwrap() };
    let changed_by = |modules: &[&str]| match modules {
        [] => Value::Null,
        modules => json!(modules),
    };
    // A display row stands in its entry's `row`.
    let users = |name: &str| -> Vec<Value> {
        let reply = body(name);
        let entries = reply["result"]["messages"].as_array().unwrap().iter();
        let rows = entries.map(|entry| entry.get("row").unwrap_or(entry));
        rows.filter(|row| row["role"] == "user").cloned().collect()
    };
    let read = users("session.read.reply.json");
    let raw = users("session.history.raw.reply.json");
    let display = users("session.history.display.reply.json");
    let events: Vec<Value> = std::str::from_utf8(&samples["session.subscribe.frames.jsonl"])
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["event"].clone())
        .collect();
    for rows in [&read, &raw, &display] {
        assert_eq!(rows.len(), MESSAGES.len());
    }
    for (at, (app_id, _, stored, modules)) in MESSAGES.iter().enumerate() {
        assert_eq!(read[at]["client_message_id"], *app_id);
        assert_eq!(read[at]["message"]["content"][0]["text"], *stored);
        assert_eq!(display[at]["client_message_id"], *app_id);
        for rows in [&read, &raw, &display] {
            assert_eq!(rows[at]["changed_by"], changed_by(modules), "{}", rows[at]);
        }
        for kind in ["message_started", "message_finished"] {
            let event = events
                .iter()
                .find(|event| event["type"] == kind && event["mid"] == read[at]["mid"]);
            let event = event.unwrap_or_else(|| panic!("no {kind} of {app_id}"));
            assert_eq!(event["changed_by"], changed_by(modules), "{event}");
        }
    }
    let head = body("session.head.reply.json");
    assert_eq!(head["result"]["last_run_state"]["state"], "completed");
    // The words that were taken out are nowhere in what the module serves.
    for (name, bytes) in samples {
        if !name.ends_with(".request.json") && name.starts_with("session.") {
            let text = String::from_utf8_lossy(bytes);
            assert!(!text.contains("555-0100"), "{name}");
        }
    }
}

#[tokio::test]
async fn changed_by_samples() {
    let mut rig = Rig::start("changed-by-samples").await;
    let _diagnostics = rig.failure_diagnostics();
    rig.registry().set_plan_admitter(Arc::new(Modules));
    rig.set_hook_plane(Arc::new(Modules));
    for channel in [7, 8] {
        let owner = Principal::Reserved {
            module_id: "owner".into(),
        };
        rig.bind_as(channel, Some(owner)).await;
    }
    let mut samples = Samples::new();
    let mut keep = |name: &str, request: &Value, reply: Option<Vec<u8>>| {
        let request = serde_json::to_vec(request).unwrap();
        samples.insert(format!("{name}.request.json"), request);
        if let Some(reply) = reply {
            samples.insert(format!("{name}.reply.json"), reply);
        }
    };
    let subscription = json!({"method": "session.subscribe", "params": {"from": "live"}});
    let corr = rig.request_open(8, subscription.clone()).await;
    let mut frames = Vec::new();
    for (at, (app_id, words, _, _)) in MESSAGES.iter().enumerate() {
        rig.script.push(&[Step::Stream(vec![ContentBlock::Text {
            text: "Noted.".into(),
        }])]);
        let mut send = json!({"method": "session.send", "params": {
            "send_id": format!("send-{app_id}"), "client_message_id": app_id, "prompt": words,
            "model": {"provider": "fake", "model": "fake"},
        }});
        if at == 0 {
            send["params"]["plan"] = plan();
        }
        let sent = rig.request(7, send.clone()).await;
        assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
        keep(&format!("session.send.{app_id}"), &send, None);
        events_until_a_run_ends(&mut rig, corr, &mut frames).await;
        rig.wait_idle().await;
    }
    for (name, request) in [
        (
            "session.read",
            json!({"method": "session.read",
                "params": {"from_ordinal": 1, "include_display_facts": true}}),
        ),
        (
            "session.history.raw",
            json!({"method": "session.history", "params": {"form": "raw", "from_ordinal": 1}}),
        ),
        (
            "session.history.display",
            json!({"method": "session.history", "params": {"form": "display", "from_ordinal": 1}}),
        ),
        (
            "session.head",
            json!({"method": "session.head", "params": {}}),
        ),
    ] {
        let reply = rig.request(7, request.clone()).await;
        assert_eq!(reply.header.ty, FrameType::Response, "{reply:?}");
        let _ = result(&reply);
        keep(name, &request, Some(reply.body));
    }
    keep("session.subscribe", &subscription, None);
    samples.insert("session.subscribe.frames.jsonl".into(), frames);
    rig.finish().await;
    check(&samples);

    let folder = folder();
    if std::env::var_os("BROCA_RECORD_CHANGED_BY").is_some() {
        samples.insert(
            "README.md".into(),
            std::fs::read(folder.join("README.md")).unwrap(),
        );
        let mut sums = String::new();
        for (name, body) in &samples {
            sums += &format!("{:x}  {name}\n", Sha256::digest(body));
            // The README is written by hand.
            if name != "README.md" {
                std::fs::write(folder.join(name), body).unwrap();
            }
        }
        std::fs::write(folder.join("SHA256SUMS"), sums).unwrap();
        return;
    }
    let mut recorded = Samples::new();
    for line in std::fs::read_to_string(folder.join("SHA256SUMS"))
        .unwrap()
        .lines()
    {
        let (sum, name) = line.split_once("  ").unwrap();
        let body = std::fs::read(folder.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&body)), sum, "{name}");
        recorded.insert(name.to_owned(), body);
    }
    samples.insert("README.md".into(), Vec::new());
    assert!(recorded.keys().eq(samples.keys()));
    check(&recorded);
}
