use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use broca_protocol::{ContentBlock, ToolCall, ToolCallId};
use broca_session_store::record::Record;
use broca_subc::SubcToolPlane;
use cortexkit_role_tool_provider::catalog::schema_digest;
use serde_json::{json, Value};
use subc_protocol::{Frame, FrameType};

use super::local_provider::{local_provider, MODULE, RUNNING};
use super::{capture, result, Rig, Step};

#[path = "schema_change_hook.rs"]
mod hook;

const REFUSAL: &str = "the pinned tool schema is no longer served";
const SCHEMA: &str = "tool_schema_changed";
const EMITTED: usize = 4;

fn detail(tool: &str, expected: &str, current: &str) -> Value {
    json!({"tool":tool,"expected":expected,"current":current})
}

fn read_call(id: &str) -> Step {
    Step::Stream(vec![ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: "read".into(),
        input: json!({}).into(),
        thought_signature: None,
        provider_state: None,
    })])
}

async fn collect_through(rig: &mut Rig, corr: u64, event: &str) -> Vec<(Frame, Value)> {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut frames = Vec::new();
        loop {
            let frame = rig.reply_to(corr).await;
            assert_eq!(frame.header.ty, FrameType::StreamData);
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            let done = body["event"]["type"] == event;
            frames.push((frame, body));
            if done {
                return frames;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the subscription did not reach {event}"))
}

#[tokio::test]
async fn each_local_schema_refusal_emits_tool_changed_live_and_on_replay() {
    check_schema_refusals(None).await;
}

#[tokio::test]
async fn versioned_calls_accept_bare_digests_and_full_major_pins() {
    check_schema_refusals(Some("2.4.1")).await;
}

async fn check_schema_refusals(version: Option<&str>) {
    // Keep the version's major distinct from the semantics number.
    let (tag, family, number, prefix) = match version {
        None => ("local-schema-refusal", "tp1", 1, "schema-change"),
        Some(_) => ("versioned-schema-refusal", "tp2", 2, "schema-change-tp2"),
    };
    let mut rig = Rig::start(tag).await;
    let schema = json!({"type":"object"});
    let expected = schema_digest(&schema).unwrap();
    let current =
        schema_digest(&json!({"type":"object","properties":{"path":{"type":"string"}}})).unwrap();
    let pin = format!("{family}:read:{expected}:{number}");
    let full_current = format!("{family}:read:{current}:{number}");
    let mut catalog = json!({"generation":"1", "catalog_digest":"local-synthetic-catalog", "tools":[{
        "name":"read", "description":"Read", "input_schema":schema,
        "schema_digest":expected, "semantics":1, "capabilities":[]
    }]});
    if let Some(version) = version {
        catalog["tools"][0]["version"] = json!(version);
    }
    let digest_detail = detail("read", &expected, &current);
    let mut full_detail = detail("read", &pin, &full_current);
    full_detail["provider"] = json!("not-the-dispatched-provider");
    let cases = [
        ("schema-digest-a", SCHEMA, digest_detail.clone()),
        ("schema-digest-b", SCHEMA, digest_detail.clone()),
        ("schema-full-pin", SCHEMA, full_detail),
        (
            "schema-equal-digests",
            SCHEMA,
            detail("read", &expected, &expected),
        ),
        ("wrong-tool", SCHEMA, detail("other", &expected, &current)),
        (
            "wrong-digest",
            SCHEMA,
            detail("read", &"a".repeat(64), &current),
        ),
        (
            "wrong-full-pin",
            SCHEMA,
            detail(
                "read",
                &format!("{family}:read:{expected}:3"),
                &full_current,
            ),
        ),
        (
            "wrong-current-tool",
            SCHEMA,
            detail("read", &pin, &format!("{family}:other:{current}:{number}")),
        ),
        (
            "malformed-current",
            SCHEMA,
            detail("read", &expected, &current.to_uppercase()),
        ),
        (
            "missing-current",
            SCHEMA,
            json!({"tool":"read","expected":expected}),
        ),
        (
            "unstructured-detail",
            SCHEMA,
            json!(digest_detail.to_string()),
        ),
        (
            "semantics-changed",
            "tool_semantics_changed",
            digest_detail.clone(),
        ),
        ("unrelated-error", "executor_error", digest_detail),
    ];
    let calls = Arc::new(AtomicUsize::new(0));
    let catalogs = Arc::new(AtomicUsize::new(0));
    let (conn, daemon) = local_provider(&rig.dir.join("schema-connection.json"), || RUNNING, {
        let (calls, catalogs, cases, pin) =
            (calls.clone(), catalogs.clone(), cases.clone(), pin.clone());
        move |request| {
            if request["name"] == "tool.catalog" {
                catalogs.fetch_add(1, Ordering::Relaxed);
                return (FrameType::Response, catalog.clone());
            }
            assert_eq!(request["name"], "read");
            assert_eq!(request["schema_pin"], pin);
            let at = calls.fetch_add(1, Ordering::Relaxed);
            let (_, code, detail) = cases.get(at).expect("unexpected extra tool dispatch");
            (
                FrameType::Error,
                json!({"code":code, "message":REFUSAL, "detail":detail}),
            )
        }
    })
    .await;
    let plane = Arc::new(SubcToolPlane::new(conn, MODULE).with_direct_tool_preset("sample"));
    let tools = plane
        .tools_from_catalog_for_bind(&rig.session, broca_test_support::EVENT_HANG_GUARD)
        .await
        .unwrap();
    *rig.script.tool_plane.lock().unwrap() = Some(plane);
    for (id, _, _) in &cases {
        rig.script.push(&[read_call(id)]);
    }
    rig.script.push(&[Step::Text("done")]);

    rig.bind(8).await;
    let live_corr = rig.subscribe_open(8, json!({"from":"live"})).await;
    collect_through(&mut rig, live_corr, "display_reset").await;
    let sent = rig
        .send_with(
            "schema-change-sample",
            "Synthetic schema refusal",
            None,
            json!({"tools":tools}),
        )
        .await;
    result(&sent);
    let live = collect_through(&mut rig, live_corr, "run_finished").await;
    let run_start = live
        .iter()
        .find(|(_, body)| body["event"]["type"] == "run_started")
        .unwrap();
    let from = &run_start.1["cursor"];
    assert!(from.is_object());
    rig.bind(9).await;
    let replay_corr = rig.subscribe_open(9, json!({"from":from})).await;
    let replay = collect_through(&mut rig, replay_corr, "run_finished").await;

    assert_eq!(calls.load(Ordering::Relaxed), cases.len());
    assert_eq!(
        catalogs.load(Ordering::Relaxed),
        1,
        "do not refetch the catalog"
    );
    let records = rig.records().await;
    let replies: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) => Some(&reply.result),
            _ => None,
        })
        .collect();
    assert_eq!(replies.len(), cases.len());
    for (reply, (id, code, _)) in replies.into_iter().zip(&cases) {
        assert_eq!(reply.tool_call_id.0, *id);
        assert!(reply.is_error);
        assert_eq!(
            reply.output.model_text(),
            format!("tool/route rejected: {code} — {REFUSAL}")
        );
    }

    let mut live_cursors = Vec::new();
    for (lane, stream) in [("live", live), ("replay", replay)] {
        let changed: Vec<_> = stream
            .iter()
            .filter(|(_, body)| body["event"]["type"] == "tool_changed")
            .collect();
        assert_eq!(
            changed.len(),
            EMITTED,
            "{lane}: one event per verified refusal"
        );
        let finished: Vec<_> = stream
            .iter()
            .filter_map(|(_, body)| {
                (body["event"]["type"] == "tool_finished").then_some(&body["event"])
            })
            .collect();
        assert_eq!(
            finished.len(),
            cases.len(),
            "one terminal call event per dispatch"
        );
        let mut keys = BTreeSet::new();
        for (event, (id, _, _)) in finished.iter().zip(&cases) {
            assert_eq!(event["tool_call_id"], *id);
            assert_eq!(event["schema_pin"], pin);
            assert!(keys.insert(event["call_key"].as_str().expect("recorded call key")));
        }
        for (at, (frame, body)) in changed.into_iter().enumerate() {
            let (id, _, detail) = &cases[at];
            assert_eq!(body["unit"]["type"], "message_boundary");
            assert_eq!(body["unit"]["mid"], finished[at]["mid"]);
            assert_eq!(
                body["event"],
                json!({"type":"tool_changed", "provider":MODULE,
                "tool":detail["tool"], "expected":detail["expected"], "current":detail["current"]})
            );
            if lane == "live" {
                assert!(body["cursor"].is_object());
                assert!(!live_cursors.contains(&body["cursor"]));
                live_cursors.push(body["cursor"].clone());
            } else {
                assert_eq!(body["cursor"], live_cursors[at]);
            }
            capture(&format!("{prefix}.{lane}.{id}.frame.json"), &frame.body);
        }
    }
    for (id, _, detail) in &cases[..EMITTED] {
        let outcome = records
            .iter()
            .find_map(|record| match record {
                Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == *id => Some(outcome),
                _ => None,
            })
            .expect("the refusal has a stored outcome");
        assert_eq!(outcome.reason.as_deref(), Some(SCHEMA));
        assert_eq!(
            outcome.detail.as_ref().unwrap().parse(),
            json!({"provider":MODULE,"refusal":detail})
        );
    }
    rig.finish().await;
    daemon.abort();
    if let Err(error) = daemon.await {
        assert!(
            error.is_cancelled(),
            "local provider stand-in failed: {error}"
        );
    }
}
