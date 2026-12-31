use super::*;
use broca_protocol::{BindIdentity, ModelHandle, RunId, SubmissionId, Usage};
use broca_session_store::fold::operations::{AppliedView, CacheSend, Estimate, ViewSlot};
use serde_json::json;

mod routed_grant;

const FILL: u64 = 100_000;
const CREDENTIAL: &str = "vault-row";

fn request() -> RunRequest {
    RunRequest::from_submission(
        serde_json::from_value(json!({
            "model": {"provider_module_id": "stub", "model_id": "m"},
            "input": [{"role": "user", "content": [{"type": "text", "text": "next"}]}],
            "tools": [{"name": "read", "description": "Reads a file. ".repeat(400),
                "input_schema": {"type": "object"}}],
        }))
        .unwrap(),
        RunId("next".into()),
        BindIdentity::new("/project", "example", "session"),
        SubmissionId("sub-next".into()),
    )
}

fn accepted() -> RunConfig {
    serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "tools": [], "tool_choice": broca_protocol::request::ToolChoice::default(),
        "generation": broca_protocol::request::GenerationConfig::default(),
        "response_format": broca_protocol::request::ResponseFormat::default(),
        "context_epoch": 0, "renderer_version": 1,
        "auth_selection": {"credential_id": CREDENTIAL},
    }))
    .unwrap()
}

/// A chat whose last request filled `FILL` tokens and went out a second ago, with a cache that
/// lasts five minutes.
fn answered() -> Operations {
    Operations {
        estimate: Some(Estimate {
            step_model: Some(ModelHandle::new("stub", "m")),
            step_usage: Some(Usage {
                input_tokens: Some(FILL),
                output_tokens: Some(50),
                ..Default::default()
            }),
            stepped: true,
            ..Default::default()
        }),
        last_send_run: Some("last".into()),
        last_cache_send: Some(CacheSend {
            sent_at_ms: broca_core::Clock::default().now_ms() - 1_000,
            run_id: "last".into(),
            requested_ttl_ms: Some(300_000),
        }),
        ..Default::default()
    }
}

fn estimate(operations: &Operations, control: &RunControl) -> FirstStepEstimate {
    History {
        conversation: &Conversation::new(false),
        operations,
        control,
        last_accepted: Some(&accepted()),
    }
    .estimate(&request(), None)
}

fn view(version: u64) -> ViewSlot {
    ViewSlot {
        version,
        checksum: format!("view-{version}"),
    }
}

#[test]
fn first_step_pricing_measures_the_last_request_only_while_the_next_one_continues_it() {
    let control = RunControl::default();
    let measured = |operations: &Operations| estimate(operations, &control).input_tokens >= FILL;
    assert!(measured(&answered()));

    let mut same_view = answered();
    same_view.view_accepted = Some(view(2));
    same_view.view_applied = Some(AppliedView {
        step_id: 1,
        view: view(2),
    });
    assert!(measured(&same_view));

    // The next request renders with the newer view, so the last one's size says nothing.
    let mut newer_view = same_view;
    newer_view.view_accepted = Some(view(3));
    let mut other_model = answered();
    other_model.estimate.as_mut().unwrap().step_model = Some(ModelHandle::new("stub", "other"));
    // The request's own parts are counted instead.
    let unmeasured = estimate(&Operations::default(), &control).input_tokens;
    for operations in [newer_view, other_model] {
        let estimate = estimate(&operations, &control);
        assert_eq!(estimate.input_tokens, unmeasured);
        assert!(estimate.cached.is_none());
    }
}

#[test]
fn first_step_pricing_counts_on_the_cache_only_while_it_can_still_hold_the_last_request() {
    let cached = |operations: &Operations, control: &RunControl| {
        let estimate = estimate(operations, control);
        assert!(estimate.input_tokens >= FILL);
        estimate.cached
    };
    let control = RunControl::default();
    assert_eq!(
        cached(&answered(), &control),
        Some((CREDENTIAL.to_owned(), FILL))
    );

    let mut expired = answered();
    expired.last_cache_send.as_mut().unwrap().sent_at_ms -= 300_000;
    assert_eq!(cached(&expired, &control), None);

    let mut unknown_lifetime = answered();
    unknown_lifetime
        .last_cache_send
        .as_mut()
        .unwrap()
        .requested_ttl_ms = None;
    assert_eq!(cached(&unknown_lifetime, &control), None);

    let mut later_send_unknown = answered();
    later_send_unknown.last_send_run = Some("later".into());
    assert_eq!(cached(&later_send_unknown, &control), None);

    // The next request is rendered anew, so the cached one no longer begins it.
    let rebuilds = RunControl {
        rebuild_point: true,
        ..Default::default()
    };
    assert_eq!(cached(&answered(), &rebuilds), None);
}

#[test]
fn first_step_pricing_leaves_out_tools_that_are_not_sent() {
    let new_chat = Operations::default();
    let with = estimate(&new_chat, &RunControl::default()).input_tokens;
    let without = estimate(
        &new_chat,
        &RunControl {
            send_disabled_tools: true,
            ..Default::default()
        },
    )
    .input_tokens;
    let tool = json_bytes(&request().tools) / 4;
    assert!(tool > 1_000);
    assert!(with >= without + tool - 1, "{with} with, {without} without");
}
