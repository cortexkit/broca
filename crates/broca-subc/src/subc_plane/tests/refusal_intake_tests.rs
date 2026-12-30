use super::*;
use broca_core::{provider::StubProvider, AllowAll, RunControl, RunRequest};
use broca_protocol::content::{AssistantMessage, ContentBlock};
use broca_protocol::{FinishReason, MessageId, NormalizedEvent, ProviderControl, Usage};
use broca_records::record::PlanManifest;
use broca_session_loop::{run, MemoryParts, Seams, Writer};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::{CallOutcome, Record, ToolOutcome},
    session::Session,
};
use serde_json::json;

pub(in crate::subc_plane) async fn run_one(
    plane: &SubcToolPlane,
    plan: PlanManifest,
    call: ToolCall,
) -> (ToolResult, ToolOutcome) {
    let bind = BindIdentity::new("/project", "runner", "session");
    let submission = serde_json::from_value(json!({
        "model":{"provider_module_id":"stub","model_id":"stub"},
        "input":[{"role":"user","content":[{"type":"text","text":"read it"}]}],
        "tools": plan.tools,
    }))
    .unwrap();
    let mut req = RunRequest::from_submission(
        submission,
        broca_protocol::RunId("run".into()),
        bind.clone(),
        broca_protocol::SubmissionId("s1".into()),
    );
    req.submission_id = None;
    req.policy_allowed.insert(call.tool_name.clone());
    let control = RunControl {
        manifest: Some(Arc::new(plan)),
        ..RunControl::default()
    };
    let step = |id: &str, content, finish_reason| {
        vec![
            NormalizedEvent::Control(ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: MessageId(id.into()),
                    content,
                },
            }),
            NormalizedEvent::Control(ProviderControl::Finished {
                finish_reason,
                usage: Usage::default(),
                retries_used: 0,
            }),
        ]
    };
    let id = call.tool_call_id.clone();
    let provider = StubProvider::new(vec![
        step(
            "call",
            vec![ContentBlock::ToolCall(call)],
            FinishReason::ToolCalls,
        ),
        step(
            "done",
            vec![ContentBlock::Text {
                text: "done".into(),
            }],
            FinishReason::Stop,
        ),
    ]);
    let backend = MemoryBackend::default();
    let mut session = Session::create(
        &backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "runner".into(),
            session: "session".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    let admission = broca_session_loop::admit::admission(
        &mut req,
        &control,
        &provider,
        session.operations(),
        Some(1),
    )
    .unwrap();
    let seams = Seams {
        ordered: None,
        steer_yields: None,
        provider: &provider,
        tools: plane,
        bind,
        out: None,
        cancel: CancellationToken::new(),
        stop: CancellationToken::new(),
        held: None,
        approval: &AllowAll,
        hook_plane: None,
        now_ms: &|| 1,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        accepting_drain: None,
        model_call_ready: None,
        shutdown_seal: None,
        pause_for_auth_at_start: None,
        account_continue: None,
    };
    let mut parts = MemoryParts::default();
    let finished = Box::pin(run(&mut session, &mut parts, admission, &seams))
        .await
        .unwrap();
    assert_eq!(finished.reason, broca_protocol::RunFinishReason::Completed);
    let requests = provider.calls();
    assert_eq!(requests.len(), 2);
    let result = requests[1]
        .prompt
        .iter()
        .flat_map(|message| &message.content)
        .find_map(|block| match block {
            ContentBlock::ToolResult(result) if result.tool_call_id == id => Some(result),
            _ => None,
        })
        .expect("tool result in the next model request");
    let records = session.records_from(1).await.unwrap();
    let stored = records.iter().find_map(|(_, record)| match record {
        Record::ToolReply(reply) if reply.result.tool_call_id == id => Some(&reply.result),
        _ => None,
    });
    assert_eq!(stored, Some(result));
    let outcome = records.into_iter().find_map(|(_, record)| match record {
        Record::ToolOutcome(outcome) if outcome.tool_call_id == id => Some(outcome),
        _ => None,
    });
    (result.clone(), outcome.expect("stored tool outcome"))
}

fn scripted_reply(reply: Result<serde_json::Value, ConnError>) -> Arc<ScriptedToolPlaneConnection> {
    // The plan already names the provider. An empty daemon catalog keeps the optional live
    // catalog lookup from taking the scripted reply for the tool call.
    ScriptedToolPlaneConnection::new(vec![Vec::new(); 4], vec![reply])
}

fn refusal(body: serde_json::Value) -> Result<serde_json::Value, ConnError> {
    Err(ConnError::Rejected(crate::connection::decode_error_body(
        &serde_json::to_vec(&body).unwrap(),
    )))
}

#[tokio::test]
async fn local_refusal_keeps_control_detail_and_successful_json_stays_intact() {
    let pins = json!({
        "tool": "read",
        "expected": format!("tp2:read:{}:2", "a".repeat(64)),
        "current": format!("tp2:read:{}:3", "b".repeat(64)),
    });
    let mut with_causes = pins.clone();
    with_causes["causes"] = json!(["app only"]);
    for detail in [pins, with_causes.clone()] {
        let conn = scripted_reply(refusal(json!({
            "code":"tool_major_changed", "message":"Read changed major", "detail":detail,
        })));
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let (result, outcome) = run_one(
            &plane,
            call_keepalive::frozen_manifest(false, None),
            call("read"),
        )
        .await;
        assert_eq!(
            result.output.model_text(),
            "tool/route rejected: tool_major_changed — Read changed major"
        );
        assert!(result.is_error);
        assert_eq!(outcome.outcome, CallOutcome::Completed);
        assert_eq!(outcome.reason.as_deref(), Some("tool_major_changed"));
        assert_eq!(
            outcome.detail.unwrap().parse(),
            json!({"provider":"aft", "refusal":detail})
        );
        assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);
    }

    let visible_json = json!({"detail":with_causes}).to_string();
    let conn = scripted_reply(successful_tool_reply(&visible_json));
    let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
    let (result, outcome) = run_one(
        &plane,
        call_keepalive::frozen_manifest(false, None),
        call("read"),
    )
    .await;
    assert_eq!(result.output.model_text(), visible_json);
    assert!(!result.is_error);
    assert_eq!(outcome.outcome, CallOutcome::Completed);
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn role_not_declared_projects_only_the_model_result() {
    let role = cortexkit_role_tool_provider::errors::tool_role_not_declared(None);
    let plain = serde_json::to_value(&role).unwrap();
    let mut with_causes = plain.clone();
    with_causes["detail"]["causes"] = json!(["app only"]);
    for body in [plain, with_causes] {
        let decoded = crate::connection::decode_error_body(&serde_json::to_vec(&body).unwrap());
        let open = map_tool_open_refusal(
            RouteEnsureError::Connection(ConnError::Rejected(decoded.clone())),
            "aft",
        );
        assert!(
            matches!(open, ToolPlaneError::Permanent { detail: Some(detail), .. } if detail == body["detail"])
        );

        let conn = scripted_reply(Err(ConnError::Rejected(decoded)));
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let (result, _) = run_one(
            &plane,
            call_keepalive::frozen_manifest(false, None),
            call("read"),
        )
        .await;
        assert!(result.is_error);
        assert_eq!(
            result.output.model_text(),
            json!({
                "class":"permanent", "code":"tool_role_not_declared", "detail":role.detail,
            })
            .to_string()
        );
        assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn route_open_outage_projects_live_text_and_stored_no_dispatch_reason() {
    let no_restart = json!({"expected_back":false,"reason":"disabled"});
    let mut with_causes = no_restart.clone();
    with_causes["causes"] = json!(["app only"]);
    let message = "module 'aft' is unavailable";
    for (detail, expected) in [
        (None, message.to_owned()),
        (Some(json!({"causes":["app only"]})), message.to_owned()),
        (Some(no_restart.clone()), no_restart.to_string()),
        (Some(with_causes), no_restart.to_string()),
    ] {
        let code = "target_unavailable";
        let body = subc_protocol::ErrorBody {
            code: code.into(),
            message: message.into(),
            detail,
        };
        let conn = ScriptedToolPlaneConnection::new(
            vec![vec![catalog_entry("aft", &["read"])]; 4],
            vec![],
        );
        conn.script_route_open_sequence("aft", vec![RouteOpenScript::rejected_body(&body)]);
        conn.install_real_gate_with_jitter("aft", |_| Duration::from_secs(1));
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let (result, outcome) = run_one(
            &plane,
            call_keepalive::frozen_manifest(false, None),
            call("read"),
        )
        .await;
        assert!(result.is_error);
        assert_eq!(
            result.output.model_text(),
            ToolOutput::module_unavailable("aft", code, &expected).model_text()
        );
        assert_eq!(outcome.outcome, CallOutcome::NotDispatched);
        assert_eq!(
            outcome.detail.unwrap().parse(),
            json!({
                "kind":"unavailable", "detail":broca_protocol::TOOL_PLANE_UNAVAILABLE_MESSAGE,
                "module":"aft", "code":code, "refusal_detail":expected,
            })
        );
        assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn standalone_tool_discovery_keeps_route_refusal_detail() {
    let detail = json!({"expected_back":false,"causes":["app only"]});
    let body = subc_protocol::ErrorBody {
        code: "target_unavailable".into(),
        message: "module 'aft' is unavailable".into(),
        detail: Some(detail.clone()),
    };
    let conn = ScriptedToolPlaneConnection::new(vec![Vec::new(); 4], vec![]);
    conn.script_route_open_sequence("aft", vec![RouteOpenScript::rejected_body(&body)]);
    conn.install_real_gate_with_jitter("aft", |_| Duration::from_secs(1));
    let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
    let bind = BindIdentity::new("/project", "runner", "session");
    let error = plane
        .ensure_route(&bind, None, "aft", &ToolOpenGuard::default())
        .await
        .unwrap_err();
    let ToolPlaneError::ModuleUnavailable { detail: actual, .. } = error else {
        panic!("expected a module outage, got {error:?}");
    };
    assert_eq!(actual, detail.to_string());
    assert_eq!(conn.route_open_calls.load(Ordering::SeqCst), 1);
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 0);
}
