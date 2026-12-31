use super::removal_replay::{assert_direct_calls, assert_removal, READ_MOVED, READ_PLAIN};
use super::revision14::{body, route, signed};
use super::*;
use broca_protocol::session_change::ToolRemoval;
use broca_records::record::PlanManifest;
use broca_session_store::record::{RefreshApplied, SessionRefresh};

const OLD_SYSTEM: &str = "Review the original.";
const NEW_SYSTEM: &str = "Review the replacement.";

fn manifest(system: &str, tools: Vec<Tool>) -> Arc<PlanManifest> {
    let mut plan = (*planned_manifest(&tools)).clone();
    plan.system_text = system.into();
    plan.system_digest = system.into();
    Arc::new(plan)
}

#[tokio::test]
async fn mid_run_apply_renders_and_dispatches_from_the_sealed_plan_at_its_step() {
    let (model, wire) = route("claude-opus-5-5", 4);
    ROUTE
        .scope(
            (model, wire.clone()),
            Box::pin(async {
                for layout in LAYOUTS {
                    LAYOUT
                        .scope(layout, Box::pin(mid_run_apply(&wire, false)))
                        .await;
                }
            }),
        )
        .await;
}

#[tokio::test]
async fn mid_run_recorded_removal_overrides_legacy_plain_after_restart() {
    let (model, wire) = route("claude-opus-5-5", 4);
    ROUTE
        .scope((model, wire.clone()), Box::pin(mid_run_apply(&wire, true)))
        .await;
}

async fn mid_run_apply(wire: &FrozenRenderConfig, recorded_removal: bool) -> Source {
    let mut scenario = reader_scenario(vec![
        signed("first", true),
        attempted(
            answer(
                "second",
                vec![
                    ContentBlock::Reasoning {
                        text: "Reasoning under the replacement plan".into(),
                        signature: Some("signature-second".into()),
                    },
                    call("c2", "search", json!({})),
                ],
                FinishReason::ToolCalls,
            ),
            vec![attempt(1, 200, "complete")],
        ),
        signed("third", true),
        signed("done", false),
    ]);
    scenario
        .tools
        .push(tool("search", ExecutionMode::Sequential));
    scenario.manifest = Some(manifest(OLD_SYSTEM, scenario.tools.clone()));
    scenario.input.insert(
        0,
        Message::new(
            Role::System,
            vec![ContentBlock::Text {
                text: OLD_SYSTEM.into(),
            }],
        ),
    );
    let original = new_source(&scenario, None, scenario.steps.clone()).await;
    let at = original
        .records
        .iter()
        .position(|record| matches!(record, Record::StepStart(step) if step.step_id == 2))
        .unwrap();
    let mut cut = original.cut(at);
    let mut parts = MemoryParts { parts: cut.parts };
    let mut applied_tools = vec![tool("search", ExecutionMode::Sequential)];
    if recorded_removal {
        applied_tools.push(tool("codemode", ExecutionMode::Sequential));
    }
    let applied = manifest(NEW_SYSTEM, applied_tools.clone());
    let mut setup = Vec::new();
    let rest = broca_session_loop::run::manifest_parts(&applied, &mut parts, &mut setup).unwrap();
    cut.parts = parts.parts.clone();
    let mut session = Session::load(
        cut.snapshot
            .as_ref()
            .expect("the batch before step 2 was durable"),
        SessionAddr("0123456789abcdef".into()),
        &SessionTriple {
            project_root: "/project".into(),
            harness: "differential".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    let acceptance = Record::SessionRefresh(SessionRefresh {
        generation: 2,
        policy: "notes_until_rebuild".into(),
        run_in_progress: true,
        applies_from_next_run: false,
        setup,
        manifest: rest,
        selection: None,
        refetch: Vec::new(),
        system_note: Some("Review the replacement instead.".into()),
        accepted_at_ms: Some(1),
        model_timing: None,
    });
    session
        .append(std::slice::from_ref(&acceptance), true)
        .await
        .unwrap();
    let batch = [
        original.records[at].clone(),
        Record::RefreshApplied(RefreshApplied {
            generation: 2,
            applied_by: "fold".into(),
            manifest_digest: "generation-2".into(),
            composition_digest: None,
            absent_items: Vec::new(),
            reason: None,
            at_step: Some(2),
            removals: if recorded_removal {
                vec![ToolRemoval {
                    name: "read".into(),
                    provider: Some("provider".into()),
                    preset: None,
                    moved: true,
                }]
            } else {
                Vec::new()
            },
        }),
    ];
    session.append(&batch, true).await.unwrap();
    cut.records.push(acceptance);
    cut.records.extend(batch);

    let plan = session.operations.plan.as_ref().unwrap();
    assert_eq!(plan.applied_generation, 2);
    assert!(plan.pending.is_none() && plan.pending_note.is_none() && plan.notes.is_empty());
    let through = session.conversation.placed;
    assert_eq!(session.conversation.newest().unwrap().role, Role::Tool);
    let run_id = session.operations.run.as_ref().unwrap().run_id.clone();
    session.seal(None, harness_now()).await.unwrap();
    assert!(session
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .all(|(_, record)| !matches!(record, Record::RunStart(_) | Record::RefreshApplied(_))));

    let all = session.records_from(1).await.unwrap();
    let rebuilt = broca_session_loop::recorded_request::rebuild(
        &session,
        &all,
        &parts,
        &bind(),
        &run_id,
        Some(1),
        broca_session_loop::recorded_request::Through::Request,
    )
    .await
    .unwrap();
    assert_eq!(
        body(wire, &rebuilt.opts),
        body(wire, &original.outcome.requests[0])
    );

    let plane = Spy::new(StubToolPlane::new().with_canned_text("search", "found"));
    let resumed = Box::pin(new_source_with_plane(
        &scenario,
        Some(cut),
        scenario.steps[1..].to_vec(),
        &plane,
    ))
    .await;
    let sent = &resumed.outcome.requests[0];
    let mut expected = original.outcome.requests[1].clone();
    expected.tools = Arc::new(applied_tools);
    expected.prompt[0] = Message::new(
        Role::System,
        vec![ContentBlock::Text {
            text: NEW_SYSTEM.into(),
        }],
    );
    Arc::make_mut(&mut expected.render_episodes).signed_floor = Some(through);
    assert_eq!(
        body(wire, sent),
        body(wire, &expected),
        "resumed step 2 renders the applied plan"
    );
    assert_eq!(sent.render_episodes.signed_floor, Some(through));
    assert!(!body(wire, sent).contains("signature-first"));
    assert_removal(
        &resumed,
        "third",
        if recorded_removal {
            READ_MOVED
        } else {
            READ_PLAIN
        },
    );
    assert_direct_calls(&resumed, &plane, &["c2"]);
    resumed
}

#[tokio::test]
async fn mid_run_apply_is_the_signing_baseline_for_the_next_run() {
    let (model, wire) = route("claude-opus-5-5", 4);
    ROUTE
        .scope(
            (model, wire.clone()),
            Box::pin(async {
                let prior = mid_run_apply(&wire, false).await;
                let search = tool("search", ExecutionMode::Sequential);
                let read = tool("read", ExecutionMode::Sequential);
                for (tools, system, retains_reasoning) in [
                    (vec![search.clone()], NEW_SYSTEM, true),
                    (vec![read, search], OLD_SYSTEM, false),
                ] {
                    let mut scenario = reader_scenario(vec![signed("next", false)]);
                    scenario.tools = tools.clone();
                    scenario.manifest = Some(manifest(system, tools));
                    let next = FRESH_RUN
                        .scope(
                            "next",
                            Box::pin(new_source(
                                &scenario,
                                Some(prior.cut(prior.records.len())),
                                scenario.steps.clone(),
                            )),
                        )
                        .await;
                    let sent = body(&wire, &next.outcome.requests[0]);
                    assert_eq!(
                        sent.contains("signature-second"),
                        retains_reasoning,
                        "{sent}"
                    );
                    assert!(!sent.contains("signature-first"), "{sent}");
                }
            }),
        )
        .await;
}

#[tokio::test]
async fn rebuild_the_request_shape_from_five_thousand_durable_messages() {
    use broca_provider::cache_evidence::request_shape;
    use broca_provider::families::{openai_chat_frozen_config, OpenAiChat};
    use broca_provider::wire::WireFamily;

    let frozen = openai_chat_frozen_config("k3.1-pro");
    let model = ModelHandle::new("moonshot", "k3.1-pro");
    ROUTE.scope((model, frozen.clone()), Box::pin(async {
        let mut scenario = reader_scenario(vec![attempted(
            signed("done", false), vec![attempt(1, 200, "complete")],
        )]);
        scenario.input = (0..5_000).map(|at| Message::new(Role::User, vec![ContentBlock::Text {
            text: format!("message {at}: {}", "a".repeat(256)).into(),
        }])).collect();
        let mut source = new_source(&scenario, None, scenario.steps.clone()).await;
        let live_body = OpenAiChat.render(&frozen, &source.outcome.requests[0]);
        let live_shape = request_shape::from_body(frozen.family_id, &live_body).unwrap();
        assert_eq!(live_shape.messages.len(), 5_000);

        // The scripted transport lacks a wire digest; use the bytes it would have sent.
        let mut run_id = String::new();
        for record in &mut source.records {
            if let Record::Attempt(attempt) = record {
                attempt.request_body_sha256 = broca_session_store::codec::Digest(broca_core::request_digest(&live_body));
                attempt.request_body_len = live_body.len() as u64;
                run_id.clone_from(&attempt.run_id);
            }
        }
        assert!(!run_id.is_empty());
        let backend = MemoryBackend::default();
        let triple = SessionTriple {
            project_root: "/project".into(), harness: "differential".into(), session: "s1".into(),
        };
        let address = SessionAddr("0123456789abcdef".into());
        let key = DeploymentKey::new(1, &[7; 32]);
        let mut session = Session::create(&backend, address.clone(), triple.clone(), &key, true).await.unwrap();
        session.append(&source.records, true).await.unwrap();
        drop(session);

        let started = std::time::Instant::now();
        let session = Session::load(&backend, address, &triple, &key).await.unwrap();
        let all = session.open_log_records().await.unwrap();
        let parts = MemoryParts { parts: source.parts };
        let replay = broca_session_loop::recorded_request::rebuild(
            &session, &all, &parts, &bind(), &run_id, Some(1), broca_session_loop::recorded_request::Through::Request,
        ).await.unwrap();
        let restored = request_shape::from_recorded(&replay).unwrap();
        eprintln!("5,000-message request shape: {} owned bytes; reopen, replay, render and hash {:?}", restored.owned_bytes(), started.elapsed());
        assert_eq!(restored, live_shape);
    })).await;
}
