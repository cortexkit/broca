use std::sync::Arc;

use async_trait::async_trait;
use broca_core::compaction_v2 as v2;
use broca_core::provider::StubProvider;
use broca_core::stub_plane::StubToolPlane;
use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason, ToolCall};
use broca_protocol::{
    BindIdentity, MessageId, NormalizedEvent, ProviderControl, RunId, SubmissionRequest,
    ToolCallId, Usage,
};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use serde_json::{json, Value};

use super::{CHECKED, PROJECTED};
use crate::compaction::prompt::TAKEN;
use crate::compaction::RENDERED;
use crate::parts::MemoryParts;
use crate::run::Seams;
use crate::writer::Writer;

fn bind() -> BindIdentity {
    BindIdentity::new("/project", "window", "s1")
}

/// A compaction provider that answers Setup ready, takes every notice and never hands over a
/// view.
struct Quiet;

#[async_trait]
impl broca_core::CompactionPlane for Quiet {
    async fn setup(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("a session on the current compaction contract never calls the first protocol")
    }

    async fn call_v2(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        _: Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        let answer = match method {
            "compaction.setup" => json!({"answer": "ready"}),
            "compaction.notice" => json!({"answer": "received"}),
            "compaction.ride" => json!({"answer": "nothing"}),
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&answer).unwrap())
    }
}

fn manifest() -> Arc<broca_records::record::PlanManifest> {
    Arc::new(broca_records::record::PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: broca_records::record::OpaqueJson::from_json_text(
            json!({"compaction_item": {"provider": "compactor", "preset": "head", "params": {}}})
                .to_string(),
        )
        .unwrap(),
        plan_identity: "plan-1".into(),
        composition_digest: "composition".into(),
        tools: Arc::new(vec![serde_json::from_value(json!({
            "name": "read",
            "description": "Reads a file.",
            "input_schema": {"type": "object", "properties": {"path": {"type": "string"}}},
        }))
        .unwrap()]),
        system_text: "You are a careful agent.".into(),
        system_digest: "system".into(),
        join_version: 1,
        role_versions: Default::default(),
        fetches: vec![],
        declarations: vec![],
    })
}

fn tool_step(call: &str) -> Vec<NormalizedEvent> {
    tool_step_on(call, &format!("src/{call}.rs"))
}

fn tool_step_on(call: &str, path: &str) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId(format!("m-{call}")),
                content: vec![ContentBlock::ToolCall(ToolCall {
                    thought_signature: None,
                    provider_state: None,
                    tool_call_id: ToolCallId(call.into()),
                    tool_name: "read".into(),
                    input: json!({"path": path}).into(),
                })],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(1_000),
                output_tokens: Some(20),
                ..Usage::default()
            },
            finish_reason: FinishReason::ToolCalls,
            retries_used: 0,
        }),
    ]
}

fn answer_step(id: &str) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId(id.into()),
                content: vec![ContentBlock::Text {
                    text: "Done.".into(),
                }],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(1_000),
                output_tokens: Some(10),
                ..Usage::default()
            },
            finish_reason: FinishReason::Stop,
            retries_used: 0,
        }),
    ]
}

/// A step whose model request fails for good.
fn failed_step() -> Vec<NormalizedEvent> {
    vec![NormalizedEvent::Control(ProviderControl::Error {
        error: serde_json::from_value(json!({
            "class": "permanent", "message": "refused", "status": 400,
        }))
        .unwrap(),
        retries_used: 0,
    })]
}

/// Runs `run_id` on `session` under a plan naming a compaction provider, the model answering
/// `steps` in turn, and answers the requests the model was sent.
async fn compacted_run(
    session: &mut Session<&MemoryBackend>,
    parts: &mut MemoryParts,
    run_id: &str,
    steps: Vec<Vec<NormalizedEvent>>,
) -> Vec<broca_protocol::request::CallOptions> {
    compacted_run_as(session, parts, run_id, steps, None).await
}

/// [`compacted_run`] with the frozen render config `render_config` in place of the stub's own.
async fn compacted_run_as(
    session: &mut Session<&MemoryBackend>,
    parts: &mut MemoryParts,
    run_id: &str,
    steps: Vec<Vec<NormalizedEvent>>,
    render_config: Option<&Value>,
) -> Vec<broca_protocol::request::CallOptions> {
    compacted_run_in(None, session, parts, run_id, steps, render_config).await
}

/// [`compacted_run_as`] under the compaction state `compaction`, which an open session keeps for
/// all its runs.
async fn compacted_run_in(
    compaction: Option<&Arc<v2::session::Session>>,
    session: &mut Session<&MemoryBackend>,
    parts: &mut MemoryParts,
    run_id: &str,
    steps: Vec<Vec<NormalizedEvent>>,
    render_config: Option<&Value>,
) -> Vec<broca_protocol::request::CallOptions> {
    let task =
        json!({"role": "user", "content": [{"type": "text", "text": format!("task {run_id}")}]});
    let starts = Starts {
        input: vec![task],
        contract: true,
        render_config,
        after_input: false,
    };
    run_in(compaction, session, parts, run_id, steps, starts).await
}

/// What a run starts with.
struct Starts<'a> {
    input: Vec<Value>,
    /// Whether the run is on the current compaction contract, under a plan naming a compaction
    /// provider. A session's first such run enrolls the session when it had runs before.
    contract: bool,
    /// The frozen render config in place of the stub's own.
    render_config: Option<&'a Value>,
    /// Whether the run counts repeated calls from its first answer after its input on.
    after_input: bool,
}

async fn run_in(
    compaction: Option<&Arc<v2::session::Session>>,
    session: &mut Session<&MemoryBackend>,
    parts: &mut MemoryParts,
    run_id: &str,
    steps: Vec<Vec<NormalizedEvent>>,
    starts: Starts<'_>,
) -> Vec<broca_protocol::request::CallOptions> {
    let provider = StubProvider::new(steps);
    let request: SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": starts.input,
        "stop_when": [{"type": "step_count", "n": 50}],
        "context_limit": 1_000_000,
    }))
    .unwrap();
    let mut request = broca_core::RunRequest::from_submission(
        request,
        RunId(run_id.into()),
        bind(),
        broca_protocol::SubmissionId(String::new()),
    );
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        manifest: starts.contract.then(manifest),
        admitted_context_limit: Some(1_000_000),
        new_log_compaction_plan_version: starts
            .contract
            .then_some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION),
        ..Default::default()
    };
    let now = || 1_000;
    let mut admission = crate::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&*session),
        Some(now()),
    )
    .unwrap();
    if let Some(config) = starts.render_config {
        admission.render_config = Arc::new(config.clone());
    }
    if starts.after_input {
        Arc::make_mut(&mut admission.render_config)
            .as_object_mut()
            .unwrap()
            .insert("repetition_after_input".into(), true.into());
    }
    let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
    let seams = Seams {
        ordered: None,
        steer_yields: None,
        provider: &provider,
        tools: &tools,
        bind: bind(),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &now,
        session_address: None,
        compaction_plane: Some(&Quiet),
        compaction_session: compaction.cloned(),
        compaction_changes: true,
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
    crate::run::run(session, parts, admission, &seams)
        .await
        .unwrap_or_else(|error| panic!("{run_id}: {error:?}"));
    provider.calls()
}

/// What a measured run's steps did, as the tests count it.
struct Counts {
    /// Window entries projected through the kept transcript.
    projected: usize,
    /// Kept entries the transcript's reads went back over.
    checked: usize,
    /// Window messages copied into a stored prompt.
    taken: usize,
    /// Entries the requests' renders rendered rather than reused.
    rendered: usize,
}

/// What a run of `tool_steps` tool steps and an answer does (see [`Counts`]) on a session
/// holding `history` answered runs.
async fn by_a_run(history: usize, tool_steps: usize) -> Counts {
    let backend = MemoryBackend::default();
    let mut session = Session::create(
        &backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "window".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    let mut parts = MemoryParts::default();
    for index in 0..history {
        compacted_run(
            &mut session,
            &mut parts,
            &format!("h{index}"),
            vec![answer_step(&format!("a{index}"))],
        )
        .await;
    }
    let mut steps: Vec<_> = (0..tool_steps)
        .map(|n| tool_step(&format!("c{n}")))
        .collect();
    steps.push(answer_step("last"));
    let projected = PROJECTED.with(std::cell::Cell::get);
    let checked = CHECKED.with(std::cell::Cell::get);
    let taken = TAKEN.with(std::cell::Cell::get);
    let rendered = RENDERED.with(std::cell::Cell::get);
    compacted_run(&mut session, &mut parts, "measured", steps).await;
    Counts {
        projected: PROJECTED.with(std::cell::Cell::get) - projected,
        checked: CHECKED.with(std::cell::Cell::get) - checked,
        taken: TAKEN.with(std::cell::Cell::get) - taken,
        rendered: RENDERED.with(std::cell::Cell::get) - rendered,
    }
}

/// A run's transcript reads project each window entry once, then only what each step adds: the
/// assistant message and its results, and the held assistant message while its calls run. A
/// step that projected the whole window at each of its four reads would cost the window's size
/// four times over.
#[tokio::test]
async fn a_step_projects_only_the_entries_it_added() {
    let short = by_a_run(6, 1).await.projected;
    let long = by_a_run(6, 9).await.projected;
    let per_step = (long - short) as f64 / 8.0;
    assert!(
        per_step <= 6.0,
        "each more step projected {per_step} entries ({short} for 2 steps, {long} for 10)"
    );
}

/// A read learns which kept entries changed from the conversation's record of changes, so what
/// a run's reads go back over doesn't grow with the window. Comparing every kept entry with the
/// window's at each read would go over the whole window four times a step.
#[tokio::test]
async fn a_read_goes_back_only_over_what_changed() {
    let small = by_a_run(6, 4).await.checked;
    let large = by_a_run(30, 4).await.checked;
    assert_eq!(
        large, small,
        "a run went back over {small} kept entries behind 6 runs, {large} behind 30"
    );
}

/// A compacted run keeps its stored prompt between steps, so each more step copies in only the
/// messages it added, however long the window: copying the window into every step's request
/// would cost the window's size per step.
#[tokio::test]
async fn a_step_takes_into_its_stored_prompt_only_the_messages_it_added() {
    let extra = |short: Counts, long: Counts| long.taken - short.taken;
    let small = extra(by_a_run(6, 1).await, by_a_run(6, 9).await);
    let large = extra(by_a_run(30, 1).await, by_a_run(30, 9).await);
    assert_eq!(
        large, small,
        "8 more steps copied {small} more messages behind 6 runs, {large} behind 30"
    );
}

/// A compacted run's requests render only the entries that changed since its last request,
/// and reuse what they rendered of the rest, so what each more step renders doesn't grow with
/// the window.
#[tokio::test]
async fn a_request_renders_only_the_entries_that_changed() {
    let extra = |short: Counts, long: Counts| long.rendered - short.rendered;
    let small = extra(by_a_run(6, 1).await, by_a_run(6, 9).await);
    let large = extra(by_a_run(30, 1).await, by_a_run(30, 9).await);
    assert_eq!(
        large, small,
        "8 more steps rendered {small} more entries behind 6 runs, {large} behind 30"
    );
}

/// A compacted run's requests share one episode list rather than each copying the run's.
#[tokio::test]
async fn a_runs_requests_share_one_episode_list() {
    let backend = MemoryBackend::default();
    let mut session = Session::create(
        &backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "window".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    let mut parts = MemoryParts::default();
    compacted_run(&mut session, &mut parts, "h0", vec![answer_step("a0")]).await;
    let mut steps: Vec<_> = (0..4).map(|n| tool_step(&format!("c{n}"))).collect();
    steps.push(answer_step("last"));
    let calls = compacted_run(&mut session, &mut parts, "measured", steps).await;
    assert_eq!(calls.len(), 5);
    assert!(calls[0].render_episodes.raw_ordinals);
    for (step, call) in calls.iter().enumerate() {
        assert!(
            Arc::ptr_eq(&call.render_episodes, &calls[0].render_episodes),
            "step {} carried a copy of the episode list",
            step + 1
        );
    }
}

/// The memory report's estimate of a run's kept transcript is within 15% of what the allocator
/// measured for it, built over a synthetic session shaped like production ones. Its weak handle
/// keeps nothing: once the run drops the transcript, the handle finds nothing, and the drop
/// freed the entries although the handle still exists.
#[test]
fn a_kept_transcripts_estimate_matches_the_allocator_and_its_handle_keeps_nothing() {
    use broca_session_store::synthetic::{write, Shape};
    use broca_test_support::alloc::{installed, measure};

    assert!(
        installed(),
        "the crate's tests count with the counting allocator"
    );
    let backend = MemoryBackend::default();
    let session = futures::executor::block_on(async {
        let mut session = Session::create(
            &backend,
            SessionAddr("0123456789abcdef".into()),
            SessionTriple {
                project_root: "/project".into(),
                harness: "window".into(),
                session: "s1".into(),
            },
            &DeploymentKey::new(1, &[7; 32]),
            false,
        )
        .await
        .unwrap();
        write(&mut session, &Shape::production(1_000))
            .await
            .unwrap();
        session
    });
    let (window, built) = measure(|| {
        let window = super::WindowTranscript::default();
        window
            .update(&session.conversation, None, |_| None)
            .unwrap();
        window
    });
    let handle = window.downgrade();
    let estimated = handle
        .held_bytes(&session.conversation)
        .expect("the run holds its transcript");
    let measured = built.held.max(0) as usize;
    eprintln!("a kept transcript: estimated {estimated}, measured {measured}");
    assert!(
        estimated.abs_diff(measured) * 100 <= measured * 15,
        "a kept transcript: estimated {estimated} bytes, measured {measured}, off by more than 15%"
    );
    let ((), dropped) = measure(|| drop(window));
    assert!(
        handle.held_bytes(&session.conversation).is_none(),
        "a dropped transcript is found"
    );
    let freed = dropped.held.unsigned_abs();
    assert!(
        freed * 100 >= measured * 95,
        "dropping the transcript freed {freed} of its {measured} bytes while a handle remained"
    );
}

/// The provider removed a reasoning item of a message that a cut inside the run then moved out of
/// the window, which keeps the item stored. A view with no cut that names the message shows it to
/// the next run again, and still without the item.
#[tokio::test]
async fn a_view_that_shows_a_sealed_message_again_hides_its_removed_reasoning() {
    use crate::compaction::view_record;
    use broca_core::compaction_v2::protocol::part::PartBody;
    use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
    use broca_core::compaction_v2::received::ReceivedView;
    use broca_provider::families::{openai_responses_frozen_config, OpenAiResponses};
    use broca_provider::wire::WireFamily;
    use broca_session_store::record::{Marker, Record, ViewApplied};
    use broca_session_store::synthetic::{reasoning_id, with_reasoning, write_long, Long};

    let config = openai_responses_frozen_config("gpt-5");
    let render_config = serde_json::to_value(&config).unwrap();
    let backend = MemoryBackend::default();
    let mut session = Session::create(
        &backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "window".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    let mut parts = MemoryParts::default();
    compacted_run_as(
        &mut session,
        &mut parts,
        "first",
        vec![answer_step("a0")],
        Some(&render_config),
    )
    .await;
    let frozen = session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.start.clone())
        .unwrap();
    let long = Long {
        run_messages: 100,
        window: 20,
        seal_in_run: true,
        ..Long::new(100)
    };
    write_long(&mut session, &long, |batch| {
        with_reasoning(batch);
        for record in batch {
            match record {
                Record::RunStart(start) => {
                    let run_id = std::mem::take(&mut start.run_id);
                    **start = frozen.clone();
                    start.run_id = run_id;
                }
                Record::Assistant(assistant) => {
                    Arc::make_mut(&mut assistant.message).origin =
                        Some(broca_protocol::ModelHandle::new("stub", "m"));
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    // The cut the seals were made at, applied, as a run on sealed history needs one.
    let start = session.conversation.window_start();
    let mid = |entry: &broca_session_store::session::StoredEntry| {
        entry.state.facts.as_ref().unwrap().mid.clone()
    };
    let around = session.entries(start - 1, 2).await.unwrap();
    let cut = ReceivedView::from(View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: mid(&around[0]),
            },
        )],
    ));
    session
        .append(
            &[
                view_record(None, &cut, None).unwrap(),
                Record::ViewApplied(ViewApplied {
                    step_id: 1,
                    version: 1,
                    checksum: cut.view().checksum.to_string(),
                    head_kept: Some(true),
                }),
                Record::Marker(Marker {
                    view_version: 1,
                    first_kept_mid: mid(&around[1]),
                    first_kept_ordinal: start,
                    checkpoint: 0,
                    harness: Some("window".into()),
                    session: Some("s1".into()),
                }),
            ],
            true,
        )
        .await
        .unwrap();
    // The provider removed step 9's item, as step 10's attempt reports, and none of step 11's.
    let (removed, kept) = (reasoning_id("run-0000", 9), reasoning_id("run-0000", 11));
    let mut edits = Vec::new();
    for stored in session.entries(1, usize::MAX).await.unwrap() {
        let holds = |id: &str| {
            stored.message.content.iter().any(|block| {
                matches!(block, ContentBlock::RedactedReasoning { data, .. }
                    if data.contains(&format!("\"{id}\"")))
            })
        };
        if !holds(&removed) && !holds(&kept) {
            continue;
        }
        assert!(
            stored.ordinal < session.conversation.window_start(),
            "the message is sealed"
        );
        let entry = crate::entries::project(&stored).unwrap();
        let text = entry
            .parts
            .iter()
            .find(|part| matches!(part.body, PartBody::Text { .. }))
            .unwrap();
        edits.push(Edit::new(
            2,
            EditOp::Drop {
                mid: entry.mid.clone(),
                part: Some(text.id.clone()),
            },
        ));
    }
    assert_eq!(edits.len(), 2);
    let view = ReceivedView::from(View::seal(2, edits));
    session
        .append(&[view_record(Some(&cut), &view, None).unwrap()], true)
        .await
        .unwrap();
    let sent = compacted_run_as(
        &mut session,
        &mut parts,
        "next",
        vec![answer_step("a1")],
        Some(&render_config),
    )
    .await;
    let body = String::from_utf8(OpenAiResponses.render(&config, &sent[0])).unwrap();
    assert!(
        body.contains(&format!(":{kept}\"")),
        "a sealed item no report names is sent"
    );
    assert!(
        !body.contains(&format!(":{removed}\"")),
        "the removed item is not"
    );
}

/// The memory report counts each decoded value of the settings a run's list of runs holds once,
/// however many of the runs froze it, and nothing once the run dropped the list.
#[test]
fn the_report_counts_settings_that_runs_share_once() {
    use broca_protocol::request::{EpisodeRenderInput, RenderHistory};
    use broca_session_store::held::HeldBytes;

    let list = |configs: &[&Arc<Value>]| {
        let runs = configs.iter().enumerate().map(|(at, config)| {
            let frozen_config = Arc::clone(config);
            EpisodeRenderInput {
                prompt_start: at,
                first_user: Some(at),
                frozen_config,
            }
        });
        Arc::new(RenderHistory::from(runs.collect::<Vec<_>>()))
    };
    let bytes = |list: &Arc<RenderHistory>| super::WeakWindow::of(None, list).settings_bytes();
    let (high, low) = (
        Arc::new(json!({"effort": "high"})),
        Arc::new(json!({"effort": "low", "speed": "fast"})),
    );
    let one = list(&[&high]);
    let two_more = 2 * std::mem::size_of::<EpisodeRenderInput>();
    assert!(bytes(&one) > high.heap_bytes());
    assert_eq!(bytes(&list(&[&high, &high, &high])), bytes(&one) + two_more);
    assert_eq!(
        bytes(&list(&[&high, &low, &high])),
        bytes(&one) + two_more + low.heap_bytes()
    );
    let handle = super::WeakWindow::of(None, &one);
    drop(one);
    assert_eq!(handle.settings_bytes(), 0);
}

mod between_runs;
mod changed_in_place;
mod ride_wait;
mod step_cost;
