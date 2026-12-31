use std::collections::BTreeSet;
use std::sync::Arc;

use broca_core::capability::ToolManifest;
use broca_protocol::caller::PauseReason;
use broca_records::record::{OpaqueJson, PlanManifest};
use broca_session_store::fold::operations::{OpenBatch, Run};
use broca_session_store::record::{Notice, PlanNotes, RefreshApplied, SessionRefresh, StepEnd};

use super::*;
use crate::answer_check::{decide, Cause, Decision, EndFacts, Reason as End};

pub(super) const TOOL: &str = "module.answer";
pub(super) const REMINDER: &str = "Use the answering tool.";
pub(super) const SECOND_PERSON: &str = "second-person";
const NATURAL: EndFacts = EndFacts {
    cause: Cause::ModelEnded,
    structured_output: false,
    fork_ask: false,
    can_take_step: true,
    owns_requests: true,
};

pub(super) fn manifest(person: bool, rule: bool, tools: &[&str]) -> PlanManifest {
    let mut plan = json!({"senders": [
        {"module": PERSON, "person": person}, {"module": SECOND_PERSON, "person": person}
    ]});
    if rule {
        plan["answer_check"] = json!({"tool": TOOL, "text": REMINDER});
    }
    PlanManifest {
        plan: OpaqueJson::from_json_text(plan.to_string()).unwrap(),
        plan_identity: "answer-plan".into(),
        composition_digest: "composition".into(),
        tools: Arc::new(
            tools
                .iter()
                .map(|name| {
                    serde_json::from_value(json!({
                        "name": name, "description": "a tool", "input_schema": {"type": "object"}
                    }))
                    .unwrap()
                })
                .collect(),
        ),
        system_text: String::new(),
        system_digest: "system".into(),
        route_providers: Vec::new(),
        rich_ui: None,
        join_version: 1,
        role_versions: Default::default(),
        declarations: Vec::new(),
        fetches: Vec::new(),
    }
}

pub(super) fn remind() -> Decision {
    Decision::Remind {
        text: REMINDER.into(),
    }
}

pub(super) async fn decision<B: SessionBackend>(session: &Session<B>) -> Decision {
    let plan = manifest(true, true, &[TOOL]);
    with_plan(session, &plan).await
}

async fn with_plan<B: SessionBackend>(session: &Session<B>, plan: &PlanManifest) -> Decision {
    let run = session.operations.run.as_ref().unwrap();
    let offered = ToolManifest::from_shared_tools(plan.tools.clone());
    decide(
        session,
        run,
        Some(plan),
        &offered,
        &BTreeSet::new(),
        NATURAL,
    )
    .await
    .unwrap()
}

pub(super) async fn append<B: SessionBackend>(session: &mut Session<B>, records: &[Record]) -> u64 {
    session.append(records, true).await.unwrap()
}

pub(super) async fn begin<B: SessionBackend>(session: &mut Session<B>) {
    let mut run = opening(RUN, true);
    run.principal = Some(principal(PERSON));
    let ordinal = session.conversation.placed + 1;
    append(
        session,
        &[
            Record::RunStart(run),
            input(RUN, Role::User, Placement::RunInput),
            entry_facts(ordinal, "person", Some(RUN), Some(PERSON), None),
        ],
    )
    .await;
}

fn end_step(step_id: u64) -> Record {
    Record::StepEnd(StepEnd {
        run_id: RUN.into(),
        step_id,
        finish_reason: Some(broca_protocol::FinishReason::Stop),
        usage: None,
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        call_count: 0,
        fallback: None,
        hooks: None,
        budget_finalize: None,
        total_usage: None,
        stop_met: None,
        limiting_stop_met: None,
        by_model: Vec::new(),
        estimated: Vec::new(),
        stopped: None,
    })
}

async fn natural_end<B: SessionBackend>(session: &mut Session<B>, step: u64) {
    append(session, &[Record::StepStart(step_start(step))]).await;
    natural_reply(session, step).await;
}

async fn natural_reply<B: SessionBackend>(session: &mut Session<B>, step: u64) {
    let ordinal = session.conversation.placed + 1;
    append(
        session,
        &[
            assistant(step, vec![text("only a work note")], false),
            Record::EntryFacts(
                facts(ordinal, &format!("work-note-{step}"), Some(RUN), true).into(),
            ),
            end_step(step),
        ],
    )
    .await;
}

#[tokio::test]
async fn every_cheap_condition_has_an_otherwise_eligible_control() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        begin(&mut session).await;
        natural_end(&mut session, 1).await;
        let plan = manifest(true, true, &[TOOL]);
        let offered = ToolManifest::from_shared_tools(plan.tools.clone());
        let legacy = BTreeSet::new();
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(decision(&session).await, remind());
        for (end, why) in [
            (
                EndFacts {
                    structured_output: true,
                    ..NATURAL
                },
                End::StructuredOutput,
            ),
            (
                EndFacts {
                    fork_ask: true,
                    ..NATURAL
                },
                End::ForkAsk,
            ),
            (
                EndFacts {
                    can_take_step: false,
                    ..NATURAL
                },
                End::NoStepLeft,
            ),
            (
                EndFacts {
                    owns_requests: false,
                    ..NATURAL
                },
                End::DoesNotOwnRequests,
            ),
            (
                EndFacts {
                    cause: Cause::NotModelEnd,
                    ..NATURAL
                },
                End::NotNaturalEnd,
            ),
        ]
        .into_iter()
        .chain(
            [
                RunFinishReason::Completed,
                RunFinishReason::MaxSteps,
                RunFinishReason::BudgetExhausted,
                RunFinishReason::Cancelled,
                RunFinishReason::Error,
                RunFinishReason::ContextCeiling,
                RunFinishReason::Interrupted,
            ]
            .map(|cause| {
                (
                    EndFacts {
                        cause: Cause::Other(cause),
                        ..NATURAL
                    },
                    End::NotNaturalEnd,
                )
            }),
        ) {
            assert_eq!(
                decide(&session, run, Some(&plan), &offered, &legacy, end)
                    .await
                    .unwrap(),
                Decision::End(why)
            );
        }
        type RunCase = (fn(&mut Run), End);
        let cases: [RunCase; 8] = [
            (
                |run| run.hard_stopped = Some(RunFinishReason::Completed),
                End::NotNaturalEnd,
            ),
            (
                |run| run.finished = Some(RunFinishReason::Completed),
                End::NotNaturalEnd,
            ),
            (
                |run| run.cancel = Some(broca_session_store::record::CancelPoint::Now),
                End::NotNaturalEnd,
            ),
            (|run| run.paused = Some(PauseReason::Restart), End::Paused),
            (|run| run.account_limit_pause = Some(json!({})), End::Paused),
            (
                |run| run.unknown.push(ToolCallId("unknown".into())),
                End::UnknownOutcome,
            ),
            (
                |run| {
                    run.open_batch = Some(OpenBatch {
                        batch_id: "open".into(),
                        step_id: 1,
                        calls: Vec::new(),
                        results_mid: None,
                    })
                },
                End::OpenCalls,
            ),
            (|run| run.seeded = true, End::DoesNotOwnRequests),
        ];
        for (change, why) in cases {
            let mut run = run.clone();
            change(&mut run);
            assert_eq!(
                decide(&session, &run, Some(&plan), &offered, &legacy, NATURAL)
                    .await
                    .unwrap(),
                Decision::End(why)
            );
        }
        assert_eq!(
            with_plan(&session, &manifest(true, false, &[TOOL])).await,
            Decision::End(End::NoRule)
        );
        assert_eq!(
            with_plan(&session, &manifest(true, true, &[])).await,
            Decision::End(End::ToolUnavailable)
        );
        assert_eq!(
            with_plan(&session, &manifest(false, true, &[TOOL])).await,
            Decision::End(End::NoPerson)
        );
    }
}

fn refresh(generation: u64, pending: &PlanManifest) -> Record {
    Record::SessionRefresh(SessionRefresh {
        model_timing: None,
        generation,
        policy: "on_prefix_rebuild".into(),
        run_in_progress: true,
        applies_from_next_run: true,
        setup: Vec::new(),
        manifest: Some(serde_json::to_value(pending).unwrap()),
        selection: None,
        refetch: Vec::new(),
        system_note: None,
        accepted_at_ms: Some(TIME),
    })
}

async fn finish_under_refresh<B: SessionBackend>(
    session: &mut Session<B>,
    generation: u64,
    step: u64,
) {
    append(session, &[Record::StepStart(step_start(step))]).await;
    append(
        session,
        &[Record::RefreshApplied(RefreshApplied {
            generation,
            applied_by: "fold".into(),
            manifest_digest: format!("manifest-{generation}"),
            composition_digest: None,
            absent_items: Vec::new(),
            reason: None,
            at_step: Some(step),
            removals: Vec::new(),
        })],
    )
    .await;
    natural_reply(session, step).await;
}

async fn with_applied_plan<B: SessionBackend>(session: &Session<B>) -> Decision {
    let plan = crate::plan::applied_manifest(&session.operations, &crate::MemoryParts::default())
        .unwrap()
        .unwrap();
    with_plan(session, &plan).await
}

#[tokio::test]
async fn pending_refresh_cannot_add_or_remove_an_eligible_person() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for applied_person in [false, true] {
            let fixture = Fixture::new(cipher);
            let backend = MemoryBackend::default();
            let mut session = fixture.create(&backend).await;
            begin(&mut session).await;
            let applied = manifest(applied_person, true, &[TOOL]);
            let pending = manifest(!applied_person, true, &[TOOL]);
            append(&mut session, &[refresh(1, &applied)]).await;
            finish_under_refresh(&mut session, 1, 1).await;
            let expected = if applied_person {
                remind()
            } else {
                Decision::End(End::NoPerson)
            };
            assert_ne!(with_plan(&session, &pending).await, expected);
            append(&mut session, &[refresh(2, &pending)]).await;
            let plan = session.operations.plan.as_ref().unwrap();
            assert!(plan.pending.is_some());
            assert_eq!(plan.applied_generation, 1);
            assert_eq!(with_applied_plan(&session).await, expected);
            for reopened in fixture.sealed_and_cold(&backend, session).await {
                assert_eq!(with_applied_plan(&reopened).await, expected);
            }
        }
    }
}

#[tokio::test]
async fn refreshed_offer_controls_tool_and_a_pending_refusal_vetoes_it() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        begin(&mut session).await;
        let present = manifest(true, true, &[TOOL]);
        let removed = manifest(true, true, &[]);
        append(&mut session, &[refresh(1, &present)]).await;
        finish_under_refresh(&mut session, 1, 1).await;
        assert_eq!(with_applied_plan(&session).await, remind());
        append(
            &mut session,
            &[
                refresh(2, &removed),
                Record::PlanNotes(PlanNotes {
                    generation: 2,
                    anchor: 2,
                    blocks: None,
                    notes: Vec::new(),
                    moved_tools: Vec::new(),
                    refused_tools: vec![TOOL.into()],
                    model_key: "synthetic-provider:synthetic-model".into(),
                }),
            ],
        )
        .await;
        assert_eq!(
            with_applied_plan(&session).await,
            Decision::End(End::ToolUnavailable)
        );
        finish_under_refresh(&mut session, 2, 2).await;
        assert_eq!(
            with_applied_plan(&session).await,
            Decision::End(End::ToolUnavailable)
        );
        append(&mut session, &[refresh(3, &present)]).await;
        assert_eq!(
            with_applied_plan(&session).await,
            Decision::End(End::ToolUnavailable)
        );
        finish_under_refresh(&mut session, 3, 3).await;
        assert_eq!(with_applied_plan(&session).await, remind());
        for reopened in fixture.sealed_and_cold(&backend, session).await {
            assert_eq!(with_applied_plan(&reopened).await, remind());
        }
    }
}

#[tokio::test]
async fn already_reminded_is_derived_after_seal_and_reopen() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        begin(&mut session).await;
        natural_end(&mut session, 1).await;
        assert_eq!(decision(&session).await, remind());

        let mut start = step_start(2);
        start.answer_check = Some(true);
        let mut note = facts(3, &session.message_id(2), Some(RUN), true);
        note.notice = Some(
            Notice {
                sender: "broca".into(),
                template: None,
                answer_check: Some(true),
            }
            .into(),
        );
        append(
            &mut session,
            &[
                input(RUN, Role::User, Placement::AnswerCheck),
                Record::StepStart(start),
                Record::EntryFacts(note.into()),
            ],
        )
        .await;
        natural_reply(&mut session, 2).await;

        let expected = Decision::End(End::AlreadyReminded);
        assert_eq!(decision(&session).await, expected);
        for reopened in fixture.sealed_and_cold(&backend, session).await {
            assert_eq!(decision(&reopened).await, expected);
        }
    }
}

#[tokio::test]
async fn missing_placement_facts_do_not_authorize_another_request() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        begin(&mut session).await;
        let receipt = append(&mut session, &[steer(Some(principal(PERSON)), None)]).await;
        append(
            &mut session,
            &[linked_input(Placement::Steer, Some(receipt), None)],
        )
        .await;
        natural_end(&mut session, 1).await;
        let expected = Decision::End(End::Unproven(Reason::PlacementFacts));
        assert_eq!(decision(&session).await, expected);
        for reopened in fixture.sealed_and_cold(&backend, session).await {
            assert_eq!(decision(&reopened).await, expected);
        }
    }
}
