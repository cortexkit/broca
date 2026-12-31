use std::sync::Arc;

use broca_core::compaction_v2::{
    conditions::{ViewPlanVersion, RECORDED_PLAN_VERSION},
    render,
};
use broca_protocol::request::RenderHistory;
use broca_protocol::{BindIdentity, CallOptions, ContentBlock, Message, Role};
use broca_provider::families::{
    openai_chat_frozen_config, openai_responses_frozen_config, OpenAiChat, OpenAiResponses,
};
use broca_provider::wire::WireFamily;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{
    Input, Notice, Placement, Record, RefreshApplied, SessionRefresh, StepStart, ViewApplied,
};
use broca_session_store::session::{Carry, Session};
use broca_session_store::synthetic::{Runs, Shape};
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::{EditCost, ProviderRules, SignedParts};
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use serde_json::{json, Value};

use crate::compaction::prompt::{contract_prompt, KeptPrompt, TAKEN};
use crate::parts::MemoryParts;

use super::{durable_system, project, project_answer_check, with_facts, OpenCalls, Placing, Tags};

const RUN: &str = "marked-run";
const TEXT: &str = "Send your answer now.";
const MARKED: u64 = 4;

fn text(role: Role, text: &str) -> Message {
    Message::new(role, vec![ContentBlock::Text { text: text.into() }])
}

fn responses(opts: &CallOptions) -> Value {
    let frozen = openai_responses_frozen_config("gpt-5");
    serde_json::from_slice(&OpenAiResponses.render(&frozen, opts)).unwrap()
}

fn input(placement: Placement) -> Record {
    Record::Input(Input {
        run_id: RUN.into(),
        placement,
        message: text(Role::User, TEXT).into(),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: vec![],
        media: vec![],
    })
}

async fn append(session: &mut Session<&MemoryBackend>, records: Vec<Record>, contract: bool) {
    let records = with_facts(
        records,
        &Placing {
            conversation: &session.conversation,
            operations: &session.operations,
            calls: &OpenCalls::default(),
            first_seq: session.next_seq(),
            prefix: &session.message_id_prefix(),
            session: "answer-check-prompt",
            tags: Tags {
                entries: contract,
                render: contract,
                ..Tags::default()
            },
            view: None,
            rich_ui: None,
            reply: &Default::default(),
            runner: None,
        },
    )
    .unwrap();
    session.append(&records, true).await.unwrap();
}

async fn fixture(
    backend: &MemoryBackend,
    contract: bool,
    render_tags: bool,
    marked: bool,
) -> Session<&MemoryBackend> {
    fixture_with_tool(backend, contract, render_tags, marked, false).await
}

async fn fixture_with_tool(
    backend: &MemoryBackend,
    contract: bool,
    render_tags: bool,
    marked: bool,
    tool_before: bool,
) -> Session<&MemoryBackend> {
    let mut session = Session::create(
        backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/synthetic".into(),
            harness: "broca".into(),
            session: "answer-check-prompt".into(),
        },
        &DeploymentKey::new(1, &[5; 32]),
        false,
    )
    .await
    .unwrap();
    let mut runs = Runs::new(&Shape::production(0), 0);
    let mut start = runs.start(RUN).concat();
    let [Record::RunStart(start_run), Record::Input(input_row), Record::EntryFacts(facts)] =
        &mut start[..]
    else {
        panic!("expected one run input")
    };
    start_run.compaction_plan_version = contract.then_some(RECORDED_PLAN_VERSION);
    start_run.run_choices = Some(json!({
        "config": {"render_tags": render_tags, "computed_tags": {"checkpoint": 0}}
    }));
    input_row.message = text(Role::User, TEXT).into();
    Arc::make_mut(facts).notice = Some(
        Notice {
            sender: "ordinary.module".into(),
            template: Some("answer_check".into()),
            answer_check: None,
        }
        .into(),
    );
    if tool_before {
        start.extend(runs.tool_step(RUN, 1, 1).concat());
    }
    let reply_step = 1 + u64::from(tool_before);
    let mut finish = runs.finish(RUN, reply_step);
    finish.pop().unwrap(); // Keep the run open for the unanswered step.
    start.extend(finish.concat());
    for record in &mut start {
        if let Record::EntryFacts(facts) = record {
            let facts = Arc::make_mut(facts);
            facts.tag_base = if contract { facts.ordinal - 1 } else { 0 };
            facts.render_tags = contract;
            facts.written_at_ms = Some(1_700_000_004_000);
        }
    }
    session.append(&start, true).await.unwrap();
    append(&mut session, vec![input(Placement::Steer)], contract).await;
    append(
        &mut session,
        vec![
            input(if marked {
                Placement::AnswerCheck
            } else {
                Placement::BudgetNudge
            }),
            Record::StepStart(StepStart {
                run_id: RUN.into(),
                step_id: reply_step + 1,
                mid: None,
                started_at_ms: None,
                account_ref: None,
                steers: vec![],
                answer_check: marked.then_some(true),
            }),
        ],
        contract,
    )
    .await;
    append(&mut session, vec![input(Placement::BudgetNudge)], contract).await;
    session
}

#[tokio::test]
async fn answer_check_prompt_projects_the_sealed_front_with_and_without_tools() {
    let bind = BindIdentity::new("/synthetic", "broca", "answer-check-prompt");
    let parts = MemoryParts::default();
    for with_tool in [false, true] {
        let backend = MemoryBackend::default();
        let mut session = fixture_with_tool(&backend, true, false, true, with_tool).await;
        let row = MARKED + 2 * u64::from(with_tool);
        let step = 2 + u64::from(with_tool);
        let before = session.entries(1, usize::MAX).await.unwrap();
        assert_eq!(
            before.iter().any(|entry| entry.message.role == Role::Tool),
            with_tool
        );
        let admission = crate::run::admission_of_start(
            session
                .operations
                .run
                .as_ref()
                .unwrap()
                .start
                .as_ref()
                .unwrap(),
            &parts,
        )
        .unwrap();
        session
            .seal_at_entry(row + 1, &Carry::default(), 1_800_000_000_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session.conversation.window_start(), row + 1);
        let view = View::seal(1, vec![]);
        let applied = Record::ViewApplied(ViewApplied {
            step_id: step,
            version: view.version,
            checksum: view.checksum.to_string(),
            head_kept: None,
        });
        let record = crate::compaction::view_record(None, &view.into(), None).unwrap();
        session.append(&[record, applied], true).await.unwrap();
        let window = contract_prompt(
            &session.conversation,
            &[],
            None,
            false,
            "answer-check-prompt",
        )
        .unwrap();
        assert_eq!(window.len(), 1);
        let mut first = window[0].clone();
        let facts = before[row as usize - 1].state.facts.as_deref();
        project_answer_check(&mut first, row + 1, facts);
        assert_eq!(
            first, window[0],
            "a sealed row's mark does not belong to the window's first row"
        );

        let request = crate::compaction::offline_prompt_with_view(
            &session,
            &parts,
            &admission,
            &bind,
            step,
            CallOptions::new(window),
            (false, None),
        )
        .await
        .unwrap();
        assert_eq!(request.applied_view_version, 1);
        let systems: Vec<_> = request
            .prompt
            .iter()
            .filter(|message| message.turn_system)
            .collect();
        let [reminder] = systems.as_slice() else {
            panic!("expected one retained reminder")
        };
        assert_eq!(
            (reminder.ordinal, reminder.role),
            (Some(row - 1), Role::System)
        );
        assert_eq!(
            reminder.content,
            [ContentBlock::Text {
                text: format!("§{row}§ {TEXT}").into()
            }]
        );
        let retained = session.entries(row, 1).await.unwrap();
        assert_eq!(retained[0].message, before[row as usize - 1].message);
        assert_eq!(
            retained[0].state.facts,
            before[row as usize - 1].state.facts
        );
    }
}

#[tokio::test]
async fn answer_check_prompt_requires_the_owning_row_and_ignores_display_marks() {
    let backend = MemoryBackend::default();
    let session = fixture(&backend, true, false, true).await;
    let rows = session.entries(1, 5).await.unwrap();
    let marked = &rows[MARKED as usize - 1];
    let facts = marked.state.facts.as_deref().unwrap();
    let mut own = Message::clone(&marked.message);
    own.ordinal = Some(MARKED - 1);
    let mut expected = own.clone();
    expected.role = Role::System;
    expected.turn_system = true;
    let mut copy = own.clone();
    project_answer_check(&mut copy, MARKED, Some(facts));
    assert_eq!(copy, expected);
    assert_eq!(marked.message.role, Role::User);
    assert!(!marked.message.turn_system);

    for row in [MARKED - 1, MARKED + 1] {
        let nearby = &rows[row as usize - 1];
        let mut copy = Message::clone(&nearby.message);
        copy.ordinal = Some(row - 1);
        assert_eq!(copy.content, own.content);
        let unchanged = copy.clone();
        project_answer_check(&mut copy, row, Some(facts));
        assert_eq!(copy, unchanged, "facts belong to a different row");
        project_answer_check(&mut copy, MARKED, Some(facts));
        assert_eq!(copy, unchanged, "message belongs to a different row");

        let mut display = nearby.state.facts.as_deref().unwrap().clone();
        display.imported_display = Some(Box::new(
            json!({
                "host_parts": [{"part": "0", "host_code": "answer_check"}]
            })
            .into(),
        ));
        project_answer_check(&mut copy, row, Some(&display));
        assert_eq!(copy, unchanged);
    }
    for (row, facts) in [(0, Some(facts)), (MARKED, None)] {
        let mut copy = own.clone();
        project_answer_check(&mut copy, row, facts);
        assert_eq!(copy, own);
    }
    for mut malformed in [
        Message::new(Role::User, vec![]),
        Message::new(
            Role::User,
            [own.content.clone(), own.content.clone()].concat(),
        ),
        text(Role::Assistant, TEXT),
    ] {
        malformed.ordinal = own.ordinal;
        let unchanged = malformed.clone();
        project_answer_check(&mut malformed, MARKED, Some(facts));
        assert_eq!(malformed, unchanged);
    }

    let durable = durable_system(Some(&expected), Some(facts));
    assert!(durable.is_empty());
    let options = CallOptions::new(vec![expected.clone()]);
    let plan = text(Role::System, "Plan instructions");
    let refreshed = broca_core::plan_system::view(&options, &durable, "Plan instructions").unwrap();
    assert_eq!(refreshed.prompt, [plan.clone(), expected]);
    assert_eq!(durable_system(Some(&plan), Some(facts)), [plan]);
    let mut template = text(Role::System, "Template text");
    template.ordinal = Some(0);
    template.turn_system = true;
    assert_eq!(durable_system(Some(&template), Some(facts)), [template]);
}

async fn neutral(session: &Session<&MemoryBackend>) -> Vec<Entry> {
    session
        .compaction_entries(1, usize::MAX)
        .await
        .unwrap()
        .iter()
        .map(|row| project(row).unwrap())
        .collect()
}

fn planned(
    stored: &[Message],
    entries: &[Entry],
    view: Option<&View>,
    cache: Option<&render::RenderCache>,
) -> Result<Vec<Message>, String> {
    let (edits, plan) = render::plan_for_render(
        entries,
        view,
        &ProviderRules::new(SignedParts::None, EditCost::Suffix),
        cortexkit_compaction_view::rules::Floor::none(),
        ViewPlanVersion::of_run(Some(RECORDED_PLAN_VERSION)),
    )?;
    render::prompt_planned(
        stored,
        entries,
        &Default::default(),
        &edits,
        plan,
        |_| unreachable!(),
        cache,
    )
}

fn replace_text(entry: &Entry, text: &str) -> EditOp {
    EditOp::Replace {
        mid: entry.mid.clone(),
        part: "0".into(),
        field: "text".into(),
        value: json!(text),
        expect: entry.parts[0].digest.clone(),
    }
}

#[tokio::test]
async fn answer_check_prompt_view_text_edits_do_not_inherit_authority() {
    let backend = MemoryBackend::default();
    let session = fixture(&backend, true, false, true).await;
    let stored = contract_prompt(
        &session.conversation,
        &[],
        None,
        false,
        "answer-check-prompt",
    )
    .unwrap();
    let entries = neutral(&session).await;
    let entry = &entries[MARKED as usize - 1];
    for replacement in ["Replacement", TEXT] {
        let view = View::seal(1, vec![Edit::new(1, replace_text(entry, replacement))]);
        let cache = render::RenderCache::default();
        planned(&stored, &entries, None, Some(&cache)).unwrap();
        let fresh = planned(&stored, &entries, Some(&view), None).unwrap();
        let updated = planned(&stored, &entries, Some(&view), Some(&cache)).unwrap();
        assert_eq!(fresh, updated);
        let count = cache.rendered();
        assert_eq!(
            planned(&stored, &entries, Some(&view), Some(&cache)).unwrap(),
            fresh
        );
        assert_eq!(cache.rendered(), count, "the edited render is reused");
        let edited = fresh
            .iter()
            .find(|msg| msg.ordinal == Some(MARKED - 1))
            .unwrap();
        assert_eq!((edited.role, edited.turn_system), (Role::User, false));
        assert_eq!(edited.content, text(Role::User, replacement).content);
    }

    let drop_part = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: entry.mid.clone(),
                part: Some("0".into()),
            },
        )],
    );
    let cache = render::RenderCache::default();
    let mut without = planned(&stored, &entries, None, Some(&cache)).unwrap();
    without.remove(MARKED as usize - 1);
    for cache in [None, Some(&cache), Some(&cache)] {
        let dropped = planned(&stored, &entries, Some(&drop_part), cache).unwrap();
        // The current plan omits a row with no part left. Neither route gets an empty item.
        assert_eq!(dropped, without);
        let actual = CallOptions::new(dropped);
        let expected = CallOptions::new(without.clone());
        let chat = openai_chat_frozen_config("gpt-5");
        assert_eq!(responses(&actual), responses(&expected));
        assert_eq!(
            OpenAiChat.render(&chat, &actual),
            OpenAiChat.render(&chat, &expected)
        );
    }

    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Before(entries[MARKED as usize].mid.clone()),
                    message: InsertedMessage::new(
                        "summary",
                        cortexkit_role_compaction::read::Role::User,
                        vec![TEXT.into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Drop {
                    mid: entry.mid.clone(),
                    part: None,
                },
            ),
        ],
    );
    let rendered = planned(&stored, &entries, Some(&view), None).unwrap();
    assert!(!rendered
        .iter()
        .any(|message| message.turn_system || message.ordinal == Some(MARKED - 1)));
    let inserts: Vec<_> = rendered
        .iter()
        .filter(|message| message.ordinal.is_none())
        .collect();
    assert_eq!(inserts, [&text(Role::User, TEXT)]);
}

#[tokio::test]
async fn answer_check_prompt_view_keeps_an_existing_turn_system_template() {
    let backend = MemoryBackend::default();
    let mut session = fixture(&backend, true, false, false).await;
    let Record::Input(mut template) = input(Placement::DeliveredTurnSystem) else {
        unreachable!()
    };
    let mut message = text(Role::System, "Template text");
    message.turn_system = true;
    template.message = message.into();
    append(&mut session, vec![Record::Input(template)], true).await;
    let entries = neutral(&session).await;
    let entry = entries.last().unwrap();
    assert_eq!(entry.role, cortexkit_role_compaction::read::Role::System);
    let stored = contract_prompt(
        &session.conversation,
        &[],
        None,
        false,
        "answer-check-prompt",
    )
    .unwrap();
    let view = View::seal(
        1,
        vec![Edit::new(1, replace_text(entry, "Edited template"))],
    );
    let cache = render::RenderCache::default();
    for (view, expected) in [(None, "Template text"), (Some(&view), "Edited template")] {
        let rendered = planned(&stored, &entries, view, Some(&cache)).unwrap();
        let template = rendered.last().unwrap();
        assert_eq!((template.role, template.turn_system), (Role::System, true));
        let wire = responses(&CallOptions::new(rendered));
        assert_eq!(
            wire["input"].as_array().unwrap().last().unwrap(),
            &json!({
                "role": "developer", "content": [{"type": "input_text", "text": expected}]
            })
        );
    }
}

#[tokio::test]
async fn answer_check_prompt_reuses_the_numbered_reminder_and_extends_only_new_rows() {
    let backend = MemoryBackend::default();
    let mut session = fixture(&backend, true, false, true).await;
    let episodes = Arc::new(RenderHistory::default());
    let mut kept = KeptPrompt::default();
    let cache = render::RenderCache::default();
    for appended in [5, 0, 1] {
        if appended == 0 {
            session
                .append(
                    &[
                        Record::SessionRefresh(SessionRefresh {
                            model_timing: None,
                            generation: 1,
                            policy: "immediately".into(),
                            run_in_progress: true,
                            applies_from_next_run: false,
                            setup: vec![],
                            manifest: None,
                            selection: None,
                            refetch: vec![],
                            system_note: None,
                            accepted_at_ms: None,
                        }),
                        Record::RefreshApplied(RefreshApplied {
                            generation: 1,
                            applied_by: "fold".into(),
                            manifest_digest: "updated".into(),
                            composition_digest: None,
                            absent_items: vec![],
                            reason: None,
                            at_step: Some(2),
                            removals: vec![],
                        }),
                    ],
                    true,
                )
                .await
                .unwrap();
            assert_eq!(
                session.operations.plan.as_ref().unwrap().applied_generation,
                1
            );
        } else if appended == 1 {
            append(&mut session, vec![input(Placement::BudgetNudge)], true).await;
        }
        let before = TAKEN.with(std::cell::Cell::get);
        kept.update(&session, &episodes, None, false).await.unwrap();
        assert_eq!(TAKEN.with(std::cell::Cell::get) - before, appended);
        let full = contract_prompt(
            &session.conversation,
            &[],
            None,
            false,
            "answer-check-prompt",
        )
        .unwrap();
        assert_eq!(kept.stored(), full);
        let entries = neutral(&session).await;
        let view = (appended != 5).then(|| {
            View::seal(
                1,
                vec![Edit::new(1, replace_text(&entries[0], "Edited input"))],
            )
        });
        let before = cache.rendered();
        let uncached = planned(&full, &entries, view.as_ref(), None).unwrap();
        let rendered = planned(kept.stored(), &entries, view.as_ref(), Some(&cache)).unwrap();
        assert_eq!(rendered, uncached);
        assert_eq!(
            cache.rendered() - before,
            if appended == 0 { 1 } else { appended as u64 }
        );
        let marked = &rendered[MARKED as usize - 1];
        assert_eq!((marked.role, marked.turn_system), (Role::System, true));
        assert_eq!(
            marked.content,
            [ContentBlock::Text {
                text: format!("§{MARKED}§ {TEXT}").into()
            }]
        );
        assert_eq!(
            cache
                .shown_tags()
                .iter()
                .filter(|&&tag| tag == MARKED)
                .count(),
            1
        );
        assert_eq!(
            kept.stored(),
            full,
            "rendering does not edit the kept prompt"
        );
    }
}

#[tokio::test]
async fn answer_check_prompt_rebuild_preserves_bytes_and_elevates_only_the_marked_row() {
    let bind = BindIdentity::new("/synthetic", "broca", "answer-check-prompt");
    let parts = MemoryParts::default();
    for (contract, render_tags) in [(false, false), (false, true), (true, false)] {
        let marked_backend = MemoryBackend::default();
        let marked = fixture(&marked_backend, contract, render_tags, true).await;
        let unmarked_backend = MemoryBackend::default();
        let unmarked = fixture(&unmarked_backend, contract, render_tags, false).await;
        let base = crate::run::offline_request(&unmarked, &parts, &bind, 2)
            .await
            .unwrap();
        let sent = crate::run::offline_request(&marked, &parts, &bind, 2)
            .await
            .unwrap();
        let deferred = crate::run::offline_media_request(&marked, &parts, &bind, 2)
            .await
            .unwrap();
        assert_eq!(sent.prompt, deferred.prompt);
        assert_eq!(sent.prompt.len(), 5);
        let mut wire = responses(&sent);
        assert_eq!(wire, responses(&deferred));
        let base_wire = responses(&base);
        assert_eq!(wire["input"].as_array().unwrap().len(), 5);
        for row in [1, 3, 4, 5] {
            let expected = if render_tags {
                format!("§{row}§ {TEXT}")
            } else {
                TEXT.into()
            };
            let msg = &sent.prompt[row - 1];
            assert_eq!(msg.ordinal, Some(row as u64 - 1));
            assert_eq!(
                msg.content,
                [ContentBlock::Text {
                    text: expected.into()
                }]
            );
            if row as u64 == MARKED {
                assert_eq!(
                    (msg.role, msg.turn_system),
                    (Role::System, true),
                    "marked row's request role"
                );
                assert_eq!(
                    wire["input"][row - 1],
                    json!({
                        "role": "developer",
                        "content": [{"type": "input_text", "text": if render_tags { format!("§{row}§ {TEXT}") } else { TEXT.into() }}]
                    })
                );
                assert_eq!(base_wire["input"][row - 1]["role"], "user");
                wire["input"][row - 1] = base_wire["input"][row - 1].clone();
            } else {
                assert_eq!((msg.role, msg.turn_system), (Role::User, false));
                assert_eq!(wire["input"][row - 1]["role"], "user");
            }
        }
        assert_eq!(wire, base_wire, "only the marked row's framing differs");
        let mut without_authority = sent.prompt;
        without_authority[MARKED as usize - 1].role = Role::User;
        without_authority[MARKED as usize - 1].turn_system = false;
        assert_eq!(without_authority, base.prompt);
    }
}
