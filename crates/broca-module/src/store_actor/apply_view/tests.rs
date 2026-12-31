use super::*;
use crate::chat_start::asked_ordinal;
use crate::store_actor::tests::{bind, deployment, executor, triple, ADDR};
use broca_protocol::{
    content::{
        ContentBlock, EncryptedReasoningFormat, Message, Role, ToolCall, ToolOutput, ToolResult,
    },
    ids::ToolCallId,
};
use broca_session_loop::{
    entries::{self, Placing, Tags},
    parts::MemoryParts,
    Writer,
};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    keys::Cipher,
    record::{Input, Placement, ViewRef},
    session::Carry,
};
use std::sync::Arc;
use v2::protocol::{
    read::Entry,
    rules::{EditCost, ProviderRules, SignedParts},
    view::{Edit, EditOp, ViewRefusal},
};

fn text(role: Role, text: &str) -> Message {
    Message::new(role, vec![ContentBlock::Text { text: text.into() }])
}

fn call(id: &str) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: "read".into(),
        input: serde_json::json!({}).into(),
        thought_signature: None,
        provider_state: None,
    })
}

fn result(id: &str) -> ContentBlock {
    ContentBlock::ToolResult(ToolResult {
        tool_call_id: ToolCallId(id.into()),
        output: ToolOutput::error("not available"),
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: true,
    })
}

fn signed() -> Message {
    Message::new(
        Role::Assistant,
        vec![ContentBlock::Reasoning {
            text: "signed".into(),
            signature: Some("signature".into()),
        }],
    )
}

fn encrypted() -> Message {
    Message::new(
        Role::Assistant,
        vec![ContentBlock::RedactedReasoning {
            data: "encrypted".into(),
            provider_format: Some(EncryptedReasoningFormat::OpenAiResponses),
        }],
    )
}

async fn fixture(
    messages: Vec<Message>,
    window_start: u64,
    generated_under: Option<&ProviderView>,
) -> StoreActor<MemoryBackend> {
    fixture_on(
        MemoryBackend::default(),
        messages,
        window_start,
        generated_under,
    )
    .await
}

async fn fixture_on<B: SessionBackend + Send + Sync + 'static>(
    backend: B,
    messages: Vec<Message>,
    window_start: u64,
    generated_under: Option<&ProviderView>,
) -> StoreActor<B> {
    let mut session = crate::chat_start::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment().creating(Cipher::XChaCha20Poly1305),
        false,
    )
    .await
    .unwrap();
    let mut seal_at = None;
    for (index, message) in messages.into_iter().enumerate() {
        let mut records = entries::with_facts(
            vec![input(message)],
            &Placing {
                conversation: &session.conversation,
                first_seq: session.next_seq(),
                prefix: &session.message_id_prefix(),
                session: &session.session_id(),
                tags: Tags {
                    entries: true,
                    ..Default::default()
                },
                view: None,
                operations: &session.operations,
                calls: &Default::default(),
                rich_ui: None,
                reply: &Default::default(),
                runner: None,
            },
        )
        .unwrap();
        if let Some(view) = generated_under {
            for record in &mut records {
                if let Record::EntryFacts(facts) = record {
                    Arc::make_mut(facts).generated_under = Some(
                        ViewRef {
                            version: view.version,
                            checksum: view.checksum.to_string(),
                        }
                        .into(),
                    );
                }
            }
        }
        let first = session.append(&records, false).await.unwrap();
        if index as u64 + 1 == window_start {
            seal_at = Some(first);
        }
    }
    session.seal(seal_at, 1).await.unwrap();
    assert_eq!(
        session.conversation.window_start(),
        asked_ordinal(window_start)
    );
    StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::<MemoryParts>::default(),
    )
}

fn input(message: Message) -> Record {
    Record::Input(Input {
        run_id: "seed".into(),
        placement: Placement::RunInput,
        message: Arc::new(message),
        written_at_ms: Some(1),
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: vec![],
        media: vec![],
    })
}

fn cut(since: u64, target: &Entry) -> Edit {
    Edit::new(
        since,
        EditOp::Cut {
            through: target.mid.clone(),
        },
    )
}

fn drop(since: u64, target: &Entry, part: Option<String>) -> Edit {
    Edit::new(
        since,
        EditOp::Drop {
            mid: target.mid.clone(),
            part,
        },
    )
}

fn refusal_code(answer: &Result<(), ViewRefusal>) -> Option<(String, Option<String>)> {
    let answer = serde_json::to_value(answer.as_ref().err()?).unwrap();
    Some((
        answer["code"].as_str().unwrap().to_owned(),
        answer["rule"].as_str().map(str::to_owned),
    ))
}

async fn compare(
    actor: &mut StoreActor<MemoryBackend>,
    full: &[Entry],
    previous: Option<&ProviderView>,
    view: &ProviderView,
    floor: Option<u64>,
) -> (Vec<Entry>, Result<(), ViewRefusal>) {
    let mut selected = actor.entries_to_check(view).await.unwrap();
    actor.include_floor(&mut selected, floor).await.unwrap();
    for entry in &selected {
        assert_eq!(
            full.iter().find(|full| full.ordinal == entry.ordinal),
            Some(entry),
            "a selected entry must match the full projection"
        );
    }
    let floor = v2::host::floor_entry(floor, full);
    let floor = floor.map_or_else(v2::Floor::none, v2::Floor::through);
    let mut bound_answer = Ok(());
    for rules in [SignedParts::None, SignedParts::Bound] {
        let rules = ProviderRules::new(rules, EditCost::Suffix);
        let check = |entries: &[Entry]| {
            v2::views::check(
                entries,
                previous,
                view,
                &rules,
                floor,
                v2::conditions::ViewPlanVersion::of_run(Some(5)),
            )
        };
        let expected = check(full);
        let actual = check(&selected);
        assert_eq!(
            serde_json::to_string(&actual).unwrap(),
            serde_json::to_string(&expected).unwrap(),
            "view {view:?}, selected ordinals {:?}",
            selected
                .iter()
                .map(|entry| entry.ordinal)
                .collect::<Vec<_>>()
        );
        bound_answer = actual;
    }
    (selected, bound_answer)
}

#[tokio::test]
async fn cut_summary_keeps_the_unnamed_final_turn_and_running_calls() {
    crate::chat_start::at_each_start(cut_summary_keeps_the_unnamed_final_turn_and_running_calls_at)
        .await;
}

async fn cut_summary_keeps_the_unnamed_final_turn_and_running_calls_at() {
    let mut empty_tail = vec![text(Role::User, "last visible entry")];
    empty_tail.extend((1..32).map(|_| text(Role::User, "")));
    let mut split = vec![text(Role::User, "input")];
    for _ in 0..2 {
        split.extend([
            Message::new(Role::Assistant, vec![call("one"), call("two")]),
            Message::new(Role::Tool, vec![result("one")]),
            Message::new(Role::Tool, vec![result("two")]),
        ]);
    }
    split.extend((split.len()..32).map(|_| text(Role::User, "visible")));
    for (messages, expected) in [(empty_tail, "rule"), (split, "running_tool")] {
        let (messages, counts, _, _) =
            broca_core::import::prepare_inline(messages, "test:cut").unwrap();
        assert_eq!(counts.synthesized_tool_results, 0);
        let mut actor = fixture(messages, 24, None).await;
        let full = crate::store_entries::all_entries(&actor.session)
            .await
            .unwrap();
        let view = ProviderView::seal(1, vec![cut(1, &full[15])]);
        let (cold, answer) = compare(&mut actor, &full, None, &view, None).await;
        assert!(cold.len() < full.len());
        let (warm, _) = compare(&mut actor, &full, None, &view, None).await;
        assert_eq!(cold, warm, "cold and warm cuts check the same entries");
        let code = refusal_code(&answer).unwrap();
        assert_eq!(code.0, expected);
        if expected == "rule" {
            assert_eq!(code.1.as_deref(), Some("final_turn_removed"));
            assert!(warm.iter().any(|entry| entry.ordinal == asked_ordinal(1)));
        } else {
            assert!(warm.iter().any(|entry| entry.ordinal == asked_ordinal(2)));
            assert!(warm.iter().any(|entry| entry.ordinal == asked_ordinal(5)));
            let view = ProviderView::seal(1, vec![drop(1, &full[1], None), cut(1, &full[15])]);
            let (_, answer) = compare(&mut actor, &full, None, &view, None).await;
            assert_eq!(refusal_code(&answer).unwrap().0, "running_tool");
        }
    }
}

#[tokio::test]
async fn cut_summary_reads_signed_floor_and_strip_anchor_by_identity() {
    crate::chat_start::at_each_start(
        cut_summary_reads_signed_floor_and_strip_anchor_by_identity_at,
    )
    .await;
}

async fn cut_summary_reads_signed_floor_and_strip_anchor_by_identity_at() {
    let mut messages = vec![text(Role::User, "visible"); 32];
    // The seal prunes signatures on text reasoning. Encrypted reasoning retains its seal
    // after pruning, so the floor still affects how its explicit part drop is classified.
    messages[1] = encrypted();
    messages[21] = encrypted();
    let v1 = ProviderView::seal(1, Vec::new());
    let mut actor = fixture(messages.clone(), 24, Some(&v1)).await;
    let full = crate::store_entries::all_entries(&actor.session)
        .await
        .unwrap();
    let previous = ProviderView::seal(1, vec![cut(1, &full[15])]);
    let view = ProviderView::seal(
        2,
        vec![cut(1, &full[15]), drop(2, &full[1], Some("0".into()))],
    );
    actor.entries_to_check(&view).await.unwrap();
    let (_, without_floor) = compare(&mut actor, &full, Some(&previous), &view, None).await;
    assert_eq!(
        refusal_code(&without_floor).unwrap().1.as_deref(),
        Some("signed_part_invalid")
    );
    let floor = Some(asked_ordinal(3));
    let (selected, with_floor) = compare(&mut actor, &full, Some(&previous), &view, floor).await;
    assert!(with_floor.is_ok());
    assert!(selected.iter().any(|entry| entry.mid == full[2].mid));

    let mut actor = fixture(messages, 24, None).await;
    let full = crate::store_entries::all_entries(&actor.session)
        .await
        .unwrap();
    let view = ProviderView::seal_with_policy(
        1,
        vec![cut(1, &full[15])],
        Some(full[2].mid.clone()),
        Some("strip".into()),
    );
    actor.entries_to_check(&view).await.unwrap();
    let (selected, answer) = compare(&mut actor, &full, None, &view, None).await;
    assert!(answer.is_ok());
    assert!(selected.iter().any(|entry| entry.mid == full[2].mid));
}

#[tokio::test]
async fn cut_summary_matches_full_checks_across_generated_sessions_and_views() {
    crate::chat_start::at_each_start(
        cut_summary_matches_full_checks_across_generated_sessions_and_views_at,
    )
    .await;
}

async fn cut_summary_matches_full_checks_across_generated_sessions_and_views_at() {
    for seed in 0..12usize {
        let mut messages: Vec<_> = (0..40)
            .map(|i| match (i * 13 + seed * 7) % 17 {
                0 | 1 => text(Role::System, "system"),
                2..=4 => text(Role::User, ""),
                5 | 6 => signed(),
                7 | 8 => encrypted(),
                _ => text(Role::User, "visible"),
            })
            .collect();
        messages[5] = Message::new(Role::Assistant, vec![call("paired")]);
        messages[6] = Message::new(Role::Tool, vec![result("paired")]);
        let mut actor = fixture(messages, 15, None).await;
        let mut full = crate::store_entries::all_entries(&actor.session)
            .await
            .unwrap();
        let initial = ProviderView::seal(1, vec![cut(1, &full[5])]);
        actor.entries_to_check(&initial).await.unwrap();

        for at in 2..40 {
            if at == 16 {
                let prior_before = cached_summary(&actor).unwrap().before;
                actor
                    .session
                    .seal_at_entry(asked_ordinal(25), &Carry::default(), 2)
                    .await
                    .unwrap()
                    .unwrap();
                // A seal may prune finished runs' signatures. Compare the summary against
                // a full read of the same sealed objects, not the original open window.
                full = crate::store_entries::all_entries(&actor.session)
                    .await
                    .unwrap();
                crate::store_entries::WHOLE_READS.with(|count| count.set(0));
                let (selected, _) = compare(&mut actor, &full, None, &initial, None).await;
                assert!(selected.len() < full.len());
                assert_eq!(
                    crate::store_entries::WHOLE_READS.with(|count| count.get()),
                    0
                );
                assert!(cached_summary(&actor).unwrap().before > prior_before);
            }
            let prefix = &full[(seed * 11 + at * 7) % at];
            let mut edits = vec![cut(1, &full[at])];
            match (at + seed) % 5 {
                0 => edits.insert(0, drop(1, prefix, None)),
                1 => edits.push(drop(1, prefix, Some("0".into()))),
                2 => edits.push(drop(1, full.last().unwrap(), None)),
                3 => edits.push(cut(1, full.last().unwrap())),
                _ => {}
            }
            let strip = (at + seed) % 2 == 0;
            let view = ProviderView::seal_with_policy(
                1,
                edits,
                strip.then(|| full[(at + seed) % full.len()].mid.clone()),
                strip.then(|| "strip".into()),
            );
            let floor = ((at + seed) % 3 == 0).then_some(asked_ordinal((at / 2 + 1) as u64));
            let _ = compare(&mut actor, &full, None, &view, floor).await;
        }
    }
}

#[tokio::test]
async fn cut_summary_overflow_keeps_the_full_check() {
    crate::chat_start::at_each_start(cut_summary_overflow_keeps_the_full_check_at).await;
}

async fn cut_summary_overflow_keeps_the_full_check_at() {
    let mut messages = (0..65)
        .flat_map(|_| {
            [
                Message::new(Role::Assistant, vec![call("one"), call("two")]),
                Message::new(Role::Tool, vec![result("one")]),
                Message::new(Role::Tool, vec![result("two")]),
            ]
        })
        .collect::<Vec<_>>();
    messages.extend((0..10).map(|_| text(Role::User, "tail")));
    let mut actor = fixture(messages, 200, None).await;
    let full = crate::store_entries::all_entries(&actor.session)
        .await
        .unwrap();
    let view = ProviderView::seal(1, vec![cut(1, &full[190])]);
    actor.entries_to_check(&view).await.unwrap();
    assert!(cached_summary(&actor).unwrap().ordinals().is_none());
    let (selected, answer) = compare(&mut actor, &full, None, &view, None).await;
    assert_eq!(selected, full);
    assert_eq!(refusal_code(&answer).unwrap().0, "running_tool");
}

/// A generated history of messages of every kind the summary tells apart, and the ordinal its
/// window starts at.
fn generated(seed: usize) -> (Vec<Message>, u64) {
    let count = 30 + seed * 7 % 160;
    let mut messages = vec![text(Role::User, "input")];
    while messages.len() < count {
        match (messages.len() * 13 + seed * 7) % 19 {
            0 | 1 => messages.push(text(Role::System, "system")),
            2..=4 => messages.push(text(Role::User, "")),
            5 => messages.push(signed()),
            6 => messages.push(encrypted()),
            7..=10 => messages.extend([
                Message::new(Role::Assistant, vec![call("one")]),
                Message::new(Role::Tool, vec![result("one")]),
            ]),
            // Results in two messages: the second call never reads as finished.
            11 if seed.is_multiple_of(3) => messages.extend([
                Message::new(Role::Assistant, vec![call("one"), call("two")]),
                Message::new(Role::Tool, vec![result("one")]),
                Message::new(Role::Tool, vec![result("two")]),
            ]),
            _ => messages.push(text(Role::User, "visible")),
        }
    }
    let window_start = (messages.len() - 1 - seed % 9) as u64;
    // A seal starts the window at a message that isn't a tool result.
    let window_start = (1..=window_start)
        .rev()
        .find(|ordinal| messages[*ordinal as usize - 1].role != Role::Tool)
        .unwrap();
    (messages, window_start)
}

/// The history read beside the actor gives the summary the actor's own read gives, from the start
/// or continuing one, whatever the history holds.
#[tokio::test]
async fn a_summary_built_beside_the_actor_is_the_actors_own() {
    let mut running = 0;
    for seed in 0..60usize {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let (messages, window_start) = generated(seed);
        let actor = fixture_on(backend, messages, window_start, None).await;
        let before = actor.summary_before();
        let history = build::SealedHistory {
            records: actor.session.stored_records(backend),
            rules: actor.session.sealed_conversation(),
            window: window_start,
            overlay: actor.session.enrollment().await.unwrap(),
        };
        for from in [1, before / 2, before - 1] {
            let mut start = SealedSummary::new(History::of(&actor.session), 1);
            start.before = from.max(1);
            let mut own = start.clone();
            actor.extend_summary(&mut own, before).await.unwrap();
            let built = history
                .summarize(start, before, &Default::default())
                .await
                .unwrap();
            assert_eq!(built, own, "seed {seed}, from {from} to {before}");
            running += own.ordinals().map_or(0, |ordinals| ordinals.count());
        }
    }
    assert!(running > 300, "the histories hold what a summary names");
}

/// A summary of a history an undo replaced meanwhile is dropped, and a build that failed leaves
/// its views to the actor's own read, which answers them.
#[tokio::test]
async fn a_build_overtaken_or_failed_is_not_used() {
    let messages = vec![text(Role::User, "visible"); 40];
    let mut actor = fixture(messages, 30, None).await;
    let address = actor.session.address().clone();
    let mut other = History::of(&actor.session);
    let current = SealedSummary::new(other.clone(), 1);
    other.replaced();
    actor.take_summary(Ok(Ok(SealedSummary::new(other, 1))));
    assert!(!actor.sealed_view_summaries.contains(&address));
    assert!(!actor.summary_failed);
    actor.take_summary(Ok(Ok(current)));
    assert!(actor.sealed_view_summaries.contains(&address));
    actor.take_summary(Ok(Err("a damaged segment".into())));
    assert!(actor.summary_failed);
}

fn cached_summary(actor: &StoreActor<MemoryBackend>) -> Option<Arc<SealedSummary>> {
    actor.sealed_view_summaries.get(
        actor.session.address(),
        &History::of(&actor.session),
        actor.summary_before(),
    )
}

#[tokio::test]
async fn cut_summary_rebuilds_after_revert_and_does_not_reuse_an_old_id() {
    crate::chat_start::at_each_start(
        cut_summary_rebuilds_after_revert_and_does_not_reuse_an_old_id_at,
    )
    .await;
}

async fn cut_summary_rebuilds_after_revert_and_does_not_reuse_an_old_id_at() {
    use broca_session_store::record::RunStart;

    let summaries = Arc::new(SealedSummaryCache::default());
    let mut actor = fixture(vec![text(Role::User, "before revert"); 32], 20, None)
        .await
        .with_sealed_view_summaries(Arc::clone(&summaries));
    let full = crate::store_entries::all_entries(&actor.session)
        .await
        .unwrap();
    let view = ProviderView::seal(1, vec![cut(1, &full[7])]);
    actor.entries_to_check(&view).await.unwrap();
    assert!(summaries.contains(actor.session.address()));
    let history_version = actor.session.operations.history_version;

    let ordinal = asked_ordinal(12);
    let mut replacement = input(text(Role::User, "replacement"));
    if let Record::Input(input) = &mut replacement {
        input.run_id = "resend".into();
    }
    let facts = actor
        .session
        .entries(ordinal, 1)
        .await
        .unwrap()
        .remove(0)
        .state
        .facts
        .unwrap();
    actor
        .session
        .revert(
            &facts.mid,
            vec![
                Record::RunStart(Box::new(RunStart {
                    run_id: "resend".into(),
                    model: broca_protocol::ModelHandle::new("test", "m"),
                    setup: Vec::new(),
                    renderer_version: 1,
                    submission_id: None,
                    send_id: Some("resend".into()),
                    request_identity_digest: None,
                    ts_ms: None,
                    written_at_ms: None,
                    session_class: None,
                    retention_secs: None,
                    title: None,
                    context_limit: None,
                    service_tier: None,
                    route_decision_id: None,
                    compaction_plan_version: None,
                    auth_selection: None,
                    run_choices: None,
                    origin: None,
                    principal: None,
                    scope: None,
                    hooks: None,
                    keep_warm: None,
                    on_restart: None,
                    seeded: None,
                    refusal_schedule: None,
                    imported_ids: None,
                    render_identity: None,
                    model_follow: None,
                    refuse_spend_limit: None,
                    message_marks: None,
                    named_speaker: None,
                    kept_notice: None,
                })),
                replacement,
                Record::EntryFacts(Arc::clone(&facts)),
            ],
            None,
            2,
        )
        .await
        .unwrap();
    assert!(actor.session.operations.history_version > history_version);
    assert!(!summaries.contains(actor.session.address()));
    let repl = crate::store_entries::all_entries(&actor.session)
        .await
        .unwrap();
    assert_ne!(repl.last().unwrap().mid, facts.mid);
    crate::store_entries::WHOLE_READS.with(|count| count.set(0));
    let (selected, _) = compare(&mut actor, &repl, None, &view, None).await;
    assert!(selected.len() < repl.len());
    assert_eq!(
        crate::store_entries::WHOLE_READS.with(|count| count.get()),
        0,
        "summarizing the new branch does not project the full transcript"
    );
    assert!(summaries.contains(actor.session.address()));

    let view = ProviderView::seal(1, vec![cut(1, &full[7]), drop(1, &full[11], None)]);
    let (_, answer) = compare(&mut actor, &repl, None, &view, None).await;
    assert_eq!(refusal_code(&answer).unwrap().0, "unknown_message");
}

/// The check of a cut costs a short chat the same wherever it begins. With nothing sealed it reads
/// the entries whole, once. With little sealed the actor reads the sealed ones itself. Only when
/// they are many does it have a background task read them, so that it can answer meanwhile.
#[tokio::test]
async fn a_short_chat_costs_a_check_the_same_wherever_it_begins() {
    crate::chat_start::at_each_start(a_short_chat_costs_a_check_the_same_wherever_it_begins_at)
        .await;
}

async fn a_short_chat_costs_a_check_the_same_wherever_it_begins_at() {
    for (window_start, whole_reads) in [(1, 1), (30, 0)] {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let messages = vec![text(Role::User, "visible"); 40];
        let mut actor = fixture_on(backend, messages, window_start, None)
            .await
            .with_readers(Arc::new(move || backend));
        let full = crate::store_entries::all_entries(&actor.session)
            .await
            .unwrap();
        let view = ProviderView::seal(1, vec![cut(1, &full[5])]);
        let command = ApplyViewCommand {
            view: serde_json::value::to_raw_value(&view).unwrap(),
            caller: None,
        };
        assert!(!actor.starts_summary_build(&command).await);
        crate::store_entries::WHOLE_READS.with(|count| count.set(0));
        actor.entries_to_check(&view).await.unwrap();
        assert_eq!(
            crate::store_entries::WHOLE_READS.with(|count| count.get()),
            whole_reads,
            "the window starts at the chat's message {window_start}"
        );
    }
}

#[path = "summary_files_tests.rs"]
mod summary_files_tests;
