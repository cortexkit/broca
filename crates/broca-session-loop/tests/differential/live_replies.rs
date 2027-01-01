//! What a live view is shown of a reply that copied part numbers: the text its reads serve, on
//! both display lanes, while the stored message keeps the model's own.

use super::*;
use broca_session_loop::compaction::writes_reply_cleaning_6;

const WRITTEN: [&str; 4] = ["§574", "81§ The entry", " in §3§ doesn't exist", " yet.\n"];

/// Runs `body` on a session of the current compaction contract, with a compaction provider.
pub(super) async fn on_contract<T>(body: impl std::future::Future<Output = T>) -> T {
    LAYOUT
        .scope(
            Some(cortexkit_compaction_view::PLAN_VERSION),
            COMPACTION.scope(
                Some(Arc::new(CompactionScript {
                    context_limit: 100_000,
                    rides: vec![],
                })),
                Box::pin(body),
            ),
        )
        .await
}

fn delta(part: u64, text: &str) -> NormalizedEvent {
    let mut event = expected_delta("a1", text);
    event.set_part(part);
    NormalizedEvent::Display(event)
}

/// `answer` after its live events `shown`.
fn streaming(
    shown: impl IntoIterator<Item = NormalizedEvent>,
    mut answer: Vec<NormalizedEvent>,
) -> Vec<NormalizedEvent> {
    answer.splice(0..0, shown);
    answer
}

/// Runs `scenario` with both display lanes, over a provider that orders its messages when
/// `ordered`: the plain lane's events, the ordered lane's, and the run.
async fn watched(
    scenario: &Scenario,
    ordered: bool,
) -> (Vec<DisplayEvent>, Vec<DisplayEvent>, Outcome) {
    let (out, mut events) = mpsc::channel(4096);
    let sink = Arc::new(OrderedOut::default());
    let outcome = BLOCK_ORDER
        .scope(
            ordered,
            ORDERED_OUT.scope(
                Arc::clone(&sink),
                DISPLAY_OUT.scope(out, on_contract(new_loop(scenario))),
            ),
        )
        .await;
    let plain = display_events(&mut events);
    let ordered = std::mem::take(&mut *sink.0.lock().unwrap())
        .into_iter()
        .map(|mut event| {
            event.set_mid(None);
            event
        })
        .collect();
    (plain, ordered, outcome)
}

/// The words of `events` by part, after checking that no text delta is empty.
fn words(events: &[DisplayEvent]) -> std::collections::BTreeMap<u64, String> {
    let mut parts = std::collections::BTreeMap::<u64, String>::new();
    for event in events {
        if let (Some(part), Some(delta)) = (event.part(), event.delta()) {
            assert!(!delta.is_empty(), "an empty delta went out: {events:?}");
            parts.entry(part).or_default().push_str(delta);
        }
    }
    parts
}

fn resets(events: &[DisplayEvent]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, DisplayEvent::DisplayReset))
        .count()
}

/// The kind and order of each block `events` announces.
fn starts(events: &[DisplayEvent]) -> Vec<(u32, &str)> {
    events
        .iter()
        .filter_map(|event| match event {
            DisplayEvent::BlockStarted { order, kind, .. } => Some((*order, kind.as_str())),
            _ => None,
        })
        .collect()
}

/// The text of each stored assistant message's first block.
fn stored(outcome: &Outcome) -> Vec<String> {
    named(outcome, "Assistant")
        .iter()
        .map(|record| {
            record["message"]["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

/// `text` as a run that starts now serves it.
fn served(text: &str) -> String {
    use broca_protocol::tags::{exposed_model_text, ReplyCleaning};
    let rule = if writes_reply_cleaning_6() {
        ReplyCleaning::SECTION_SIGNS
    } else {
        ReplyCleaning::LEGACY
    };
    exposed_model_text(Some(rule), text).into_owned()
}

/// A reply that copied its number, split inside it, and another number later: each lane is
/// given exactly the served text, with no reset, whether the provider orders its messages or
/// not. The run stores what the model wrote.
#[tokio::test]
async fn a_copied_number_is_never_shown_live() {
    let written = WRITTEN.concat();
    for ordered in [false, true] {
        let scenario = compacted_scenario(vec![streaming(
            WRITTEN.map(|text| delta(0, text)),
            text_step("a1", &written),
        )]);
        let (plain, announced, outcome) = watched(&scenario, ordered).await;
        for (lane, events) in [("plain", &plain), ("ordered", &announced)] {
            assert_eq!(
                words(events),
                [(0, served(&written))].into(),
                "{lane}, ordered {ordered}"
            );
            assert_eq!(resets(events), 0, "{lane}, ordered {ordered}: {events:?}");
        }
        assert_eq!(plain[0].delta(), Some("The entry"), "{plain:?}");
        let blocks: &[(u32, &str)] = if ordered { &[(0, "text")] } else { &[] };
        assert_eq!(starts(&announced), blocks);
        assert_eq!(stored(&outcome), [written.as_str()]);
    }
}

/// A text part that is only a number shows no words, and the call after it keeps its place: the
/// ordered lane announces both blocks as the message stores them.
#[tokio::test]
async fn a_text_of_only_a_number_shows_no_words() {
    let mut input = DisplayEvent::ToolInputDelta {
        mid: None,
        part: None,
        tool_call_id: ToolCallId("c1".into()),
        tool_name: Some("read".into()),
        delta: r#"{"path":"a"}"#.into(),
    };
    input.set_part(1);
    for ordered in [false, true] {
        let scenario = compacted_scenario(vec![
            streaming(
                [
                    delta(0, "§57"),
                    delta(0, "§"),
                    NormalizedEvent::Display(input.clone()),
                ],
                answer(
                    "a1",
                    vec![
                        ContentBlock::Text {
                            text: "§57§".into(),
                        },
                        call("c1", "read", json!({"path": "a"})),
                    ],
                    FinishReason::ToolCalls,
                ),
            ),
            text_step("a2", "done"),
        ]);
        let (plain, announced, outcome) = watched(&scenario, ordered).await;
        assert_eq!(plain, std::slice::from_ref(&input), "ordered {ordered}");
        assert_eq!(
            words(&announced),
            [(1, r#"{"path":"a"}"#.to_owned())].into(),
            "ordered {ordered}: {announced:?}"
        );
        assert_eq!(resets(&announced), 0, "ordered {ordered}: {announced:?}");
        if ordered {
            assert_eq!(starts(&announced)[..2], [(0, "text"), (1, "tool_call")]);
        }
        assert_eq!(stored(&outcome)[0], "§57§");
    }
}

/// A call the provider announced and then left out of the message withdraws the ordered lane's
/// announcements: the message streams there again as it is stored, its text cleaned.
#[tokio::test]
async fn a_dropped_block_streams_the_cleaned_answer_again() {
    let written = "§57481§ The entry";
    let start = |order, kind: &str| {
        NormalizedEvent::Display(DisplayEvent::BlockStarted {
            mid: None,
            order,
            kind: kind.into(),
            tool_call_id: None,
            name: None,
        })
    };
    let scenario = compacted_scenario(vec![streaming(
        [start(0, "text"), delta(0, written), start(1, "tool_call")],
        text_step("a1", written),
    )]);
    let (plain, announced, _) = watched(&scenario, true).await;
    assert_eq!(words(&plain), [(0, "The entry".to_owned())].into());
    assert_eq!(resets(&plain), 0, "{plain:?}");
    let reset = announced
        .iter()
        .position(|event| matches!(event, DisplayEvent::DisplayReset))
        .expect("the ordered lane withdraws the dropped block");
    let again = &announced[reset + 1..];
    assert_eq!(resets(again), 0, "{announced:?}");
    assert_eq!(starts(again), [(0, "text")]);
    assert_eq!(words(again), [(0, "The entry".to_owned())].into());
}

/// A reply cut at a section number: the words held back while the number was undecided are
/// shown once the message is complete.
#[tokio::test]
async fn words_held_back_at_a_cut_are_shown() {
    let mut last = text_step("a1", "as in §12.5");
    for event in &mut last {
        if let NormalizedEvent::Control(ProviderControl::Finished { finish_reason, .. }) = event {
            *finish_reason = FinishReason::Length;
        }
    }
    let scenario = compacted_scenario(vec![streaming(
        [delta(0, "as in §12"), delta(0, ".5")],
        last,
    )]);
    let shown = if writes_reply_cleaning_6() {
        "as in §12.5"
    } else {
        "as in 12.5"
    };
    for ordered in [false, true] {
        let (plain, announced, _) = watched(&scenario, ordered).await;
        for events in [&plain, &announced] {
            assert_eq!(words(events), [(0, shown.to_owned())].into());
            assert_eq!(resets(events), 0, "{events:?}");
        }
    }
}

/// A run whose replies are served as written streams the provider's own events: a plan without
/// part numbers, and one whose final text answers a structured-output schema.
#[tokio::test]
async fn a_reply_served_as_written_streams_as_written() {
    let written = WRITTEN.concat();
    let steps = vec![streaming(
        WRITTEN.map(|text| delta(0, text)),
        text_step("a1", &written),
    )];
    let expected: Vec<DisplayEvent> = WRITTEN
        .map(|text| match delta(0, text) {
            NormalizedEvent::Display(event) => event,
            _ => unreachable!(),
        })
        .into();
    let mut unnumbered = compacted_scenario(steps.clone());
    unnumbered.manifest = None;
    let (plain, announced, _) = watched(&unnumbered, false).await;
    assert_eq!(plain, expected);
    assert_eq!(announced, expected);

    let numbered = compacted_scenario(steps);
    let (plain, announced, _) = STRUCTURED
        .scope(Some(strict("final_text")), watched(&numbered, false))
        .await;
    assert_eq!(plain, expected);
    assert_eq!(announced, expected);
}

/// [`compacted_scenario`] whose plan also names the harness's hook provider.
fn hooked(text: &str) -> Scenario {
    let mut scenario = compacted_scenario(vec![streaming([delta(0, text)], text_step("a1", text))]);
    let mut manifest = hooked_manifest(&scenario.tools).as_ref().clone();
    let mut plan: Value = serde_json::from_str(manifest.plan.as_json_text()).unwrap();
    plan["compaction_item"] = json!({"provider": "compactor", "preset": "head", "params": {}});
    plan["composition"] = json!({});
    plan["render_tags"] = json!(true);
    manifest.plan = broca_records::record::OpaqueJson::from_json_text(plan.to_string()).unwrap();
    scenario.manifest = Some(Arc::new(manifest));
    scenario
}

/// A hook's edit of the stored answer that reads don't show (it added notation) leaves the live
/// words standing. One they do show resets each lane once and streams the answer again, cleaned.
#[tokio::test]
async fn only_an_edit_a_read_shows_streams_the_answer_again() {
    for ordered in [false, true] {
        let (plain, announced, outcome) = watched(&hooked("§5§ Done, number me"), ordered).await;
        assert_eq!(stored(&outcome), ["§5§ Done, number me §9§"]);
        for events in [&plain, &announced] {
            assert_eq!(words(events), [(0, "Done, number me".to_owned())].into());
            assert_eq!(resets(events), 0, "{events:?}");
        }

        let (plain, announced, _) = watched(&hooked("§5§ Done, review me"), ordered).await;
        for events in [&plain, &announced] {
            assert_eq!(resets(events), 1, "{events:?}");
            let at = events
                .iter()
                .position(|event| matches!(event, DisplayEvent::DisplayReset))
                .unwrap();
            assert_eq!(
                words(&events[at..]),
                [(
                    0,
                    "Done, review me [reviewed by the harness hook]".to_owned()
                )]
                .into()
            );
        }
    }
}
