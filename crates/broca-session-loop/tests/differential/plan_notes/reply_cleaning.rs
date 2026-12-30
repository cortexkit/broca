use super::*;
use broca_protocol::tags::ReplyCleaning;

const SECTION_REPLY: &str = "§12§ §5";

#[tokio::test]
async fn live_reply_uses_the_cleaning_rule_of_the_resumed_six_run() {
    on_contract(Box::pin(async {
        let (scenario, start) = admitted_six().await;
        let (out, mut events) = mpsc::channel(64);
        let source = DISPLAY_OUT
            .scope(
                out,
                Box::pin(new_source(&scenario, Some(start), scenario.steps.clone())),
            )
            .await;
        assert_eq!(
            reply_rules(&source.records),
            [Some(ReplyCleaning::SECTION_SIGNS)]
        );
        let shown: String = raw_display_events(&mut events)
            .into_iter()
            .filter_map(|event| match event {
                DisplayEvent::TextDelta {
                    delta,
                    tool_call_id: None,
                    ..
                } => Some(delta),
                _ => None,
            })
            .collect();
        assert_eq!(
            shown, "§5",
            "the live reply preserves the stored section reference"
        );
    }))
    .await;
}

#[tokio::test]
async fn new_run_runner_checkpoint_counts_the_previous_runs_cleaned_reply() {
    on_contract(Box::pin(async {
        let (scenario, start) = admitted_six().await;
        let source = Box::pin(new_source(&scenario, Some(start), scenario.steps.clone())).await;
        let next = compacted_scenario(vec![text_step("a2", "done")]);
        let next = FRESH_RUN
            .scope(
                "r2",
                Box::pin(new_source(
                    &next,
                    Some(source.cut(source.records.len())),
                    next.steps.clone(),
                )),
            )
            .await;
        let input = next
            .records
            .iter()
            .find_map(|record| match record {
                Record::EntryFacts(facts)
                    if facts.run_id.as_deref() == Some("r2") && !facts.native =>
                {
                    Some(facts)
                }
                _ => None,
            })
            .expect("the new run recorded its input");
        assert_eq!(
            input.runner_tag_base,
            Some(2),
            "the previous input and its section reference both took a number"
        );
    }))
    .await;
}

async fn admitted_six() -> (Scenario, Start) {
    let mut step = text_step("a1", SECTION_REPLY);
    step.insert(0, text_delta("a1", SECTION_REPLY));
    let scenario = compacted_scenario(vec![step]);
    let written = Box::pin(new_source(&scenario, None, scenario.steps.clone())).await;
    let before = written
        .records
        .iter()
        .position(|record| matches!(record, Record::StepStart(_)))
        .unwrap();
    let mut start = written.cut(before);
    start.snapshot = None;
    let run = start
        .records
        .iter_mut()
        .find_map(|record| match record {
            Record::RunStart(run) => Some(run),
            _ => None,
        })
        .unwrap();
    assert_eq!(run.compaction_plan_version, Some(5));
    run.compaction_plan_version = Some(6);
    (scenario, start)
}

#[tokio::test]
async fn resumed_plan_six_stamps_only_replies_with_different_cleaned_bytes() {
    on_contract(Box::pin(mixed_runs())).await;
}

async fn on_contract(body: impl std::future::Future<Output = ()>) {
    LAYOUT
        .scope(
            Some(RECORDED_PLAN_VERSION),
            COMPACTION.scope(
                Some(Arc::new(CompactionScript {
                    context_limit: 100_000,
                    rides: Vec::new(),
                })),
                body,
            ),
        )
        .await;
}

use broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION;

async fn mixed_runs() {
    const WRITTEN: &str = "§ 433 BGB and §12§ other text";

    let first = compacted_scenario(vec![text_step("a1", WRITTEN)]);
    let first = new_source(&first, None, first.steps.clone()).await;
    let next = compacted_scenario(vec![
        answer(
            "a2",
            vec![
                ContentBlock::Text {
                    text: WRITTEN.into(),
                },
                call("c2", "read", json!({"path":"a"})),
            ],
            FinishReason::ToolCalls,
        ),
        text_step("a3", "§12§ unchanged"),
    ]);
    let completed = FRESH_RUN
        .scope(
            "r2",
            Box::pin(new_source(
                &next,
                Some(first.cut(first.records.len())),
                next.steps.clone(),
            )),
        )
        .await;
    assert_eq!(reply_rules(&completed.records), [None, None, None]);

    // Keep the new run's admission, before it wrote a reply. This is the start a later writer
    // could have left behind. Resuming it must not use the version this build admits today.
    let before_step = completed
        .records
        .iter()
        .enumerate()
        .skip(first.records.len())
        .find_map(|(at, record)| matches!(record, Record::StepStart(_)).then_some(at))
        .unwrap();
    let mut start = completed.cut(before_step);
    start.snapshot = None;
    let Record::RunStart(second) = start
        .records
        .iter_mut()
        .rev()
        .find(|record| matches!(record, Record::RunStart(_)))
        .unwrap()
    else {
        unreachable!()
    };
    assert_eq!(second.compaction_plan_version, Some(5));
    second.compaction_plan_version = Some(6);
    let resumed = Box::pin(new_source(&next, Some(start), next.steps.clone())).await;
    assert_eq!(
        reply_rules(&resumed.records),
        [None, Some(ReplyCleaning::SECTION_SIGNS), None]
    );
    let legacy = sent_reply_text(&completed.outcome.requests[0]);
    assert_eq!(legacy, ["433 BGB and  other text"]);
    assert_eq!(sent_reply_text(&resumed.outcome.requests[0]), legacy);
    assert_eq!(
        sent_reply_text(&resumed.outcome.requests[1]),
        ["433 BGB and  other text", "§ 433 BGB and other text"]
    );
}

fn reply_rules(records: &[Record]) -> Vec<Option<ReplyCleaning>> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::EntryFacts(facts) if facts.clean_reply => Some(facts.reply_cleaning),
            _ => None,
        })
        .collect()
}

fn sent_reply_text(request: &CallOptions) -> Vec<&str> {
    request
        .prompt
        .iter()
        .filter(|message| message.role == Role::Assistant)
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::Text { text } => Some(text.split_once("§ ").expect("a numbered reply").1),
            _ => None,
        })
        .collect()
}
