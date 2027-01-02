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
    assert_eq!(
        run.compaction_plan_version,
        broca_session_loop::compaction::recorded_plan_version(true)
    );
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
    let enabled = broca_session_loop::compaction::writes_reply_cleaning_6();
    let new_rule = enabled.then_some(ReplyCleaning::SECTION_SIGNS);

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
    assert_eq!(reply_rules(&completed.records), [new_rule, new_rule, None]);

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
    assert_eq!(
        second.compaction_plan_version,
        Some(if enabled { 6 } else { 5 })
    );
    second.compaction_plan_version = Some(6);
    let resumed = Box::pin(new_source(&next, Some(start), next.steps.clone())).await;
    assert_eq!(
        reply_rules(&resumed.records),
        [new_rule, Some(ReplyCleaning::SECTION_SIGNS), None]
    );
    let first = if enabled {
        "§ 433 BGB and other text"
    } else {
        "433 BGB and  other text"
    };
    assert_eq!(sent_reply_text(&completed.outcome.requests[0]), [first]);
    assert_eq!(sent_reply_text(&resumed.outcome.requests[0]), [first]);
    assert_eq!(
        sent_reply_text(&resumed.outcome.requests[1]),
        [first, "§ 433 BGB and other text"]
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

#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[tokio::test]
async fn paused_plan_five_keeps_its_rule_and_request_bytes_after_the_writer_is_enabled() {
    const BEFORE: &str = "BROCA_REPLY_CLEANING_PAUSE_BEFORE";
    const CUT: &str = "BROCA_REPLY_CLEANING_PAUSE_CUT";
    const RESULT: &str = "PAUSED_PLAN_FIVE=";
    if std::env::var_os(BEFORE).is_none() && std::env::var_os(CUT).is_none() {
        let name = module_path!().split_once("::").unwrap().1;
        let test = format!(
            "{name}::paused_plan_five_keeps_its_rule_and_request_bytes_after_the_writer_is_enabled"
        );
        let command = || {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command.args(["--exact", &test, "--nocapture"]);
            command
        };
        let before = command()
            .env(BEFORE, "1")
            .env("BROCA_TEST_HOOKS_REPLY_CLEANING_V1", "0")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&before.stdout);
        assert!(
            before.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&before.stderr)
        );
        let cut = stdout
            .lines()
            .find_map(|line| line.strip_prefix(RESULT))
            .unwrap();
        let after = command()
            .env(CUT, cut)
            .env("BROCA_TEST_HOOKS_REPLY_CLEANING_V1", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&after.stdout);
        assert!(
            after.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&after.stderr)
        );
        return;
    }

    #[derive(serde::Serialize, serde::Deserialize)]
    struct Paused {
        records: Vec<(u32, Vec<u8>)>,
        parts: Vec<([u8; 32], Vec<u8>)>,
        request: Vec<u8>,
    }
    on_contract(Box::pin(async {
        let step = answer(
            "a1",
            vec![
                ContentBlock::Text {
                    text: SECTION_REPLY.into(),
                },
                call("c2", "read", json!({"path":"a"})),
            ],
            FinishReason::ToolCalls,
        );
        let done = text_step("a2", SECTION_REPLY);
        let scenario = compacted_scenario(vec![step, done.clone()]);
        if std::env::var_os(BEFORE).is_some() {
            assert!(!broca_session_loop::compaction::writes_reply_cleaning_6());
            let baseline = new_source(&scenario, None, scenario.steps.clone()).await;
            let before_step = baseline
                .records
                .iter()
                .position(|record| matches!(record, Record::StepStart(step) if step.step_id == 2))
                .unwrap();
            let mut cut = baseline.cut(before_step);
            cut.records
                .push(Record::Pause(broca_session_store::record::Pause {
                    run_id: "r1".into(),
                    reason: PauseReason::Restart,
                    ts_ms: None,
                    error: None,
                    account_limit: None,
                    spend_limit: None,
                    unsettled: None,
                    routing_admission: None,
                }));
            assert_eq!(plan_versions(&cut.records), [Some(5)]);
            assert_eq!(reply_rules(&cut.records), [None]);
            let paused = Paused {
                records: cut
                    .records
                    .iter()
                    .map(|record| (record.kind(), record.encode_body()))
                    .collect(),
                parts: cut
                    .parts
                    .into_iter()
                    .map(|(digest, body)| (digest.0, body))
                    .collect(),
                request: serde_json::to_vec(&baseline.outcome.requests[1]).unwrap(),
            };
            println!("{RESULT}{}", serde_json::to_string(&paused).unwrap());
        } else {
            assert!(broca_session_loop::compaction::writes_reply_cleaning_6());
            let Paused {
                records,
                parts,
                request,
            } = serde_json::from_str(&std::env::var(CUT).unwrap()).unwrap();
            let start = Start {
                records: records
                    .into_iter()
                    .map(|(kind, bytes)| Record::decode(kind, &bytes).unwrap())
                    .collect(),
                parts: parts
                    .into_iter()
                    .map(|(digest, bytes)| (broca_session_store::codec::Digest(digest), bytes))
                    .collect(),
                converted: false,
                snapshot: None,
            };
            let resumed = new_source(&scenario, Some(start), vec![done]).await;
            assert_eq!(plan_versions(&resumed.records), [Some(5)]);
            assert_eq!(reply_rules(&resumed.records), [None, None]);
            assert_eq!(resumed.outcome.requests.len(), 1);
            assert_eq!(
                serde_json::to_vec(&resumed.outcome.requests[0]).unwrap(),
                request
            );
        }
    }))
    .await;
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
fn plan_versions(records: &[Record]) -> Vec<Option<u32>> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::RunStart(start) => Some(start.compaction_plan_version),
            _ => None,
        })
        .collect()
}
