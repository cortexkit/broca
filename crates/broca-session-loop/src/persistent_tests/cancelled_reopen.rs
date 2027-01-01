use super::*;
use broca_session_store::record::{CallOutcome, CancelPoint, CancelRequest};
use serde_json::json;

#[tokio::test]
async fn stop_now_on_reopen_ignores_renderer_drift_and_preserves_unknown_tool_outcomes() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut parts = MemoryParts::default();
    let tools = StubToolPlane::new().with_canned_text("read", "answer");
    let asks = Asks {
        frozen: broca_provider::families::openai_responses_chatgpt_frozen_config("m"),
        steps: vec![
            finished(vec![read_call("c1")], FinishReason::ToolCalls),
            finished(
                vec![ContentBlock::Text {
                    text: "done".into(),
                }],
                FinishReason::Stop,
            ),
        ],
        before: Vec::new(),
        offered: vec![json!({"name":"read", "description":"", "input_schema":{"type":"object"}})],
    };
    let (source, _, finished, admission) = run_on(
        backend,
        &mut parts,
        asks,
        &now_ms,
        Default::default(),
        None,
        (&tools, None),
    )
    .await;
    assert_eq!(finished.reason, RunFinishReason::Completed);
    let records = source.open_log_records().await.unwrap();
    source.close().await.unwrap();
    for dispatched in [false, true] {
        let last = records
            .iter()
            .position(|(_, record)| {
                if dispatched {
                    matches!(record, Record::ToolIntent(intent) if intent.tool_call_id.0 == "c1")
                } else {
                    matches!(record, Record::StepStart(_))
                }
            })
            .expect("the source run reached the chosen cut");
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let (addr, triple, deployment) = chat();
        let mut cut = Session::create(backend, addr.clone(), triple.clone(), &deployment, false)
            .await
            .unwrap();
        for (_, record) in &records[..=last] {
            if !matches!(record, Record::WriterOpened(_)) {
                cut.append(std::slice::from_ref(record), true)
                    .await
                    .unwrap();
            }
        }
        cut.append(
            &[Record::CancelRequest(CancelRequest {
                run_id: admission.run_id.clone(),
                at: CancelPoint::Now,
                reason: None,
            })],
            true,
        )
        .await
        .unwrap();
        cut.seal(None, now_ms()).await.unwrap();
        cut.close().await.unwrap();

        let mut reopened = Session::load(backend, addr, &triple, &deployment)
            .await
            .unwrap();
        assert_eq!(
            reopened.operations.run.as_ref().unwrap().cancel,
            Some(CancelPoint::Now)
        );
        let provider = done_model(json!({"render_config":"different"}));
        let seams = seams(&provider, &now_ms, (&tools, None));
        seams.cancel.cancel();
        let before = reopened.next_seq();
        let ended = crate::run::resume(&mut reopened, &parts, &seams)
            .await
            .unwrap();
        assert_eq!(
            ended.reason,
            RunFinishReason::Cancelled,
            "dispatched={dispatched}"
        );
        assert!(provider.asked.lock().unwrap().is_empty());
        assert!(reopened.conversation().open_tool_turn().is_none());
        let records = reopened.open_log_records().await.unwrap();
        let added: Vec<_> = records
            .iter()
            .filter(|(seq, _)| *seq >= before)
            .map(|(_, record)| record)
            .collect();
        assert!(
            !added.iter().any(|record| matches!(
                record,
                Record::Resumed(_)
                    | Record::AuthRefrozen(_)
                    | Record::ConfigRefrozen(_)
                    | Record::StepStart(_)
            )),
            "{added:?}"
        );
        let outcomes: Vec<_> = added
            .iter()
            .filter_map(|record| match record {
                Record::ToolOutcome(outcome) => {
                    Some((outcome.tool_call_id.0.as_str(), outcome.outcome))
                }
                _ => None,
            })
            .collect();
        let replies: Vec<_> = added
            .iter()
            .filter_map(|record| match record {
                Record::ToolReply(reply) => Some(reply.result.output.model_text()),
                _ => None,
            })
            .collect();
        if dispatched {
            assert_eq!(outcomes, [("c1", CallOutcome::Unknown)]);
            let [reply] = replies.as_slice() else {
                panic!("expected one unknown result")
            };
            assert!(reply.starts_with("outcome_unknown:"), "{reply}");
        } else {
            assert!(outcomes.is_empty());
            assert!(replies.is_empty());
        }
        reopened.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_stop_now_after_the_saved_natural_end_keeps_the_run_completed() {
    use broca_session_store::fold::operations::Resolution;

    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut parts = MemoryParts::default();
    let tools = StubToolPlane::new();
    let (source, _, finished, admission) = run_on(
        backend,
        &mut parts,
        Asks {
            frozen: broca_provider::families::openai_responses_chatgpt_frozen_config("m"),
            steps: vec![finished(
                vec![ContentBlock::Text {
                    text: "done".into(),
                }],
                FinishReason::Stop,
            )],
            before: Vec::new(),
            offered: Vec::new(),
        },
        &now_ms,
        Default::default(),
        None,
        (&tools, None),
    )
    .await;
    assert_eq!(finished.reason, RunFinishReason::Completed);
    let original = source.open_log_records().await.unwrap();
    source.close().await.unwrap();
    let answer = original
        .iter()
        .position(|(_, record)| matches!(record, Record::Assistant(_)))
        .unwrap();
    let step_end = original
        .iter()
        .position(|(_, record)| matches!(record, Record::StepEnd(_)))
        .unwrap();
    assert!(answer < step_end);
    for (stop_at, expected) in [
        (answer, RunFinishReason::Cancelled),
        (step_end + 1, RunFinishReason::Completed),
    ] {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let (addr, triple, deployment) = chat();
        let mut cut = Session::create(backend, addr.clone(), triple.clone(), &deployment, false)
            .await
            .unwrap();
        let mut records: Vec<_> = original[..=step_end]
            .iter()
            .map(|(_, record)| record.clone())
            .collect();
        records.insert(
            stop_at,
            Record::CancelRequest(CancelRequest {
                run_id: admission.run_id.clone(),
                at: CancelPoint::Now,
                reason: None,
            }),
        );
        records.retain(|record| !matches!(record, Record::WriterOpened(_)));
        cut.append(&records, true).await.unwrap();
        cut.seal(None, now_ms()).await.unwrap();
        cut.close().await.unwrap();
        let mut reopened = Session::load(backend, addr, &triple, &deployment)
            .await
            .unwrap();
        let run = reopened.operations.run.as_ref().unwrap();
        assert_eq!(
            run.resolution(),
            Resolution::Idle(RunFinishReason::Completed)
        );
        assert_eq!(run.cancel, Some(CancelPoint::Now));
        let provider = done_model(json!({"render_config":"different"}));
        let seams = seams(&provider, &now_ms, (&tools, None));
        seams.cancel.cancel();
        let finished = crate::run::resume(&mut reopened, &parts, &seams)
            .await
            .unwrap();
        assert_eq!(finished.reason, expected);
        assert!(provider.asked.lock().unwrap().is_empty());
        let records = reopened.open_log_records().await.unwrap();
        assert!(!records
            .iter()
            .any(|(_, record)| matches!(record, Record::Resumed(_))));
        assert!(
            matches!(records.last().map(|(_, record)| record), Some(Record::RunEnd(end)) if end.reason == expected)
        );
        reopened.close().await.unwrap();
    }
}
