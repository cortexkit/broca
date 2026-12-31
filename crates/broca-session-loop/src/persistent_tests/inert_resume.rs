use super::*;

#[tokio::test]
async fn held_guard_at_loop_entry_refuses_before_seeding_or_appending() {
    let ran = run_frozen(
        broca_provider::families::openai_responses_chatgpt_frozen_config("m"),
        vec![finished(
            vec![ContentBlock::Text {
                text: "done".into(),
            }],
            FinishReason::Stop,
        )],
        Vec::new(),
    )
    .await;
    assert_eq!(ran.reason, RunFinishReason::Completed);
    let (addr, triple, deployment) = chat();
    let mut cut = Session::create(MemoryBackend::default(), addr, triple, &deployment, false)
        .await
        .unwrap();
    for (_, mut record) in ran.session.open_log_records().await.unwrap() {
        match &mut record {
            Record::RunStart(start) => start.refuse_spend_limit = Some(true),
            Record::WriterOpened(_) => continue,
            Record::RunEnd(_) => break,
            _ => {}
        }
        cut.append(&[record], true).await.unwrap();
    }
    assert!(cut.operations.run.as_ref().unwrap().natural_end.is_some());
    let next_seq = cut.next_seq();
    let provider = done_model(ran.admission.render_config.as_ref().clone());
    let tools = StubToolPlane::new();
    let seams = seams(&provider, &now_ms, (&tools, None));
    assert!(matches!(
        crate::run::resume(&mut cut, &ran.parts, &seams).await,
        Err(crate::LoopError::Held)
    ));
    assert_eq!(cut.next_seq(), next_seq);
    assert!(provider.asked.lock().unwrap().is_empty());
}
