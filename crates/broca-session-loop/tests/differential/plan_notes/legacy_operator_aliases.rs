use super::*;

#[tokio::test]
async fn legacy_operator_aliases_interrupt_resume_without_a_provider_send() {
    let model = ModelHandle::new("openai", "gpt-4o");
    let mut blob = serde_json::to_value(broca_provider::families::openai_responses_frozen_config(
        "gpt-4o",
    ))
    .unwrap();
    blob["tool_name_aliases"] = json!({"read": "client_read"});
    let frozen: FrozenRenderConfig = serde_json::from_value(blob).unwrap();
    assert_eq!(frozen.tool_name_aliases["read"], "client_read");
    ROUTE
        .scope(
            (model, frozen),
            Box::pin(async {
                let scenario = reader_scenario(vec![text_step("a1", "original answer")]);
                let old = new_source(&scenario, None, scenario.steps.clone()).await;
                let through = old
                    .records
                    .iter()
                    .position(|record| matches!(record, Record::StepStart(_)))
                    .unwrap();
                let start = Start {
                    records: old.records[..=through].to_vec(),
                    parts: old.parts,
                    snapshot: None,
                    converted: false,
                };
                let resumed = new_source(&scenario, Some(start), scenario.steps.clone()).await;
                assert!(resumed.outcome.requests.is_empty());
                assert!(resumed.records.iter().any(|record| matches!(record, Record::RunEnd(end)
                    if end.error.as_ref().is_some_and(|error| {
                        let error = error.parse();
                        error["provider_code"] == "frozen_render_config_unverifiable"
                            && error["message"].as_str().is_some_and(|message| message.contains("operator tool-name aliases"))
                    }))));
            }),
        )
        .await;
}
