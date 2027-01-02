use super::*;
use crate::record::{
    PartKind, RoutingAdmission, StepSpendPhase, StepSpendQuestion, StepSpendQuestionInput,
    StepStart,
};
use crate::setup::SetupStore;

const PRESENT: &str = "credential-first-sign-in";
const PARKED_AT: u64 = 1_900_000_235_000;

#[test]
#[ignore = "writes a parked key search for 0.4.306; set BROCA_ROLLBACK_OUT"]
fn write_parked_key_search_for_rollback() {
    let output = std::env::var_os("BROCA_ROLLBACK_OUT")
        .map(std::path::PathBuf::from)
        .expect("set BROCA_ROLLBACK_OUT to a new fixture directory");
    assert!(output.is_absolute());
    std::fs::create_dir(&output).expect("refusing to overwrite an existing fixture directory");
    block_on(async {
        for (name, cipher) in [
            ("plain", Cipher::None),
            ("encrypted", Cipher::XChaCha20Poly1305),
        ] {
            let root = output.join(name);
            std::fs::create_dir(&root).unwrap();
            let store = LocalBackend::for_state_root(root.join("session-store-durable"), &root);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let mut search = fixture(RUN, KeySearchStage::Asking);
            search.limited[0].credential_id = PRESENT.into();
            search.limited[0].limit = json!({"scope":"sign_in","id":PRESENT}).into();
            let mut params = search
                .question
                .as_ref()
                .unwrap()
                .validated_key_search()
                .unwrap()
                .params_json();
            params["other_key"] = json!({"admission_id": RUN, "limited_keys": [PRESENT]});
            search.question = Some(Box::new(
                RoutingAdmission::for_key_search(json!({
                    "auth_method":"apikey", "conversation_key_source":"session", "params":params,
                }))
                .unwrap(),
            ));
            let Record::RunStart(mut start) = run_start(RUN) else {
                unreachable!()
            };
            start.auth_selection = Some(json!({"credential_id":PRESENT, "auth_method":"apikey",
            "account_ref":"first-sign-in", "account_decision":{
                "path":"routed", "admission_id":RUN, "decision_id":"decision-first-sign-in",
                "conversation_key":"example-conversation",
            }}));
            start.run_choices = Some(json!({"config":{
                "tools":[], "tool_choice":broca_protocol::request::ToolChoice::Auto,
                "generation":broca_protocol::request::GenerationConfig::default(),
                "response_format":broca_protocol::request::ResponseFormat::default(),
                "context_epoch":0,
            }}));
            let setup_key = key.setup_key_for(cipher).unwrap();
            let (render, _) = SetupStore::new(&store, &setup_key)
                .put(PartKind::RenderConfig, br#"{"render_config":"stateless"}"#)
                .await
                .unwrap();
            start.setup.push(render);
            start.ts_ms = Some(PARKED_AT);
            start.written_at_ms = Some(PARKED_AT);
            let Record::Input(mut input) =
                super::super::input("Finish this turn on the present key.")
            else {
                unreachable!()
            };
            input.run_id = RUN.into();
            session
                .append(
                    &[
                        Record::RunStart(start),
                        Record::Input(input),
                        Record::StepStart(StepStart {
                            run_id: RUN.into(),
                            step_id: 1,
                            started_at_ms: Some(PARKED_AT),
                            steers: vec![],
                            answer_check: None,
                            mid: None,
                            account_ref: None,
                        }),
                    ],
                    true,
                )
                .await
                .unwrap();
            let precheck = StepSpendQuestion::new(
                StepSpendQuestionInput {
                    run_id: RUN.into(),
                    step_id: 1,
                    placement_id: RUN.into(),
                    issuer: "tracker".into(),
                    started_at_ms: PARKED_AT,
                    credential_id: PRESENT.into(),
                    phase: StepSpendPhase::Placement,
                },
                r#"{"card":"never","est_cost_nanos":42,"kind":"model"}"#,
            )
            .unwrap();
            search.terms = precheck.terms().clone();
            session
                .append(
                    &[
                        Record::StepSpendQuestion(Box::new(precheck)),
                        Record::KeySearch(Box::new(search)),
                    ],
                    true,
                )
                .await
                .unwrap();
            let Record::Pause(mut parked) = pause(RUN, PauseReason::SpendCheck) else {
                unreachable!()
            };
            parked.ts_ms = Some(PARKED_AT);
            session
                .append(&[Record::Pause(parked)], true)
                .await
                .unwrap();
            session.seal(None, PARKED_AT).await.unwrap();
            session.close().await.unwrap();
        }
    });
    println!("Parked key search rollback chats: {}", output.display());
}
