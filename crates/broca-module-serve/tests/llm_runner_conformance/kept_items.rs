//! Live catalog conditions for sessions that refresh an optional tool item.

use super::*;
use cortexkit_role_llm_runner_conformance::{KeptItemsCatalog, KeptItemsFixture};
use subc_client_rs::{HandlerOutcome, ModuleStopHandle};

const REMOVABLE: &str = "conformance-kept-removable";

#[derive(Default)]
pub(super) struct Catalogs {
    sessions: Mutex<HashMap<String, (KeptItemsFixture, KeptItemsCatalog)>>,
    removable: tokio::sync::Mutex<Option<(ModuleStopHandle, tokio::task::JoinHandle<()>)>>,
}

impl Catalogs {
    pub(super) fn record_fetch(&self, module: &str, session: &str) -> Option<KeptItemsCatalog> {
        let sessions = self.sessions.lock().unwrap();
        let (fixture, outcome) = sessions.get(session)?;
        if fixture.provider != module {
            return None;
        }
        fixture.record_fetch();
        Some(*outcome)
    }
}

pub(super) async fn configure(
    subject: &BrocaSubject,
    session: &str,
    outcome: KeptItemsCatalog,
) -> Result<Option<KeptItemsFixture>, HarnessError> {
    use KeptItemsCatalog::*;
    let catalogs = &subject.shared.kept_items;
    let provider = if session.starts_with("cf-kept_items_unknown_module-") {
        // The ordinary provider is shared by other sessions. Disconnect only this registration.
        let path = subject
            .shared
            .fixture_connections
            .current()
            .ok_or_else(|| HarnessError::new("no daemon for the removable provider"))?;
        let mut removable = catalogs.removable.lock().await;
        if outcome == UnknownModule {
            let (stop, task) = removable
                .take()
                .ok_or_else(|| HarnessError::new("the removable provider was not registered"))?;
            stop.stop();
            task.await.map_err(|e| HarnessError::new(e.to_string()))?;
            wait_until_unknown(&path, &subject.raw_bind_identity(session)).await?;
        } else if removable.is_none() {
            *removable = Some(
                subject
                    .start_stoppable_tool_provider(&path, REMOVABLE)
                    .await?,
            );
        }
        REMOVABLE
    } else if outcome == UnknownModule {
        return Ok(None);
    } else {
        TOOL_MODULE
    };

    let mut sessions = catalogs.sessions.lock().unwrap();
    let (fixture, current) = sessions.entry(session.into()).or_insert_with(|| {
        let mut fields = subject
            .send_fields_with_plan(session, true, &Map::new())
            .expect("the scripted provider has a plan");
        let plan = &mut fields["plan"];
        plan["tool_items"][0]["provider"] = json!(provider);
        plan["tool_items"][0]["optional"] = json!(true);
        plan["composition"]["providers"][0]["provider"] = json!(provider);
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .expect("the optional provider composition digests")
        );
        plan["system_text_items"] = json!([{
            "provider": provider, "preset": "conformance", "optional": true,
            "params": {"session": session},
        }]);
        (KeptItemsFixture::new(provider, fields), outcome)
    });
    *current = outcome;
    Ok(Some(fixture.clone()))
}

async fn wait_until_unknown(
    path: &Path,
    identity: &broca_protocol::BindIdentity,
) -> Result<(), HarnessError> {
    let connection = SubcConnection::connect(path)
        .await
        .map_err(|e| HarnessError::new(format!("connecting to verify provider removal: {e}")))?;
    broca_test_support::wait_until("daemon no longer knows the removable provider", || async {
        match connection
            .route_open_tool_provider_v1(REMOVABLE, identity, None)
            .await
        {
            Err(error) if error.code() == Some("unknown_module") => Ok(()),
            Err(error) => Err(format!("daemon still knows the provider: {error}")),
            Ok(route) => {
                let _ = connection.route_close(&route).await;
                Err("daemon still routes to the provider".into())
            }
        }
    })
    .await;
    Ok(())
}

pub(super) async fn refuse(outcome: Option<KeptItemsCatalog>) -> Option<HandlerOutcome> {
    use KeptItemsCatalog::*;
    match outcome? {
        StoreDamaged => Some(HandlerOutcome::ErrorWithDetail {
            code: "store_damaged".into(),
            message: "The catalog store is damaged".into(),
            detail: json!({"retryable": false}),
        }),
        RefusePreset => Some(HandlerOutcome::ErrorWithDetail {
            code: "invalid_params".into(),
            message: "The catalog does not have that preset".into(),
            detail: json!({"field": "preset", "retryable": false}),
        }),
        // The live provider sends nothing; the runner's optional-tool budget ends the fetch.
        Timeout => std::future::pending().await,
        _ => None,
    }
}

pub(super) fn edit_answer(outcome: Option<KeptItemsCatalog>, answer: &mut Value) {
    if outcome == Some(KeptItemsCatalog::WithoutTool) {
        answer["tools"] = json!([]);
        if answer["system_text"].is_object() {
            answer["system_text"]["tool_names"] = json!([]);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_tools_later_refusal_comes_from_the_provider() {
    use cortexkit_role_llm_runner_conformance::{
        ScriptedToolCall, ScriptedToolOutcome, ScriptedTurn,
    };

    for (name, env) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        if !sibling_bin(name, env).exists() {
            assert!(!require_subc(), "the live fixture requires {name}");
            println!("SKIP: {name} is missing");
            return;
        }
    }
    let scratch = broca_test_support::scratch_root()
        .join(format!("broca-kept-call-refusal-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    std::fs::create_dir_all(&scratch).unwrap();
    let subject = BrocaSubject::new(&scratch).await;
    let session = "kept-call-refusal";
    let call = ScriptedToolCall {
        tool_call_id: "kept-refusal".into(),
        tool: SCRIPTED_TOOL.into(),
        arguments: json!({"marker": "kept-call-refusal"}),
        result: Value::Null,
        hold: false,
    };
    let provider_message = "The provider refused this particular call";
    subject
        .install_script(
            session,
            Script {
                turns: vec![
                    ScriptedTurn::new(vec![ScriptedPart::Text("first answer".into())]),
                    ScriptedTurn::new(vec![ScriptedPart::ToolCall(call.clone())]),
                    ScriptedTurn::new(vec![ScriptedPart::Text("after refusal".into())]),
                ],
            },
        )
        .await
        .unwrap();
    subject
        .set_scripted_tool_outcome(
            session,
            &call.arguments,
            ScriptedToolOutcome::ProviderError {
                message: provider_message.into(),
            },
        )
        .await
        .unwrap();
    let live = subject.spawn(&scratch.join("root")).await.unwrap();
    let route = subject
        .session_route(&live, session, &subject.owner_stamp())
        .await
        .unwrap();
    let ask = |method: &'static str, params| {
        let route = &route;
        async move {
            match route.request(method, params).await.unwrap() {
                Reply::Response(body) => body,
                Reply::Error(error) => panic!("{method}: {}: {}", error.code, error.message),
            }
        }
    };
    let wait = |run: Value| async move {
        broca_test_support::wait_until("the kept-items run completes", || async {
            let result = ask("run.result", json!({"run_id": run["run_id"]})).await;
            if result["state"] == "completed" {
                Ok(())
            } else {
                Err(result.to_string())
            }
        })
        .await;
    };

    let fixture = configure(&subject, session, KeptItemsCatalog::Available)
        .await
        .unwrap()
        .unwrap();
    let mut fields = Value::Object(fixture.first_send_fields);
    fields["prompt"] = json!("first prompt");
    fields["send_id"] = json!("kept-open");
    wait(ask("session.send", fields.clone()).await).await;
    configure(&subject, session, KeptItemsCatalog::StoreDamaged)
        .await
        .unwrap()
        .unwrap();
    fields["plan"]["refresh_generation_marker"] = json!(1);
    let refreshed = ask(
        "session.refresh",
        json!({
            "generation": 1, "policy": "immediately", "plan": fields["plan"],
        }),
    )
    .await;
    assert_eq!(refreshed["accepted_generation"], 1);
    let mut next = Value::Object(subject.send_fields(session, false));
    next["prompt"] = json!("call the tool");
    next["send_id"] = json!("kept-after-refresh");
    wait(ask("session.send", next).await).await;

    let baseline = ask("session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert_eq!(subject.tool_invocations(&call.arguments).await, 1);
    let requests = subject.model_requests(session).await.unwrap();
    assert_eq!(requests[1].tool_definitions, requests[0].tool_definitions);
    assert_eq!(requests[1].system_text, requests[0].system_text);
    assert!(requests[2].tool_results.iter().any(|result| {
        result.tool_call_id == call.tool_call_id
            && result.is_error
            && result.text.contains(provider_message)
    }));

    drop(route);
    drop(live);
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}
