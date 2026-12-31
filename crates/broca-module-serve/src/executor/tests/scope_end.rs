//! A run that gave up its scope has only its end left, which is written without its account.

use super::*;
use broca_core::tool_plane::{
    BatchCtx, DispatchKey, DispatchResult, ProviderHeldLifecycle, ProviderHeldReply, ToolPlane,
    ToolPlaneError,
};
use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason, ToolCall};
use broca_protocol::ToolCallId;
use broca_session_loop::writer::Writer as _;
use broca_session_store::record::Record;

/// Holds the call `held`, and finds the run's scope gone when any other call is about to be sent.
struct Tools;

#[async_trait::async_trait]
impl ToolPlane for Tools {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &broca_core::ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    async fn dispatch(&self, _: &BatchCtx, _: &ToolCall) -> DispatchResult {
        DispatchResult::ScopeDrained {
            reason: "scope_not_live".into(),
            sent: false,
        }
    }

    async fn dispatch_keyed(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        key: DispatchKey<'_>,
    ) -> DispatchResult {
        if call.tool_call_id.0 != "held" {
            return self.dispatch(ctx, call).await;
        }
        let held = ProviderHeldReply {
            tool_call_id: call.tool_call_id.clone(),
            call_key: key.call_key.into(),
            module: "tools".into(),
            reason: "running".into(),
            detail_digest: None,
        };
        let recorder = key.held_recorder.expect("the batch records holds");
        recorder.sync_held(&held).await.unwrap();
        std::future::pending().await
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        Ok(())
    }
}

/// No late result comes. Keeps the calls whose providers were asked to stop.
#[derive(Default)]
struct Withdrawn(std::sync::Mutex<Vec<String>>);

#[async_trait::async_trait]
impl ProviderHeldLifecycle for Withdrawn {
    async fn wait(&self, _: &BatchCtx, _: &ToolCall, _: &ProviderHeldReply) -> DispatchResult {
        std::future::pending().await
    }

    async fn withdraw_after_scope_end(&self, call: &ProviderHeldReply) -> Result<(), String> {
        self.0.lock().unwrap().push(call.tool_call_id.0.clone());
        Ok(())
    }
}

fn step_with_calls(ids: &[&str]) -> Vec<broca_protocol::NormalizedEvent> {
    let content = ids
        .iter()
        .map(|id| {
            ContentBlock::ToolCall(ToolCall {
                thought_signature: None,
                provider_state: None,
                tool_call_id: ToolCallId((*id).into()),
                tool_name: "work".into(),
                input: serde_json::json!({}).into(),
            })
        })
        .collect();
    vec![
        broca_protocol::NormalizedEvent::Control(
            broca_protocol::ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: broca_protocol::MessageId("calls".into()),
                    content,
                },
            },
        ),
        broca_protocol::NormalizedEvent::Control(broca_protocol::ProviderControl::Finished {
            usage: Default::default(),
            finish_reason: FinishReason::ToolCalls,
            retries_used: 0,
        }),
    ]
}

/// broca was killed after the run gave up its scope and before it closed the call that a provider
/// held. At the next start the vault isn't ready. The run ends with its scope all the same, and the
/// provider is asked to stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_gave_up_its_scope_ends_while_the_vault_is_locked() {
    use broca_core::provider::StubProvider;

    let _catalog = install_deepseek_test_catalog();
    let root = fresh_vault_root("store-scope-end");
    let daemon = CapturingVaultDaemon::start(&root).await;
    daemon.refuse_scoped_reads_from_daemon(["module_reloading"; 2]);
    let server = resume_http_fixture().await;
    let executor = executor_with_capturing_vault(&root, &daemon)
        .await
        .with_provider_overrides(runtime_overrides(&server.url));

    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let mut req = drift_request(&root);
    req.model = broca_protocol::request::ModelHandle::new("deepseek", "alias-model");
    req.context_limit = Some(8192);
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![ContentBlock::Text {
            text: "hello".into(),
        }],
    )];
    req.tools = vec![serde_json::from_value(serde_json::json!({
        "name": "work", "description": "", "input_schema": {"type": "object"},
    }))
    .unwrap()];
    req.policy_allowed = ["work".to_owned()].into();
    req.scope = Some(broca_protocol::SessionScope {
        owner: broca_protocol::BindPrincipal::Reserved {
            module_id: "owner".into(),
        },
        scope_ref: "chat".into(),
        scope_epoch: 1,
        agent_id_frozen: false,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
    });

    // This process takes the run to its end. The next one is given only the first of its records,
    // up to where the kill is meant to have come.
    let mut session = store_session().await;
    let provider = StubProvider::new(vec![step_with_calls(&["held", "unsent"])]);
    let control = broca_core::run::RunControl {
        admitted_context_limit: req.context_limit,
        ..Default::default()
    };
    let admission = broca_session_loop::admit::admission(
        &mut req,
        &control,
        &provider,
        session.operations(),
        Some(1),
    )
    .unwrap();
    let seams = broca_session_loop::Seams {
        ordered: None,
        steer_yields: None,
        provider: &provider,
        tools: &Tools,
        bind: req.session.clone(),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &|| 1,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        accepting_drain: None,
        model_call_ready: None,
        shutdown_seal: None,
        pause_for_auth_at_start: None,
        account_continue: None,
    };
    let mut seed_parts = parts.clone();
    let ended = broca_session_loop::run(&mut session, &mut seed_parts, admission, &seams)
        .await
        .unwrap();
    assert_eq!(ended.reason, RunFinishReason::Error);
    let records: Vec<Record> = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect();
    let at = |wanted: fn(&Record) -> bool| records.iter().position(wanted).unwrap();
    let refused = at(|record| matches!(record, Record::ToolOutcome(_)));
    let held = at(|record| matches!(record, Record::ToolHeld(_)));
    let kept = refused.max(held) + 1;
    let mut killed = store_session().await;
    killed.append(&records[..kept], true).await.unwrap();
    let run = killed.operations().run.as_ref().unwrap();
    let open = run.open_batch.as_ref().unwrap();
    let state = open.state_of(&ToolCallId("held".into()));
    assert_eq!(
        state,
        Some(broca_session_store::fold::operations::CallState::ProviderHeld)
    );

    let withdrawn = Arc::new(Withdrawn::default());
    let end = serve_store_run_with_control(
        &executor,
        &mut killed,
        &parts,
        req,
        broca_module::executor::StoreRunMode::Resume,
        broca_core::run::RunControl {
            provider_held_lifecycle: Some(withdrawn.clone()),
            ..Default::default()
        },
        None,
    )
    .await;
    let finished = end.result.expect("the end needs no account");
    assert_eq!(
        (finished.reason, finished.paused),
        (RunFinishReason::Error, None)
    );
    let run = killed.operations().run.as_ref().unwrap();
    let error = run.end_error.as_ref().expect("the run ended with an error");
    assert_eq!(error["provider_code"], "scope_ended");
    assert_eq!(*withdrawn.0.lock().unwrap(), ["held"]);
    assert!(daemon.requests().is_empty(), "the vault isn't asked");
    assert!(server.requests.lock().unwrap().is_empty());
    daemon.assert_healthy();
    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}
