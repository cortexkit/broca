//! The kit's scripted hook providers and the tool that opens saved outputs, in the plans of the
//! sessions that ask for them.
//!
//! Each provider is a module of its own on the fixture's daemon. A daemon that starts later, as
//! after a kill, gets every provider that was installed before it.

use super::*;
use cortexkit_role_llm_runner_conformance::{
    PostToolReply, SavedOutputPlace, ScriptedHookProvider, ScriptedPostToolHook, StoredToolResult,
};
use cortexkit_role_step_transform_provider::subscription::{Declaration, Subscription};
use subc_client_rs::HandlerOutcome;

/// The scripted provider's second tool, which is only offered and never called.
pub(super) const OUTPUT_READER: &str = "open_saved_output";

/// How the scripted provider describes its tool, and how it does under a plan that asks for it.
const DESCRIPTION: &str = "Answers each call with its scripted result.";
const NEW_DESCRIPTION: &str = "Gives the scripted result of each call.";

/// The description of the scripted tool for a plan item with these `params`.
pub(super) fn tool_description(params: &Value) -> &'static str {
    match params["described_anew"] == true {
        true => NEW_DESCRIPTION,
        false => DESCRIPTION,
    }
}

/// The plan of a `session.refresh`: `first`, which already has the providers installed last, with
/// another description of the tool. That changes the prompt, so the plan waits.
pub(super) fn refresh_plan(
    mut first: Map<String, Value>,
) -> cortexkit_role_llm_runner_conformance::HookRefreshPlan {
    first["tool_items"][0]["params"]["described_anew"] = json!(true);
    cortexkit_role_llm_runner_conformance::HookRefreshPlan::new(first, DESCRIPTION, NEW_DESCRIPTION)
}

#[derive(Default)]
pub(super) struct State {
    /// What each session's plans carry besides the scripted tool.
    sessions: HashMap<String, Extras>,
    /// Every provider installed so far, by its module.
    providers: HashMap<String, Provider>,
    serving: Vec<tokio::task::JoinHandle<()>>,
}

#[derive(Clone, Default)]
struct Extras {
    providers: Vec<Provider>,
    reads_outputs: bool,
}

/// What a scripted provider answers a hook request with.
#[derive(Clone)]
enum Script {
    PostTool(ScriptedPostToolHook),
    Any(ScriptedHookProvider),
}

#[derive(Clone)]
struct Provider {
    module: String,
    /// Shared with the module that serves it, which declares what was installed last.
    declaration: Arc<Mutex<Declaration>>,
    subscriptions: Vec<Subscription>,
    grants: Value,
    script: Script,
}

impl From<&ScriptedPostToolHook> for Provider {
    fn from(hook: &ScriptedPostToolHook) -> Self {
        let declared = hook.declaration();
        let planned = Subscription::new(
            declared.hook.clone(),
            declared.ops.clone(),
            declared.on_unavailable.clone().expect("the kit names it"),
            declared.budget_ms,
        )
        .with_tools(declared.tools.clone().unwrap_or_default());
        Self {
            module: hook.module().into(),
            declaration: Arc::new(Mutex::new(Declaration::new(vec![declared]))),
            subscriptions: vec![planned],
            grants: json!([hook.grant()]),
            script: Script::PostTool(hook.clone()),
        }
    }
}

impl From<&ScriptedHookProvider> for Provider {
    fn from(provider: &ScriptedHookProvider) -> Self {
        Self {
            module: provider.module().into(),
            declaration: Arc::new(Mutex::new(provider.declaration())),
            subscriptions: provider.subscriptions(),
            grants: json!(provider.grants()),
            script: Script::Any(provider.clone()),
        }
    }
}

struct Handler(Provider);

#[async_trait]
impl subc_client_rs::ModuleHandler for Handler {
    async fn on_bind(&self, _: &subc_client_rs::RouteBindRequest) -> subc_client_rs::BindDecision {
        subc_client_rs::BindDecision::accept()
    }

    async fn handle(&self, _: subc_client_rs::RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let refused = |body: &Value| HandlerOutcome::Error {
            code: body["code"].as_str().unwrap_or("refused").into(),
            message: body["message"].as_str().unwrap_or_default().into(),
        };
        let answer = match request["method"].as_str() {
            Some("role.describe") => json!({
                "majors": [{"version": "step-transform-provider/v2", "stability": "alpha",
                    "ops": ["role.describe", "transform.declare", "transform.hook"]}],
                "implementation_version": "conformance", "capabilities": [],
            }),
            Some("transform.declare") => json!(*self.0.declaration.lock().unwrap()),
            Some("transform.hook") => {
                let params = request["params"].clone();
                let reply = match &self.0.script {
                    Script::PostTool(hook) => hook.request(params).await,
                    Script::Any(provider) => provider.receive(params),
                };
                match reply {
                    PostToolReply::Answer(answer) => answer,
                    PostToolReply::Refused(body) => return refused(&body),
                    other => return refused(&json!({"message": format!("{other:?}")})),
                }
            }
            _ => return refused(&json!({"code": "unknown_method", "message": "not scripted"})),
        };
        HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap())
    }
}

async fn serve(
    connection_file: &Path,
    provider: Provider,
) -> Result<tokio::task::JoinHandle<()>, HarnessError> {
    use subc_protocol::manifest::{Concurrency, ModuleManifest, ProviderRole};
    let manifest = ModuleManifest::builder(&provider.module, env!("CARGO_PKG_VERSION"))
        .provides(vec![ProviderRole::ToolProvider {
            tools: vec![],
            identity_scope: vec![],
            concurrency: Concurrency::ModuleManaged,
            emits_push: false,
            sub_supervises: false,
        }])
        .build();
    let module = provider.module.clone();
    let (_, serving) =
        subc_client_rs::serve_with_handle(connection_file, manifest, Handler(provider))
            .await
            .map_err(|error| HarnessError::new(format!("registering {module}: {error}")))?;
    Ok(tokio::spawn(async move {
        let _ = serving.await;
    }))
}

/// Registers the providers installed so far with a daemon that has just started.
pub(super) async fn serve_installed(
    shared: &Shared,
    connection_file: &Path,
) -> Result<(), HarnessError> {
    let providers: Vec<_> = {
        let state = shared.step_hooks.lock().unwrap();
        state.providers.values().cloned().collect()
    };
    for provider in providers {
        let task = serve(connection_file, provider).await?;
        shared.step_hooks.lock().unwrap().serving.push(task);
    }
    Ok(())
}

/// Puts exactly `providers` into the plans of `session` from now on.
async fn install(
    shared: &Shared,
    session: &str,
    providers: Vec<Provider>,
) -> Result<bool, HarnessError> {
    let connection_file = shared
        .fixture_connections
        .current()
        .ok_or_else(|| HarnessError::new("no private daemon is running"))?;
    for provider in &providers {
        let known = {
            let mut state = shared.step_hooks.lock().unwrap();
            let mut provider = provider.clone();
            let served = state.providers.get(&provider.module);
            let served = served.map(|served| served.declaration.clone());
            if let Some(served) = &served {
                served
                    .lock()
                    .unwrap()
                    .clone_from(&provider.declaration.lock().unwrap());
                provider.declaration = served.clone();
            }
            state.providers.insert(provider.module.clone(), provider);
            served.is_some()
        };
        if !known {
            let task = serve(&connection_file, provider.clone()).await?;
            shared.step_hooks.lock().unwrap().serving.push(task);
        }
    }
    let mut state = shared.step_hooks.lock().unwrap();
    state.sessions.entry(session.into()).or_default().providers = providers;
    Ok(true)
}

pub(super) async fn install_post_tool(
    shared: &Shared,
    session: &str,
    hooks: &[ScriptedPostToolHook],
) -> Result<bool, HarnessError> {
    // This case has its call handed back, which the tool must allow from the first plan on. The case
    // says so only after that plan is sent.
    if session.contains("hooks_first_yielded_result") {
        held_late_results::mark_call_yield_session(shared, session);
    }
    install(shared, session, hooks.iter().map(Provider::from).collect()).await
}

/// A provider that owns the session's compaction isn't served here: such a case is inapplicable.
pub(super) async fn install_any(
    shared: &Shared,
    session: &str,
    providers: &[ScriptedHookProvider],
) -> Result<bool, HarnessError> {
    if providers
        .iter()
        .any(ScriptedHookProvider::is_reduction_owner)
    {
        return Ok(false);
    }
    let providers = providers.iter().map(Provider::from).collect();
    install(shared, session, providers).await
}

pub(super) fn offer_output_read(shared: &Shared, session: &str) {
    let mut state = shared.step_hooks.lock().unwrap();
    let extras = state.sessions.entry(session.into()).or_default();
    extras.reads_outputs = true;
}

/// Whether `session` has to start with a plan to carry what a case installed.
pub(super) fn needs_plan(shared: &Shared, session: &str) -> bool {
    let state = shared.step_hooks.lock().unwrap();
    state.sessions.contains_key(session)
}

/// Adds what was installed for `session` to `plan`, whose composition names the scripted tool.
pub(super) fn extend_plan(shared: &Shared, session: &str, plan: &mut Value) {
    let extras = {
        let state = shared.step_hooks.lock().unwrap();
        match state.sessions.get(session) {
            Some(extras) => extras.clone(),
            None => return,
        }
    };
    let composed = plan["composition"]["providers"].as_array_mut().unwrap();
    if extras.reads_outputs {
        let tools = composed
            .iter_mut()
            .find(|entry| entry["provider"] == TOOL_MODULE)
            .expect("the plan offers the scripted tool")["tools"]
            .as_array_mut()
            .unwrap();
        // The composition lists a provider's tools by name, and this name is the last one.
        tools.push(json!({"name": OUTPUT_READER,
            "capabilities": [cortexkit_role_tool_provider::OUTPUT_READ_TOOL_TAG]}));
    }
    let items: Vec<_> = extras
        .providers
        .iter()
        .map(|provider| {
            json!({"provider": provider.module, "preset": "conformance", "params": {},
                "subscriptions": provider.subscriptions})
        })
        .collect();
    composed.extend(
        extras
            .providers
            .iter()
            .map(|provider| json!({"provider": provider.module, "tools": []})),
    );
    composed.sort_by_key(|entry| entry["provider"].as_str().unwrap().to_owned());
    let grants: Vec<_> = extras
        .providers
        .iter()
        .flat_map(|provider| provider.grants.as_array().unwrap().clone())
        .collect();
    if !grants.is_empty() {
        plan["user_grants"] = json!(grants);
    }
    plan["composition"]["step_transform_items"] = json!(items);
    plan["step_transform_items"] = json!(items);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
}

/// Adds the installed providers to the plan of a send whose plan was made before them. The kit's case
/// `tool_result_hooks_first_program_data` takes the plan first and installs its hook afterwards.
pub(super) fn complete_plan(shared: &Shared, session: &str, params: &mut Value) {
    let made_early = shared
        .output_refs_sessions
        .lock()
        .unwrap()
        .contains(session)
        && params["plan"]["step_transform_items"] == json!([]);
    if made_early {
        extend_plan(shared, session, &mut params["plan"]);
    }
}

/// The tool that opens saved outputs, for a catalog asked with a composition that names it.
pub(super) fn output_reader(composition: &Value) -> Option<Value> {
    let named = composition["providers"]
        .as_array()?
        .iter()
        .filter(|entry| entry["provider"] == TOOL_MODULE)
        .flat_map(|entry| entry["tools"].as_array().into_iter().flatten())
        .any(|tool| tool["name"] == OUTPUT_READER);
    let schema = json!({"type": "object"});
    named.then(|| {
        json!({"name": OUTPUT_READER, "semantics": 1, "result_format": "tool-result/v1",
            "schema_digest": cortexkit_role_tool_provider::catalog::schema_digest(&schema).unwrap(),
            "capabilities": [cortexkit_role_tool_provider::OUTPUT_READ_TOOL_TAG],
            "description": "Opens a saved output.", "input_schema": schema})
    })
}

/// Where the runner under `root` saves the outputs of `session`. The scripted tool provider isn't
/// AFT, so its routes, for which the outputs are saved, carry the harness `runner`.
pub(super) fn saved_output_place(live: &Live, session: &str) -> SavedOutputPlace {
    let root = live.state_root.parent().expect("a fixture root");
    // Joined name by name: the runner names the file to the model with Windows' own separators.
    let data_folder = root.join("data-home").join("cortexkit");
    SavedOutputPlace::new(data_folder, "broca", "runner", session)
}

/// The stored result of the call `id` among a session's `records`.
pub(super) fn stored_result(records: &[Record], id: &str) -> Option<StoredToolResult> {
    use broca_protocol::content::ToolOutputPart;
    use broca_protocol::ToolOutput;
    let result = records.iter().rev().find_map(|record| match record {
        Record::ToolReply(reply) if reply.result.tool_call_id.0 == id => Some(&reply.result),
        _ => None,
    })?;
    let reason = records.iter().rev().find_map(|record| match record {
        Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == id => outcome.reason.clone(),
        _ => None,
    });
    // The kit asks for the text of the result's text parts. For a part of a kind that Model Runner
    // doesn't know, it stores a line of its own, which stands for that part.
    let stands_for_a_part = |text: &str| text.starts_with("[non-text tool content omitted: ");
    let mut stored = StoredToolResult::new(match &result.output {
        ToolOutput::Error { message, .. } => message.clone(),
        ToolOutput::Parts { parts } => parts
            .iter()
            .filter_map(|part| match part {
                ToolOutputPart::Text { text } if !stands_for_a_part(text.as_str()) => {
                    Some(text.as_str())
                }
                _ => None,
            })
            .collect(),
        output => output.model_text(),
    });
    if let ToolOutput::Parts { parts } = &result.output {
        let media = |part: &&ToolOutputPart| matches!(part, ToolOutputPart::Media { .. });
        stored = stored.with_images(parts.iter().filter(media).count());
    }
    if result.is_error {
        stored = stored.with_error(result.provider_error_code.clone().or(reason));
    }
    Some(match result.cut {
        Some(cut) => stored.with_cut(cut),
        None => stored,
    })
}
