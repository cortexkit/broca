//! Chats that move between two real runners: this module and Third-Party Harnesses, whose program
//! runs a real OpenCode. The test is the coordinator that moves them and their compaction provider.
//!
//! The other program isn't part of this repository. `THALAMUS_HARNESS_BIN` names it, and its folder
//! holds the plugin (`opencode2-plugin/thalamus`), its two settings files and OpenCode
//! (`opencode/opencode`). Without the variable the tests are skipped, unless
//! `BROCA_REQUIRE_THALAMUS_HARNESS` is set. `BROCA_SWITCH_CALLS` names a folder for the record of
//! every call and answer.

use super::super::account_selection_scopes::{add_scope_owner_as, connect_owner_as};
use super::stand_ins::{plan_with, register};
use super::*;
use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use subc_client_rs::{
    CallOptions, ConsumerIdentity, ConsumerOptions, HandlerOutcome, ModuleHandler, RequestCtx,
    SubcConsumer,
};

mod interrupted;
mod journey;

/// The module that owns the chats and moves them.
const COORDINATOR: &str = "prefrontal";
/// The other runner.
const THALAMUS: &str = "thalamus-harness";
/// The name of a session that starts in OpenCode, which takes no other form for its own.
const FIRST_OF_OPENCODE: &str = "ses_first_chat";
/// The provider of the chats' one tool.
const LIBRARY: &str = "library";
const LOOK_UP: &str = "look_up";

/// A runner as the coordinator knows it.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Runner {
    module: &'static str,
    /// The harness that routes to it name.
    route: &'static str,
    /// The harness that a move names.
    named: &'static str,
    provider: &'static str,
    model: &'static str,
}

const MODEL_RUNNER: Runner = Runner {
    module: "broca",
    route: "broca",
    named: "broca",
    provider: "anthropic",
    model: MODEL,
};
const OPENCODE: Runner = Runner {
    module: THALAMUS,
    route: "opencode2",
    named: "opencode2",
    provider: "stand-in",
    model: "maple",
};

impl Runner {
    fn model(&self) -> Value {
        json!({"provider": self.provider, "model": self.model})
    }
}

/// One session of a chat: a chat has another one after each move.
#[derive(Clone, Debug)]
struct Chat {
    runner: Runner,
    session: String,
}

impl Chat {
    fn new(runner: Runner, session: &str) -> Self {
        Self {
            runner,
            session: session.into(),
        }
    }

    fn place(&self) -> Place<'_> {
        Place {
            module: self.runner.module,
            harness: self.runner.route,
            session: &self.session,
        }
    }
}

/// The model of both runners: `anthropic` for one, an OpenAI-compatible provider for the other. It
/// looks up what it is asked to look up and cites what it found, cites the number that it is asked
/// to cite, and answers everything else at once.
#[derive(Default)]
pub(in super::super) struct ChatModel {
    /// Every request, as `(path, body)`.
    requests: Vec<(String, Value)>,
}

/// What the model says next.
enum Said {
    Text(String),
    /// Looks this word up.
    Call(String),
}

impl ChatModel {
    pub(in super::super) fn answer(&mut self, head: &str, body: &[u8]) -> Vec<u8> {
        let path = head.split_whitespace().nth(1).unwrap().to_owned();
        let request: Value = serde_json::from_slice(body).unwrap();
        let said = next_words(&request);
        self.requests.push((path.clone(), request));
        let nth = self.requests.len();
        let events = match path.ends_with("/chat/completions") {
            true => chat_completion(nth, &said),
            false => return messages_reply(nth, &said),
        };
        let lines = events.iter().map(|event| format!("data: {event}\n\n"));
        let mut answer: String = lines.collect();
        answer.push_str("data: [DONE]\n\n");
        answer.into_bytes()
    }
}

/// The texts of a message's content, in either provider's form.
fn texts_of(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(blocks) => {
            let texts = blocks
                .iter()
                .filter_map(|block| match block["type"].as_str() {
                    Some("tool_result") => Some(texts_of(&block["content"])),
                    _ => block["text"].as_str().map(str::to_owned),
                });
            texts.collect::<Vec<_>>().join("\n")
        }
        _ => String::new(),
    }
}

fn is_result(message: &Value) -> bool {
    let blocks = message["content"].as_array();
    message["role"] == "tool"
        || blocks.is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "tool_result"))
}

/// The number in the first `§N§` of `text`.
fn first_number(text: &str) -> Option<&str> {
    let after = text.split('§').skip(1);
    let mut numbers =
        after.filter(|piece| !piece.is_empty() && piece.bytes().all(|byte| byte.is_ascii_digit()));
    numbers.next()
}

fn next_words(request: &Value) -> Said {
    let last = request["messages"].as_array().unwrap().last().unwrap();
    let text = texts_of(&last["content"]);
    let subject = text
        .split_whitespace()
        .last()
        .unwrap_or_default()
        .to_owned();
    if is_result(last) {
        return Said::Text(match first_number(&text) {
            Some(number) => format!("I found it in $$tc({number})."),
            None => "I found it, without a number.".into(),
        });
    }
    if text.contains("Cite") {
        return Said::Text(format!("It says so in $$tc({subject})."));
    }
    match text.contains("Look up") {
        true => Said::Call(subject),
        false => Said::Text(format!("What I know of {subject}.")),
    }
}

fn chat_completion(nth: usize, said: &Said) -> Vec<Value> {
    let chunk = |delta: Value, finish: Value| {
        json!({"id": format!("chatcmpl-{nth}"), "object": "chat.completion.chunk", "created": 1,
            "model": OPENCODE.model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})
    };
    let (delta, finish) = match said {
        Said::Text(text) => (json!({"role": "assistant", "content": text}), "stop"),
        Said::Call(subject) => {
            let arguments = json!({"subject": subject}).to_string();
            let call = json!({"index": 0, "id": format!("call_{nth}"), "type": "function",
                "function": {"name": LOOK_UP, "arguments": arguments}});
            (
                json!({"role": "assistant", "tool_calls": [call]}),
                "tool_calls",
            )
        }
    };
    let mut last = chunk(json!({}), json!(finish));
    last["usage"] = json!({"prompt_tokens": 100, "completion_tokens": 5, "total_tokens": 105});
    vec![chunk(delta, Value::Null), last]
}

fn messages_reply(nth: usize, said: &Said) -> Vec<u8> {
    let Said::Call(subject) = said else {
        let Said::Text(text) = said else {
            unreachable!()
        };
        return anthropic_sse(text);
    };
    let call =
        json!({"type": "tool_use", "id": format!("toolu_{nth}"), "name": LOOK_UP, "input": {}});
    let input = json!({"subject": subject}).to_string();
    let events = [
        json!({"type": "message_start", "message": {"id": format!("msg_{nth}"), "type": "message",
            "role": "assistant", "content": [], "model": MODEL,
            "usage": {"input_tokens": 100, "output_tokens": 0}}}),
        json!({"type": "content_block_start", "index": 0, "content_block": call}),
        json!({"type": "content_block_delta", "index": 0,
            "delta": {"type": "input_json_delta", "partial_json": input}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"},
            "usage": {"output_tokens": 5}}),
        json!({"type": "message_stop"}),
    ];
    let line = |event: &Value| {
        format!(
            "event: {}\ndata: {event}\n\n",
            event["type"].as_str().unwrap()
        )
    };
    events.iter().map(line).collect::<String>().into_bytes()
}

/// The module with the tool that the model looks things up with.
struct Library;

/// What the library knows of `subject`.
fn entry_of(subject: &str) -> String {
    format!("The library's entry on {subject}.\nIt has two lines.")
}

#[async_trait]
impl ModuleHandler for Library {
    async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let method = request["method"].as_str().or(request["name"].as_str());
        let arguments = match request.get("arguments") {
            Some(arguments) => arguments,
            None => &request["params"]["arguments"],
        };
        let answer = match method {
            Some("role.describe") => {
                json!({"majors": [{"version": "tool-provider/v1", "stability": "alpha",
                    "ops": ["role.describe", "tool.catalog"]}],
                    "implementation_version": "1", "capabilities": []})
            }
            Some("tool.catalog") => {
                let mut arguments = arguments.clone();
                if arguments["composition"].is_null() {
                    eprintln!("a catalog request without a composition: {request}");
                    arguments["composition"] = Both::plan()["composition"].clone();
                }
                super::super::super::plan_fetch_real_daemon::catalog(LIBRARY, &arguments)
            }
            Some(LOOK_UP | "tools/call" | "tool.call") => {
                let entry = entry_of(arguments["subject"].as_str().unwrap_or_default());
                json!({"content": [{"type": "text", "text": entry}], "isError": false})
            }
            _ => {
                eprintln!("the library was asked for something else: {request}");
                return HandlerOutcome::Error {
                    code: "unknown_method".into(),
                    message: "the library only looks things up".into(),
                };
            }
        };
        HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap())
    }
}

/// The program of the other runner, or `None` when the tests may be skipped.
fn thalamus_program() -> Option<PathBuf> {
    let set = |name: &str| std::env::var_os(name).filter(|value| !value.is_empty());
    let program = set("THALAMUS_HARNESS_BIN").map(PathBuf::from);
    if let Some(program) = program.as_ref().filter(|program| program.is_file()) {
        return Some(program.canonicalize().unwrap());
    }
    assert!(
        set("BROCA_REQUIRE_THALAMUS_HARNESS").is_none(),
        "BROCA_REQUIRE_THALAMUS_HARNESS requires THALAMUS_HARNESS_BIN to name a file: {program:?}"
    );
    println!("SKIP two_programs: THALAMUS_HARNESS_BIN names no file");
    None
}

/// A supervised program that writes its launch nonce to a file and does nothing else. The test
/// serves the module itself and proves with the nonce that it is that module: the daemon only
/// lets a chat's own compaction provider hand over a view.
#[cfg(unix)]
fn add_nonce_holder(root: &Path, config: &mut Value, module: &str) {
    use std::os::unix::fs::PermissionsExt as _;
    let program = root.join("hold-nonce.sh");
    let script = r#"#!/bin/sh
umask 077
if [ -n "$SUBC_LAUNCH_NONCE" ]; then
    printf %s "$SUBC_LAUNCH_NONCE" > "$NONCE_PATH.new"
else
    cat "/dev/fd/${SUBC_LAUNCH_NONCE_FD%%:*}" > "$NONCE_PATH.new"
fi
mv "$NONCE_PATH.new" "$NONCE_PATH"
exec sleep 100000
"#;
    std::fs::write(&program, script).unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
    config["modules"][module] = json!({
        "program": program, "args": [], "enabled": true, "reserved": true,
        "env": {"NONCE_PATH": root.join(format!("{module}.nonce"))},
    });
}

/// Both runners under one daemon.
struct Both {
    rig: Rig,
    /// The coordinator's connection, which a test may cut.
    coordinator: tokio::sync::RwLock<SubcConnection>,
    compactor: SubcConsumer,
    /// Proves that `compactor` is [`COMPACTOR`].
    compactor_identity: ConsumerIdentity,
    served: Vec<tokio::task::JoinHandle<()>>,
    calls: Mutex<Vec<Value>>,
    /// Where a message reads otherwise than it did. The test goes on with what it can still check,
    /// and fails at its end.
    differences: Mutex<Vec<String>>,
}

impl Drop for Both {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.rig.log_diagnostics("the moved chat"));
        }
        self.served.iter().for_each(|task| task.abort());
        let Some(folder) = std::env::var_os("BROCA_SWITCH_CALLS") else {
            return;
        };
        let test = std::thread::current().name().unwrap_or("test").to_owned();
        let test = test.rsplit("::").next().unwrap_or("test").to_owned();
        let model = self.rig.upstream.chat_model.lock().unwrap();
        let requests = model.as_ref().map(|model| &model.requests);
        let vault = self.rig.vault.requests.lock().unwrap();
        // Of the vault only which operations were asked for: what a module keeps there is its own.
        let vault: Vec<_> = vault.iter().map(|(method, _)| method).collect();
        let record = json!({"calls": *self.calls.lock().unwrap(), "model": requests,
            "vault": vault});
        let _ = std::fs::create_dir_all(&folder);
        let path = Path::new(&folder).join(format!("{test}.json"));
        let _ = std::fs::write(path, serde_json::to_vec_pretty(&record).unwrap());
    }
}

/// Writes the other runner's two settings files as its folder has them, for this rig's folders
/// and this model.
fn write_thalamus_settings(folder: &Path, root: &Path, model_port: &str) {
    let shared = root.join("data-home/cortexkit/thalamus-harness");
    std::fs::create_dir_all(&shared).unwrap();
    let deployment = std::fs::read_to_string(folder.join("config.json")).unwrap();
    let deployment = deployment
        .replace("@RIG@", folder.to_str().unwrap())
        .replace("@MODEL_PORT@", model_port);
    let mut deployment: Value = serde_json::from_str(&deployment).unwrap();
    // The model takes pictures.
    let provider = &mut deployment["opencode2"]["providers"]["provider"][OPENCODE.provider];
    let model = &mut provider["models"][OPENCODE.model];
    model["attachment"] = json!(true);
    model["modalities"] = json!({"input": ["text", "image"], "output": ["text"]});
    std::fs::write(shared.join("config.json"), deployment.to_string()).unwrap();
    std::fs::copy(
        folder.join("thalamus-harness.jsonc"),
        root.join("config/cortexkit/thalamus-harness.jsonc"),
    )
    .unwrap();
}

impl Both {
    /// `None` when a program isn't there and nothing requires it.
    async fn start() -> Option<Self> {
        let program = thalamus_program()?;
        let key = SourceRunner::recorded().key;
        let settings = json!({"harness_switch": true, "session_storage": {"encryption": "on"}});
        let modules = |root: &Path, config: &mut Value| {
            // The other runner looks for this module's sessions where a real one keeps them.
            let state = root.join("data-home/cortexkit/broca");
            std::fs::create_dir_all(state.parent().unwrap()).unwrap();
            std::fs::rename(root.join("broca-state"), &state).unwrap();
            #[cfg(unix)]
            std::os::unix::fs::symlink(&state, root.join("broca-state")).unwrap();
            config["modules"]["broca"]["env"]["BROCA_STATE_ROOT"] = json!(state);
            let catalog = state.join("catalog/fusiform-lkg.json");
            let mut models: Value =
                serde_json::from_slice(&std::fs::read(&catalog).unwrap()).unwrap();
            let model = &mut models["models"][format!("anthropic/{MODEL}")];
            model["capability.attachment"] = json!(true);
            model["capability.input_modalities"] = json!(["text", "image"]);
            std::fs::write(&catalog, models.to_string()).unwrap();

            let project = root.join("project").canonicalize().unwrap();
            let carriers = ["broca", THALAMUS, COMPACTOR]
                .map(|id| json!({"principal": {"kind": "reserved", "module_id": id}}));
            let scopes = json!([{
                "ref": REFERENCE, "scope_epoch": EPOCH, "kind": "head", "workdir": project,
                "project_id": "pj-switch", "attributes": {"agent_id": "switching-agent"},
                "carriers": carriers,
            }]);
            add_scope_owner_as(root, config, COORDINATOR, &scopes);
            #[cfg(unix)]
            add_nonce_holder(root, config, COMPACTOR);

            let settings = std::fs::read(root.join("broca.jsonc")).unwrap();
            let settings: Value = serde_json::from_slice(&settings).unwrap();
            let url = settings["providers"]["anthropic"]["base_url"]
                .as_str()
                .unwrap();
            let port = url.rsplit(':').next().unwrap();
            write_thalamus_settings(program.parent().unwrap(), root, port);
            // The daemon tells a module its data folder only when it is configured to store data.
            config["storage"] = json!({"backend": "sqlite", "data_home": root.join("data-home")});
            let home = root.join("home");
            std::fs::create_dir_all(&home).unwrap();
            config["modules"][THALAMUS] = json!({
                "program": broca_test_support::ckdev_binary(
                    &program, broca_test_support::scratch_root()),
                "args": [], "enabled": true, "reserved": true,
                "env": {"XDG_CONFIG_HOME": root.join("config"), "HOME": home},
            });
        };
        let rig =
            Rig::start_with_modules(settings, ROUTING, None, modules, |_, vault, upstream| {
                vault.deployment_key_listed = true;
                *vault.deployment_key.lock().unwrap() = Some(key.into_bytes());
                *upstream.chat_model.lock().unwrap() = Some(ChatModel::default());
            })
            .await?;
        let coordinator = connect_owner_as(&rig, COORDINATOR).await;
        let library = super::super::super::plan_fetch_real_daemon::stand_in_manifest(LIBRARY);
        let library = register(&rig.connection_file, library, Library).await;
        let nonce = rig.root.join(format!("{COMPACTOR}.nonce"));
        let nonce = broca_test_support::wait_until("the compaction provider's nonce", || async {
            std::fs::read_to_string(&nonce).map_err(|error| error.to_string())
        })
        .await;
        let nonce = nonce.trim().to_owned();
        // From here on, this process says hello as the module that the nonce belongs to. No other
        // stand-in may register after it.
        subc_client_rs::retain_launch_nonce_for_hello(nonce.clone())
            .expect("one rig in one process");
        let compactor = Compactor::serve(&rig.connection_file).await;
        let consumer = SubcConsumer::connect(&rig.connection_file, ConsumerOptions::default());
        Some(Self {
            coordinator: tokio::sync::RwLock::new(coordinator),
            compactor: consumer.await.unwrap(),
            compactor_identity: ConsumerIdentity {
                module_id: COMPACTOR.into(),
                launch_nonce: nonce,
            },
            served: vec![library, compactor],
            calls: Mutex::default(),
            differences: Mutex::default(),
            rig,
        })
    }

    /// Notes each of the differences `found` that isn't a `known` fault, and each known fault that
    /// is gone, so that nobody goes on allowing it.
    fn expect_only(&self, known: Vec<String>, found: Vec<String>) {
        let mut differences = self.differences.lock().unwrap();
        let new = found.iter().filter(|found| !known.contains(found));
        differences.extend(new.cloned());
        let gone = known.iter().filter(|known| !found.contains(known));
        differences.extend(gone.map(|gone| format!("no longer, so don't expect it: {gone}")));
    }

    /// Stops the rig and removes its files, after a test has passed.
    fn finish(self) {
        let differences = self.differences.lock().unwrap().join("\n");
        assert!(
            differences.is_empty(),
            "messages read otherwise after a move:\n{differences}"
        );
        let root = self.rig.root.clone();
        drop(self);
        broca_test_support::remove_rig_dir(root);
    }

    /// Ends the coordinator's connection and makes another one.
    async fn reconnect(&self) {
        let mut conn = self.coordinator.write().await;
        *conn = connect_owner_as(&self.rig, COORDINATOR).await;
    }

    fn record(&self, caller: &str, chat: &Chat, method: &str, params: &Value, answer: &Value) {
        self.calls.lock().unwrap().push(json!({
            "caller": caller, "route": {"harness": chat.runner.route, "session": chat.session},
            "request": {"method": method, "params": params}, "answer": answer,
        }));
    }

    /// What the chat's runner answers the coordinator.
    async fn ask(&self, chat: &Chat, method: &str, params: Value) -> Result<Value, Value> {
        let scope = Some(scope_of(COORDINATOR));
        let conn = self.coordinator.read().await;
        let answer = ask(
            &self.rig,
            &conn,
            chat.place(),
            scope,
            method,
            params.clone(),
        )
        .await;
        let recorded = match &answer {
            Ok(result) => json!({"result": result}),
            Err(refusal) => json!({"error": refusal}),
        };
        self.record("coordinator", chat, method, &params, &recorded);
        answer
    }

    async fn answer(&self, chat: &Chat, method: &str, params: Value) -> Value {
        match self.ask(chat, method, params.clone()).await {
            Ok(answer) => answer,
            Err(refusal) => panic!("{method} {params} on {chat:?} was refused: {refusal}"),
        }
    }

    /// What the chat's runner answers the chat's compaction provider.
    async fn provider_ask(&self, chat: &Chat, method: &str, params: Value) -> Value {
        let target = subc_protocol::RouteTarget::ManagementSurface {
            module_id: chat.runner.module.into(),
        };
        let what = format!("an answer to the provider's {method} on {}", chat.session);
        let answer = broca_test_support::wait_until(&what, || async {
            let identity = subc_protocol::BindIdentity::new(chat.runner.route, &*chat.session);
            let roles = [("compaction-runner".to_owned(), "v1".to_owned())];
            let options = CallOptions {
                scope: Some(scope_of(COORDINATOR)),
                consumer_identity: Some(self.compactor_identity.clone()),
                role_versions: Some(roles.into()),
                ..CallOptions::default()
            };
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let answer = self.compactor.call(target.clone(), identity, body, options);
            answer.await.map_err(|error| format!("{error:?}"))
        })
        .await;
        let mut answer: Value = serde_json::from_slice(&answer).unwrap();
        // One runner answers inside `result`, the other one doesn't.
        if let Some(result) = answer.get_mut("result") {
            answer = result.take();
        }
        self.record(
            "provider",
            chat,
            method,
            &params,
            &json!({"result": answer}),
        );
        answer
    }

    fn plan() -> Value {
        plan_with(&[(LIBRARY, LOOK_UP)])
    }

    /// Makes the chat's session ready for its first message, where a runner needs that.
    async fn begin(&self, chat: &Chat) {
        if chat.runner == MODEL_RUNNER {
            return;
        }
        let start = json!({"model": chat.runner.model(), "plan": Self::plan(),
            "send_id": format!("start-{}", chat.session)});
        self.answer(chat, "harness.host_start", start).await;
        let adopt = json!({"plan": Self::plan(), "send_id": format!("adopt-{}", chat.session)});
        self.answer(chat, "session.adopt", adopt).await;
    }

    /// Hands `bytes` to the session, and answers the content part that names them.
    async fn upload(&self, chat: &Chat, mime: &str, bytes: &[u8]) -> Value {
        let begin = json!({"mime": mime, "bytes": bytes.len(), "sha256": sha256(bytes)});
        let begun = self.answer(chat, "session.upload_begin", begin).await;
        let id = &begun["upload_id"];
        let append = json!({"upload_id": id, "offset": 0, "data": STANDARD.encode(bytes)});
        self.answer(chat, "session.upload_append", append).await;
        self.answer(chat, "session.upload_commit", json!({"upload_id": id}))
            .await;
        json!({"type": "upload", "upload_id": id})
    }

    /// One turn of the chat, to its end.
    async fn turn(&self, chat: &Chat, prompt: &str, content: Vec<Value>) {
        let id = prompt.replace(' ', "-");
        let mut send = json!({"prompt": prompt, "send_id": format!("send-{id}"),
            "client_message_id": format!("typed-{id}"), "model": chat.runner.model(),
            "plan": Self::plan()});
        if !content.is_empty() {
            send["content"] = json!(content);
        }
        let sent = self.answer(chat, "session.send", send).await;
        let run = sent["run_id"].as_str().unwrap().to_owned();
        broca_test_support::wait_until("the turn to end", || async {
            let result = self
                .answer(chat, "run.result", json!({"run_id": run}))
                .await;
            match result["state"].as_str() {
                Some("completed") => Ok(()),
                Some("active") => Err(result.to_string()),
                _ => panic!("the turn ended otherwise: {result}"),
            }
        })
        .await;
    }

    /// Hands over the view that hides everything through the message `mid` behind a summary.
    async fn cut(&self, chat: &Chat, version: u64, mid: &str) {
        let view = View::seal(version, summary_through(version, mid));
        let handed = self
            .provider_ask(chat, "session.apply_view", json!({"view": view}))
            .await;
        assert_eq!(handed, json!({"answer": "accepted"}));
    }

    /// Every message that the compaction provider is served, oldest first.
    async fn entries(&self, chat: &Chat) -> Vec<Value> {
        let mut entries: Vec<Value> = Vec::new();
        let mut after = json!(0);
        loop {
            let read = json!({"detail": "full",
                "select": {"by": "after", "after_ordinal": after, "limit": 5}});
            let page = self.provider_ask(chat, "session.entries", read).await;
            entries.extend(page["entries"].as_array().unwrap().iter().cloned());
            if page["next_after"].is_null() {
                return entries;
            }
            after = page["next_after"].clone();
        }
    }

    /// Every message that `session.read` serves, oldest first, each with its page's `row_shape`.
    async fn messages(&self, chat: &Chat) -> Vec<Value> {
        let mut messages: Vec<Value> = Vec::new();
        let mut read = json!({"from_ordinal": 1, "limit": 4, "include_sealed": true,
            "include_display_facts": true, "media": "media_refs", "tool_media": "refs"});
        loop {
            let page = self.answer(chat, "session.read", read.clone()).await;
            for message in page["messages"].as_array().unwrap() {
                let mut message = message.clone();
                message["row_shape"] = page["row_shape"].clone();
                messages.push(message);
            }
            if page["next_from_ordinal"].is_null() {
                return messages;
            }
            read["from_ordinal"] = page["next_from_ordinal"].clone();
        }
    }

    /// Every display row of the chat, oldest first.
    async fn rows(&self, chat: &Chat) -> Vec<Value> {
        let mut rows: Vec<Value> = Vec::new();
        let mut read = json!({"form": "display", "limit": 4, "include_sealed": true,
            "from_ordinal": 1});
        loop {
            let page = self.answer(chat, "session.history", read.clone()).await;
            rows.extend(page["messages"].as_array().unwrap().iter().cloned());
            if page["newer"].is_null() {
                return rows;
            }
            read["cursor"] = page["newer"].clone();
            read.as_object_mut().unwrap().remove("from_ordinal");
        }
    }

    /// The bytes of the file `sha256` that a message of the chat shows.
    async fn file(&self, chat: &Chat, sha256: &str) -> Vec<u8> {
        let read = json!({"sha256": sha256, "offset": 0, "length": 1 << 20});
        let read = self.answer(chat, "session.media_read", read).await;
        STANDARD.decode(read["data"].as_str().unwrap()).unwrap()
    }

    /// The requests that the model got since it had `seen` of them.
    fn asked_since(&self, seen: usize) -> Vec<(String, Value)> {
        let model = self.rig.upstream.chat_model.lock().unwrap();
        model.as_ref().unwrap().requests[seen..].to_vec()
    }

    fn asked(&self) -> usize {
        let model = self.rig.upstream.chat_model.lock().unwrap();
        model.as_ref().unwrap().requests.len()
    }
}

/// The edits of a view that hides everything through `mid`.
fn summary_through(version: u64, mid: &str) -> Vec<Edit> {
    let message = json!({"id": "head", "role": "user",
        "texts": [format!("The summary of version {version}.")]});
    let insert = json!({"op": "insert", "since": version, "at": "start", "message": message});
    vec![
        serde_json::from_value(insert).unwrap(),
        Edit::new(
            version,
            EditOp::Cut {
                through: mid.into(),
            },
        ),
    ]
}
