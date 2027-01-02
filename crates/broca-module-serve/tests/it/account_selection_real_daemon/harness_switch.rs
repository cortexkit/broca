//! Moving chats between harnesses over the real daemon: the real ck-broca, real routes, and the
//! principals and scopes that the daemon stamps on them.
//!
//! A chat comes in from the stand-in runner [`stand_ins::SOURCE`], whose older messages are a recording of
//! the other module's sealed files. It goes on here with one real turn, and moves on from there:
//! to the stand-in reader [`READER`], or into another session of the module.

use super::account_selection_scopes::{
    add_scope_owner, connect_module, connect_owner, project_folder, EPOCH, OWNER, REFERENCE,
};
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::display::DisplayPage;
use cortexkit_role_llm_runner::harness_move::Decoder;
use cortexkit_role_llm_runner::read::{HeadMeta, ReadPage};
use cortexkit_role_llm_runner::{errors, ops};
use sha2::{Digest as _, Sha256};
use subc_protocol::scope::ScopeSelector;
use subc_protocol::Principal;

mod callers;
mod legacy_settings;
mod life;
mod stand_ins;
mod stops;
mod two_programs;

use stand_ins::{Compactor, SourceRunner, COMPACTOR};
pub(super) use two_programs::ChatModel;

/// The module that exports are made for.
const READER: &str = "other-runner";
/// A module that has nothing to do with the chat.
const STRANGER: &str = "somebody-else";
const MOVE_IN: &str = "move-in";
const MOVE_ON: &str = "move-on";

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn code(answer: &Result<Value, Value>) -> &str {
    let refusal = answer.as_ref().expect_err("the request is refused");
    refusal["code"].as_str().unwrap()
}

/// Where a chat runs: the runner's module, the harness it is in there, and its name.
#[derive(Clone, Copy)]
struct Place<'a> {
    module: &'a str,
    harness: &'a str,
    session: &'a str,
}

/// The rig's one scope, which belongs to the module `owner`.
fn scope_of(owner: &str) -> ScopeSelector {
    let owner = Principal::Reserved {
        module_id: owner.into(),
    };
    ScopeSelector::new(owner, REFERENCE, Some(EPOCH))
}

/// What the runner at `place` answers on a new route of `conn`. A refusal that may pass is asked
/// again, and so is a request that a restarting runner never got: every request here may be
/// repeated.
async fn ask(
    rig: &Rig,
    conn: &SubcConnection,
    place: Place<'_>,
    scope: Option<ScopeSelector>,
    method: &str,
    params: Value,
) -> Result<Value, Value> {
    Rig::decode_reply(ask_raw(rig, conn, place, scope, method, params).await)
}

/// The bytes of the answer that [`ask`] decodes.
async fn ask_raw(
    rig: &Rig,
    conn: &SubcConnection,
    place: Place<'_>,
    scope: Option<ScopeSelector>,
    method: &str,
    params: Value,
) -> Result<Vec<u8>, Vec<u8>> {
    let identity =
        broca_protocol::BindIdentity::new(rig.project_root.clone(), place.harness, place.session);
    let what = format!("an answer to {method} on {}", place.session);
    broca_test_support::wait_until(&what, || async {
        let patience =
            broca_subc::RouteOpenRetry::within(Duration::from_secs(10), Duration::from_millis(100));
        let opened = match scope.clone() {
            Some(scope) => {
                conn.route_open_management_scoped_within(place.module, &identity, scope, patience)
                    .await
            }
            None => {
                conn.route_open_management_within(place.module, &identity, patience)
                    .await
            }
        };
        let route = opened.map_err(|error| format!("route.open: {error}"))?;
        let request = json!({"method": method, "params": params});
        let reply = conn
            .route_request_terminal_with_deadline(
                &route,
                serde_json::to_vec(&request).unwrap(),
                send_reply::deadline(method),
            )
            .await
            .map_err(|error| error.to_string())?;
        let _ = conn.route_close(&route).await;
        match Rig::decode_reply(reply.clone()) {
            Err(refusal)
                if refusal["code"] == errors::TRANSIENT
                    || refusal["code"] == errors::HARNESS_MOVE_SOURCE_UNAVAILABLE =>
            {
                Err(refusal.to_string())
            }
            _ => Ok(reply),
        }
    })
    .await
}

/// A rig with the modules that take part in moving a chat.
struct Switch {
    rig: Rig,
    owner: SubcConnection,
    source: Arc<SourceRunner>,
    served: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Switch {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.rig.log_diagnostics("the moved chat"));
        }
        self.served.iter().for_each(|task| task.abort());
    }
}

impl Switch {
    /// `None` when the daemon isn't there and nothing requires it.
    async fn start() -> Option<Self> {
        Self::start_with(json!({}), None).await
    }

    /// The same with a module whose clock stands still at `now_ms` and whose ids are the same in
    /// every run, as long as it isn't started again (`broca_records::repeatable`).
    async fn start_repeatable(now_ms: u64) -> Option<Self> {
        Self::start_with(json!({}), Some(now_ms)).await
    }

    async fn start_with(settings: Value, repeatable_ms: Option<u64>) -> Option<Self> {
        let source = Arc::new(SourceRunner::recorded());
        let key = source.key.clone();
        let rig = Rig::start_with_modules(
            settings,
            ROUTING,
            repeatable_ms,
            |root, config| {
                add_scope_owner(root, config);
                if let Some(now_ms) = repeatable_ms {
                    let env = &mut config["modules"]["broca"]["env"];
                    env[broca_records::repeatable::TIME] = json!(now_ms.to_string());
                }
                let carriers = ["broca", READER, STRANGER]
                    .map(|id| json!({"principal": {"kind": "reserved", "module_id": id}}));
                // The ids of a chat come from its address, which holds the folder's name.
                let folder = match repeatable_ms {
                    Some(_) if cfg!(windows) => r"C:\".into(),
                    Some(_) => "/".into(),
                    None => project_folder(root),
                };
                let scope = json!([{
                    "ref": REFERENCE, "scope_epoch": EPOCH, "kind": "head",
                    "workdir": folder, "attributes": {}, "carriers": carriers,
                }]);
                std::fs::write(root.join("owner-scopes.json"), scope.to_string()).unwrap();
                for id in [READER, STRANGER] {
                    config["modules"][id] = json!({
                        "program": sibling_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
                        "args": [], "enabled": true, "reserved": true,
                        "env": {
                            "FAKE_AFT_MODULE_ID": id,
                            "FAKE_AFT_LAUNCH_NONCE_PATH": root.join(format!("{id}.nonce")),
                        },
                    });
                }
            },
            |_, vault, _| {
                vault.deployment_key_listed = true;
                *vault.deployment_key.lock().unwrap() = Some(key.into_bytes());
            },
        )
        .await?;
        let shared = rig.root.join("data-home/cortexkit");
        source.store_parts(&shared.join("thalamus-harness/closed-history"));
        let owner = connect_owner(&rig).await;
        let served = vec![
            source.serve(&rig.connection_file).await,
            Compactor::serve(&rig.connection_file).await,
        ];
        Some(Self {
            rig,
            owner,
            source,
            served,
        })
    }

    /// A connection that the daemon attests as `module`, one of the supervised stand-ins.
    async fn connect_as(&self, module: &str) -> SubcConnection {
        let path = self.rig.root.join(format!("{module}.nonce"));
        let nonce = broca_test_support::wait_until("a stand-in's nonce", || async {
            std::fs::read_to_string(&path).map_err(|error| error.to_string())
        })
        .await;
        connect_module(&self.rig, module, nonce.trim()).await
    }

    /// What broca answers on a new route of `conn` to `session`, under the owner's scope when
    /// `scoped`.
    async fn ask_on(
        &self,
        conn: &SubcConnection,
        session: &str,
        scoped: bool,
        method: &str,
        params: Value,
    ) -> Result<Value, Value> {
        Rig::decode_reply(self.raw_on(conn, session, scoped, method, params).await)
    }

    /// The bytes of the answer that [`Self::ask_on`] decodes.
    async fn raw_on(
        &self,
        conn: &SubcConnection,
        session: &str,
        scoped: bool,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, Vec<u8>> {
        // Agent Coordination files a Model Runner chat under this harness, and no other is exported.
        let place = Place {
            module: "broca",
            harness: "broca",
            session,
        };
        let scope = scoped.then(|| scope_of(OWNER));
        ask_raw(&self.rig, conn, place, scope, method, params).await
    }

    /// Asks for `session`'s head as an app does that opens the chat, and checks that the app can
    /// use it: it passes the contract's own check and names the chat's newest message.
    async fn opens(&self, session: &str) {
        let said = self.answer(session, "session.head", json!({})).await;
        let head: HeadMeta = serde_json::from_value(said.clone()).unwrap();
        assert!(head.snapshot_consistent(), "{session}: {said}");
        let messages = self.messages(session).await;
        let newest = messages.last().unwrap()["ordinal"].as_u64();
        assert_eq!(head.last_ordinal, newest, "{session}: {said}");
    }

    /// What the chat's owner is answered.
    async fn ask(&self, session: &str, method: &str, params: Value) -> Result<Value, Value> {
        self.ask_on(&self.owner, session, true, method, params)
            .await
    }

    async fn answer(&self, session: &str, method: &str, params: Value) -> Value {
        match self.ask(session, method, params).await {
            Ok(answer) => answer,
            Err(refusal) => panic!(
                "{method} on {session} was refused: {refusal}\n{}",
                self.rig.diagnostics(session).await
            ),
        }
    }

    /// Takes the recorded chat in as `session`, and gives it a view that keeps its first three
    /// messages in use from the model.
    async fn arrive(&self, session: &str) -> Value {
        let request = self.source.import(session);
        let taken = self
            .answer(session, ops::HARNESS_MOVE_IMPORT, request)
            .await;
        self.install_view(session, "in-use-3").await;
        taken
    }

    /// Installs a first view in `session` that keeps every message through `through` from the
    /// model.
    async fn install_view(&self, session: &str, through: &str) {
        let view = broca_core::compaction_v2::protocol::view::View::seal(
            1,
            vec![broca_core::compaction_v2::protocol::view::Edit::new(
                1,
                broca_core::compaction_v2::protocol::view::EditOp::Cut {
                    through: through.into(),
                },
            )],
        );
        self.answer(session, "session.install_view", json!({"view": view}))
            .await;
    }

    /// One turn of the chat, to its end.
    async fn turn(&self, session: &str, send_id: &str) -> String {
        let sent = self
            .answer(
                session,
                "session.send",
                json!({
                    "prompt": format!("said in {send_id}"), "send_id": send_id,
                    "model": {"provider": "anthropic", "model": MODEL},
                    "plan": stand_ins::plan(),
                }),
            )
            .await;
        let run = sent["run_id"].as_str().unwrap().to_owned();
        broca_test_support::wait_until("the turn to end", || async {
            let result = self
                .answer(session, "run.result", json!({"run_id": run}))
                .await;
            match result["state"].as_str() {
                Some("completed") => Ok(()),
                Some("active") => Err("active".into()),
                _ => panic!(
                    "the turn ended otherwise: {result}\n{}",
                    self.rig.log_diagnostics(session)
                ),
            }
        })
        .await;
        run
    }

    /// The chat that the stand-in runner had, gone on here in `session` with one turn.
    async fn running(&self, session: &str) {
        self.arrive(session).await;
        self.turn(session, &format!("first-turn-in-{session}"))
            .await;
    }

    fn freeze_request() -> Value {
        json!({"move_id": MOVE_ON, "request_key": "freeze", "sealed": {
            "to": {"harness": "broca", "model": {"provider": "anthropic", "model": MODEL}},
        }})
    }

    /// Freezes `session` and waits until nothing runs in it any more.
    async fn freeze(&self, session: &str) -> Value {
        broca_test_support::wait_until("the chat to be idle", || async {
            let frozen = self
                .answer(session, ops::HARNESS_MOVE_FREEZE, Self::freeze_request())
                .await;
            match frozen["idle"].as_bool() {
                Some(true) => Ok(frozen),
                _ => Err(frozen.to_string()),
            }
        })
        .await
    }

    fn export_request(frozen: &Value, reader: &str) -> Value {
        json!({"move_id": MOVE_ON, "through_mid": frozen["through"]["mid"], "reader": reader,
            "request_key": format!("export for {reader}"), "sealed": true})
    }

    async fn export(&self, session: &str, frozen: &Value, reader: &str) -> Value {
        let request = Self::export_request(frozen, reader);
        self.answer(session, ops::HARNESS_MOVE_EXPORT, request)
            .await
    }

    /// The request that takes the chat of `frozen`, exported as `exported`, into `session`.
    fn import_request(frozen: &Value, exported: &Value, session: &str) -> Value {
        json!({
            "package": {
                "runner_module": "broca", "package_id": exported["package_id"],
                "bytes": exported["bytes"], "sha256": exported["sha256"],
            },
            "move_id": MOVE_ON, "to": "broca",
            "model": {"provider": "anthropic", "model": MODEL},
            "session_name": session, "request_key": "import",
            "sealed": {"parts": frozen["sealed"]["parts"]},
        })
    }

    /// Every message of the chat, oldest first, as `session.read` serves it across all parts.
    async fn messages(&self, session: &str) -> Vec<Value> {
        let mut messages: Vec<Value> = Vec::new();
        let mut params = json!({"from_ordinal": 1, "limit": 4, "include_sealed": true,
            "media": "media_refs", "tool_media": "refs"});
        loop {
            let page = self.answer(session, "session.read", params.clone()).await;
            messages.extend(page["messages"].as_array().unwrap().iter().cloned());
            if page["next_from_ordinal"].is_null() {
                return messages;
            }
            params["from_ordinal"] = page["next_from_ordinal"].clone();
        }
    }

    /// The bytes of the file `sha256` that a message of the chat shows.
    async fn file(&self, session: &str, sha256: &str) -> Vec<u8> {
        let read = json!({"sha256": sha256, "offset": 0, "length": 1 << 20});
        let read = self.answer(session, "session.media_read", read).await;
        STANDARD.decode(read["data"].as_str().unwrap()).unwrap()
    }

    /// Reads `method`'s pages to the end as `conn`'s module, on a route to a session of its own.
    async fn pages(&self, conn: &SubcConnection, method: &str, names: Value) -> Vec<u8> {
        let mut bytes = Vec::new();
        loop {
            let mut read = names.clone();
            read["offset"] = json!(bytes.len());
            read["limit"] = json!(3_000);
            let page = self
                .ask_on(conn, "the reader's own", false, method, read)
                .await
                .unwrap_or_else(|refusal| panic!("{method}: {refusal}"));
            assert_eq!(page["offset"], bytes.len());
            let data = STANDARD.decode(page["data_base64"].as_str().unwrap());
            let data = data.unwrap();
            assert_eq!(page["sha256"], sha256(&data));
            bytes.extend(data);
            match page["next_offset"].as_u64() {
                Some(next) => assert_eq!(next, bytes.len() as u64),
                None => return bytes,
            }
        }
    }

    /// Stops the rig and removes its files, after a test has passed.
    fn finish(self) {
        let root = self.rig.root.clone();
        drop(self);
        broca_test_support::remove_rig_dir(root);
    }
}

/// What a message is, without what a session says about it: each session has its own history.
fn facts(messages: &[Value]) -> Vec<Value> {
    let names = ["ordinal", "mid", "role", "message", "written_at"];
    let kept = |message: &Value| {
        let kept = names.map(|name| (name.to_owned(), message[name].clone()));
        Value::Object(kept.into_iter().collect())
    };
    messages.iter().map(kept).collect()
}

fn mids(messages: &[Value]) -> Vec<&str> {
    let named = messages.iter().map(|message| &message["mid"]);
    named.filter_map(Value::as_str).collect()
}

/// The contract's own checks take what the module declares, and the operations it declares are
/// the ones it answers.
async fn assert_move_offer(switch: &Switch) {
    let describe = switch.answer("any", "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe);
    let checked = checked.unwrap_or_else(|problems| panic!("{problems:?}: {describe}"));
    let harness_move = checked.harness_move.expect("harness_move must be offered");
    cortexkit_role_llm_runner::harness_move::check_harness_move(&harness_move).unwrap();
    assert_eq!(
        serde_json::to_value(&harness_move).unwrap(),
        json!({"format": "harness-move/v1", "exports": ["broca"], "imports": ["broca"]})
    );
    let sealed_history = checked
        .sealed_history
        .expect("sealed_history must be offered");
    sealed_history.check().unwrap();
    let mut readable = broca_session_store::session::readable_features().to_vec();
    if broca_session_loop::compaction::writes_reply_cleaning_6() {
        readable.push("reply-section-signs/v1");
    }
    assert_eq!(
        serde_json::to_value(&sealed_history).unwrap(),
        json!({
            "store": "broca",
            "reads": ["broca", "thalamus-harness"],
            "formats": {"broca": readable, "thalamus-harness": readable},
        })
    );
    let methods = describe["majors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|major| major["version"] == "llm-runner/v1")
        .expect("llm-runner/v1 must be declared")["ops"]
        .as_array()
        .unwrap();
    for group in ["harness_move", "sealed_history"] {
        assert!(
            checked.capabilities.iter().any(|name| name == group),
            "{group} must be declared"
        );
        for method in cortexkit_role_llm_runner::capabilities::group_ops(group).unwrap() {
            assert!(
                methods.iter().any(|name| name == method),
                "{method} must be declared"
            );
            let answer = switch.ask("any", method, json!({"unknown": 1})).await;
            assert_eq!(code(&answer), errors::INVALID_PARAMS, "{method}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_module_declares_what_it_serves() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    assert_move_offer(&switch).await;
    switch.finish();
}

/// A runner's package and its files come in over a route to it, and the chat reads as one: the
/// messages that stayed in the other module's files, and those that came along.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chat_comes_in_from_another_runner_and_goes_on() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    let taken = switch.arrive("arrived").await;
    assert_eq!(taken["session_id_new"], "arrived");
    assert!(taken["list"]["id"].is_string(), "{taken}");
    // The runner was asked by this module, on the role that it serves packages on.
    let asked = switch.source.binds.lock().unwrap().clone();
    assert!(!asked.is_empty());
    for bind in asked {
        assert_eq!(
            bind["principal"],
            json!({"kind": "reserved", "module_id": "broca"})
        );
        assert_eq!(bind["roles"], json!({"llm-runner": "v1"}));
    }

    switch.opens("arrived").await;
    switch.turn("arrived", "after-the-move").await;
    switch.opens("arrived").await;
    let messages = switch.messages("arrived").await;
    let ordinals: Vec<_> = messages.iter().map(|m| m["ordinal"].as_u64()).collect();
    let border = switch.source.border();
    let first = ordinals[0].unwrap();
    let counted: Vec<_> = (first..first + ordinals.len() as u64).map(Some).collect();
    assert_eq!(ordinals, counted, "no message is missing or twice");
    // The older ones are what their own module read from its files.
    let recorded = switch.source.recorded_messages();
    assert_eq!(recorded.len() as u64, border);
    let older = &messages[..recorded.len()];
    assert_eq!(mids(older), mids(&recorded));
    for (ours, theirs) in older.iter().zip(&recorded) {
        assert_eq!(ours["message"], theirs["message"], "{}", ours["mid"]);
    }
    let in_use = mids(&messages[recorded.len()..]);
    let came: Vec<_> = in_use
        .iter()
        .filter(|mid| mid.starts_with("in-use-"))
        .collect();
    assert_eq!(came.len(), 6, "{in_use:?}");
    let last = messages.last().unwrap();
    assert_eq!(last["role"], "assistant", "the turn's reply ends the chat");

    // A picture and a tool's result from before the border, and a file from after it.
    let picture = stand_ins::old_picture(&recorded);
    let bytes = switch.file("arrived", &picture).await;
    assert_eq!(sha256(&bytes), picture);
    assert!(older[2]["message"].to_string().contains("fixture output"));
    let document = switch
        .file("arrived", &sha256(&stand_ins::document()))
        .await;
    assert_eq!(document, stand_ins::document());
    // A reader that doesn't know the other module's rows isn't shown the chat's middle as its
    // start.
    let refused = switch
        .ask("arrived", "session.read", json!({"from_ordinal": first}))
        .await;
    assert_eq!(code(&refused), errors::SEALED_HISTORY_NOT_REQUESTED);
    switch.finish();
}

/// A frozen chat is handed to another runner in pages, which only name what was asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chat_is_handed_to_another_runner_in_pages() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    switch.running("chat").await;
    let messages = switch.messages("chat").await;
    let head = switch.answer("chat", "session.head", json!({})).await;
    let frozen = switch.freeze("chat").await;
    // Which formats the other runner has to know was said before the chat stopped.
    let formats = &frozen["sealed"]["formats"];
    assert_eq!(head["sealed_formats"], *formats, "{head}");
    let named: Vec<_> = formats.as_object().unwrap().keys().collect();
    assert_eq!(named, ["broca", "thalamus-harness"]);
    assert_eq!(frozen["through"]["mid"], messages.last().unwrap()["mid"]);
    let parts = frozen["sealed"]["parts"].as_array().unwrap();
    let stores: Vec<_> = parts.iter().map(|part| part["store"].as_str()).collect();
    assert_eq!(stores, [Some("thalamus-harness"), Some("broca")]);
    let sent = json!({"prompt": "late", "send_id": "late",
        "model": {"provider": "anthropic", "model": MODEL}});
    let refused = switch.ask("chat", "session.send", sent).await;
    assert_eq!(code(&refused), "session_moving");

    let exported = switch.export("chat", &frozen, READER).await;
    let reader = switch.connect_as(READER).await;
    let id = &exported["package_id"];
    let names = json!({"package_id": id});
    let package = switch
        .pages(&reader, ops::HARNESS_MOVE_PACKAGE_PAGE, names)
        .await;
    assert_eq!(exported["bytes"], package.len());
    assert_eq!(exported["sha256"], sha256(&package));
    let mut decoder = Decoder::new(&package[..]).unwrap();
    let mut entries = Vec::new();
    while let Some(entry) = decoder.next_entry().unwrap() {
        entries.push(serde_json::to_value(&entry.entry).unwrap());
    }
    let header = serde_json::to_value(decoder.header()).unwrap();
    decoder.finish().unwrap();
    assert_eq!(exported["entries"], entries.len());
    assert_eq!(header["sealed"]["parts"], frozen["sealed"]["parts"]);
    assert_eq!(header["compaction"]["provider"], COMPACTOR);
    // Exactly the messages after the parts, with a file, and a call with its result.
    let border = parts[1]["through"]["ordinal"].as_u64().unwrap();
    let numbers: Vec<_> = entries.iter().map(|e| e["source_entry"].as_u64()).collect();
    let newest = frozen["through"]["source_entry"].as_u64().unwrap();
    assert_eq!(numbers, (border + 1..=newest).map(Some).collect::<Vec<_>>());
    let calls = entries
        .iter()
        .flat_map(|entry| entry["parts"].as_array().unwrap());
    let call = calls
        .filter(|part| part["kind"] == "tool")
        .find(|part| part["call_id"] == "call-2")
        .unwrap();
    assert_eq!(call["status"], "completed");
    assert!(call.to_string().contains("in use result two"), "{call}");

    assert_eq!(exported["media"]["count"], 1);
    let files = stand_ins::files_in(&entries);
    let [(media_ref, digest)] = files.as_slice() else {
        panic!("one file is in use: {files:?}");
    };
    let names = json!({"package_id": id, "media_ref": media_ref});
    let bytes = switch
        .pages(&reader, ops::HARNESS_MOVE_MEDIA_PAGE, names)
        .await;
    assert_eq!(sha256(&bytes), *digest);
    assert_eq!(bytes, stand_ins::document());

    // The coordinator goes back: the chat goes on, and its package is gone.
    let abort = json!({"move_id": MOVE_ON, "request_key": "abort"});
    switch.answer("chat", ops::HARNESS_MOVE_ABORT, abort).await;
    let page = json!({"package_id": id, "offset": 0, "limit": 10});
    let gone = switch
        .ask_on(&reader, "own", false, ops::HARNESS_MOVE_PACKAGE_PAGE, page)
        .await;
    assert_eq!(code(&gone), errors::HARNESS_MOVE_PACKAGE_GONE);
    switch.turn("chat", "after-the-abort").await;
    assert_eq!(
        facts(&switch.messages("chat").await[..messages.len()]),
        facts(&messages)
    );
    switch.finish();
}

/// A chat goes from one session of the module to another through its own package. The first
/// session's closed messages are kept for as long as the second session needs them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chat_moves_to_another_session_of_the_module() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    switch.running("first").await;
    let before = switch.messages("first").await;
    let frozen = switch.freeze("first").await;
    let exported = switch.export("first", &frozen, "broca").await;
    let import = Switch::import_request(&frozen, &exported, "second");
    switch
        .answer("second", ops::HARNESS_MOVE_IMPORT, import)
        .await;
    let leave = json!({"move_id": MOVE_ON, "request_key": "leave"});
    for _ in 0..2 {
        let left = switch
            .answer("first", ops::SEALED_HISTORY_LEAVE, leave.clone())
            .await;
        assert_eq!(left, json!({}));
    }
    let refused = switch.ask("first", "session.read", json!({})).await;
    assert_eq!(code(&refused), errors::SESSION_LEFT);

    // Nobody has installed a view here, and the chat opens without one.
    switch.opens("second").await;
    let after = switch.messages("second").await;
    assert_eq!(facts(&after), facts(&before));
    let picture = stand_ins::old_picture(&before);
    assert_eq!(sha256(&switch.file("second", &picture).await), picture);
    switch.turn("second", "after-the-move").await;
    switch.opens("second").await;
    let later = switch.messages("second").await;
    assert_eq!(facts(&later[..before.len()]), facts(&before));
    assert!(later.len() > before.len());

    let part = &frozen["sealed"]["parts"][1];
    let release = json!({"request_key": "release", "part": {"store": part["store"],
        "locator": part["locator"], "incarnation": part["incarnation"]}});
    let method = ops::SEALED_HISTORY_RELEASE_PART;
    let refused = switch.ask("second", method, release.clone()).await;
    assert_eq!(code(&refused), errors::SEALED_PART_IN_USE);
    let released = switch.ask("first", "session.release", json!({})).await;
    assert_eq!(code(&released), errors::SEALED_PART_IN_USE);
    // Once the chat is gone, so is the need for the part.
    switch.answer("second", "session.release", json!({})).await;
    broca_test_support::wait_until("the part to be released", || async {
        match switch.ask("other", method, release.clone()).await {
            Ok(answer) if answer == json!({"released": true}) => Ok(()),
            answer => Err(format!("{answer:?}")),
        }
    })
    .await;
    let again = switch.answer("other", method, release).await;
    assert_eq!(again, json!({"released": false}));
    switch.finish();
}
