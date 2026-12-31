//! `session.stop_all` through the real serve connection, registry, store actor and session store,
//! in one process. The model, its tool and the answers of the tool modules are scripted; how a
//! module is really asked is covered by the llm-runner conformance kit against a running daemon.
#![cfg(all(debug_assertions, feature = "test-clock"))]

mod delivery_rig;
#[path = "stop_all/samples.rs"]
mod samples;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use broca_module::stop_all::{ModuleStop, SessionStopper, StopTarget};
use broca_module::store_open::StoreRuntime;
use broca_module::ServeHandler;
use broca_protocol::{BindIdentity, SessionScope};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::record::{HarnessFrozen, Record};
use broca_session_store::session::Session;
use delivery_rig::{result, Rig, Step};
use serde_json::{json, Value};
use subc_protocol::{Frame, FrameType, Principal};
use tokio::sync::{watch, Notify};
use tokio::time::Instant;

const OWNER: &str = "notes-app";
const CALLER: &str = "phone-app";

/// What a scripted tool module does when it is asked to stop a session's work.
#[derive(Clone)]
enum Act {
    Answers(Value, Option<u64>),
    NeverAnswers,
    Is(ModuleStop),
}

/// One request that reached a module, and what the session's stored records said then.
#[derive(Clone, Debug, PartialEq)]
struct Asked {
    module: String,
    request_id: String,
    runs_started: usize,
    runs_ended: usize,
}

/// The tool modules of the session. One without a script answers that it stopped nothing.
struct Modules {
    runtime: Arc<StoreRuntime>,
    acts: Mutex<HashMap<String, Act>>,
    asked: Mutex<Vec<Asked>>,
    entered: Notify,
    held: watch::Sender<bool>,
}

impl Modules {
    fn install(rig: &Rig) -> Arc<Self> {
        let modules = Arc::new(Self {
            runtime: rig.registry().store_runtime().unwrap(),
            acts: Mutex::default(),
            asked: Mutex::default(),
            entered: Notify::new(),
            held: watch::channel(false).0,
        });
        rig.registry().set_session_stopper(modules.clone());
        modules
    }

    fn act(&self, module: &str, act: Act) {
        self.acts.lock().unwrap().insert(module.into(), act);
    }

    fn hold(&self, hold: bool) {
        self.held.send_replace(hold);
    }

    fn asked(&self) -> Vec<Asked> {
        self.asked.lock().unwrap().clone()
    }

    /// The modules asked under `request_id`, by name.
    fn asked_for(&self, request_id: &str) -> Vec<String> {
        let mut asked: Vec<_> = self
            .asked()
            .into_iter()
            .filter(|asked| asked.request_id == request_id)
            .map(|asked| asked.module)
            .collect();
        asked.sort();
        asked
    }
}

#[async_trait::async_trait]
impl SessionStopper for Modules {
    async fn stop_session(
        &self,
        session: &BindIdentity,
        _: Option<&SessionScope>,
        target: &StopTarget,
        request_id: &str,
        _: Instant,
    ) -> ModuleStop {
        let view = self.runtime.current_view(session).await.unwrap().unwrap();
        let records = view.open_log_records().await.unwrap();
        let count = |kind: fn(&Record) -> bool| records.iter().filter(|(_, r)| kind(r)).count();
        self.asked.lock().unwrap().push(Asked {
            module: target.module.clone(),
            request_id: request_id.into(),
            runs_started: count(|record| matches!(record, Record::RunStart(_))),
            runs_ended: count(|record| matches!(record, Record::RunEnd(_))),
        });
        self.entered.notify_one();
        let _ = self.held.subscribe().wait_for(|held| !held).await;
        let act = self.acts.lock().unwrap().get(&target.module).cloned();
        match act {
            None => ModuleStop::Answered {
                items: Vec::new(),
                more: None,
            },
            Some(Act::Answers(items, more)) => ModuleStop::Answered {
                items: items.as_array().unwrap().clone(),
                more,
            },
            Some(Act::NeverAnswers) => std::future::pending().await,
            Some(Act::Is(answer)) => answer,
        }
    }
}

/// Freezes a plan's tools as its composition lists them.
struct Admitter;

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for Admitter {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        _: &BindIdentity,
        _: Option<&SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        let raw: Value = serde_json::from_str(&plan.text).unwrap();
        let mut tools = Vec::new();
        for provider in raw["composition"]["providers"].as_array().unwrap() {
            for tool in provider["tools"].as_array().unwrap() {
                let tool = json!({"name": tool["name"], "description": "", "module": provider["provider"],
                    "input_schema": {"type": "object"}});
                tools.push(serde_json::from_value(tool).unwrap());
            }
        }
        Ok(broca_fetch_plan::Admitted {
            manifest: broca_records::record::PlanManifest {
                route_providers: vec![],
                rich_ui: None,
                plan: broca_records::record::OpaqueJson::from_json_text(plan.text.clone()).unwrap(),
                plan_identity: plan.identity.clone(),
                composition_digest: plan.composition_digest.clone(),
                fetches: vec![],
                tools: Arc::new(tools),
                system_text: "".into(),
                system_digest: "system".into(),
                join_version: 1,
                role_versions: Default::default(),
                declarations: vec![],
            },
        })
    }
}

/// A plan that offers one tool of each of `modules`, given in the order of their names (the first
/// one's is `work`), and lets
/// [`CALLER`] send, and stop the turn when `interrupt`.
fn plan(modules: &[&str], interrupt: bool) -> Value {
    let providers: Vec<_> = modules
        .iter()
        .enumerate()
        .map(|(index, module)| {
            let name = if index == 0 {
                "work".into()
            } else {
                format!("{module}_tool")
            };
            json!({"provider": module, "tools": [{"name": name, "capabilities": []}]})
        })
        .collect();
    let composition = json!({"providers": providers, "step_transform_items": []});
    json!({
        "tool_items": modules.iter().map(|module| json!({"provider": module, "params": {}})).collect::<Vec<_>>(),
        "system_text_items": [],
        "step_transform_items": [],
        "composition_digest":
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
        "senders": [{"module": CALLER, "idle_start": true, "interrupt": interrupt}],
    })
}

fn module(name: &str) -> Option<Principal> {
    Some(Principal::Reserved {
        module_id: name.into(),
    })
}

fn error(frame: &Frame) -> Value {
    assert_eq!(frame.header.ty, FrameType::Error, "{frame:?}");
    serde_json::from_slice(&frame.body).unwrap()
}

fn stop_request(params: Value) -> Value {
    json!({"method": "session.stop_all", "params": params})
}

/// A chat of [`OWNER`] on channel 7 with [`CALLER`] on channel 8.
struct Chat {
    rig: Rig,
    modules: Arc<Modules>,
}

impl Chat {
    async fn new(tag: &str) -> Self {
        let mut chat = Self::over(Rig::start(&format!("stop-all-{tag}")).await).await;
        chat.rig.registry().set_plan_admitter(Arc::new(Admitter));
        chat.bind().await;
        chat
    }

    async fn over(rig: Rig) -> Self {
        let modules = Modules::install(&rig);
        Self { rig, modules }
    }

    async fn bind(&mut self) {
        for (channel, name) in [(7, OWNER), (8, CALLER)] {
            self.rig.bind_as(channel, module(name)).await;
        }
    }

    async fn send(&mut self, id: &str, extra: Value) -> Value {
        let mut params = json!({"send_id": id, "prompt": format!("message {id}"),
            "model": {"provider": "fake", "model": "fake"}});
        for (name, value) in extra.as_object().unwrap() {
            params[name] = value.clone();
        }
        let frame = self
            .rig
            .request(7, json!({"method": "session.send", "params": params}))
            .await;
        result(&frame)
    }

    /// Starts a turn under `plan` whose model doesn't answer, and returns its run.
    async fn start_turn(&mut self, id: &str, plan: Option<Value>) -> String {
        self.rig.script.hold_model(true);
        let extra = plan.map_or(json!({}), |plan| json!({"plan": plan}));
        let sent = self.send(id, extra).await;
        self.rig.wait_entered().await;
        sent["run_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{sent}"))
            .to_owned()
    }

    /// Runs a whole turn.
    async fn turn(&mut self, id: &str, plan: Option<Value>) -> String {
        self.rig.script.hold_model(false);
        let extra = plan.map_or(json!({}), |plan| json!({"plan": plan}));
        let sent = self.send(id, extra).await;
        self.rig.wait_idle().await;
        sent["run_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{sent}"))
            .to_owned()
    }

    async fn stop(&mut self, params: Value) -> Value {
        result(&self.rig.request(7, stop_request(params)).await)
    }

    async fn run_state(&mut self, run_id: &str) -> String {
        let frame = self
            .rig
            .request(
                7,
                json!({"method": "run.status", "params": {"run_id": run_id}}),
            )
            .await;
        result(&frame)["state"].as_str().unwrap().to_owned()
    }

    /// Sends a request that dies while the modules hold it: it ended the turn, and got no answer.
    async fn stop_unanswered(&mut self, params: Value) {
        self.modules.hold(true);
        let registry = self.rig.registry().clone();
        let session = self.rig.session.clone();
        let request = tokio::spawn(async move {
            let owner = broca_protocol::BindPrincipal::Reserved {
                module_id: OWNER.into(),
            };
            let request = broca_module::stop_all::check_params(&params).unwrap();
            let scope = broca_protocol::SendScope::DaemonWithoutScopes;
            registry
                .stop_all(&session, request, Some(&owner), &scope)
                .await
        });
        self.modules.entered.notified().await;
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        self.modules.hold(false);
        self.modules.asked.lock().unwrap().clear();
    }

    /// Stops the module and opens the same chat again.
    async fn restart(self) -> Self {
        self.rig.script.hold_model(false);
        assert!(self.rig.registry().stop_and_seal().await);
        let mut chat = Self::over(self.rig.restart().await).await;
        chat.rig.registry().set_plan_admitter(Arc::new(Admitter));
        chat.bind().await;
        chat
    }

    /// Runs `sql` on the database that holds the requests.
    fn alter_store(&self, sql: &str) {
        let db = rusqlite::Connection::open(self.rig.dir.join("store.db")).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        db.execute_batch(sql).unwrap();
    }

    /// The `request_id` of each request that is recorded, with or without an answer.
    fn recorded(&self) -> Vec<String> {
        let db = rusqlite::Connection::open(self.rig.dir.join("store.db")).unwrap();
        let mut rows = db
            .prepare("SELECT request_id FROM stop_all_reply ORDER BY request_id")
            .unwrap();
        let ids = rows.query_map([], |row| row.get(0)).unwrap();
        ids.collect::<Result<_, _>>().unwrap()
    }

    async fn cancels(&self) -> usize {
        let records = self.rig.records().await;
        let cancel = |record: &&Record| matches!(record, Record::CancelRequest(_));
        records.iter().filter(cancel).count()
    }

    /// The `send_id` of each run that was started, in order.
    async fn started(&self) -> Vec<String> {
        self.rig
            .records()
            .await
            .into_iter()
            .filter_map(|record| match record {
                Record::RunStart(start) => start.send_id,
                _ => None,
            })
            .collect()
    }
}

/// The entry of `provider` in a reply.
fn of<'a>(reply: &'a Value, provider: &str) -> &'a Value {
    let mut entries = reply["providers"].as_array().unwrap().iter();
    entries
        .find(|entry| entry["provider"] == provider)
        .unwrap_or_else(|| panic!("{provider} is missing: {reply}"))
}

#[tokio::test]
async fn modules_are_asked_once_the_turns_end_is_stored() {
    let mut chat = Chat::new("order").await;
    let run_id = chat
        .start_turn("one", Some(plan(&["aft", "notes"], true)))
        .await;
    let reply = chat.stop(json!({"request_id": "stop"})).await;
    assert_eq!(chat.run_state(&run_id).await, "cancelled");
    assert!(chat.rig.records().await.iter().any(|record| {
        matches!(record, Record::CancelRequest(cancel)
            if cancel.reason.as_deref() == Some("person_stopped"))
    }));
    assert_eq!(
        reply,
        json!({"providers": [
            {"provider": "aft", "outcome": "answered", "items": []},
            {"provider": "notes", "outcome": "answered", "items": []},
        ], "runner": {"items": []}})
    );
    assert_eq!(chat.modules.asked_for("stop"), ["aft", "notes"]);
    for asked in chat.modules.asked() {
        assert_eq!((asked.runs_started, asked.runs_ended), (1, 1), "{asked:?}");
    }
    chat.rig.finish().await;
}

#[tokio::test]
async fn a_message_waits_until_the_modules_answered() {
    let mut chat = Chat::new("queue").await;
    chat.start_turn("one", Some(plan(&["aft"], true))).await;
    let waits = chat.send("waits", json!({"delivery": "queue"})).await;
    assert_eq!(waits["state"], "pending", "{waits}");
    chat.modules.hold(true);
    let stop = chat
        .rig
        .request_open(7, stop_request(json!({"request_id": "stop"})))
        .await;
    chat.modules.entered.notified().await;
    chat.rig.script.hold_model(false);
    // The module still holds the request. A new message is accepted and waits as well.
    let later = chat.send("later", json!({"delivery": "queue"})).await;
    assert_eq!(later["state"], "pending", "{later}");
    assert_eq!(chat.started().await, ["one"]);
    chat.modules.hold(false);
    result(&chat.rig.reply_to(stop).await);
    chat.rig.wait_for_finished(3).await;
    assert_eq!(chat.started().await, ["one", "waits", "later"]);

    // The same for a chat that was idle when it was stopped.
    chat.rig.wait_idle().await;
    chat.modules.hold(true);
    let stop = chat
        .rig
        .request_open(7, stop_request(json!({"request_id": "idle"})))
        .await;
    chat.modules.entered.notified().await;
    let last = chat.send("last", json!({})).await;
    assert_eq!(last["state"], "pending", "{last}");
    assert_eq!(chat.started().await.len(), 3);
    chat.modules.hold(false);
    result(&chat.rig.reply_to(stop).await);
    chat.rig.wait_for_finished(4).await;
    chat.rig.finish().await;
}

#[tokio::test]
async fn a_request_that_dies_lets_the_queue_go_on() {
    let mut chat = Chat::new("dies").await;
    chat.start_turn("one", Some(plan(&["aft"], true))).await;
    chat.send("waits", json!({"delivery": "queue"})).await;
    chat.stop_unanswered(json!({"request_id": "dies"})).await;
    chat.rig.script.hold_model(false);
    chat.rig.wait_for_finished(2).await;
    assert_eq!(chat.started().await, ["one", "waits"]);
    chat.rig.finish().await;
}

#[tokio::test]
async fn a_repeat_gets_the_first_answer_and_stops_nothing_that_began_later() {
    let mut chat = Chat::new("repeat").await;
    chat.start_turn("one", Some(plan(&["aft"], true))).await;
    let item = json!([{"kind": "shell", "id": "s1", "label": "Tests", "outcome": "stopped"}]);
    chat.modules.act("aft", Act::Answers(item, None));
    let first = chat.stop(json!({"request_id": "stop"})).await;
    chat.modules.act("aft", Act::Is(ModuleStop::NoAnswer));

    let second_run = chat.start_turn("two", None).await;
    assert_eq!(chat.stop(json!({"request_id": "stop"})).await, first);
    assert_eq!(chat.run_state(&second_run).await, "active");
    assert_eq!(chat.modules.asked().len(), 1);

    chat.rig.script.hold_model(false);
    chat.rig.wait_idle().await;
    assert!(chat.rig.registry().stop_and_seal().await);
    let mut chat = Chat::over(chat.rig.restart().await).await;
    chat.bind().await;
    assert_eq!(chat.stop(json!({"request_id": "stop"})).await, first);
    assert_eq!(chat.modules.asked(), []);
    chat.rig.finish().await;
}

#[tokio::test]
async fn an_equal_request_at_the_same_time_waits_for_the_first() {
    let mut chat = Chat::new("same-time").await;
    chat.start_turn("one", Some(plan(&["aft"], true))).await;
    chat.modules.hold(true);
    let first = chat
        .rig
        .request_open(7, stop_request(json!({"request_id": "stop"})))
        .await;
    chat.modules.entered.notified().await;
    let second = chat
        .rig
        .request_open(8, stop_request(json!({"request_id": "stop"})))
        .await;
    // A read sent after it is answered while it waits.
    let status = chat
        .rig
        .request(7, json!({"method": "run.status", "params": {}}));
    assert_eq!(result(&status.await)["state"], "idle");
    chat.modules.hold(false);
    let first = chat.rig.reply_to(first).await;
    let second = chat.rig.reply_to(second).await;
    assert_eq!(result(&first), result(&second));
    assert_eq!(chat.modules.asked().len(), 1);
    chat.rig.finish().await;
}

/// Two silent modules cost the budget once, and neither they nor the others change what the one
/// that answers says. Its answer has members, a kind and an outcome that this version doesn't know.
#[tokio::test]
async fn a_modules_trouble_changes_no_other_entry_and_costs_the_budget_once() {
    let mut chat = Chat::new("trouble").await;
    let modules = ["aft", "gone", "mute", "plain", "silent"];
    chat.start_turn("one", Some(plan(&modules, true))).await;
    let items = json!([
        {"kind": "remote_build", "id": "b1", "label": "Build", "outcome": "paused"},
        {"kind": "hologram", "label": "x", "outcome": "folded", "colour": {"r": [1, 2.5]}},
    ]);
    chat.modules
        .act("aft", Act::Answers(items.clone(), Some(7)));
    chat.modules.act("silent", Act::NeverAnswers);
    chat.modules.act("mute", Act::NeverAnswers);
    chat.modules.act("gone", Act::Is(ModuleStop::Unreachable));
    chat.modules.act("plain", Act::Is(ModuleStop::NotDeclared));
    let began = Instant::now();
    let reply = chat.stop(json!({"request_id": "stop"})).await;
    let took = began.elapsed();
    assert!(took >= Duration::from_secs(14), "{took:?}");
    assert!(took < Duration::from_secs(19), "{took:?}");
    assert_eq!(
        *of(&reply, "aft"),
        json!({"provider": "aft", "outcome": "answered", "items": items, "more": 7})
    );
    for (provider, outcome) in [
        ("silent", "no_answer"),
        ("mute", "no_answer"),
        ("gone", "unreachable"),
        ("plain", "not_declared"),
    ] {
        assert_eq!(
            *of(&reply, provider),
            json!({"provider": provider, "outcome": outcome})
        );
    }
    assert_eq!(reply["providers"].as_array().unwrap().len(), modules.len());
    chat.rig.finish().await;
}

/// The run's own plan and the plan in force are asked, and no other module.
#[tokio::test]
async fn the_modules_of_the_run_and_of_the_plan_in_force_are_asked() {
    let mut chat = Chat::new("lists").await;
    let first = chat.turn("one", Some(plan(&["aft", "notes"], true))).await;
    let next = plan(&["aft", "mail"], true);
    let refresh = json!({"plan": next, "policy": "immediately", "generation": 1});
    let accepted = chat
        .rig
        .request(7, json!({"method": "session.refresh", "params": refresh}))
        .await;
    result(&accepted);
    // A plan that no run has applied yet started no work.
    chat.stop(json!({"request_id": "pending"})).await;
    assert_eq!(chat.modules.asked_for("pending"), ["aft", "notes"]);

    chat.turn("two", None).await;
    chat.stop(json!({"request_id": "latest"})).await;
    assert_eq!(chat.modules.asked_for("latest"), ["aft", "mail"]);
    chat.stop(json!({"request_id": "named", "run_id": first}))
        .await;
    assert_eq!(chat.modules.asked_for("named"), ["aft", "mail", "notes"]);
    chat.rig.finish().await;
}

#[tokio::test]
async fn a_session_that_never_ran_has_nothing_to_stop() {
    let mut chat = Chat::new("never-ran").await;
    let empty = json!({"providers": [], "runner": {"items": []}});
    assert_eq!(chat.stop(json!({"request_id": "stop"})).await, empty);
    let params = json!({"request_id": "named", "run_id": "none"});
    let refused = error(&chat.rig.request(7, stop_request(params)).await);
    assert_eq!(refused["detail"]["field"], "run_id", "{refused}");
    assert_eq!(chat.modules.asked(), []);
    chat.rig.finish().await;
}

/// A module that the plan lets send but not stop is refused, also for a request that was answered
/// while it still might.
#[tokio::test]
async fn only_who_may_stop_the_turn_may_stop_everything() {
    let mut chat = Chat::new("grant").await;
    let run_id = chat.start_turn("one", Some(plan(&["aft"], true))).await;
    let ask = || stop_request(json!({"request_id": "stop"}));
    let granted = result(&chat.rig.request(8, ask()).await);
    assert_eq!(chat.run_state(&run_id).await, "cancelled");
    assert_eq!(result(&chat.rig.request(8, ask()).await), granted);

    let without = plan(&["aft"], false);
    let refresh = json!({"plan": without, "policy": "immediately", "generation": 1});
    let refresh = json!({"method": "session.refresh", "params": refresh});
    result(&chat.rig.request(7, refresh).await);
    let next = chat.start_turn("two", None).await;
    let records = chat.rig.records().await.len();
    for request_id in ["stop", "another"] {
        let request = stop_request(json!({"request_id": request_id}));
        let refused = error(&chat.rig.request(8, request).await);
        assert_eq!(refused["code"], "scope_owner_mismatch", "{refused}");
    }
    assert_eq!(chat.run_state(&next).await, "active");
    assert_eq!(chat.rig.records().await.len(), records);
    assert_eq!(chat.modules.asked().len(), 1);
    assert_eq!(chat.recorded(), ["stop"]);
    // The refused request left nothing behind, so the owner's under the same id is a new one.
    chat.stop(json!({"request_id": "another"})).await;
    assert_eq!(chat.run_state(&next).await, "cancelled");
    chat.rig.finish().await;
}

#[tokio::test]
async fn a_malformed_request_or_a_foreign_run_changes_nothing() {
    let mut chat = Chat::new("foreign").await;
    let run_id = chat.start_turn("one", Some(plan(&["aft"], true))).await;
    let records = chat.rig.records().await.len();
    for (params, field) in [
        (json!({}), "request_id"),
        (json!({"request_id": ""}), "request_id"),
        (json!({"request_id": "é"}), "request_id"),
        (
            json!({"request_id": "stop", "session": "delivery"}),
            "session",
        ),
        (json!({"request_id": "stop", "at": "now"}), "at"),
        (
            json!({"request_id": "stop", "run_id": "of-another-chat"}),
            "run_id",
        ),
    ] {
        let refused = error(&chat.rig.request(7, stop_request(params)).await);
        assert_eq!(refused["code"], "invalid_params", "{refused}");
        assert_eq!(refused["detail"]["field"], field, "{refused}");
    }
    assert_eq!(chat.run_state(&run_id).await, "active");
    assert_eq!(chat.rig.records().await.len(), records);
    assert_eq!(chat.modules.asked(), []);
    assert!(chat.recorded().is_empty());
    let stopped = chat
        .stop(json!({"request_id": "stop", "run_id": run_id}))
        .await;
    assert_eq!(of(&stopped, "aft")["outcome"], "answered");
    assert_eq!(chat.run_state(&run_id).await, "cancelled");
    chat.rig.finish().await;
}

/// A turn that doesn't end in time leaves its request refused with nothing asked or stored. An
/// equal request that waited meanwhile then runs itself, and finds the turn's stop recorded.
#[tokio::test]
async fn a_turn_that_does_not_end_in_time_is_refused_and_may_be_asked_again() {
    let mut chat = Chat::new("not-ended").await;
    chat.rig
        .script
        .push(&[Step::Call("slow"), Step::Text("never")]);
    chat.rig.script.hold_tool(true);
    let extra = json!({"plan": plan(&["aft"], true)});
    let sent = chat.send("one", extra).await;
    let run_id = sent["run_id"].as_str().unwrap().to_owned();
    chat.rig.wait_entered().await;
    let ask = || stop_request(json!({"request_id": "stop"}));
    let first = chat.rig.request_open(7, ask()).await;
    let second = chat.rig.request_open(8, ask()).await;
    let refused = error(&chat.rig.reply_to(first).await);
    assert_eq!(refused["code"], "stop_all_turn_not_ended", "{refused}");
    assert_eq!(refused["detail"]["class"], "transient", "{refused}");
    assert_eq!(chat.modules.asked(), []);
    let address = broca_core::session_addr(&chat.rig.session);
    assert_eq!(
        chat.rig
            .store
            .stop_all_request(&address, "stop")
            .unwrap()
            .map(|request| request.reply),
        Some(None),
        "the turn is recorded, and nothing else"
    );
    let cancels = |records: &[Record]| {
        let cancel = |record: &&Record| matches!(record, Record::CancelRequest(_));
        records.iter().filter(cancel).count()
    };
    assert_eq!(cancels(&chat.rig.records().await), 1);

    chat.rig.script.hold_tool(false);
    let reply = result(&chat.rig.reply_to(second).await);
    assert_eq!(of(&reply, "aft")["outcome"], "answered");
    assert_eq!(chat.run_state(&run_id).await, "cancelled");
    assert_eq!(cancels(&chat.rig.records().await), 1);
    chat.rig.finish().await;
}

/// A chat that is frozen for a move to another harness takes no message any more, but its work can
/// still be stopped, as `run.cancel` still stops its turn.
#[tokio::test]
async fn a_chat_frozen_for_another_harness_can_still_be_stopped() {
    let mut chat = Chat::new("frozen").await;
    let run_id = chat.turn("one", Some(plan(&["aft"], true))).await;
    let before = chat.stop(json!({"request_id": "before"})).await;
    assert!(chat.rig.registry().stop_and_seal().await);
    let mut chat = Chat::over(chat.rig.restart().await).await;
    freeze(&chat.rig).await;
    chat.bind().await;
    let cancel = json!({"method": "run.cancel", "params": {"run_id": run_id}});
    assert_eq!(
        result(&chat.rig.request(7, cancel).await),
        json!("not_active")
    );
    assert_eq!(chat.stop(json!({"request_id": "before"})).await, before);
    assert_eq!(chat.modules.asked(), []);
    chat.stop(json!({"request_id": "after"})).await;
    assert_eq!(chat.modules.asked_for("after"), ["aft"]);
    chat.rig.finish().await;
}

/// A repeat waits while the first request runs. The owner's new plan takes the caller's right away
/// meanwhile, so the repeat doesn't get to read the answer.
#[tokio::test]
async fn a_repeat_that_waited_is_admitted_again() {
    let mut chat = Chat::new("revoked").await;
    chat.start_turn("one", Some(plan(&["aft"], true))).await;
    chat.modules.hold(true);
    let ask = || stop_request(json!({"request_id": "stop"}));
    let first = chat.rig.request_open(8, ask()).await;
    chat.modules.entered.notified().await;
    let repeat = chat.rig.request_open(8, ask()).await;
    // The session's requests are taken in order: this one only after the repeat began to wait.
    let without = json!({"plan": plan(&["aft"], false), "policy": "immediately", "generation": 1});
    let refresh = json!({"method": "session.refresh", "params": without});
    result(&chat.rig.request(7, refresh).await);
    chat.modules.hold(false);
    result(&chat.rig.reply_to(first).await);
    let refused = error(&chat.rig.reply_to(repeat).await);
    assert_eq!(refused["code"], "scope_owner_mismatch", "{refused}");
    assert_eq!(chat.modules.asked().len(), 1);
    chat.rig.finish().await;
}

/// A request that got no answer is sent again after another turn began: it ends nothing, whether it
/// names its run or not, also after a restart.
#[tokio::test]
async fn a_repeat_without_an_answer_ends_no_later_turn() {
    let mut chat = Chat::new("later").await;
    let first = chat.start_turn("one", Some(plan(&["aft"], true))).await;
    let plain = json!({"request_id": "plain"});
    let named = json!({"request_id": "named", "run_id": first});
    for request in [&plain, &named] {
        chat.stop_unanswered(request.clone()).await;
    }
    assert_eq!(chat.run_state(&first).await, "cancelled");
    let second = chat.start_turn("two", None).await;
    let before = chat.rig.records().await.len();
    for request in [&plain, &named] {
        let refused = error(&chat.rig.request(7, stop_request(request.clone())).await);
        assert_eq!(
            refused,
            json!({"code": "stop_all_superseded",
                "message": "A later turn has begun. Stop it with a new request.",
                "detail": {"class": "permanent"}})
        );
    }
    assert_eq!(chat.run_state(&second).await, "active");
    assert_eq!(chat.rig.records().await.len(), before);
    assert_eq!(chat.modules.asked(), []);

    let mut chat = chat.restart().await;
    for request in [&plain, &named] {
        let refused = error(&chat.rig.request(7, stop_request(request.clone())).await);
        assert_eq!(refused["code"], "stop_all_superseded", "{refused}");
    }
    assert_eq!(chat.modules.asked(), []);
    chat.stop(json!({"request_id": "new"})).await;
    assert_eq!(chat.modules.asked_for("new"), ["aft"]);
    chat.rig.finish().await;
}

/// While the turn it was about is still the latest, a request that got no answer goes on where it
/// was cut, also after a restart.
#[tokio::test]
async fn a_repeat_without_an_answer_goes_on_for_the_same_turn() {
    let mut chat = Chat::new("same-turn").await;
    let run_id = chat.start_turn("one", Some(plan(&["aft"], true))).await;
    let requests = [
        json!({"request_id": "plain"}),
        json!({"request_id": "named", "run_id": run_id}),
        json!({"request_id": "restarted"}),
    ];
    for request in &requests {
        chat.stop_unanswered(request.clone()).await;
    }
    for request in &requests[..2] {
        let reply = chat.stop(request.clone()).await;
        assert_eq!(of(&reply, "aft")["outcome"], "answered");
    }
    assert_eq!(chat.modules.asked().len(), 2);
    let mut chat = chat.restart().await;
    let reply = chat.stop(requests[2].clone()).await;
    assert_eq!(of(&reply, "aft")["outcome"], "answered");
    assert_eq!(chat.modules.asked_for("restarted"), ["aft"]);
    assert_eq!(chat.cancels().await, 1);
    chat.rig.finish().await;
}

/// A request that came before the chat had any turn is about none, not about the first one.
#[tokio::test]
async fn a_request_from_before_the_first_turn_does_not_end_it() {
    let mut chat = Chat::new("before-first").await;
    let address = broca_core::session_addr(&chat.rig.session);
    // The request was cut after it was recorded and before its answer was.
    let about = chat
        .rig
        .store
        .begin_stop_all(&address, "stop", "[null,null]", 1)
        .unwrap();
    let empty = json!({"providers": [], "runner": {"items": []}});
    chat.stop(json!({"request_id": "other"})).await;
    let db = rusqlite::Connection::open(chat.rig.dir.join("store.db")).unwrap();
    let other: String = db
        .query_row(
            "SELECT turn FROM stop_all_reply WHERE request_id='other'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(other, about, "how a request about no turn is recorded");
    drop(db);
    let run_id = chat.start_turn("one", Some(plan(&["aft"], true))).await;
    let ask = stop_request(json!({"request_id": "stop"}));
    let refused = error(&chat.rig.request(7, ask).await);
    assert_eq!(refused["code"], "stop_all_superseded", "{refused}");
    assert_eq!(chat.run_state(&run_id).await, "active");
    // One that was answered keeps its answer.
    assert_eq!(chat.stop(json!({"request_id": "other"})).await, empty);
    assert_eq!(chat.run_state(&run_id).await, "active");
    chat.rig.finish().await;
}

#[tokio::test]
async fn a_request_that_cannot_be_recorded_stops_nothing() {
    let mut chat = Chat::new("unrecorded").await;
    let run_id = chat.start_turn("one", Some(plan(&["aft"], true))).await;
    let ask = || stop_request(json!({"request_id": "stop"}));
    chat.alter_store(
        "CREATE TRIGGER refuse_rows BEFORE INSERT ON stop_all_reply
         BEGIN SELECT RAISE(ABORT, 'no room'); END;",
    );
    let refused = error(&chat.rig.request(7, ask()).await);
    assert_eq!(refused, unconfirmed());
    assert_eq!(chat.run_state(&run_id).await, "active");
    assert_eq!(chat.cancels().await, 0);
    assert_eq!(chat.modules.asked(), []);

    // The turn can be recorded, but not the answer: the same request goes on once that can be, too.
    chat.alter_store(
        "DROP TRIGGER refuse_rows;
         CREATE TRIGGER refuse_answers BEFORE UPDATE ON stop_all_reply
         BEGIN SELECT RAISE(ABORT, 'no room'); END;",
    );
    let refused = error(&chat.rig.request(7, ask()).await);
    assert_eq!(refused["detail"]["class"], "transient", "{refused}");
    assert_eq!(chat.run_state(&run_id).await, "cancelled");
    chat.alter_store("DROP TRIGGER refuse_answers;");
    let reply = chat.stop(json!({"request_id": "stop"})).await;
    assert_eq!(of(&reply, "aft")["outcome"], "answered");
    assert_eq!(chat.cancels().await, 1);
    chat.rig.finish().await;
}

/// What a request gets whose turn couldn't be recorded. It says nothing about a later turn and doesn't
/// invite a repeat, which could end one.
fn unconfirmed() -> Value {
    json!({"code": "stop_all_superseded",
        "message": "Model Runner could not confirm which turn to stop. Choose Stop everything again \
            to make a new request.",
        "detail": {"class": "permanent"}})
}

/// Where the requests are kept can't be read for a moment. Who may not stop the turn, and who sends a
/// wrong request, still hears just that.
#[tokio::test]
async fn a_passing_failure_of_the_store_invites_no_repeat() {
    let mut chat = Chat::new("store-away").await;
    let run_id = chat.start_turn("one", Some(plan(&["aft"], true))).await;
    chat.rig.bind_as(9, module("other-app")).await;
    let ask = |params: Value| stop_request(params);
    chat.alter_store("ALTER TABLE stop_all_reply RENAME TO away;");
    let refused = error(
        &chat
            .rig
            .request(7, ask(json!({"request_id": "stop"})))
            .await,
    );
    assert_eq!(refused, unconfirmed());
    let refused = error(
        &chat
            .rig
            .request(9, ask(json!({"request_id": "stop"})))
            .await,
    );
    assert_eq!(refused["code"], "scope_owner_mismatch", "{refused}");
    let refused = error(&chat.rig.request(7, ask(json!({"request_id": ""}))).await);
    assert_eq!(refused["code"], "invalid_params", "{refused}");
    assert_eq!(chat.run_state(&run_id).await, "active");
    assert_eq!(chat.cancels().await, 0);
    assert_eq!(chat.modules.asked(), []);
    chat.alter_store("ALTER TABLE away RENAME TO stop_all_reply;");
    let reply = chat.stop(json!({"request_id": "new"})).await;
    assert_eq!(of(&reply, "aft")["outcome"], "answered");
    chat.rig.finish().await;
}

/// The caller of a request is checked before anything looks at the request itself. When that check
/// fails for a moment, the caller may send the request again only if its turn is on record.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_failed_check_of_the_caller_invites_a_repeat_only_for_a_recorded_turn() {
    use broca_module::store_open::next_head_probe_for_test;
    use broca_records::session_storage::{session_storage_class, session_storage_head};
    let mut chat = Chat::new("early").await;
    let run_id = chat.start_turn("one", Some(plan(&["aft"], true))).await;
    chat.stop_unanswered(json!({"request_id": "recorded"}))
        .await;
    let mut chat = chat.restart().await;
    let address = broca_core::session_addr(&chat.rig.session);
    let class = session_storage_class(&chat.rig.dir, &address)
        .unwrap()
        .unwrap();
    let head = session_storage_head(&chat.rig.dir, class, &address);
    let fail_once =
        || next_head_probe_for_test(head.clone(), || Err(std::io::Error::from_raw_os_error(5)));

    fail_once();
    let cancel = json!({"method": "run.cancel", "params": {"run_id": run_id}});
    let shared = error(&chat.rig.request(7, cancel).await);
    assert_eq!(shared["code"], "open_failed", "{shared}");
    fail_once();
    let new = stop_request(json!({"request_id": "new"}));
    assert_eq!(error(&chat.rig.request(7, new).await), unconfirmed());
    fail_once();
    let recorded = stop_request(json!({"request_id": "recorded"}));
    assert_eq!(error(&chat.rig.request(7, recorded).await), shared);
    assert_eq!(chat.modules.asked(), []);
    assert_eq!(chat.recorded(), ["recorded"]);

    // Nothing fails any more.
    let reply = chat.stop(json!({"request_id": "recorded"})).await;
    assert_eq!(of(&reply, "aft")["outcome"], "answered");
    chat.rig.finish().await;
}

/// The disk is full for a moment while the modules are being asked, so the writer of the chat has to be
/// replaced. No message starts before the modules answered, and none that was accepted is lost.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_failed_write_during_a_stop_lets_no_message_start() {
    let mut chat = Chat::new("full-disk").await;
    chat.turn("one", Some(plan(&["aft"], true))).await;
    chat.modules.hold(true);
    let ask = stop_request(json!({"request_id": "stop"}));
    let stop = chat.rig.request_open(7, ask).await;
    chat.modules.entered.notified().await;
    let waits = chat.send("waits", json!({"delivery": "queue"})).await;
    assert_eq!(waits["state"], "pending", "{waits}");
    let message = |id: &str| {
        json!({"method": "session.send", "params": {"send_id": id, "prompt": id,
            "model": {"provider": "fake", "model": "fake"}, "delivery": "queue"}})
    };
    broca_session_store::backend::fill_disk_for_next_append_for_test();
    let refused = error(&chat.rig.request(7, message("full")).await);
    assert_eq!(refused["detail"]["class"], "transient", "{refused}");
    // Whichever writer takes this one, it may start nothing yet.
    chat.rig.request(7, message("next")).await;
    assert_eq!(chat.started().await, ["one"]);

    chat.modules.hold(false);
    let reply = result(&chat.rig.reply_to(stop).await);
    assert_eq!(of(&reply, "aft")["outcome"], "answered");
    chat.rig.script.hold_model(false);
    chat.send("after", json!({"delivery": "queue"})).await;
    broca_test_support::wait_until("the messages that were accepted run", || async {
        let started = chat.started().await;
        if started.starts_with(&["one".into(), "waits".into()]) && started.contains(&"after".into())
        {
            Ok(())
        } else {
            Err(format!("{started:?}"))
        }
    })
    .await;
    chat.rig.finish().await;
}

/// The stopped turn's end can't be stored. In memory the turn looks ended, but no module is asked. The
/// same request goes on once the end is stored.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_turn_whose_end_cannot_be_stored_asks_no_module() {
    let mut chat = Chat::new("lost-end").await;
    let held = chat.rig.dir.join("held-ends");
    std::fs::create_dir_all(&held).unwrap();
    std::env::set_var("BROCA_TEST_HELD_ENDS", &held);
    let run_id = chat.start_turn("one", Some(plan(&["aft"], true))).await;
    let end = held.join(&chat.rig.session.session);
    std::fs::write(&end, []).unwrap();
    let ask = || stop_request(json!({"request_id": "stop"}));
    let stop = chat.rig.request_open(7, ask()).await;
    broca_test_support::wait_until("the turn is being stopped", || async {
        match chat.cancels().await {
            1 => Ok(()),
            other => Err(other.to_string()),
        }
    })
    .await;
    broca_session_store::backend::fill_disk_for_next_append_for_test();
    std::fs::remove_file(&end).unwrap();
    let refused = error(&chat.rig.reply_to(stop).await);
    assert_eq!(refused["code"], "stop_all_turn_not_ended", "{refused}");
    assert_eq!(chat.modules.asked(), []);

    let reply = result(&chat.rig.request(7, ask()).await);
    assert_eq!(of(&reply, "aft")["outcome"], "answered");
    assert_eq!(chat.run_state(&run_id).await, "cancelled");
    assert_eq!(chat.cancels().await, 1);
    chat.rig.finish().await;
}

fn release() -> Value {
    json!({"method": "session.release", "params": {}})
}

/// A chat that is let go while its modules are still stopping its work is deleted only afterwards, so
/// that the answer can be kept until then.
#[tokio::test]
async fn deleting_a_chat_waits_for_a_stop_under_way() {
    let mut chat = Chat::new("release").await;
    chat.rig.enable_retention();
    chat.turn("one", Some(plan(&["aft"], true))).await;
    chat.modules.hold(true);
    let ask = stop_request(json!({"request_id": "stop"}));
    let stop = chat.rig.request_open(7, ask).await;
    chat.modules.entered.notified().await;
    let released = result(&chat.rig.request(7, release()).await);
    assert_eq!(released, json!({"state": "pending"}));
    assert_eq!(chat.recorded(), ["stop"]);
    chat.modules.hold(false);
    let reply = result(&chat.rig.reply_to(stop).await);
    assert_eq!(of(&reply, "aft")["outcome"], "answered");
    broca_test_support::wait_until("the chat is deleted with its requests", || async {
        match chat.recorded() {
            rows if rows.is_empty() => Ok(()),
            rows => Err(format!("{rows:?}")),
        }
    })
    .await;
    let released = result(&chat.rig.request(7, release()).await);
    assert_eq!(released, json!({"state": "absent"}));
    chat.rig.finish().await;
}

/// Another chat can get the name of a deleted one. It never gets an answer that was given for the
/// deleted chat, not even when a crash kept that answer from being deleted.
#[tokio::test]
async fn a_deleted_chats_answer_is_not_given_to_another_chat_of_its_name() {
    let mut chat = Chat::new("reused").await;
    chat.rig.enable_retention();
    chat.turn("one", Some(plan(&["aft"], true))).await;
    chat.stop(json!({"request_id": "stop"})).await;
    chat.alter_store("CREATE TABLE left_behind AS SELECT * FROM stop_all_reply;");
    let released = result(&chat.rig.request(7, release()).await);
    assert_eq!(released, json!({"state": "deleted"}));
    assert!(chat.recorded().is_empty());

    chat.alter_store("INSERT INTO stop_all_reply SELECT * FROM left_behind;");
    let ask = || stop_request(json!({"request_id": "stop"}));
    let refused = error(&chat.rig.request(7, ask()).await);
    assert_eq!(refused["code"], "unknown_session", "{refused}");
    let run_id = chat.start_turn("two", Some(plan(&["aft"], true))).await;
    let refused = error(&chat.rig.request(7, ask()).await);
    assert_eq!(refused, unconfirmed());
    assert_eq!(chat.run_state(&run_id).await, "active");
    assert_eq!(chat.modules.asked().len(), 1);

    // Without that row the request is a new one, about the chat that has the name now.
    chat.alter_store("DELETE FROM stop_all_reply;");
    let reply = chat.stop(json!({"request_id": "stop"})).await;
    assert_eq!(of(&reply, "aft")["outcome"], "answered");
    assert_eq!(chat.run_state(&run_id).await, "cancelled");
    assert_eq!(chat.modules.asked().len(), 2);
    chat.rig.finish().await;
}

/// The request names a run that ended while another one is paused: the paused one isn't its to end,
/// and no message starts a run meanwhile.
#[tokio::test]
async fn stopping_an_ended_run_leaves_another_paused_one_paused() {
    let mut chat = Chat::new("paused").await;
    let first = chat.turn("one", Some(plan(&["aft"], true))).await;
    *chat.rig.script.pause_next_run.lock().unwrap() = true;
    let paused = chat.turn("two", None).await;
    assert_eq!(chat.run_state(&paused).await, "paused");
    chat.modules.hold(true);
    let params = json!({"request_id": "stop", "run_id": first});
    let stop = chat.rig.request_open(7, stop_request(params)).await;
    chat.modules.entered.notified().await;
    let message = json!({"method": "session.send", "params": {"send_id": "new", "prompt": "more",
        "model": {"provider": "fake", "model": "fake"}, "delivery": "queue"}});
    for hold in [true, false] {
        // A run that waits for a sign-in takes no message, with or without a stop.
        let refused = error(&chat.rig.request(7, message.clone()).await);
        assert_eq!(refused["code"], "run_paused", "held: {hold}, {refused}");
        assert_eq!(chat.run_state(&paused).await, "paused", "held: {hold}");
        assert_eq!(chat.started().await, ["one", "two"], "held: {hold}");
        assert_eq!(chat.cancels().await, 0);
        if hold {
            chat.modules.hold(false);
            result(&chat.rig.reply_to(stop).await);
        }
    }
    chat.rig.finish().await;
}

/// The paused run's own send is repeated during the stop, here after the sign-in it waited for. The
/// run stays paused so long, and then goes on without another request.
#[tokio::test]
async fn a_paused_run_whose_send_is_repeated_goes_on_after_the_stop() {
    let mut chat = Chat::new("paused-repeat").await;
    let first = chat.turn("one", Some(plan(&["aft"], true))).await;
    *chat.rig.script.pause_next_run.lock().unwrap() = true;
    let paused = chat.turn("two", None).await;
    chat.modules.hold(true);
    let params = json!({"request_id": "stop", "run_id": first});
    let stop = chat.rig.request_open(7, stop_request(params)).await;
    chat.modules.entered.notified().await;
    let repeated = chat.send("two", json!({})).await;
    assert_eq!(repeated["state"], "paused", "{repeated}");
    assert_eq!(repeated["run_id"], paused.as_str(), "{repeated}");
    chat.rig.wait_idle().await;
    assert_eq!(chat.run_state(&paused).await, "paused");
    chat.modules.hold(false);
    result(&chat.rig.reply_to(stop).await);
    chat.rig.wait_for_finished(2).await;
    assert_eq!(chat.run_state(&paused).await, "completed");
    assert_eq!(chat.started().await, ["one", "two"]);
    assert_eq!(chat.cancels().await, 0);
    chat.rig.finish().await;
}

/// Freezes the closed chat for a move to another harness, as the move does.
async fn freeze(rig: &Rig) {
    rig.wait_closed().await;
    let runtime = rig.registry().store_runtime().unwrap();
    let class = runtime.class_of(&rig.session).unwrap().unwrap();
    let mut session = Session::load(
        LocalBackend::for_state_root(class.store_root(&rig.dir), &rig.dir),
        SessionAddr(broca_core::session_addr(&rig.session)),
        &SessionTriple {
            project_root: rig.session.project_root.display().to_string(),
            harness: rig.session.harness.clone(),
            session: rig.session.session.clone(),
        },
        runtime.deployment(),
    )
    .await
    .unwrap();
    let frozen = Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    });
    session.append(&[frozen], true).await.unwrap();
    session.close().await.unwrap();
}
