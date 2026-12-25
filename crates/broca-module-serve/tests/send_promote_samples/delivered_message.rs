//! What a message that joined a running turn is answered with: the message its delivery recorded,
//! and that a receipt never changes, also when an old delivery recorded no message.

use cortexkit_role_llm_runner::delivery_order::{template_digest, Template};

use super::*;

const NEW_SET: &str = "broca-delivered-message-v1";

/// Each way a message joins a running turn: its name here, and the `delivery` it is sent with.
fn modes() -> [(&'static str, Value); 4] {
    [
        ("steer", json!("steer")),
        ("ordered-steer", json!(["steer"])),
        ("tool-result", json!(["tool_result"])),
        ("turn-system", json!(["turn_system"])),
    ]
}

const WORDS: &str = "Look at the last page first.";

/// Admits a chat's plan as it is, with the script's `work` tool.
struct Planned;

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for Planned {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        let work = json!({
            "name": "work",
            "description": "does work",
            "input_schema": {"type": "object"},
        });
        Ok(broca_fetch_plan::Admitted {
            manifest: broca_records::record::PlanManifest {
                route_providers: Vec::new(),
                rich_ui: None,
                plan: broca_records::record::OpaqueJson::from_json_text(plan.text.clone()).unwrap(),
                plan_identity: plan.identity.clone(),
                composition_digest: plan.composition_digest.clone(),
                fetches: vec![],
                tools: std::sync::Arc::new(vec![serde_json::from_value(work).unwrap()]),
                system_text: String::new(),
                system_digest: String::new(),
                join_version: 1,
                role_versions: Default::default(),
                declarations: vec![],
            },
        })
    }
}

/// Text a module may send at system authority is a template of the chat's plan. Starts the chat
/// with a plan that has one for the other module, and returns what that module sends.
async fn open_planned(chat: &mut Chat) -> Value {
    chat.rig
        .registry()
        .set_plan_admitter(std::sync::Arc::new(Planned));
    let template = Template::new("reminder", WORDS, Default::default());
    let composition = json!({"providers": []});
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap();
    let opening = json!({"method": "session.send", "params": {
        "send_id": "opening",
        "prompt": "Read my notes.",
        "model": {"provider": "fake", "model": "fake"},
        "plan": {
            "tool_items": [],
            "system_text_items": [],
            "step_transform_items": [],
            "composition": composition,
            "composition_digest": digest,
            "senders": [{"module": "other-app", "templates": [template]}],
        },
    }});
    let sent = result(&chat.rig.request(7, opening).await);
    let run = sent["run_id"].as_str().unwrap().to_owned();
    chat.runs.push((run, "run-of-opening".into()));
    json!({
        "send_id": "joins",
        "model": {"provider": "fake", "model": "fake"},
        "delivery": ["turn_system"],
        "template": {"id": "reminder", "digest": template_digest(&template), "slots": {}},
    })
}

/// The closed chat's log, opened as the module opens it.
async fn stored(rig: &Rig) -> Session<LocalBackend> {
    rig.wait_closed().await;
    let runtime = rig.registry().store_runtime().unwrap();
    let class = runtime.class_of(&rig.session).unwrap().unwrap();
    Session::load(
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
    .unwrap()
}

/// Undoes the whole chat back to its first message, which a new run starts from again.
async fn undo(rig: &Rig) {
    let mut session = stored(rig).await;
    let last = session.next_seq() - 1;
    let records = session.records_between(1, last).await.unwrap();
    let of_first = |wanted: fn(&Record) -> bool| {
        let mut records = records.iter().map(|(_, record)| record);
        records.find(|record| wanted(record)).cloned()
    };
    let mut resend: Vec<Record> = [
        of_first(|record| matches!(record, Record::RunStart(_))),
        of_first(|record| matches!(record, Record::Input(_))),
        of_first(|record| matches!(record, Record::EntryFacts(_))),
    ]
    .into_iter()
    .flatten()
    .collect();
    let mut undone = String::new();
    for record in &mut resend {
        match record {
            Record::RunStart(start) => {
                start.run_id = "run-again".into();
                start.send_id = Some("again".into());
            }
            Record::Input(input) => input.run_id = "run-again".into(),
            Record::EntryFacts(facts) => {
                let facts = std::sync::Arc::make_mut(facts);
                undone.clone_from(&facts.mid);
                facts.run_id = Some("run-again".into());
            }
            _ => unreachable!(),
        }
    }
    session.revert(&undone, resend, None, START).await.unwrap();
    session.close().await.unwrap();
}

struct Joined {
    chat: Chat,
    sent: Value,
    /// The route of the module that sent the message.
    channel: u16,
    /// The run id that a queued message was given, which `run.status` answers for.
    own_run: Option<String>,
}

impl Joined {
    /// A message that joins the turn at its second step, whose model call is held.
    async fn new(case: &'static str, delivery: &Value) -> Self {
        let mut chat = Chat::new(case).await;
        let script = &chat.rig.script;
        script.push(&[Step::Call("read-notes"), Step::Text("Done.")]);
        script.hold_tool(true);
        let (channel, sent) = if case == "turn-system" {
            *script.turn_system.lock().unwrap() = true;
            (9, open_planned(&mut chat).await)
        } else {
            chat.open().await;
            let sent = json!({
                "send_id": "joins",
                "prompt": WORDS,
                "model": {"provider": "fake", "model": "fake"},
                "delivery": delivery,
            });
            (7, sent)
        };
        chat.rig.wait_entered().await;
        let first = chat
            .ask(channel, "1-sent", "session.send", sent.clone())
            .await;
        assert!(first.get("delivered").is_none(), "{first}");
        let own_run = first["submission_id"]
            .as_str()
            .map(|submission| submission.strip_prefix("sub-").unwrap().to_owned());
        assert_eq!(own_run.is_some(), delivery.is_array(), "{first}");
        if let Some(run) = &own_run {
            chat.runs.push((run.clone(), "run-of-joins".into()));
        }
        chat.rig.script.hold_model(true);
        chat.rig.script.hold_tool(false);
        chat.rig.wait_entered().await;
        // The delivery is answered once it is durable, and until then the message still waits.
        broca_test_support::wait_for(
            "the delivery is answered",
            async {
                let status =
                    json!({"method": "session.send_status", "params": {"send_id": "joins"}});
                while result(&chat.rig.request(channel, status.clone()).await)
                    .get("delivered")
                    .is_none()
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            },
            || case.to_owned(),
        )
        .await;
        Self {
            chat,
            sent,
            channel,
            own_run,
        }
    }

    /// The receipt, which every operation that gives one gives alike.
    async fn receipt(&mut self, phase: &str) -> Value {
        let sent = self.sent.clone();
        let again = self
            .chat
            .ask(self.channel, phase, "session.send", sent)
            .await;
        let receipt = again["delivered"].clone();
        assert!(receipt.is_object(), "{phase}: {again}");
        let of_send = json!({"send_id": "joins"});
        let status = self
            .chat
            .ask(self.channel, phase, "session.send_status", of_send)
            .await;
        assert_eq!(status["delivered"], receipt, "{phase}: {status}");
        if let Some(run) = self.own_run.clone() {
            let of_run = json!({"method": "run.status", "params": {"run_id": run}});
            let status = result(&self.chat.rig.request(7, of_run).await);
            let mut expected = receipt.clone();
            // Without the message, that operation never named the call either.
            if receipt["ref"] == json!(self.chat.runs[0].0) {
                expected.as_object_mut().unwrap().remove("call_key");
            }
            assert_eq!(status["delivered"], expected, "{phase}: {status}");
        }
        receipt
    }

    /// The row of `session.read` that holds the message, and the key of the call it rode on.
    async fn row(&mut self, case: &str) -> Option<(Value, Option<Value>)> {
        let params = json!({"method": "session.read", "params": {"include_display_facts": true}});
        let read = result(&self.chat.rig.request(7, params).await);
        let messages = read["messages"].as_array().unwrap();
        let ride = case == "tool-result";
        let row = messages.iter().find(|entry| {
            if ride {
                entry["role"] == "tool"
            } else {
                entry["send_id"] == "joins"
            }
        })?;
        assert!(row.to_string().contains(WORDS));
        let calls = messages
            .iter()
            .find(|entry| entry.get("tool_calls").is_some());
        let key = calls.map(|entry| entry["tool_calls"][0]["call_key"].clone());
        Some((row["mid"].clone(), key.filter(|_| ride)))
    }

    /// Lets the held model call answer, which ends the turn.
    async fn end_turn(&mut self) {
        self.chat.rig.script.hold_model(false);
        self.chat.watch("run_finished", 1).await;
        self.chat.rig.wait_idle().await;
    }

    async fn restart(mut self) -> Self {
        assert!(self.chat.rig.registry().stop_and_seal().await);
        self.chat.rig = self.chat.rig.restart().await;
        self.chat.rig.bind_as(7, module(OWNER)).await;
        self.chat.rig.bind_as(9, module("other-app")).await;
        self
    }
}

/// The receipt names the message as `session.read` does: at once, repeated, after the turn, a
/// restart, a seal and an undo that takes the message away.
async fn names_the_message(case: &'static str, delivery: &Value) -> Vec<(String, String)> {
    let mut joined = Joined::new(case, delivery).await;
    let receipt = joined.receipt("2-delivered").await;
    let (mid, call_key) = joined.row(case).await.unwrap();
    let mut expected = json!({"as": "step", "ref": mid});
    if let Some(key) = call_key {
        assert!(key.is_string(), "{key}");
        expected["call_key"] = key;
    }
    assert_eq!(receipt, expected, "{case}");
    joined.end_turn().await;
    assert_eq!(joined.receipt("3-finished").await, expected, "{case}");
    if let Some(run) = joined.own_run.clone() {
        let of_run = json!({"run_id": run});
        joined.chat.ask(7, "3-finished", "run.status", of_run).await;
    }
    joined.chat.read().await;
    let recorded = joined.chat.samples.len();

    let mut joined = joined.restart().await;
    assert_eq!(joined.receipt("restarted").await, expected, "{case}");
    let mut session = stored(&joined.chat.rig).await;
    session.seal(None, START).await.unwrap();
    session.close().await.unwrap();
    assert_eq!(joined.receipt("sealed").await, expected, "{case}");
    assert_eq!(joined.row(case).await.unwrap().0, mid, "{case}");
    undo(&joined.chat.rig).await;
    let of_send = json!({"send_id": "joins"});
    let status = joined
        .chat
        .ask(joined.channel, "undone", "session.send_status", of_send)
        .await;
    assert_eq!(status["delivered"], expected, "{case} undone: {status}");
    assert!(joined.row(case).await.is_none(), "{case}");
    joined.chat.samples.truncate(recorded);
    joined.chat.finish().await
}

/// Replaces the stored session's log with the old record form of the same delivery: no message
/// on `Delivery.message`, and no steer listed on `StepStart.steers`. Goes through the stored
/// bytes: the records are encoded and written to disk as a fresh session at the same address.
async fn store_old_record_form(rig: &Rig) {
    let runtime = rig.registry().store_runtime().unwrap();
    let class = runtime.class_of(&rig.session).unwrap().unwrap();
    let root = class.store_root(&rig.dir);
    let addr = SessionAddr(broca_core::session_addr(&rig.session));
    let triple = SessionTriple {
        project_root: rig.session.project_root.display().to_string(),
        harness: rig.session.harness.clone(),
        session: rig.session.session.clone(),
    };
    let session = Session::load(
        LocalBackend::for_state_root(&root, &rig.dir),
        addr.clone(),
        &triple,
        runtime.deployment(),
    )
    .await
    .unwrap();
    // A fresh session writes its own `WriterOpened` at seq 1; the rest keep their seqs.
    let last = session.next_seq() - 1;
    let rows = session.records_between(2, last).await.unwrap();
    assert_eq!(
        rows.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        (2..=last).collect::<Vec<u64>>()
    );
    let mut records: Vec<Record> = rows.into_iter().map(|(_, record)| record).collect();
    let mut stripped = 0;
    for record in &mut records {
        match record {
            Record::Delivery(delivery) => {
                stripped += usize::from(delivery.message.take().is_some());
            }
            Record::StepStart(start) => {
                stripped += usize::from(!start.steers.is_empty());
                start.steers.clear();
            }
            _ => {}
        }
    }
    assert!(stripped > 0, "the delivery had recorded its message");
    let appends_in_conversation = session.head().appends_in_conversation.unwrap_or(false);
    session.discard().await.unwrap();

    let mut fresh = Session::create(
        LocalBackend::for_state_root(&root, &rig.dir),
        addr,
        triple,
        runtime.deployment(),
        appends_in_conversation,
    )
    .await
    .unwrap();
    fresh.append(&records, true).await.unwrap();
    fresh.close().await.unwrap();
}

/// What was delivered without its message being recorded keeps naming the run, also beside new
/// deliveries that record it.
async fn keeps_naming_the_run(case: &'static str, delivery: &Value) {
    let mut joined = Joined::new(case, delivery).await;
    joined.end_turn().await;
    assert!(joined.chat.rig.registry().stop_and_seal().await);
    store_old_record_form(&joined.chat.rig).await;

    joined.chat.rig = joined.chat.rig.restart().await;
    joined.chat.rig.bind_as(7, module(OWNER)).await;
    joined.chat.rig.bind_as(9, module("other-app")).await;

    let receipt = joined.receipt("2-delivered").await;
    let (_, call_key) = joined.row(case).await.unwrap();
    let mut expected = json!({"as": "step", "ref": joined.chat.runs[0].0});
    if let Some(key) = call_key {
        expected["call_key"] = key;
    }
    assert_eq!(receipt, expected, "{case}");
    assert_eq!(joined.receipt("still-served").await, expected, "{case}");
    let mut joined = joined.restart().await;
    assert_eq!(joined.receipt("restarted").await, expected, "{case}");
    let mut session = stored(&joined.chat.rig).await;
    session.seal(None, START).await.unwrap();
    session.close().await.unwrap();
    assert_eq!(joined.receipt("sealed").await, expected, "{case}");
    assert!(joined.row(case).await.is_some(), "{case}");
    joined.chat.rig.finish().await;
}

#[tokio::test]
async fn a_receipt_recorded_without_its_message_keeps_naming_the_run() {
    for (case, delivery) in modes() {
        keeps_naming_the_run(case, &delivery).await;
    }
}

/// Records the answers for a delivery that names its message and the promote answers that name
/// it, under the file names `broca-delivered-message-v1` keeps.
#[tokio::test]
async fn delivered_message_samples() {
    let mut from_promote = next_step().await;
    from_promote.extend(repeat().await);
    from_promote.extend(refused().await);
    from_promote.retain(|(name, _)| {
        matches!(
            name.as_str(),
            "next-step.3-delivered.session.send_status.reply.json"
                | "repeat.6-new-request.session.send_status.reply.json"
                | "refused.8-moving.session.send_status.reply.json"
        )
    });
    assert_eq!(from_promote.len(), 3);
    let mut samples = from_promote;
    for (case, delivery) in modes() {
        samples.extend(names_the_message(case, &delivery).await);
    }
    keep(NEW_SET, &samples);
}
