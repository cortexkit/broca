//! A module that the person allowed takes words out of the person's own messages. However a message
//! is sent, nothing may keep the words that were taken out: each test looks for them in every file
//! of the chat, its records, its reads, its live events, the requests to the model and the log.

use broca_protocol::{DeliveryMode, DeliveryOrder, PauseReason};
use broca_test_support::LogCapture;

use super::super::hooks_first::read_files;
use super::*;
use crate::actor::pre_user;

const SECRET: &str = "Zebra-Quartz-77";
const MASK: &str = "[hidden]";

/// How a message is sent.
#[derive(Clone)]
struct Sending {
    delivery: SendDelivery,
    order: Option<Vec<DeliveryMode>>,
}

fn by(delivery: SendDelivery) -> Sending {
    Sending {
        delivery,
        order: None,
    }
}

fn ordered(modes: &[DeliveryMode]) -> Sending {
    Sending {
        delivery: SendDelivery::Queue,
        order: Some(modes.to_vec()),
    }
}

fn granted(modules: &[&str]) -> Value {
    let grants = modules.iter();
    grants
        .map(|module| json!({"module": module, "hook": "pre_user"}))
        .collect()
}

/// A module that is asked about every message and may answer with `ops`.
fn on_messages(name: &'static str, ops: Value) -> Module {
    module(name, vec![json!({"hook": "pre_user", "ops": ops})])
}

fn ops(ops: Value) -> Option<HookAnswer> {
    let ops = serde_json::from_value(ops).unwrap();
    Some(HookAnswer::Ops { ops })
}

/// Each text of the message in `call` as `change` leaves it, as `replace` operations.
fn replaced(call: &HookCall, change: impl Fn(&str) -> String) -> Option<HookAnswer> {
    let Subject::PreUser { blocks, .. } = &call.subject else {
        return None;
    };
    let blocks = blocks.iter().enumerate();
    ops(blocks
        .map(|(at, text)| json!({"op": "replace", "block": at, "value": change(text)}))
        .collect())
}

/// `key-guard` takes the secret out, and `notes` adds a line.
fn answers(module: &str, call: &HookCall) -> Option<HookAnswer> {
    match module {
        "key-guard" => replaced(call, |text| text.replace(SECRET, MASK)),
        "notes" if matches!(call.subject, Subject::PreUser { .. }) => {
            ops(json!([{"op": "append", "block": 0, "text": " (noted)"}]))
        }
        _ => None,
    }
}

/// `notes` stands first in the plan. It is asked after `key-guard` all the same.
fn guarded() -> PlanManifest {
    let modules = [
        on_messages("notes", json!(["append"])),
        on_messages("key-guard", json!(["replace"])),
    ];
    hooked("first", &modules, granted(&["key-guard"]))
}

impl Chat {
    /// Sends two messages under the `send_id` `id`: the first has `word` in it, the second doesn't.
    /// The app made the title from the first.
    async fn sends_word(&self, id: &str, word: &str, sending: &Sending) -> SendOutcome {
        self.sends(id, word, sending, None).await
    }

    async fn sends(
        &self,
        id: &str,
        word: &str,
        sending: &Sending,
        plan: Option<&PlanManifest>,
    ) -> SendOutcome {
        let mut request = planned_request(json!([{"type": "step_count", "n": 9}]));
        request.input = super::super::request(&format!("my password is {word} ok")).input;
        request
            .input
            .extend(super::super::request("nothing to see").input);
        request.principal = Some(owner());
        request.client_message_id = Some(format!("app-{id}"));
        let plan = plan.map(|manifest| SendPlan {
            identity: manifest.plan_identity.clone(),
            manifest: Some(Arc::new(manifest.clone())),
            model_check: None,
        });
        let order = sending.order.clone().map(|modes| DeliveryOrder {
            modes,
            dedupe_key: None,
            expires_at_ms: None,
            template: None,
        });
        self.side()
            .registry
            .route_submission(
                &self.side().key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: Some(format!("my password is {word}")),
                    run_id: Some(RunId(id.into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::SendId(id.into()),
                    skip_materialization: false,
                    delivery: sending.delivery,
                    plan: plan.map(Box::new),
                    order: order.map(Box::new),
                },
            )
            .await
            .unwrap()
    }

    /// The sender didn't hear back and sends the same words again, which is the same send. Other
    /// words under the same id are another one, also those that are stored now.
    async fn knows_again(&self, id: &str, sending: &Sending) {
        let again = self.sends_word(id, SECRET, sending).await;
        assert!(
            !matches!(
                again,
                SendOutcome::SendIdReuse { .. } | SendOutcome::Error(_)
            ),
            "{again:?}"
        );
        for other in ["another-word", MASK] {
            let other = self.sends_word(id, other, sending).await;
            assert!(
                matches!(other, SendOutcome::SendIdReuse { differing: "input" }),
                "{other:?}"
            );
        }
    }

    async fn keeps_no_secret(&self, when: &str, log: &LogCapture) -> String {
        self.keeps_no(SECRET, when, log).await
    }

    async fn keeps_no(&self, word: &str, when: &str, log: &LogCapture) -> String {
        let all = self.inner.everything().await + &format!("{:?}", log.events());
        if let Some(at) = all.find(word) {
            let around = |at: usize| (at..).find(|at| all.is_char_boundary(*at)).unwrap();
            let from = around(at.saturating_sub(300));
            let to = around((at + 300).min(all.len()));
            panic!("{when}: found in {:?}", &all[from..to]);
        }
        assert!(
            all.contains(MASK),
            "{when}: the changed message isn't there"
        );
        all
    }

    /// Each user message of the chat with its `changed_by`, as `session.read` serves them.
    async fn messages(&self) -> Vec<(String, Value)> {
        let request = opted_request(&self.side().key, (None, None), (true, true, true));
        let read = self.side().registry.read(request).await.unwrap();
        let read = json!(read);
        let messages = read["messages"].as_array().unwrap().iter();
        messages
            .filter(|message| message["message"]["role"] == "user")
            .map(|message| {
                let text = &message["message"]["content"][0]["text"];
                (
                    text.as_str().unwrap().to_owned(),
                    message["changed_by"].clone(),
                )
            })
            .collect()
    }

    async fn has_run(&self, id: &str) {
        self.ended(id).await;
        assert_eq!(
            self.last_two().await,
            [
                (
                    format!("my password is {MASK} ok (noted)"),
                    json!(["key-guard"])
                ),
                ("nothing to see (noted)".to_owned(), Value::Null),
            ]
        );
    }

    async fn last_two(&self) -> Vec<(String, Value)> {
        let messages = self.messages().await;
        messages[messages.len() - 2..].to_vec()
    }

    /// `notes` was never told the secret.
    fn told_nobody_else(&self) {
        let mut asked = 0;
        for call in self.modules.take() {
            if call.module != "key-guard" {
                let told = format!("{call:?}");
                assert!(!told.contains(SECRET), "{told}");
                asked += usize::from(told.contains(MASK));
            }
        }
        assert!(asked > 0);
    }
}

fn everything() -> LogCapture {
    LogCapture::observe(|_| true)
}

#[tokio::test]
async fn a_message_that_starts_a_run_keeps_no_word_that_was_taken_out() {
    let log = everything();
    let steps = vec![text_step("m1", "one"), text_step("m2", "two")];
    let chat = Chat::new(&[], &[], steps, Modules::new(answers)).await;
    let queue = by(SendDelivery::Queue);
    let sent = chat.sends("r1", SECRET, &queue, Some(&guarded())).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    chat.has_run("r1").await;
    chat.told_nobody_else();
    let all = chat.keeps_no_secret("after the run", &log).await;
    // The live events of the stored message say who changed it, too.
    assert!(all.contains(r#"changed_by: ["key-guard"]"#));
    chat.knows_again("r1", &queue).await;

    // What `notes` changed afterwards goes back to the text without the secret and no further.
    let records = chat.side().records().await;
    let start = records.iter().find_map(|record| match record {
        Record::RunStart(start) => Some(start),
        _ => None,
    });
    let hooks = start.unwrap().hooks.clone().unwrap();
    let original = hooks["original"].as_array().unwrap().iter();
    let mut original = original.filter(|message| message["role"] == "user");
    let original = &original.next().unwrap()["content"][0]["text"];
    assert_eq!(*original, format!("my password is {MASK} ok"));
    assert_eq!(hooks["changed_by"], json!([["key-guard"], []]));
    chat.keeps_no_secret("after the retries", &log).await;
    assert!(chat.side().registry.stop_and_seal().await);
}

/// The run before waits for a tool, so the message waits in the queue, also over a restart.
#[tokio::test]
async fn a_waiting_message_keeps_no_word_that_was_taken_out() {
    let log = everything();
    let steps = vec![calls_step(&[("held", "read")])];
    let held = [("held", Answer::Held)];
    let chat = Chat::new(&held, &["held"], steps, Modules::new(answers)).await;
    chat.starts("r1", "hello", Some(&guarded())).await;
    chat.side().idle().await;

    let queue = by(SendDelivery::Queue);
    let sent = chat.sends_word("r2", SECRET, &queue).await;
    assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");
    chat.knows_again("r2", &queue).await;
    chat.keeps_no_secret("in the queue", &log).await;
    chat.told_nobody_else();
    assert!(chat.side().registry.stop_and_seal().await);

    let steps = vec![text_step("m2", "two"), text_step("m3", "three")];
    let again = chat.restarted(steps).await;
    again.knows_again("r2", &queue).await;
    again.keeps_no_secret("after the restart", &log).await;
    assert!(matches!(
        again.inner.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Delivered)
    ));
    again.has_run("r2").await;
    again.keeps_no_secret("after its run", &log).await;
    again.knows_again("r2", &queue).await;
    // The hooks ran when the message came, and never again.
    assert!(again
        .modules
        .take()
        .iter()
        .all(|asked| asked.hook() != "pre_user"));
    assert!(again.side().registry.stop_and_seal().await);
}

/// A steer, and ordered sends that join the running turn, ride on a tool's result, or start a run.
#[tokio::test]
async fn a_message_into_a_running_turn_keeps_no_word_that_was_taken_out() {
    for sending in [
        by(SendDelivery::Steer),
        ordered(&[DeliveryMode::Steer]),
        ordered(&[DeliveryMode::ToolResult]),
        ordered(&[DeliveryMode::IdleStart]),
        by(SendDelivery::Interrupt),
    ] {
        let when = format!("{:?} {:?}", sending.delivery, sending.order);
        let log = everything();
        let steps = vec![
            calls_step(&[("one", "read")]),
            text_step("m2", "two"),
            text_step("m3", "three"),
        ];
        let answer = [("one", Answer::Text("1"))];
        let chat = Chat::gated(&answer, &["one"], &[], steps, Modules::new(answers)).await;
        chat.starts("r1", "hello", Some(&guarded())).await;
        chat.side().script().all_sent(&["one"]).await;
        let sent = chat.sends_word("s1", SECRET, &sending).await;
        assert!(
            matches!(
                sent,
                SendOutcome::Active { .. } | SendOutcome::Pending { .. }
            ),
            "{when}: {sent:?}"
        );
        if sending.delivery != SendDelivery::Interrupt {
            chat.keeps_no_secret(&format!("{when}: waiting"), &log)
                .await;
            chat.knows_again("s1", &sending).await;
        }
        chat.told_nobody_else();
        chat.side().script().let_answer("one");
        let rides = sending.order == Some(vec![DeliveryMode::ToolResult]);
        let own_run = sending.delivery == SendDelivery::Interrupt
            || sending.order == Some(vec![DeliveryMode::IdleStart]);
        match (own_run, rides) {
            (true, _) => chat.has_run("s1").await,
            (_, false) => chat.has_run("r1").await,
            // It isn't a message of its own.
            (_, true) => {
                chat.ended("r1").await;
                assert_eq!(chat.messages().await.len(), 1);
            }
        }
        chat.keeps_no_secret(&format!("{when}: delivered"), &log)
            .await;
        chat.knows_again("s1", &sending).await;
        assert!(chat.side().registry.stop_and_seal().await);
    }
}

/// A steer into a run that a restart paused waits in its own record.
#[tokio::test]
async fn a_steer_into_a_paused_run_keeps_no_word_that_was_taken_out() {
    let log = everything();
    let steps = vec![
        crate::store_actor::tests::auth_failure(),
        text_step("m2", "two"),
    ];
    let chat = Chat::new(&[], &[], steps, Modules::new(answers)).await;
    *chat.side().executor.pause_as.lock().unwrap() = Some(PauseReason::Restart);
    chat.starts("r1", "hello", Some(&guarded())).await;
    chat.side().idle().await;
    let steer = by(SendDelivery::Steer);
    let sent = chat.sends_word("s1", SECRET, &steer).await;
    assert!(matches!(sent, SendOutcome::Paused { .. }), "{sent:?}");
    chat.keeps_no_secret("waiting", &log).await;
    chat.knows_again("s1", &steer).await;
    assert!(chat.side().registry.stop_and_seal().await);

    let again = chat.restarted(vec![text_step("m2", "two")]).await;
    again.side().registry.enable_restart_resumes();
    super::super::super::resume_command(again.side()).await;
    again.has_run("r1").await;
    again.keeps_no_secret("delivered", &log).await;
    assert!(again.side().registry.stop_and_seal().await);
}

/// The chat waits for a sign-in. It takes no message to run then, and an interrupt ends the wait.
#[tokio::test]
async fn a_chat_that_waits_for_a_sign_in_keeps_no_word_that_was_taken_out() {
    for sending in [
        by(SendDelivery::Queue),
        by(SendDelivery::Steer),
        by(SendDelivery::Interrupt),
        ordered(&[DeliveryMode::Steer]),
        ordered(&[DeliveryMode::IdleStart]),
    ] {
        let when = format!("{:?} {:?}", sending.delivery, sending.order);
        let log = everything();
        let steps = vec![
            crate::store_actor::tests::auth_failure(),
            text_step("m2", "two"),
        ];
        let chat = Chat::new(&[], &[], steps, Modules::new(answers)).await;
        chat.starts("r1", "hello", Some(&guarded())).await;
        chat.side().idle().await;
        chat.modules.take();
        let sent = chat.sends_word("s1", SECRET, &sending).await;
        if sending.delivery == SendDelivery::Interrupt {
            chat.has_run("s1").await;
        }
        if chat.modules.take().is_empty() {
            // Nobody took the secret out, so nothing of the message may be there.
            assert!(matches!(sent, SendOutcome::RunPaused { .. }), "{sent:?}");
            let mut files = String::new();
            read_files(&chat.side().dir, &mut files);
            files += &format!("{:?}", log.events());
            assert!(!files.contains("my password is"), "{when}");
        } else {
            chat.keeps_no_secret(&when, &log).await;
            chat.knows_again("s1", &sending).await;
        }
        assert!(chat.side().registry.stop_and_seal().await);
    }
}

/// A number that a module takes out of a text made from a template, and another one.
const NUMBER: u64 = 4_915_550_177_342;
const OTHER_NUMBER: u64 = 4_915_550_177_343;

fn template() -> cortexkit_role_llm_runner::delivery_order::Template {
    let number = json!({"type": "integer", "min": 0, "max": 9_999_999_999_999_u64});
    let template = json!({"id": "call", "text": "Call {number}.", "slots": {"number": number}});
    serde_json::from_value(template).unwrap()
}

/// `key-guard` takes `NUMBER` out of the texts made from the template.
async fn chat_with_template(open: &[&'static str], steps: Vec<Vec<NormalizedEvent>>) -> Chat {
    let hides =
        |_: &str, call: &HookCall| replaced(call, |text| text.replace(&NUMBER.to_string(), MASK));
    let modules = [on_messages("key-guard", json!(["replace"]))];
    let mut plan = hooked("first", &modules, granted(&["key-guard"]));
    let mut text: Value = serde_json::from_str(plan.plan.as_json_text()).unwrap();
    text["senders"][0]["templates"] = json!([template()]);
    plan.plan = OpaqueJson::from_json_text(text.to_string()).unwrap();
    let answer = [("one", Answer::Text("1"))];
    let chat = Chat::gated(&answer, open, &[], steps, Modules::new(hides)).await;
    chat.starts("r1", "hello", Some(&plan)).await;
    chat
}

impl Chat {
    /// Sends the text that the template makes from `number`, always under the same `send_id`.
    async fn sends_number(&self, number: u64, modes: &[DeliveryMode]) -> SendOutcome {
        let mut request = planned_request(json!([{"type": "step_count", "n": 9}]));
        request.input = Vec::new();
        request.principal = Some(owner());
        let used = json!({"id": template().id, "slots": {"number": number},
            "digest": cortexkit_role_llm_runner::delivery_order::template_digest(&template())});
        let sent = self.side().registry.route_submission(
            &self.side().key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("t1".into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::SendId("t1".into()),
                skip_materialization: false,
                delivery: SendDelivery::Queue,
                plan: None,
                order: Some(Box::new(DeliveryOrder {
                    modes: modes.to_vec(),
                    dedupe_key: None,
                    expires_at_ms: None,
                    template: Some(serde_json::from_value(used).unwrap()),
                })),
            },
        );
        sent.await.unwrap()
    }

    /// No copy of the number is left, the same send is known again, and one with another number is
    /// another send. Asking changes nothing about that.
    async fn has_hidden_the_number(&self, modes: &[DeliveryMode], when: &str, log: &LogCapture) {
        let number = NUMBER.to_string();
        self.keeps_no(&number, when, log).await;
        let again = self.sends_number(NUMBER, modes).await;
        assert!(
            !matches!(
                again,
                SendOutcome::SendIdReuse { .. } | SendOutcome::Error(_)
            ),
            "{when}: {again:?}"
        );
        let other = self.sends_number(OTHER_NUMBER, modes).await;
        assert!(
            matches!(
                other,
                SendOutcome::SendIdReuse {
                    differing: "delivery"
                }
            ),
            "{when}: {other:?}"
        );
        self.keeps_no(&number, when, log).await;
    }
}

/// Broca makes the text of a template send itself, from the values that came with it. When a module
/// takes a number out of the text, the send's stored values must not keep the number: neither while
/// the send waits, nor after a run took the send.
#[tokio::test]
async fn a_template_send_into_a_running_turn_keeps_no_number_that_was_taken_out() {
    use DeliveryMode::{IdleStart, Steer, ToolResult};
    for modes in [&[IdleStart][..], &[Steer], &[ToolResult]] {
        let log = everything();
        let steps = vec![
            calls_step(&[("one", "read")]),
            text_step("m2", "two"),
            text_step("m3", "three"),
        ];
        let chat = chat_with_template(&["one"], steps).await;
        chat.side().script().all_sent(&["one"]).await;
        let sent = chat.sends_number(NUMBER, modes).await;
        assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");
        let when = format!("{modes:?}");
        chat.has_hidden_the_number(modes, &format!("{when} waiting"), &log)
            .await;
        chat.side().script().let_answer("one");
        chat.ended(if modes == [IdleStart] { "t1" } else { "r1" })
            .await;
        chat.has_hidden_the_number(modes, &format!("{when} delivered"), &log)
            .await;
        let messages = chat.messages().await;
        if modes != [ToolResult] {
            let last = messages.last().unwrap();
            assert_eq!(*last, (format!("Call {MASK}."), json!(["key-guard"])));
        }
        assert!(chat.side().registry.stop_and_seal().await);
    }
}

/// The chat is idle, and the send may only join a run that something else started. So it waits, also
/// over a restart, until the next run takes it.
#[tokio::test]
async fn a_waiting_template_send_keeps_no_number_that_was_taken_out() {
    let log = everything();
    let modes = &[DeliveryMode::Steer];
    let chat = chat_with_template(&[], vec![text_step("m1", "one")]).await;
    chat.ended("r1").await;
    let sent = chat.sends_number(NUMBER, modes).await;
    assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");
    chat.has_hidden_the_number(modes, "in the queue", &log)
        .await;
    assert!(chat.side().registry.stop_and_seal().await);

    let steps = vec![text_step("m2", "two"), text_step("m3", "three")];
    let again = chat.restarted(steps).await;
    again
        .has_hidden_the_number(modes, "after the restart", &log)
        .await;
    again.starts("r2", "go on", None).await;
    again.ended("r2").await;
    again
        .has_hidden_the_number(modes, "after a run took it", &log)
        .await;
    let messages = again.messages().await;
    let last = messages.last().unwrap();
    assert_eq!(*last, (format!("Call {MASK}."), json!(["key-guard"])));
    assert!(again.side().registry.stop_and_seal().await);
}

/// A template send that no module changed keeps its values as they came, so a chat without such a
/// module is stored as before.
#[tokio::test]
async fn a_template_send_that_nobody_changed_keeps_its_values() {
    let modes = &[DeliveryMode::IdleStart];
    let steps = vec![text_step("m1", "one"), text_step("m2", "two")];
    let chat = chat_with_template(&[], steps).await;
    chat.ended("r1").await;
    chat.sends_number(OTHER_NUMBER, modes).await;
    chat.ended("t1").await;
    let again = chat.sends_number(OTHER_NUMBER, modes).await;
    assert!(matches!(again, SendOutcome::Finished { .. }), "{again:?}");
    let records = chat.side().records().await;
    let order = records.iter().find_map(|record| match record {
        Record::DeliveryOrdered(ordered) => Some(&ordered.order),
        _ => None,
    });
    let slots = &order.unwrap()["template"]["slots"];
    assert_eq!(*slots, json!({"number": OTHER_NUMBER}));
    assert!(chat.side().registry.stop_and_seal().await);
}

/// The module that takes words out can't be used, and the person requires it. Nothing of the
/// message is stored: neither what it hasn't seen yet, nor a run that ends with the refusal.
#[tokio::test]
async fn a_message_that_the_module_did_not_check_is_not_stored() {
    let log = everything();
    // An operation that the module may not use counts as no answer, for the second message only.
    let fails = |module: &str, call: &HookCall| match (module, &call.subject) {
        ("key-guard", Subject::PreUser { blocks, .. }) if blocks[0].contains("nothing") => {
            ops(json!([{"op": "append", "block": 0, "text": "no"}]))
        }
        _ => answers(module, call),
    };
    let chat = Chat::new(&[], &[], vec![], Modules::new(fails)).await;
    let queue = by(SendDelivery::Queue);
    let sent = chat.sends("r1", SECRET, &queue, Some(&guarded())).await;
    assert!(
        matches!(&sent, SendOutcome::PreUserUnavailable { provider } if provider == "key-guard"),
        "{sent:?}"
    );
    // Nobody else was asked, not even about the message that was checked.
    assert!(chat
        .modules
        .take()
        .iter()
        .all(|asked| asked.module == "key-guard"));
    let mut files = String::new();
    read_files(&chat.side().dir, &mut files);
    files += &format!("{:?}", log.events());
    assert!(!files.contains(SECRET));
    assert!(!files.contains("nothing to see"));
    assert!(chat.side().registry.stop_and_seal().await);
}

/// A chat that is frozen for a move takes no message, so none is kept and no module is asked.
#[tokio::test]
async fn a_frozen_chat_keeps_nothing_of_a_message() {
    let log = everything();
    let steps = vec![text_step("m1", "one")];
    let chat = Chat::new(&[], &[], steps, Modules::new(answers)).await;
    let queue = by(SendDelivery::Queue);
    chat.sends("r1", SECRET, &queue, Some(&guarded())).await;
    chat.has_run("r1").await;
    chat.modules.take();
    chat.inner.freeze().await;
    for sending in [
        queue,
        by(SendDelivery::Steer),
        by(SendDelivery::Interrupt),
        ordered(&[DeliveryMode::IdleStart]),
    ] {
        let sent = chat.sends_word("s1", SECRET, &sending).await;
        assert!(matches!(sent, SendOutcome::HarnessFrozen), "{sent:?}");
    }
    assert!(chat.modules.take().is_empty());
    chat.keeps_no_secret("frozen", &log).await;
    assert!(chat.side().registry.stop_and_seal().await);
}

/// Two allowed modules change one message, in the plan's order. A third is allowed, too, and puts
/// the same text back, so it changed nothing. A fourth only reads, and gets the final text of the
/// others.
#[tokio::test]
async fn a_message_names_the_modules_that_changed_it() {
    let change = |module: &str, call: &HookCall| match module {
        "key-guard" => replaced(call, |text| text.replace(SECRET, MASK)),
        "translate" => replaced(call, |text| text.replace("password", "Passwort")),
        "same" => replaced(call, str::to_owned),
        _ => None,
    };
    let modules = [
        on_messages("counter", json!([])),
        on_messages("translate", json!(["replace"])),
        on_messages("same", json!(["replace"])),
        on_messages("key-guard", json!(["replace"])),
    ];
    let plan = hooked(
        "first",
        &modules,
        granted(&["key-guard", "same", "translate"]),
    );
    let steps = vec![text_step("m1", "one")];
    let chat = Chat::new(&[], &[], steps, Modules::new(change)).await;
    chat.sends("r1", SECRET, &by(SendDelivery::Queue), Some(&plan))
        .await;
    chat.ended("r1").await;
    let changed = format!("my Passwort is {MASK} ok");
    assert_eq!(
        chat.messages().await,
        [
            (changed.clone(), json!(["translate", "key-guard"])),
            ("nothing to see".to_owned(), Value::Null),
        ]
    );
    let asked = chat.modules.take();
    let last = asked.iter().filter(|asked| asked.hook() == "pre_user");
    let last: Vec<_> = last.skip(6).collect();
    assert_eq!(last.len(), 2);
    assert!(last.iter().all(|asked| asked.module == "counter"));
    assert_eq!(last[0].call.subject.blocks(), Some(&[changed][..]));
    assert!(chat.side().registry.stop_and_seal().await);
}

/// Without the person's yes the module's change is an answer it may not give. The plan is refused
/// already when it is admitted; this is what a plan that got past that would meet.
#[tokio::test]
async fn a_module_without_a_yes_changes_nothing() {
    let steps = vec![text_step("m1", "one")];
    let chat = Chat::new(&[], &[], steps, Modules::new(answers)).await;
    let modules = [on_messages("key-guard", json!(["replace"]))];
    let plan = hooked("first", &modules, granted(&["notes"]));
    chat.sends("r1", "a-word", &by(SendDelivery::Queue), Some(&plan))
        .await;
    chat.side().idle().await;
    let status = chat.side().status().await;
    assert_eq!(status["state"], "error", "{status}");
    assert!(chat.side().executor.provider.inner.calls().is_empty());
    assert!(chat.side().registry.stop_and_seal().await);
}

/// Asks `Modules` without a chat around them.
struct Direct(Arc<Modules>);

#[async_trait]
impl broca_core::HookPlane for Direct {
    async fn hook(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        self.0.answer(provider, call).await
    }
}

/// The module that compacts the chat may replace text too. It is asked after the module that the
/// person allowed, though it stands first in the plan, and `changed_by` never names it, even when
/// it has a grant itself. A picture between two texts stays where it is.
#[tokio::test]
async fn the_module_that_compacts_the_chat_is_asked_later_and_never_named() {
    let picture = ContentBlock::Media(broca_protocol::content::MediaRef {
        kind: broca_protocol::content::MediaKind::Image,
        mime: "image/png".into(),
        byte_size: 1,
        sha256: "ab".repeat(32),
        width: None,
        height: None,
    });
    let text = |text: &str| ContentBlock::Text { text: text.into() };
    for (grants, asked) in [
        (granted(&["key-guard"]), ["key-guard", "folder"]),
        (granted(&["folder", "key-guard"]), ["folder", "key-guard"]),
    ] {
        let change = |module: &str, call: &HookCall| match module {
            "folder" => replaced(call, |text| text.replace("two", "2")),
            _ => answers(module, call),
        };
        let modules = Modules::new(change);
        let mut manifest = hooked(
            "first",
            &[
                on_messages("folder", json!(["replace"])),
                on_messages("key-guard", json!(["replace"])),
            ],
            grants,
        );
        let mut plan: Value = serde_json::from_str(manifest.plan.as_json_text()).unwrap();
        plan["compaction_item"] = json!({"provider": "folder", "preset": "default", "params": {}});
        manifest.plan = OpaqueJson::from_json_text(plan.to_string()).unwrap();
        let plan = broca_core::hooks::HookPlan::of(&manifest, &manifest).unwrap();
        let plane: Arc<dyn broca_core::HookPlane> = Arc::new(Direct(modules.clone()));
        let sent = [text(&format!("one {SECRET}")), picture.clone(), text("two")];
        let prepared = pre_user::PreparedInput {
            at_ms: None,
            input: vec![broca_protocol::content::Message::new(
                broca_protocol::content::Role::User,
                sent.to_vec(),
            )],
            kept: None,
            hooks: None,
            refused: None,
            asked: false,
        };
        let done = pre_user::transform_input(
            broca_core::hooks::HookRuntime {
                plan: &plan,
                plane: &plane,
                bind: &BindIdentity::new(std::path::PathBuf::from("/project"), "test", "s1"),
                scope: None,
                cancel: None,
                stop: None,
            },
            None,
            SendDelivery::Queue,
            prepared,
            std::future::pending(),
        )
        .await;
        let done = done.unwrap_or_else(|refused| panic!("{refused:?}"));
        let expected = [text(&format!("one {MASK}")), picture.clone(), text("2")];
        assert_eq!(done.input[0].content, expected);
        let hooks = done.hooks.unwrap();
        assert_eq!(hooks.changed_by, [["key-guard"]]);
        assert!(!json!(hooks).to_string().contains(SECRET));
        assert!(!format!("{:?}", done.kept).contains(SECRET));
        let order: Vec<_> = modules
            .who()
            .into_iter()
            .map(|(module, _)| module)
            .collect();
        assert_eq!(order, asked);
    }
}
