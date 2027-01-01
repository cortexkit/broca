//! A send that waits in the queue is written only while its model list may still be used: the
//! session's input hooks can take longer than one check of the list lasts.

use super::*;
use crate::executor::SendListCheck;
use crate::SendListWait;
use std::time::Duration;

/// The list this process holds, and whether it may be used.
struct List(Mutex<(bool, &'static str)>);

impl List {
    fn becomes(&self, usable: bool, id: &'static str) {
        *self.0.lock().unwrap() = (usable, id);
    }
}

#[async_trait]
impl SendListCheck for List {
    fn permitted_for(&self) -> Option<Duration> {
        let usable = self.0.lock().unwrap().0;
        usable.then_some(Duration::from_secs(1))
    }

    fn list_id(&self) -> Option<String> {
        Some(self.0.lock().unwrap().1.to_owned())
    }

    async fn may_admit(&self, _: Duration) -> Result<(), broca_core::RunError> {
        unreachable!("the test waits for the list itself")
    }
}

/// A list whose check has run out by the time a send is to be written, and what another one says.
struct RunsOut {
    list: List,
    again: bool,
    asked: AtomicUsize,
}

#[async_trait]
impl SendListCheck for RunsOut {
    fn permitted_for(&self) -> Option<Duration> {
        self.list.permitted_for()
    }

    fn list_id(&self) -> Option<String> {
        self.list.list_id()
    }

    async fn may_admit(&self, left: Duration) -> Result<(), broca_core::RunError> {
        self.list.may_admit(left).await
    }

    async fn still_permits(&self, id: Option<&str>) -> bool {
        assert_eq!(id, Some("a"), "the list that the send was decided under");
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.again
    }
}

/// The work on a message takes longer than one check of the list counts. The list is checked again
/// and the message is written in the same round. Started over, it would outlast the next check, too,
/// and never go out.
#[tokio::test]
async fn a_send_that_outlasts_its_check_is_written_after_another_one() {
    for (delivery, order) in [
        (Delivery::Interrupt, None),
        (Delivery::Queue, None),
        (Delivery::Queue, Some(&["idle_start"][..])),
    ] {
        for again in [true, false] {
            let list = Arc::new(RunsOut {
                list: List(Mutex::new((true, "a"))),
                again,
                asked: AtomicUsize::new(0),
            });
            let noter = Arc::new(SlowNoter::default());
            let planes = Planes {
                hooks: Some(noter.clone()),
                send_list: Some(list.clone()),
                ..Planes::default()
            };
            let pair = Pair::new(super::super::hello(), true, planes).await;
            let plan = noting_plan("pass");
            let first = pair.send("r1", untooled("first"), Some(&plan), Delivery::Queue);
            assert!(matches!(first.await, SendOutcome::Active { .. }));
            let asked = list.asked.load(Ordering::SeqCst);

            noter.slow.store(true, Ordering::SeqCst);
            let wait = SendListWait::default();
            let answer = send(&pair, &wait, delivery, order);
            noter.asked.notified().await;
            list.list.becomes(false, "a");
            noter.answer.notify_one();
            let answer = answer.await.unwrap();
            let label = format!("{delivery:?}, {order:?}, {again}: {answer:?}");
            assert_eq!(list.asked.load(Ordering::SeqCst), asked + 1, "{label}");
            if again {
                assert!(matches!(answer, SendOutcome::Pending { .. }), "{label}");
                assert!(written(&pair).await > 0, "{label}");
            } else {
                assert_eq!(answer, SendOutcome::WaitsForList, "{label}");
                assert_eq!(written(&pair).await, 0, "{label}");
            }
            list.list.becomes(true, "a");
            drop(wait);
            pair.release();
            pair.release();
            pair.idle().await;
        }
    }
}

/// A [`Noter`] that answers once the test lets it, with `answers` instead of its note if that is
/// given.
#[derive(Default)]
pub(super) struct SlowNoter {
    noter: Noter,
    answers: Option<Value>,
    pub(super) slow: AtomicBool,
    pub(super) asked: Notify,
    pub(super) answer: Notify,
}

#[async_trait]
impl HookPlane for SlowNoter {
    async fn hook(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        if self.slow.load(Ordering::SeqCst) {
            self.asked.notify_one();
            self.answer.notified().await;
        }
        let noted = self.noter.hook(provider, bind, scope, call).await?;
        Ok(match &self.answers {
            Some(answer) => serde_json::from_value(answer.clone()).unwrap(),
            None => noted,
        })
    }
}

pub(super) fn send(
    pair: &Pair,
    wait: &SendListWait,
    delivery: Delivery,
    order: Option<&[&str]>,
) -> oneshot::Receiver<SendOutcome> {
    let (reply, answer) = oneshot::channel();
    let order = order.map(|modes| serde_json::from_value(json!({ "modes": modes })).unwrap());
    let command = LineageCmd::Send {
        send: crate::session_cmd::ActorSend {
            opening_agent_id: None,
            list_wait: wait.clone(),
            session_class: None,
            retention: None,
            stop_sequences_named: false,
            conversation_key: None,
            title: Some("new words".into()),
            run_id: Some(RunId("new".into())),
            request: Box::new(untooled("new words")),
            kind: RunKind::FreshOrResume,
            key: SendKey::Minted,
            skip_materialization: false,
            delivery,
            plan: None,
            order: order.map(Box::new),
        },
        reply,
    };
    assert!(pair.commands.send(command).is_ok());
    answer
}

pub(super) async fn stored(pair: &Pair) -> Vec<(u64, Record)> {
    let (triple, deployment) = (store::triple(), store::deployment());
    let address = SessionAddr(store::ADDR.into());
    let view = Session::view(pair.backend, address, &triple, &deployment);
    view.await.unwrap().open_log_records().await.unwrap()
}

/// How many records in the session come from a send that was let in after the first one.
async fn written(pair: &Pair) -> usize {
    let records = stored(pair).await;
    let of_the_send = records.iter().filter(|(_, record)| {
        matches!(
            record,
            Record::QueuedSend(_)
                | Record::DeliveryOrdered(_)
                | Record::CancelRequest(_)
                | Record::RunEnd(_)
        )
    });
    of_the_send.count()
}

/// While the hooks of an interrupt, or of a send behind a running run, take their time, the list is
/// withdrawn or replaced. The send is given back to wait, with nothing written, and the run that an
/// interrupt would have ended goes on. Once the list may be used, the same send is written with what
/// its hooks made of it the first time.
#[tokio::test]
async fn a_send_whose_list_ends_while_its_hooks_run_is_not_written() {
    for (delivery, order) in [
        (Delivery::Interrupt, None),
        (Delivery::Queue, None),
        (Delivery::Queue, Some(&["idle_start"][..])),
    ] {
        for (usable, id) in [(false, "a"), (true, "b")] {
            let list = Arc::new(List(Mutex::new((true, "a"))));
            let noter = Arc::new(SlowNoter::default());
            let planes = Planes {
                hooks: Some(noter.clone()),
                send_list: Some(list.clone()),
                ..Planes::default()
            };
            let pair = Pair::new(super::super::hello(), true, planes).await;
            let plan = noting_plan("pass");
            let first = pair.send("r1", untooled("first"), Some(&plan), Delivery::Queue);
            assert!(matches!(first.await, SendOutcome::Active { .. }));

            noter.slow.store(true, Ordering::SeqCst);
            let wait = SendListWait::default();
            let answer = send(&pair, &wait, delivery, order);
            noter.asked.notified().await;
            list.becomes(usable, id);
            noter.answer.notify_one();
            assert_eq!(answer.await.unwrap(), SendOutcome::WaitsForList);
            assert_eq!(written(&pair).await, 0, "{delivery:?}, {order:?}");

            list.becomes(true, id);
            let answer = send(&pair, &wait, delivery, order).await.unwrap();
            assert!(matches!(answer, SendOutcome::Pending { .. }), "{answer:?}");
            assert_eq!(noter.noter.calls(), 2, "one for each of the two sends");
            drop(wait);
            pair.release();
            pair.release();
            pair.idle().await;
            drop(pair.commands);
            let ended = Ended {
                session: pair.served.await.unwrap(),
                store: pair.store,
                parts: pair.parts,
            };
            let ends = ended.store_ends().await;
            let reason = |end: &Value| end["reason"].as_str().unwrap().to_owned();
            let first = match delivery {
                Delivery::Interrupt => "cancelled",
                _ => "completed",
            };
            assert_eq!(
                ends.iter().map(reason).collect::<Vec<_>>(),
                [first, "completed"]
            );
            let prompt = ended.prompts().pop().unwrap();
            let noted = prompt.contains(&"[noted] new words".to_owned());
            assert!(noted, "{prompt:?}");
        }
    }
}

/// A slow hook that only looks at the message is asked once, however often the send is decided.
/// Asked again each time, it would outlast every check of the list, and the send would never go out.
#[tokio::test]
async fn a_hook_that_changes_nothing_is_asked_once() {
    for (delivery, order) in [
        (Delivery::Interrupt, None),
        (Delivery::Queue, None),
        (Delivery::Queue, Some(&["idle_start"][..])),
    ] {
        let list = Arc::new(List(Mutex::new((true, "a"))));
        let noter = Arc::new(SlowNoter {
            answers: Some(json!({"answer": "pass"})),
            ..SlowNoter::default()
        });
        let planes = Planes {
            hooks: Some(noter.clone()),
            send_list: Some(list.clone()),
            ..Planes::default()
        };
        let pair = Pair::new(super::super::hello(), true, planes).await;
        let plan = noting_plan("pass");
        let first = pair.send("r1", untooled("first"), Some(&plan), Delivery::Queue);
        assert!(matches!(first.await, SendOutcome::Active { .. }));

        noter.slow.store(true, Ordering::SeqCst);
        let wait = SendListWait::default();
        let answer = send(&pair, &wait, delivery, order);
        noter.asked.notified().await;
        list.becomes(false, "a");
        noter.answer.notify_one();
        assert_eq!(answer.await.unwrap(), SendOutcome::WaitsForList);

        // A second question would now be answered at once, and only the count would show it.
        noter.slow.store(false, Ordering::SeqCst);
        list.becomes(true, "a");
        let answer = send(&pair, &wait, delivery, order).await.unwrap();
        assert!(matches!(answer, SendOutcome::Pending { .. }), "{answer:?}");
        assert_eq!(noter.noter.calls(), 2, "one for each of the two sends");
        drop(wait);
        pair.release();
        pair.release();
        pair.idle().await;
    }
}

/// A `pre_user` plane that notes whom it asks. `guard` takes a message's words out; every other
/// module lets it through. While `ends` is set, the model list can't be used once a hook was asked.
struct Guarded {
    list: Arc<List>,
    ends: AtomicBool,
    asked: Mutex<Vec<String>>,
}

#[async_trait]
impl HookPlane for Guarded {
    async fn hook(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        self.asked.lock().unwrap().push(provider.to_owned());
        if self.ends.load(Ordering::SeqCst) {
            self.list.becomes(false, "a");
        }
        let answer = match provider {
            "guard" => json!({
                "answer": "ops",
                "ops": [{"op": "replace", "block": 0, "value": "[hidden]"}],
            }),
            _ => json!({"answer": "pass"}),
        };
        Ok(serde_json::from_value(answer).unwrap())
    }
}

/// `plan` as another plan that the chat's owner sends later, with every member that a plan must have:
/// a run reads them again when it applies the plan.
fn later(plan: &PlanManifest) -> PlanManifest {
    let mut body: Value = serde_json::from_str(plan.plan.as_json_text()).unwrap();
    let steps = body["step_transform_items"].clone();
    let composition = json!({
        "providers": [{"provider": steps[0]["provider"], "tools": []}],
        "step_transform_items": steps,
    });
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap();
    body["tool_items"] = json!([]);
    body["system_text_items"] = json!([]);
    body["composition_digest"] = digest.into();
    body["composition"] = composition;
    PlanManifest {
        plan: OpaqueJson::from_json_text(body.to_string()).unwrap(),
        plan_identity: "plan-2".into(),
        ..plan.clone()
    }
}

/// While a message waits for its model list, the person lets a module take passwords out of their
/// messages, or takes that back. The message is decided again and goes through the hooks of the new
/// plan, with the words that the person wrote. When the new plan has the same hooks, what they
/// answered still counts, and none is asked twice.
#[tokio::test]
async fn hooks_that_changed_while_a_send_waits_are_asked_about_it() {
    let noting = noting_plan("pass");
    let guarding = taking_plan("guard");
    let same = {
        let mut same = later(&noting);
        same.system_text = "you are a careful worker".into();
        same
    };
    for (first_plan, next, asked, hidden) in [
        (&noting, later(&guarding), &["noter", "guard"][..], true),
        (&guarding, later(&noting), &["guard", "noter"][..], false),
        (&noting, same, &["noter"][..], false),
    ] {
        for (delivery, order) in [
            (Delivery::Interrupt, None),
            (Delivery::Queue, None),
            (Delivery::Queue, Some(&["idle_start"][..])),
        ] {
            let list = Arc::new(List(Mutex::new((true, "a"))));
            let hooks = Arc::new(Guarded {
                list: list.clone(),
                ends: AtomicBool::new(false),
                asked: Mutex::default(),
            });
            let planes = Planes {
                hooks: Some(hooks.clone()),
                send_list: Some(list.clone()),
                ..Planes::default()
            };
            let pair = Pair::new(super::super::hello(), true, planes).await;
            let first = pair.send("r1", untooled("first"), Some(first_plan), Delivery::Queue);
            assert!(matches!(first.await, SendOutcome::Active { .. }));
            hooks.asked.lock().unwrap().clear();

            hooks.ends.store(true, Ordering::SeqCst);
            let wait = SendListWait::default();
            let answer = send(&pair, &wait, delivery, order).await.unwrap();
            assert_eq!(answer, SendOutcome::WaitsForList);
            hooks.ends.store(false, Ordering::SeqCst);
            let (reply, answer) = oneshot::channel();
            let refresh = LineageCmd::SessionRefresh {
                generation: 1,
                policy: "immediately".into(),
                manifest: Box::new(next.clone()),
                refetch: Vec::new(),
                system_note: None,
                model_change: Default::default(),
                reply,
            };
            assert!(pair.commands.send(refresh).is_ok());
            let answer = answer.await.unwrap();
            assert!(
                matches!(answer, crate::actor::SessionRefreshOutcome::Accepted { .. }),
                "{answer:?}"
            );

            list.becomes(true, "a");
            let answer = send(&pair, &wait, delivery, order).await.unwrap();
            assert!(matches!(answer, SendOutcome::Pending { .. }), "{answer:?}");
            let label = format!("{delivery:?}, {order:?}, {asked:?}");
            assert_eq!(*hooks.asked.lock().unwrap(), asked, "{label}");
            let mut waits = stored(&pair).await;
            waits.retain(|(_, record)| matches!(record, Record::QueuedSend(_)));
            let waits = format!("{waits:?}");
            assert_eq!(waits.contains("[hidden]"), hidden, "{label}");
            assert_eq!(waits.contains("new words"), !hidden, "{label}");
            drop(wait);
            pair.release();
            pair.release();
            pair.idle().await;
            let words = if hidden { "[hidden]" } else { "new words" };
            drop(pair.commands);
            let ended = Ended {
                session: pair.served.await.unwrap(),
                store: pair.store,
                parts: pair.parts,
            };
            let prompt = ended.prompts().pop().unwrap();
            assert!(prompt.contains(&words.to_owned()), "{label}: {prompt:?}");
        }
    }
}

/// A plan whose module `provider` the person allowed to change messages.
fn taking_plan(provider: &str) -> Arc<PlanManifest> {
    let subscription = json!({
        "hook": "pre_user",
        "ops": ["replace"],
        "on_unavailable": "refuse",
        "budget_ms": 30000,
    });
    let item = json!({
        "provider": provider,
        "preset": "frozen",
        "params": {},
        "subscriptions": [subscription],
    });
    let declaration = json!({ "subscriptions": [subscription] }).to_string();
    manifest(
        json!({
            "step_transform_items": [item],
            "user_grants": [{"module": provider, "hook": "pre_user"}],
        }),
        vec![FrozenDeclaration {
            provider: provider.into(),
            answer: OpaqueJson::from_json_text(declaration).unwrap(),
        }],
    )
}

/// The sender's own words come again when its send is decided again. What a module took out of them
/// the first time is out of them then, too: neither the message nor its title is stored with it.
#[tokio::test]
async fn words_that_a_module_took_out_are_not_stored_when_the_send_is_decided_again() {
    for (delivery, order) in [
        (Delivery::Interrupt, None),
        (Delivery::Queue, None),
        (Delivery::Queue, Some(&["idle_start"][..])),
    ] {
        let list = Arc::new(List(Mutex::new((true, "a"))));
        let ops = json!([{"op": "replace", "block": 0, "value": "[hidden]"}]);
        let noter = Arc::new(SlowNoter {
            answers: Some(json!({"answer": "ops", "ops": ops})),
            ..SlowNoter::default()
        });
        let planes = Planes {
            hooks: Some(noter.clone()),
            send_list: Some(list.clone()),
            ..Planes::default()
        };
        let pair = Pair::new(super::super::hello(), true, planes).await;
        let plan = taking_plan("noter");
        let first = pair.send("r1", untooled("first"), Some(&plan), Delivery::Queue);
        assert!(matches!(first.await, SendOutcome::Active { .. }));

        noter.slow.store(true, Ordering::SeqCst);
        let wait = SendListWait::default();
        let answer = send(&pair, &wait, delivery, order);
        noter.asked.notified().await;
        list.becomes(false, "a");
        noter.answer.notify_one();
        assert_eq!(answer.await.unwrap(), SendOutcome::WaitsForList);

        list.becomes(true, "a");
        let answer = send(&pair, &wait, delivery, order).await.unwrap();
        assert!(matches!(answer, SendOutcome::Pending { .. }), "{answer:?}");
        assert_eq!(noter.noter.calls(), 2, "one for each of the two sends");
        let records = format!("{:?}", stored(&pair).await);
        assert!(records.contains("[hidden]"), "{delivery:?}, {order:?}");
        assert!(
            !records.contains("new words"),
            "{delivery:?}, {order:?}: {records}"
        );
        drop(wait);
        pair.release();
        pair.release();
        pair.idle().await;
    }
}
