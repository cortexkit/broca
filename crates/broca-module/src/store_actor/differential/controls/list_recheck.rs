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

/// A [`Noter`] that answers once the test lets it. With `takes_out` it replaces the whole message
/// instead of noting something in front of it.
#[derive(Default)]
struct SlowNoter {
    noter: Noter,
    takes_out: bool,
    slow: AtomicBool,
    asked: Notify,
    answer: Notify,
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
        if !self.takes_out {
            return Ok(noted);
        }
        let ops = json!([{"op": "replace", "block": 0, "value": "[hidden]"}]);
        Ok(serde_json::from_value(json!({"answer": "ops", "ops": ops})).unwrap())
    }
}

fn send(
    pair: &Pair,
    wait: &SendListWait,
    delivery: Delivery,
    order: Option<&[&str]>,
) -> oneshot::Receiver<SendOutcome> {
    let (reply, answer) = oneshot::channel();
    let order = order.map(|modes| serde_json::from_value(json!({ "modes": modes })).unwrap());
    let command = LineageCmd::Send {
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
        reply,
    };
    assert!(pair.commands.send(command).is_ok());
    answer
}

async fn stored(pair: &Pair) -> Vec<(u64, Record)> {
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

/// A plan whose module `noter` the person allowed to change messages.
fn taking_plan() -> Arc<PlanManifest> {
    let subscription = json!({
        "hook": "pre_user",
        "ops": ["replace"],
        "on_unavailable": "refuse",
        "budget_ms": 30000,
    });
    let item = json!({
        "provider": "noter",
        "preset": "frozen",
        "params": {},
        "subscriptions": [subscription],
    });
    let declaration = json!({ "subscriptions": [subscription] }).to_string();
    manifest(
        json!({
            "step_transform_items": [item],
            "user_grants": [{"module": "noter", "hook": "pre_user"}],
        }),
        vec![FrozenDeclaration {
            provider: "noter".into(),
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
        let noter = Arc::new(SlowNoter {
            takes_out: true,
            ..SlowNoter::default()
        });
        let planes = Planes {
            hooks: Some(noter.clone()),
            send_list: Some(list.clone()),
            ..Planes::default()
        };
        let pair = Pair::new(super::super::hello(), true, planes).await;
        let plan = taking_plan();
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
