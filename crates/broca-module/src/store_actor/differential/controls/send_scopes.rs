//! The scope that a send adopts for its session, or reopens at a later epoch, is the one that its
//! input hooks are asked under and the one that its run records.

use super::super::{scoped_by_core, unstamped_by_core};
use super::list_recheck::stored;
use super::*;
use crate::actor::ScopeFreezeBusyReason;

/// A [`Noter`] that keeps the scope of each call.
#[derive(Default)]
struct Selectors {
    noter: Noter,
    seen: Mutex<Vec<Option<SessionScope>>>,
}

#[async_trait]
impl HookPlane for Selectors {
    async fn hook(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        self.seen.lock().unwrap().push(scope.cloned());
        self.noter.hook(provider, bind, scope, call).await
    }
}

fn watched(selectors: &Arc<Selectors>) -> Planes {
    Planes {
        hooks: Some(Arc::clone(selectors) as Arc<dyn HookPlane>),
        ..noting(&Arc::default())
    }
}

/// Core's message to a chat that no scope owns yet.
fn unscoped(text: &str) -> SubmissionRequest {
    let mut request = untooled(text);
    unstamped_by_core(&mut request);
    request
}

/// Core's message under its head scope at `epoch`.
fn scoped(text: &str, epoch: u64) -> SubmissionRequest {
    let mut request = untooled(text);
    scoped_by_core(&mut request);
    let broca_protocol::SendScope::Stamped(bind) = &mut request.scope else {
        unreachable!("the head's route is stamped")
    };
    bind.scope.scope_epoch = epoch;
    request
}

async fn ordered(pair: &Pair, run_id: &str, request: SubmissionRequest) -> SendOutcome {
    ordered_as(pair, run_id, request, json!({"modes": ["idle_start"]})).await
}

async fn ordered_as(
    pair: &Pair,
    run_id: &str,
    request: SubmissionRequest,
    order: Value,
) -> SendOutcome {
    let (reply, answer) = oneshot::channel();
    let order = serde_json::from_value(order).unwrap();
    pair.commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run_id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: Delivery::Queue,
                plan: None,
                order: Some(Box::new(order)),
            },
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// The epoch of the scope that each run's start records, in order.
async fn started_epochs(pair: Pair) -> Vec<Option<u64>> {
    drop(pair.commands);
    let session = pair.served.await.unwrap();
    let records = session.open_log_records().await.unwrap();
    records
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => {
                let scope = serde_json::to_value(&start.scope).unwrap();
                Some(scope["scope_epoch"].as_u64())
            }
            _ => None,
        })
        .collect()
}

/// An unscoped chat is adopted by its owner's scope, and that is reopened later, by a message sent
/// either way: the hook that sees the message is asked under the scope that the message's run is
/// on, never under the one the chat had before.
#[tokio::test]
async fn hooks_are_asked_under_the_scope_that_the_run_records() {
    for adopts_ordered in [false, true] {
        let selectors = Arc::new(Selectors::default());
        let mut script = super::super::hello();
        script.extend((3..6).map(|n| store::text_step(&format!("a{n}"), "hello")));
        let pair = Pair::new(script, false, watched(&selectors)).await;
        let plan = noting_plan("pass");
        let first = pair
            .send("r1", unscoped("first"), Some(&plan), Delivery::Queue)
            .await;
        assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
        pair.idle().await;
        for (run_id, epoch, by_order) in [("r2", 1, adopts_ordered), ("r3", 2, !adopts_ordered)] {
            let request = scoped("next", epoch);
            let sent = if by_order {
                ordered(&pair, run_id, request).await
            } else {
                pair.send(run_id, request, None, Delivery::Queue).await
            };
            assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
            pair.idle().await;
        }
        let epochs = [None, Some(1), Some(2)];
        assert_eq!(started_epochs(pair).await, epochs);
        let asked: Vec<_> = selectors
            .seen
            .lock()
            .unwrap()
            .iter()
            .map(|scope| scope.as_ref().map(|scope| scope.scope_epoch))
            .collect();
        assert_eq!(asked, epochs, "ordered adoption: {adopts_ordered}");
    }
}

/// A message that only joins turns can't record a scope: the turn that takes it can be on another
/// one. Under a scope that the chat doesn't have yet it is told to come again, before a hook is asked
/// about it and before it is written. So is one that expired before it came, whatever its list says.
/// Once a turn has recorded the scope, the same message waits for the next one.
#[tokio::test]
async fn a_send_that_starts_no_turn_adopts_no_scope() {
    let selectors = Arc::new(Selectors::default());
    let script = (1..4).map(|n| store::text_step(&format!("a{n}"), "hello"));
    let pair = Pair::new(script.collect(), false, watched(&selectors)).await;
    let plan = noting_plan("pass");
    let first = pair
        .send("r1", unscoped("first"), Some(&plan), Delivery::Queue)
        .await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    pair.idle().await;
    let asked = || {
        let seen = selectors.seen.lock().unwrap();
        let epochs = seen.iter().map(|scope| Some(scope.as_ref()?.scope_epoch));
        epochs.collect::<Vec<_>>()
    };

    for epoch in [1, 2] {
        let (hooks, records) = (asked(), stored(&pair).await.len());
        for order in [
            json!({"modes": ["steer"]}),
            json!({"modes": ["tool_result", "steer"]}),
            json!({"modes": ["idle_start"], "expires_at_ms": 1}),
        ] {
            let told = ordered_as(&pair, "note", scoped("a note", epoch), order.clone()).await;
            let busy = SendOutcome::ScopeFreezeBusy {
                reason: ScopeFreezeBusyReason::QueueNonempty,
                run_id: None,
            };
            assert_eq!(told, busy, "{order} at epoch {epoch}");
        }
        assert_eq!(asked(), hooks, "no hook was asked");
        assert_eq!(stored(&pair).await.len(), records, "nothing was written");
        let starts = ordered(&pair, &format!("s{epoch}"), scoped("next", epoch)).await;
        assert!(matches!(starts, SendOutcome::Active { .. }), "{starts:?}");
        pair.idle().await;
    }
    let steer = json!({"modes": ["steer"]});
    let waits = ordered_as(&pair, "note", scoped("a note", 2), steer).await;
    assert!(matches!(waits, SendOutcome::Pending { .. }), "{waits:?}");
    assert_eq!(asked(), [None, Some(1), Some(2), Some(2)]);
    assert_eq!(started_epochs(pair).await, [None, Some(1), Some(2)]);
}

/// An interrupt that would adopt a scope for a chat whose turn waits for a sign-in can't record it
/// before that turn has ended. It is told that the chat is busy, before the turn is stopped or a
/// hook is asked. Once the turn is over the same message adopts the scope.
#[tokio::test]
async fn a_send_adopting_a_scope_waits_for_a_paused_run() {
    let selectors = Arc::new(Selectors::default());
    let script = vec![store::auth_failure(), store::text_step("a1", "hello")];
    let pair = Pair::new(script, false, watched(&selectors)).await;
    let plan = noting_plan("pass");
    let first = pair
        .send("r1", unscoped("first"), Some(&plan), Delivery::Queue)
        .await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    pair.idle().await;

    let busy = pair
        .send("r2", scoped("now", 1), None, Delivery::Interrupt)
        .await;
    assert_eq!(
        busy,
        SendOutcome::ScopeFreezeBusy {
            reason: ScopeFreezeBusyReason::RunActive,
            run_id: Some(RunId("r1".into())),
        }
    );
    assert_eq!(selectors.seen.lock().unwrap().len(), 1, "no hook was asked");
    let queued = pair
        .send("r3", scoped("next", 1), None, Delivery::Queue)
        .await;
    assert!(
        matches!(queued, SendOutcome::RunPaused { .. }),
        "the turn is still paused: {queued:?}"
    );

    let (reply, answer) = oneshot::channel();
    pair.commands
        .send(LineageCmd::Cancel {
            run_id: RunId("r1".into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), crate::actor::CancelOutcome::Ack);
    pair.idle().await;
    let sent = pair
        .send("r2", scoped("now", 1), None, Delivery::Interrupt)
        .await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    pair.idle().await;
    assert_eq!(started_epochs(pair).await, [None, Some(1)]);
}
