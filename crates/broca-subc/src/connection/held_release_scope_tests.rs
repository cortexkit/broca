use super::*;
use crate::scope_follow_test_support::{ended, live, scope, selector, OWNER, REF};
use crate::{DescribedScope, ScopeDescriber};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use subc_protocol::Principal;
use tokio::sync::Notify;

const ORIGINAL: u64 = 3;
const LATER: u64 = 7;

struct Describe<F> {
    calls: AtomicUsize,
    answer: F,
}

impl<F> Describe<F> {
    fn new(answer: F) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            answer,
        }
    }
}

#[async_trait::async_trait]
impl<F> ScopeDescriber for Describe<F>
where
    F: Fn() -> Result<DescribedScope, String> + Send + Sync,
{
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> Result<DescribedScope, String> {
        assert_eq!(
            *owner,
            Principal::Reserved {
                module_id: OWNER.into()
            }
        );
        assert_eq!(scope_ref, REF);
        self.calls.fetch_add(1, Ordering::SeqCst);
        (self.answer)()
    }
}

fn scoped_release(module: &str) -> HeldRelease {
    let mut call = release(module, false, false);
    call.call.scope = Some(scope(ORIGINAL));
    call
}

async fn ready(daemon: &mut InProcessModuleEnd, module: &str) {
    catalog(daemon, module, true).await;
    let request = daemon.next_request().await;
    assert_eq!(parsed(&request)["op"], "server.describe");
    assert!(daemon.reply(
        &request,
        json!({
            "op":"server.describe", "protocol_ver":1, "subc_ops":[], "connected_clients":1,
            "capabilities":["scopes/v1"]
        })
        .to_string()
        .into_bytes(),
    ));
}

async fn route_open(daemon: &mut InProcessModuleEnd, module: &str, epoch: u64) -> Frame {
    let request = daemon.next_request().await;
    let body = parsed(&request);
    assert_eq!(body["op"], "route.open");
    assert_eq!(body["target"]["module_id"], module);
    assert_eq!(body["scope"], selector(epoch));
    if module == "aft" {
        assert_eq!(
            body["identity"],
            json!({"harness":"broca","session":"worker"})
        );
    }
    request
}

async fn yield_answer(
    conn: &SubcConnection,
    daemon: &mut InProcessModuleEnd,
    route: &Frame,
    answer: &str,
) {
    open(conn, daemon, route, 7);
    let request = daemon.next_request().await;
    assert_eq!(request.header.channel, 7);
    assert_eq!(
        parsed(&request),
        json!({"name":"tool.yield","arguments":{"call_key":"lineage:1","reason":"urgent_notice"}})
    );
    assert!(daemon.reply(&request, json!({"answer":answer}).to_string().into_bytes()));
}

fn assert_no_more_requests(daemon: &mut InProcessModuleEnd) {
    assert!(daemon
        .take_written_for_test()
        .iter()
        .all(|frame| frame.header.ty != FrameType::Request));
}

async fn moved_epoch_release(answer: &str) -> HeldReleaseDelivery {
    let (conn, mut daemon) = rig(true);
    let call = scoped_release("tools");
    let guard = HeldReleaseGuard::default();
    let describer = Describe::new(|| Ok(live(LATER, "none")));
    let delivery = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let release = release_held_call(&conn, &describer, &call, &guard);
        tokio::pin!(release);
        tokio::select! {
            delivery = &mut release => panic!("release ended before sending at the later epoch: {delivery:?}"),
            () = async {
                ready(&mut daemon, "tools").await;
                let first = route_open(&mut daemon, "tools", ORIGINAL).await;
                assert_eq!(describer.calls.load(Ordering::SeqCst), 0);
                assert!(daemon.refuse(&first, "scope_ended"));
                let second = route_open(&mut daemon, "tools", LATER).await;
                assert_eq!(describer.calls.load(Ordering::SeqCst), 1);
                yield_answer(&conn, &mut daemon, &second, answer).await;
            } => release.await,
        }
    })
    .await
    .unwrap();
    assert_eq!(describer.calls.load(Ordering::SeqCst), 1);
    assert_no_more_requests(&mut daemon);
    delivery
}

#[tokio::test]
async fn held_release_follows_an_ended_epoch_once() {
    assert_eq!(
        moved_epoch_release("accepted").await,
        HeldReleaseDelivery::Accepted
    );
}

#[tokio::test]
async fn held_release_opens_its_live_original_epoch_without_describing() {
    let (conn, mut daemon) = rig(true);
    let call = scoped_release("aft");
    let guard = HeldReleaseGuard::default();
    let describer = Describe::new(|| panic!("a live original epoch needs no describe"));
    let (delivery, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(release_held_call(&conn, &describer, &call, &guard), async {
            ready(&mut daemon, "aft").await;
            let first = route_open(&mut daemon, "aft", ORIGINAL).await;
            yield_answer(&conn, &mut daemon, &first, "accepted").await;
        })
    })
    .await
    .unwrap();
    assert_eq!(delivery, HeldReleaseDelivery::Accepted);
    assert_no_more_requests(&mut daemon);
}

#[tokio::test]
async fn held_release_does_not_follow_after_permission_denied() {
    let (conn, mut daemon) = rig(true);
    let call = scoped_release("tools");
    let guard = HeldReleaseGuard::default();
    let describer = Describe::new(|| panic!("permission_denied must not trigger a describe"));
    let (delivery, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(release_held_call(&conn, &describer, &call, &guard), async {
            ready(&mut daemon, "tools").await;
            let first = route_open(&mut daemon, "tools", ORIGINAL).await;
            assert!(daemon.refuse(&first, "permission_denied"));
        })
    })
    .await
    .unwrap();
    assert_eq!(delivery, HeldReleaseDelivery::Undelivered);
    assert_no_more_requests(&mut daemon);
}

async fn later_route_refused(stale_before_send: bool) {
    let (conn, mut daemon) = rig(true);
    let call = scoped_release("tools");
    let guard = HeldReleaseGuard::default();
    let describer = Describe::new(|| Ok(live(LATER, "none")));
    let (delivery, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(release_held_call(&conn, &describer, &call, &guard), async {
            ready(&mut daemon, "tools").await;
            let first = route_open(&mut daemon, "tools", ORIGINAL).await;
            assert!(daemon.refuse(&first, "scope_ended"));
            let later = route_open(&mut daemon, "tools", LATER).await;
            let refused = if stale_before_send {
                open(&conn, &daemon, &later, 7);
                // Reuse the channel before the release can send on the old route handle.
                conn.allow_test_route(7, 2);
                route_open(&mut daemon, "tools", LATER).await
            } else {
                later
            };
            assert_eq!(describer.calls.load(Ordering::SeqCst), 1);
            assert!(daemon.refuse(&refused, "scope_ended"));
        })
    })
    .await
    .unwrap();
    assert_eq!(delivery, HeldReleaseDelivery::Undelivered);
    assert_eq!(describer.calls.load(Ordering::SeqCst), 1);
    assert_no_more_requests(&mut daemon);
}

#[tokio::test(start_paused = true)]
async fn held_release_does_not_follow_again_if_the_later_epoch_ends() {
    later_route_refused(false).await;
}

#[tokio::test(start_paused = true)]
async fn held_release_does_not_follow_again_after_reopening_a_stale_route() {
    later_route_refused(true).await;
}

async fn stays_undelivered(
    call: &HeldRelease,
    guard: &HeldReleaseGuard,
    answer: impl Fn() -> Result<DescribedScope, String> + Send + Sync,
    cause: &str,
) {
    let (conn, mut daemon) = rig(true);
    let module = call.call.module.as_str();
    let describer = Describe::new(answer);
    let (result, events) = broca_test_support::capture_logs(tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        async {
            tokio::join!(release_held_call(&conn, &describer, call, guard), async {
                ready(&mut daemon, module).await;
                let first = route_open(&mut daemon, module, ORIGINAL).await;
                assert!(daemon.refuse(&first, "scope_ended"));
            })
        },
    ))
    .await;
    assert_eq!(result.unwrap().0, HeldReleaseDelivery::Undelivered);
    assert_eq!(describer.calls.load(Ordering::SeqCst), 1);
    assert_no_more_requests(&mut daemon);
    let events = events
        .iter()
        .filter(|event| event.target == "tool_yield")
        .collect::<Vec<_>>();
    let [event] = events.as_slice() else {
        panic!("expected one skipped release, got {events:?}");
    };
    assert_eq!(event.message(), "tool yield skipped");
    assert_eq!(event.fields["cause"], cause);
}

#[tokio::test]
async fn held_release_does_not_reopen_if_scope_gone_or_unreadable() {
    let call = scoped_release("aft");
    let guard = HeldReleaseGuard::default();
    stays_undelivered(&call, &guard, || Ok(ended(ORIGINAL)), "release_scope_ended").await;
    stays_undelivered(
        &call,
        &guard,
        || Err("unavailable".into()),
        "release_scope_unverifiable",
    )
    .await;
}

#[tokio::test]
async fn held_release_does_not_follow_a_different_run_flow_or_agent() {
    for (run, flow, attrs) in [
        (Some("run-1"), None, "run-2-agent-a"),
        (None, Some("flow-1"), "flow-2-agent-a"),
        (Some("run-1"), None, "run-1-agent-b"),
        (None, Some("flow-1"), "flow-1-agent-b"),
    ] {
        let mut call = scoped_release("tools");
        let frozen = call.call.scope.as_mut().unwrap();
        frozen.run_id = run.map(Into::into);
        frozen.flow_id = flow.map(Into::into);
        frozen.agent_id = Some("agent-a".into());
        frozen.agent_id_frozen = true;
        stays_undelivered(
            &call,
            &HeldReleaseGuard::default(),
            || Ok(live(LATER, attrs)),
            "release_scope_not_followable",
        )
        .await;
    }
}

#[tokio::test]
async fn held_release_does_not_follow_another_ref_owner_or_a_nonlater_epoch() {
    let mut other_ref = live(LATER, "none");
    other_ref.stamp.as_mut().unwrap().scope_ref = "other".into();
    let mut other_owner = live(LATER, "none");
    other_owner.stamp.as_mut().unwrap().owner = Principal::Reserved {
        module_id: "other".into(),
    };
    let call = scoped_release("tools");
    let guard = HeldReleaseGuard::default();
    for answer in [
        other_ref,
        other_owner,
        live(ORIGINAL - 1, "none"),
        live(ORIGINAL, "none"),
    ] {
        stays_undelivered(
            &call,
            &guard,
            || Ok(answer.clone()),
            "release_scope_not_followable",
        )
        .await;
    }
}

#[tokio::test]
async fn held_release_unknown_call_at_a_later_epoch_is_terminal() {
    assert_eq!(
        moved_epoch_release("unknown_call").await,
        HeldReleaseDelivery::Sent
    );
}

#[tokio::test]
async fn held_release_guard_closing_during_describe_prevents_reopen() {
    let call = scoped_release("tools");
    let guard = HeldReleaseGuard::default();
    stays_undelivered(
        &call,
        &guard,
        || {
            guard.cancel.cancel();
            Ok(live(LATER, "none"))
        },
        "release_claim_closed",
    )
    .await;

    let clear = Arc::new(AtomicBool::new(true));
    let guard = HeldReleaseGuard::new({
        let clear = clear.clone();
        move || clear.load(Ordering::SeqCst)
    });
    stays_undelivered(
        &call,
        &guard,
        || {
            clear.store(false, Ordering::SeqCst);
            Ok(live(LATER, "none"))
        },
        "release_claim_closed",
    )
    .await;
}

#[derive(Default)]
struct HangingDescribe {
    started: Notify,
}

#[async_trait::async_trait]
impl ScopeDescriber for HangingDescribe {
    async fn describe(
        &self,
        _owner: &Principal,
        _scope_ref: &str,
    ) -> Result<DescribedScope, String> {
        self.started.notify_one();
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn held_release_cancel_interrupts_a_pending_describe() {
    let (conn, mut daemon) = rig(true);
    let call = scoped_release("tools");
    let guard = HeldReleaseGuard::default();
    let describer = HangingDescribe::default();
    let (delivery, cancelled_at) =
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            tokio::join!(release_held_call(&conn, &describer, &call, &guard), async {
                ready(&mut daemon, "tools").await;
                let first = route_open(&mut daemon, "tools", ORIGINAL).await;
                assert!(daemon.refuse(&first, "scope_ended"));
                describer.started.notified().await;
                let cancelled_at = tokio::time::Instant::now();
                guard.cancel.cancel();
                cancelled_at
            })
        })
        .await
        .expect("release waited for a describe that never answers");
    assert_eq!(delivery, HeldReleaseDelivery::Undelivered);
    assert_eq!(tokio::time::Instant::now(), cancelled_at);
    assert_no_more_requests(&mut daemon);
}

/// A withdrawal asks under the call's own epoch, and under the session's later one only when the
/// daemon says that the own one has ended. Without a later epoch that refusal is its answer.
#[tokio::test]
async fn a_withdrawal_follows_an_ended_epoch_once() {
    use cortexkit_role_tool_provider::withdraw::WithdrawVerdict;
    for comes_back in [true, false] {
        let (conn, mut daemon) = rig(true);
        let call = scoped_release("tools").call;
        let describer = Describe::new(|| {
            Ok(match comes_back {
                true => live(LATER, "none"),
                false => ended(ORIGINAL),
            })
        });
        let withdraw = crate::late_results::withdraw_held_call(&conn, &describer, &call, false);
        let served = async {
            let request = daemon.next_request().await;
            assert_eq!(parsed(&request)["op"], "server.describe");
            let capabilities = json!({
                "op":"server.describe", "protocol_ver":1, "subc_ops":[],
                "connected_clients":1, "capabilities":["scopes/v1"]
            });
            assert!(daemon.reply(&request, capabilities.to_string().into_bytes()));
            catalog(&mut daemon, "tools", true).await;
            let first = route_open(&mut daemon, "tools", ORIGINAL).await;
            assert!(daemon.refuse(&first, "scope_ended"));
            if comes_back {
                let second = route_open(&mut daemon, "tools", LATER).await;
                open(&conn, &daemon, &second, 7);
                let request = daemon.next_request().await;
                assert_eq!(request.header.channel, 7);
                let body = parsed(&request);
                assert_eq!(body["name"], "tool.withdraw");
                assert_eq!(body["arguments"]["call_key"], "lineage:1");
                assert!(daemon.reply(&request, br#"{"answer":"withdrawn"}"#.to_vec()));
            }
        };
        let (answered, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            tokio::join!(withdraw, served)
        })
        .await
        .unwrap();
        let (verdict, answer) = answered.expect("the withdrawal isn't to be sent again");
        assert_eq!(describer.calls.load(Ordering::SeqCst), 1);
        if comes_back {
            assert!(!matches!(verdict, WithdrawVerdict::Retry(_)), "{answer}");
            assert_eq!(answer["answer"], "withdrawn");
        } else {
            assert_eq!(answer["code"], "scope_ended", "{answer}");
        }
    }
}
