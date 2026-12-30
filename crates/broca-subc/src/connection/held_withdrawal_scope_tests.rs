use super::{release, rig, Arc, FrameType, Value};
use crate::late_results::withdraw_held_call;
use crate::scope_follow_test_support::{
    ended, inventory, live, scope, selector, serve, server_describe, Answer, ScriptedDescriber,
};
use crate::DescribedScope;
use broca_core::tool_plane::LateResultRegistration;
use cortexkit_role_tool_provider::withdraw::WithdrawVerdict;
use std::sync::atomic::{AtomicUsize, Ordering};

const ORIGINAL: u64 = 3;
const LATER: u64 = 7;

#[path = "held_withdrawal_scope_store_tests.rs"]
mod outbox;

fn scoped_call() -> LateResultRegistration {
    let mut call = release("tools", false, false).call;
    let mut frozen = scope(ORIGINAL);
    frozen.agent_id = Some("agent-a".into());
    frozen.run_id = Some("run-1".into());
    frozen.agent_id_frozen = true;
    call.scope = Some(frozen);
    call
}

async fn withdraw(
    described: DescribedScope,
    opens: Vec<Answer>,
    requests: Vec<Answer>,
    reply: &'static [u8],
) -> (WithdrawVerdict, Value, Vec<Value>) {
    let (conn, daemon) = rig(true);
    let conn = Arc::new(conn);
    let (asked, task) = serve(conn.clone(), daemon, &["tools"], opens, requests, reply);
    let call = scoped_call();
    let describer = ScriptedDescriber::new(vec![described]);
    let (verdict, raw) = tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        withdraw_held_call(&conn, describer.as_ref(), &call, false),
    )
    .await
    .expect("the scripted withdrawal finished")
    .expect("the withdrawal isn't to be sent again");
    task.abort();
    let _ = task.await;
    let asked = asked.lock().unwrap().clone();
    (verdict, raw, asked)
}

#[tokio::test]
async fn held_withdrawal_follows_an_ended_epoch_once() {
    for code in ["scope_ended", "scope_not_live"] {
        let (verdict, _, asked) = withdraw(
            live(LATER, "run-1-agent-a"),
            vec![Answer::Refuse(code), Answer::Accept],
            vec![Answer::Accept],
            br#"{"answer":"withdrawn"}"#,
        )
        .await;
        assert_eq!(asked, [selector(ORIGINAL), selector(LATER)], "{code}");
        assert_eq!(verdict, WithdrawVerdict::NeverRan);
    }
}

#[tokio::test]
async fn held_withdrawal_stays_scope_gone_without_a_followable_epoch() {
    for described in [ended(ORIGINAL), live(LATER, "run-1-agent-b")] {
        let (verdict, raw, asked) =
            withdraw(described, vec![Answer::Refuse("scope_ended")], vec![], b"").await;
        assert_eq!(asked, [selector(ORIGINAL)]);
        assert!(matches!(verdict, WithdrawVerdict::Terminal(_)));
        assert_eq!(raw["code"], "scope_ended");
    }
}

#[tokio::test]
async fn held_withdrawal_does_not_follow_after_a_provider_reply() {
    for (answer, bytes, field, value) in [
        (
            Answer::Accept,
            br#"{"answer":"withdrawn"}"#.as_slice(),
            "answer",
            "withdrawn",
        ),
        (
            Answer::Accept,
            br#"{"answer":"refused","reason":"scope_ended"}"#.as_slice(),
            "reason",
            "scope_ended",
        ),
        (
            Answer::Refuse("scope_ended"),
            b"".as_slice(),
            "code",
            "scope_ended",
        ),
    ] {
        let (verdict, raw, asked) = withdraw(
            live(LATER, "run-1-agent-a"),
            vec![Answer::Accept],
            vec![answer],
            bytes,
        )
        .await;
        assert_eq!(asked, [selector(ORIGINAL)]);
        assert!(!verdict.retries());
        assert_eq!(raw[field], value);
    }
}

#[tokio::test]
async fn old_provider_replies_to_a_later_epoch_withdrawal_are_final_and_logged_once() {
    for (answer, bytes, field, value, message) in [
        (
            Answer::Refuse("withdraw_not_permitted"),
            b"".as_slice(),
            "code",
            "withdraw_not_permitted",
            "The provider refused to withdraw the held call at the later scope epoch.",
        ),
        (
            Answer::Accept,
            br#"{"answer":"unknown_call"}"#.as_slice(),
            "answer",
            "unknown_call",
            "The provider did not recognize the held call at the later scope epoch.",
        ),
    ] {
        let ((verdict, raw, asked), events) = broca_test_support::capture_logs(withdraw(
            live(LATER, "run-1-agent-a"),
            vec![Answer::Refuse("scope_ended"), Answer::Accept],
            vec![answer],
            bytes,
        ))
        .await;
        assert_eq!(asked, [selector(ORIGINAL), selector(LATER)]);
        assert!(!verdict.retries());
        assert_eq!(raw[field], value);
        assert_eq!(
            events
                .iter()
                .filter(|event| event.message() == message)
                .count(),
            1
        );
    }
}

struct CountingDescriber {
    answer: DescribedScope,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl crate::ScopeDescriber for CountingDescriber {
    async fn describe(
        &self,
        _: &subc_protocol::Principal,
        _: &str,
    ) -> Result<DescribedScope, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.answer.clone())
    }
}

#[derive(Debug)]
struct RecordedWithdraw {
    verdict: WithdrawVerdict,
    raw: Value,
    opens: Vec<Value>,
    withdraws: Vec<Value>,
    describes: usize,
}

/// Drives `withdraw_held_call` against a scripted daemon that records the scope of each
/// `route.open`, the body of each `tool.withdraw` it forwards, and every question about the
/// scope. An open past `opens` is accepted so a second route a fault opens is recorded in
/// `opens` and `withdraws` rather than left unanswered.
async fn recorded_withdraw(
    call: &LateResultRegistration,
    described: DescribedScope,
    opens: Vec<Answer>,
    reply: &'static [u8],
) -> RecordedWithdraw {
    let (conn, mut daemon) = rig(true);
    let conn = Arc::new(conn);
    let seen_opens = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_withdraws = Arc::new(std::sync::Mutex::new(Vec::new()));
    let task = {
        let conn = conn.clone();
        let seen_opens = seen_opens.clone();
        let seen_withdraws = seen_withdraws.clone();
        tokio::spawn(async move {
            let mut opens: std::collections::VecDeque<_> = opens.into();
            let mut channel = 7u16;
            loop {
                let request = daemon.next_request().await;
                let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
                match body.get("op").and_then(Value::as_str) {
                    Some("server.describe") => {
                        daemon.reply(&request, server_describe());
                        continue;
                    }
                    Some("catalog.list") => {
                        daemon.reply(&request, inventory(&["tools"]));
                        continue;
                    }
                    Some("route.open") => {
                        seen_opens
                            .lock()
                            .unwrap()
                            .push(body.get("scope").cloned().unwrap_or(Value::Null));
                        match opens.pop_front().unwrap_or(Answer::Accept) {
                            Answer::Accept => {
                                channel += 1;
                                conn.allow_test_route(channel, 1);
                                daemon.reply(
                                    &request,
                                    format!(
                                        r#"{{"op":"route.open","route_channel":{channel},"route_epoch":1}}"#
                                    )
                                    .into_bytes(),
                                );
                            }
                            Answer::Refuse(code) => {
                                daemon.refuse(&request, code);
                            }
                        }
                        continue;
                    }
                    Some(_) => continue,
                    None => {}
                }
                if body.get("name").and_then(Value::as_str) == Some("tool.withdraw") {
                    seen_withdraws.lock().unwrap().push(body);
                }
                daemon.reply(&request, reply.to_vec());
            }
        })
    };
    let describer = Arc::new(CountingDescriber {
        answer: described,
        calls: AtomicUsize::new(0),
    });
    let (verdict, raw) = tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        withdraw_held_call(&conn, describer.as_ref(), call, false),
    )
    .await
    .expect("the scripted withdrawal finished")
    .expect("the withdrawal isn't to be sent again");
    task.abort();
    let _ = task.await;
    let opens = seen_opens.lock().unwrap().clone();
    let withdraws = seen_withdraws.lock().unwrap().clone();
    let describes = describer.calls.load(Ordering::SeqCst);
    RecordedWithdraw {
        verdict,
        raw,
        opens,
        withdraws,
        describes,
    }
}

#[tokio::test]
async fn withdraw_held_call_at_its_own_epoch_names_the_held_call() {
    let mut call = scoped_call();
    call.call_key = "lineage:withdraw-own-9".into();
    let run = recorded_withdraw(
        &call,
        live(LATER, "run-1-agent-a"),
        vec![Answer::Accept],
        br#"{"answer":"withdrawn"}"#,
    )
    .await;
    assert_eq!(run.opens, [selector(ORIGINAL)]);
    assert_eq!(
        run.withdraws,
        [serde_json::json!({
            "name": "tool.withdraw",
            "arguments": {"call_key": call.call_key},
        })],
        "the withdrawal names the held call's key"
    );
    assert_eq!(run.describes, 0);
    assert_eq!(run.verdict, WithdrawVerdict::NeverRan);
    assert_eq!(run.raw, serde_json::json!({"answer": "withdrawn"}));
}

#[tokio::test]
async fn withdraw_held_call_at_a_later_epoch_names_the_held_call() {
    let mut call = scoped_call();
    call.call_key = "lineage:withdraw-later-9".into();
    let run = recorded_withdraw(
        &call,
        live(LATER, "run-1-agent-a"),
        vec![Answer::Refuse("scope_ended"), Answer::Accept],
        br#"{"answer":"withdrawn"}"#,
    )
    .await;
    assert_eq!(run.opens, [selector(ORIGINAL), selector(LATER)]);
    assert_eq!(
        run.withdraws,
        [serde_json::json!({
            "name": "tool.withdraw",
            "arguments": {"call_key": call.call_key},
        })],
        "the withdrawal sent at the later epoch names the held call's key"
    );
    assert_eq!(run.describes, 1);
    assert_eq!(run.verdict, WithdrawVerdict::NeverRan);
    assert_eq!(run.raw, serde_json::json!({"answer": "withdrawn"}));
}

#[tokio::test]
async fn a_non_scope_refusal_of_a_withdrawal_open_ends_it_with_its_own_code() {
    for code in ["unknown_module", "target_binds_full"] {
        // A later epoch of the scope is live and followable: following the refusal to it would
        // open a second route and let the withdrawal reach a provider.
        let run = recorded_withdraw(
            &scoped_call(),
            live(LATER, "run-1-agent-a"),
            vec![Answer::Refuse(code), Answer::Accept],
            br#"{"answer":"withdrawn"}"#,
        )
        .await;
        assert_eq!(
            run.opens,
            [selector(ORIGINAL)],
            "{code}: one route.open only"
        );
        assert_eq!(
            run.describes, 0,
            "{code}: a refusal that does not speak of the scope asks nothing about it"
        );
        assert!(run.withdraws.is_empty(), "{code}: {}", run.raw);
        assert_eq!(run.raw["code"], code, "{code}: {}", run.raw);
        assert!(
            matches!(run.verdict, WithdrawVerdict::Terminal(_)),
            "{code}: {run:?}"
        );
    }
}

/// The module gives an attempt up while the provider still works on its answer: a slow route open
/// and a slow answer take longer together than an attempt may. The daemon would keep the route for
/// as long as the connection lives.
#[tokio::test]
async fn a_withdrawal_closes_its_route_once_also_when_it_is_given_up() {
    const CHANNEL: u16 = 8;
    for answered in [false, true] {
        let (conn, mut daemon) = rig(true);
        let call = release("tools", false, false).call;
        let describer = ScriptedDescriber::new(vec![ended(ORIGINAL)]);
        {
            let asking = withdraw_held_call(&conn, describer.as_ref(), &call, false);
            tokio::pin!(asking);
            let asked = async {
                loop {
                    let request = daemon.next_request().await;
                    let body: Value = serde_json::from_slice(&request.body).unwrap();
                    let answer = match body["op"].as_str() {
                        Some("catalog.list") => inventory(&["tools"]),
                        Some("route.open") => {
                            conn.allow_test_route(CHANNEL, 1);
                            format!(
                                r#"{{"op":"route.open","route_channel":{CHANNEL},"route_epoch":1}}"#
                            )
                            .into_bytes()
                        }
                        _ => {
                            assert_eq!(body["name"], "tool.withdraw");
                            break request;
                        }
                    };
                    assert!(daemon.reply(&request, answer));
                }
            };
            let request = tokio::select! {
                raw = &mut asking => panic!("no answer was given yet: {raw:?}"),
                request = asked => request,
            };
            if answered {
                assert!(daemon.reply(&request, br#"{"answer":"withdrawn"}"#.to_vec()));
                assert_eq!(asking.await.unwrap().0, WithdrawVerdict::NeverRan);
            }
        }
        let closed = async {
            loop {
                let frame = daemon.write_rx.recv().await.expect("the writer stays open");
                if frame.header.ty == FrameType::Goodbye {
                    break frame.header.channel;
                }
            }
        };
        let closed = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, closed)
            .await
            .unwrap_or_else(|_| panic!("the route stays open (answered: {answered})"));
        assert_eq!(closed, CHANNEL);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let more = daemon.take_written_for_test();
        assert!(more
            .iter()
            .all(|frame| frame.header.ty != FrameType::Goodbye));
    }
}

/// Where one attempt to withdraw a call ends.
#[derive(Clone, Copy, Debug)]
enum Ends {
    /// The daemon refuses the route, and says whether it expects the provider back.
    AtTheOpen { expected_back: bool },
    /// The route opens, and the withdrawal on it is refused with this code.
    OnTheRoute(&'static str),
    /// The connection to the daemon is lost before the provider's route opens.
    WithTheConnection,
}

/// Only an attempt the provider got is an answer. One that ended before it, as while the provider
/// restarts, says so, so that it isn't counted against the few attempts a provider's own failures
/// get. A provider the daemon doesn't expect back isn't waited for as one that restarts.
#[tokio::test]
async fn a_withdrawal_says_whether_the_provider_got_it() {
    for (ends, reached) in [
        (
            Ends::AtTheOpen {
                expected_back: true,
            },
            false,
        ),
        (Ends::OnTheRoute("module_reloading"), false),
        (Ends::OnTheRoute("unknown_channel"), false),
        (Ends::OnTheRoute("stale_route_epoch"), false),
        (Ends::WithTheConnection, false),
        (Ends::OnTheRoute("target_unavailable"), true),
        (
            Ends::AtTheOpen {
                expected_back: false,
            },
            true,
        ),
    ] {
        let (conn, mut daemon) = rig(true);
        let call = release("tools", false, false).call;
        let describer = ScriptedDescriber::new(vec![ended(ORIGINAL)]);
        let serve = async {
            loop {
                let request = daemon.next_request().await;
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                match (body["op"].as_str(), ends) {
                    (Some("catalog.list"), Ends::WithTheConnection) => conn.deactivate_for_test(),
                    (Some("catalog.list"), _) => {
                        assert!(daemon.reply(&request, inventory(&["tools"])));
                    }
                    (Some(_), Ends::AtTheOpen { expected_back }) => {
                        let mut refusal =
                            subc_protocol::ErrorBody::new("target_unavailable", "not running");
                        refusal.detail = Some(serde_json::json!({"expected_back": expected_back}));
                        assert!(daemon.refuse_with(&request, &refusal));
                    }
                    (Some(_), _) => {
                        conn.allow_test_route(8, 1);
                        let opened = br#"{"op":"route.open","route_channel":8,"route_epoch":1}"#;
                        assert!(daemon.reply(&request, opened.to_vec()));
                    }
                    (None, Ends::OnTheRoute(code)) => assert!(daemon.refuse(&request, code)),
                    (None, _) => unreachable!("no route opens: {ends:?}"),
                }
            }
        };
        let asked = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            tokio::select! {
                asked = withdraw_held_call(&conn, describer.as_ref(), &call, false) => asked,
                () = serve => unreachable!("the daemon serves until the attempt ends"),
            }
        })
        .await
        .expect("the attempt ended");
        match asked {
            Ok((verdict, raw)) => {
                assert!(reached, "{ends:?}: {raw}");
                assert!(verdict.retries(), "{ends:?}: {raw}");
            }
            Err(refusal) => assert!(!reached, "{ends:?}: {refusal}"),
        }
    }
}
