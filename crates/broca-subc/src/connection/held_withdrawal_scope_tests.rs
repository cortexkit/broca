use super::{release, rig, Arc, Value};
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
    .expect("the scripted withdrawal finished");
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
    .expect("the scripted withdrawal finished");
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
