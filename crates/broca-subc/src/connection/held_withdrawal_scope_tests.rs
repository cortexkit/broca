use super::{release, rig, Arc, Value};
use crate::late_results::withdraw_held_call;
use crate::scope_follow_test_support::{
    ended, live, scope, selector, serve, Answer, ScriptedDescriber,
};
use crate::DescribedScope;
use broca_core::tool_plane::LateResultRegistration;
use cortexkit_role_tool_provider::withdraw::WithdrawVerdict;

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
