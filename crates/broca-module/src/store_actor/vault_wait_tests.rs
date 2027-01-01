//! A queued send whose run a restarting credential vault refuses: its stored five-minute wait and
//! what its sender is told. Time is the injected test clock's. Waits for other missing helpers are
//! in `missing_helper_tests`.

use broca_core::RunError;
use broca_session_store::backend::SessionAddr;
use broca_session_store::record::{SendWaitReason, SendWaiting};
use serde_json::{json, Value};
use tokio::sync::Notify;

use super::saved_reset_wait_tests::{
    is_pending, refused, started_and_ended, Direct, Fixture, Serving, START,
};
use super::tests::{deployment, request, send_as, send_with, texts, triple, ADDR};
use super::*;

mod declined;
#[cfg(debug_assertions)]
mod selected_turn;

const SECOND: u64 = 1_000;
const MINUTE: u64 = 60 * SECOND;
/// When the wait ends of a send that the vault first refused at `START`.
const DEADLINE: u64 = START + 5 * MINUTE;

fn reloads() -> Option<RunError> {
    Some(RunError::VaultReloadRefused("reloading".into()))
}

fn away() -> Option<RunError> {
    Some(RunError::CredentialsUnavailable)
}

/// What the sender is told while a send waits that the vault first refused at `first`.
fn awaits(first: u64) -> Value {
    json!({
        "party": "runner",
        "reason": "credential_vault_unavailable",
        "since_ms": first,
        "deadline_ms": first + 300_000,
    })
}

/// The reply of a send that ended because the vault didn't come back.
fn not_delivered(run: &str) -> Value {
    json!({
        "state": "not_delivered",
        "run_id": run,
        "submission_id": format!("sub-{run}"),
        "reason": "credential_vault_unavailable",
    })
}

async fn read(
    serving: &Serving,
    request: crate::store_reads::StoreReadRequest,
) -> crate::store_reads::StoreReadReply {
    let (reply, answer) = oneshot::channel();
    let request = Box::new(request);
    serving
        .commands
        .send(LineageCmd::StoreRead { request, reply })
        .unwrap();
    match answer.await.unwrap() {
        crate::store_reads::StoreReadOutcome::Served(reply) => *reply,
        _ => panic!("the actor holds the whole session"),
    }
}

/// `session.send_status` of `run`'s send, as the wire answers it.
async fn send_status(serving: &Serving, run: &str) -> Value {
    send_status_as(serving, run, None).await
}

async fn send_status_as(
    serving: &Serving,
    run: &str,
    principal: Option<broca_protocol::BindPrincipal>,
) -> Value {
    use crate::store_reads::{StoreReadReply, StoreReadRequest};
    let request = StoreReadRequest::SendStatus {
        assigned: Some(RunId(run.into())),
        send_id: format!("key-{run}"),
        principal,
        include_replaced: false,
        recheck_access: false,
    };
    match read(serving, request).await {
        StoreReadReply::SendStatus(Ok(reply)) => serde_json::to_value(reply).unwrap(),
        StoreReadReply::SendStatus(Err(crate::serve::ServeError::SendEnded {
            submission_id,
            outcome,
            reason,
            cause,
            detail,
        })) => serde_json::to_value(broca_wire::ordered_send_ended_reply_with_detail(
            &submission_id,
            outcome,
            reason,
            cause,
            detail.as_deref(),
        ))
        .unwrap(),
        StoreReadReply::SendStatus(Err(error)) => panic!("no status of {run}: {error}"),
        _ => panic!("the receipt query returned another kind of reply"),
    }
}

async fn run_status(serving: &Serving, run: &str) -> Value {
    use crate::store_reads::{StoreReadReply, StoreReadRequest};
    let request = StoreReadRequest::RunStatusReply(RunId(run.into()));
    match read(serving, request).await {
        StoreReadReply::RunStatusReply(Ok(reply)) => serde_json::to_value(reply).unwrap(),
        _ => panic!("no status of {run}"),
    }
}

/// What a pending answer says that the send waits for.
fn said(outcome: SendOutcome) -> Value {
    match outcome {
        SendOutcome::Pending { send_awaits, .. } => serde_json::to_value(send_awaits).unwrap(),
        other => panic!("the send should be pending: {other:?}"),
    }
}

/// The session's records as its log holds them now, also while a run is going.
async fn stored(fixture: &Fixture) -> Vec<Record> {
    let addr = SessionAddr(ADDR.into());
    let view = Session::view(fixture.backend, addr, &triple(), &deployment())
        .await
        .unwrap();
    let records = view.open_log_records().await.unwrap();
    records.into_iter().map(|(_, record)| record).collect()
}

/// Every stored wait: when the vault first refused, whether the send waits, and when it was said.
fn waits(records: &[Record]) -> Vec<(u64, bool, u64)> {
    let of = |record: &Record| match record {
        Record::SendWaiting(wait) => {
            assert_eq!(wait.reason, SendWaitReason::CredentialVaultUnavailable);
            Some((wait.first_refused_ms, wait.waiting, wait.at_ms))
        }
        _ => None,
    };
    records.iter().filter_map(of).collect()
}

/// When each send ended because the vault didn't come back, with the send.
fn ends(records: &[Record]) -> Vec<(String, u64)> {
    let of = |record: &Record| match record {
        Record::Retraction(retraction) => {
            let ended = retraction.ended.as_ref()?;
            assert_eq!(
                ended.reason,
                json!({"kind": "credential_vault_unavailable"})
            );
            Some((retraction.submission_id.clone(), ended.at_ms))
        }
        _ => None,
    };
    records.iter().filter_map(of).collect()
}

async fn until_ended(fixture: &Fixture, count: usize) {
    broca_test_support::wait_until("the send ends", || async {
        let ended = ends(&stored(fixture).await);
        (ended.len() == count)
            .then_some(())
            .ok_or_else(|| format!("{ended:?}"))
    })
    .await;
}

/// Waits until `count` runs were asked for, without waiting for their answers.
pub(super) async fn until_out(serving: &Serving, count: usize) {
    broca_test_support::wait_until("the run is asked for", || async {
        let asked = serving.asked();
        (asked.len() == count)
            .then_some(())
            .ok_or_else(|| format!("{asked:?}"))
    })
    .await;
}

/// The whole wait of a vault that stays away: the tries, the last one ten seconds before the end,
/// and the end at five minutes without another one. The send behind it starts at that moment, and
/// the first send's sender hears what it waits for and why it ended undelivered.
#[tokio::test]
async fn a_vault_that_stays_away_is_asked_until_shortly_before_the_deadline() {
    let mut refusals = vec![reloads(); 10];
    refusals.push(None);
    let (fixture, serving) = Fixture::new_session("vault-table", refusals, &["second done"]).await;
    let told_awaits = awaits(START);
    assert_eq!(said(serving.message("m1", "first").await), told_awaits);
    is_pending(&serving.message("m2", "second").await, "m2");
    let tries = [0, 2, 6, 14, 30, 62, 122, 182, 242, 290].map(|at| START + at * SECOND);
    for (count, at) in tries.iter().enumerate() {
        fixture.time(at - 1);
        serving.stays_asked(count.max(1)).await;
        fixture.time(*at);
        serving.until_asked(count + 1).await;
        let status = send_status(&serving, "m1").await;
        assert_eq!(status["state"], "pending");
        assert_eq!(status["send_awaits"], told_awaits, "{status}");
        // The same send again hears the same.
        assert_eq!(said(serving.message("m1", "first").await), told_awaits);
        assert_eq!(said(serving.message("m2", "second").await), Value::Null);
    }
    fixture.time(DEADLINE - 1);
    serving.stays_asked(tries.len()).await;
    assert_eq!(send_status(&serving, "m1").await["state"], "pending");
    fixture.time(DEADLINE);
    serving.until_asked(tries.len() + 1).await;
    let expected: Vec<_> = tries
        .iter()
        .map(|at| ("m1".to_owned(), *at))
        .chain([("m2".to_owned(), DEADLINE)])
        .collect();
    assert_eq!(serving.asked(), expected);

    let status = send_status(&serving, "m1").await;
    let run = run_status(&serving, "m1").await;
    assert_eq!(run["state"], "error");
    assert_eq!(status, not_delivered("m1"));
    assert_eq!(
        run["error"],
        json!({
            "class": "credential_vault_unavailable",
            "message": "no credential from the credential vault within 300 seconds, so \
                        the run never started",
            "provider_code": "credential_vault_unavailable",
            "cause": "module_reloading",
            "nothing_ran": true,
        })
    );
    assert_eq!(run["awaits"]["party"], "caller");
    assert_eq!(run["awaits"]["since_ms"], DEADLINE);
    let session = serving.close().await;
    let (started, ended) = started_and_ended(&session).await;
    assert_eq!(started, ["m2"]);
    assert_eq!(ended.len(), 1);
    assert_eq!(ended[0].submission_id, "sub-m1");
    assert!(ended[0].ended.is_some());
    let records = stored(&fixture).await;
    assert_eq!(waits(&records), [(START, true, START)], "stored once");
}

/// A newer Model Runner left a refusal in the log. When the previous version reopens
/// that log, a repeat must return the refusal without asking for an account again.
#[tokio::test]
async fn a_repeat_after_reopening_keeps_a_refused_start() {
    use broca_records::record::SendEndReason;
    use broca_session_store::record::{QueueEnd, Retraction};

    for (reason, kind, code) in [
        (
            SendEndReason::StartRefused,
            "start_refused",
            "model_unknown",
        ),
        (
            SendEndReason::SpendLimitReached,
            "spend_limit_reached",
            "spend_limit_reached",
        ),
    ] {
        let (fixture, serving) = Fixture::new_session(kind, vec![reloads()], &[]).await;
        is_pending(&serving.message("m1", "first").await, "m1");
        serving.until_asked(1).await;
        let mut session = serving.close().await;
        let error = json!({"provider_code":code, "class":"permanent", "message":"not sent"});
        let end = Record::Retraction(Retraction {
            submission_id: "sub-m1".into(),
            failure: Some(json!({"run_id":"m1", "error":error})),
            ended: Some(QueueEnd {
                reason: json!({"kind":kind}),
                at_ms: START,
            }),
        });
        session.append(&[end], true).await.unwrap();
        for sealed in [false, true] {
            if sealed {
                session.seal(None, START).await.unwrap();
            }
            session.close().await.unwrap();
            let serving = fixture.serve(vec![], &["unexpected"], None, true).await;
            let expected = json!({"state":"not_delivered", "reason":kind, "run_id":"m1", "submission_id":"sub-m1"});
            assert_eq!(send_status(&serving, "m1").await, expected);
            let before = stored(&fixture).await;
            assert_eq!(
                serving.message("m1", "first").await,
                SendOutcome::SendEnded {
                    submission_id: broca_protocol::SubmissionId("sub-m1".into()),
                    reason: reason.clone()
                }
            );
            assert_eq!(
                serving.message("m1", "changed").await,
                SendOutcome::SendIdReuse { differing: "input" }
            );
            let mut projected = error.clone();
            projected["nothing_ran"] = json!(true);
            assert_eq!(run_status(&serving, "m1").await["error"], projected);
            assert_eq!(send_status(&serving, "m1").await, expected);
            assert!(serving.asked().is_empty());
            assert_eq!(stored(&fixture).await, before);
            session = serving.close().await;
        }
        session.close().await.unwrap();
    }
}

/// A vault that is back after half a minute starts the run, once. Nothing says a wait any more.
#[tokio::test]
async fn a_vault_that_comes_back_starts_the_run_once() {
    let (fixture, serving) =
        Fixture::new_session("vault-back", vec![reloads(); 4], &["hello"]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    for (asked, at) in [(1, 0), (2, 2), (3, 6), (4, 14), (5, 30)] {
        fixture.time(START + at * SECOND);
        serving.until_asked(asked).await;
    }
    let status = send_status(&serving, "m1").await;
    assert_eq!(status["state"], "finished");
    assert!(status.get("send_awaits").is_none(), "{status}");
    fixture.time(DEADLINE + MINUTE);
    serving.stays_asked(5).await;
    let session = serving.close().await;
    assert_eq!(texts(&session).await, ["first", "hello"]);
    let (started, ended) = started_and_ended(&session).await;
    assert_eq!((started, ended.len()), (vec!["m1".to_owned()], 0));
}

/// A send of `run` under `send_id` `key-{run}`: plain (`delivery: queue`, no order) when `order`
/// is `None`, or ordered under `order`. The same call sends the first send and its repeats.
async fn send_kind(serving: &Serving, run: &str, text: &str, order: Option<&Value>) -> SendOutcome {
    match order {
        Some(order) => serving.order(run, text, order.clone()).await,
        None => {
            send_with(
                &serving.commands,
                run,
                request(text),
                crate::session_cmd::SendKey::SendId(format!("key-{run}")),
            )
            .await
        }
    }
}

/// A plain send on an idle session starts its run directly. Queue `m1` (plain or ordered) behind
/// `m0`, which waits on another helper's refusal, so `m1` is durably queued before it is refused.
/// Returns once `m1` is queued and still unasked.
async fn queued_behind_m0(
    label: &str,
    order: Option<&Value>,
    m1_refusals: Vec<Option<RunError>>,
) -> (Fixture, Serving, u64) {
    let (fixture, serving) =
        Fixture::new_session(&format!("vault-repeat-{label}"), vec![away()], &["done"]).await;
    is_pending(&serving.message("m0", "earlier").await, "m0");
    serving.until_asked(1).await;
    assert_eq!(
        waits(&stored(&fixture).await),
        [],
        "m0 is not waiting for the vault"
    );

    is_pending(&send_kind(&serving, "m1", "first", order).await, "m1");
    assert_eq!(
        serving.asked().len(),
        1,
        "m1 queued behind m0, not asked yet"
    );

    serving.executor.refuse(m1_refusals);
    let first_refused = START + SECOND;
    fixture.time(first_refused);
    assert_eq!(serving.retract("m0").await, RetractOutcome::Retracted);
    serving.until_asked(2).await;
    assert_eq!(serving.asked_runs(), ["m0", "m1"]);
    (fixture, serving, first_refused)
}

/// A sender repeating its send (same `send_id`, same words, plain or with a delivery order) while
/// it waits for the vault hears `pending` with the same `submission_id` and the same `send_awaits`
/// (`session.send_status` and `run.status` agree), writes nothing twice, asks for no run and keeps
/// the first refusal's times. When the vault stays away the send still ends once, at the first
/// refusal's deadline, as `not_delivered`.
#[tokio::test]
async fn a_repeat_while_waiting_for_the_vault_hears_the_same_wait_and_writes_nothing() {
    for order in [None, Some(json!({"modes": ["idle_start"]}))] {
        let label = if order.is_some() { "ordered" } else { "plain" };
        let (fixture, serving, first_refused) =
            queued_behind_m0(label, order.as_ref(), vec![reloads(); 20]).await;
        let end = first_refused + 5 * MINUTE;
        // Inside the first backoff interval, so no scheduled try is due during the repeats.
        fixture.time(first_refused + SECOND / 2);

        let before_records = stored(&fixture).await;
        assert_eq!(
            waits(&before_records),
            [(first_refused, true, first_refused)]
        );
        let before_asked = serving.asked();
        assert_eq!(before_asked.len(), 2, "{label}");
        let before_status = send_status(&serving, "m1").await;
        assert_eq!(
            before_status["state"], "pending",
            "{label}: {before_status}"
        );
        assert_eq!(
            before_status["send_awaits"],
            awaits(first_refused),
            "{label}"
        );
        assert_eq!(
            before_status["submission_id"], "sub-m1",
            "{label}: status names the same submission"
        );

        for _ in 0..3 {
            let repeat = send_kind(&serving, "m1", "first", order.as_ref()).await;
            let (submission_id, send_awaits) = match repeat {
                SendOutcome::Pending {
                    submission_id,
                    send_awaits,
                } => (submission_id, send_awaits),
                other => panic!("expected pending on repeat, got {other:?}"),
            };
            assert_eq!(submission_id.0, "sub-m1", "{label}: same submission");
            assert_eq!(
                serde_json::to_value(&send_awaits).unwrap(),
                awaits(first_refused),
                "{label}: send_awaits names the vault with the same times"
            );
            assert_eq!(
                send_status(&serving, "m1").await,
                before_status,
                "{label}: status read agrees"
            );
            assert_eq!(
                run_status(&serving, "m1").await["state"],
                "pending",
                "{label}: same run id is pending"
            );
        }
        assert_eq!(
            stored(&fixture).await,
            before_records,
            "{label}: a repeat writes no records"
        );
        assert_eq!(
            serving.asked(),
            before_asked,
            "{label}: no run asked by a repeat"
        );

        fixture.time(end);
        until_ended(&fixture, 1).await;
        assert_eq!(
            send_status(&serving, "m1").await,
            not_delivered("m1"),
            "{label}"
        );
        let session = serving.close().await;
        let (started, _) = started_and_ended(&session).await;
        assert!(started.is_empty(), "{label}: m1 never started a run");
        let records = stored(&fixture).await;
        assert_eq!(
            ends(&records),
            [("sub-m1".to_owned(), end)],
            "{label}: one end, on time"
        );
        assert_eq!(
            waits(&records),
            [(first_refused, true, first_refused)],
            "{label}: stored once"
        );
    }
}

/// Once another helper's refusal took over (`SendWaiting` with `waiting: false`), a send is still
/// queued and `pending`, without `send_awaits`. Repeating it (plain or ordered) hears that same
/// answer, writes nothing, asks for no run and leaves the stored first refusal time alone. Past
/// the vault's five minutes the vault's deadline still doesn't end it: it keeps waiting by the
/// other helper's backoff and runs once as itself when the helper answers.
#[tokio::test]
async fn a_repeat_after_another_refusal_took_over_hears_no_vault_wait_and_writes_nothing() {
    for order in [None, Some(json!({"modes": ["idle_start"]}))] {
        let label = if order.is_some() { "ordered" } else { "plain" };
        let mut m1_refusals = vec![reloads()];
        m1_refusals.extend(vec![away(); 9]);
        m1_refusals.push(None);
        let (fixture, serving, first_refused) =
            queued_behind_m0(label, order.as_ref(), m1_refusals).await;
        let end = first_refused + 5 * MINUTE;

        fixture.time(first_refused + 2 * SECOND);
        serving.until_asked(3).await;
        let left_waits = [
            (first_refused, true, first_refused),
            (first_refused, false, first_refused + 2 * SECOND),
        ];
        fixture.time(first_refused + 3 * SECOND);

        let before_records = stored(&fixture).await;
        assert_eq!(waits(&before_records), left_waits, "{label}");
        let before_asked = serving.asked();
        assert_eq!(before_asked.len(), 3, "{label}");
        let before_status = send_status(&serving, "m1").await;
        assert_eq!(
            before_status["state"], "pending",
            "{label}: {before_status}"
        );
        assert!(
            before_status.get("send_awaits").is_none(),
            "{label}: {before_status}"
        );

        for _ in 0..3 {
            let repeat = send_kind(&serving, "m1", "first", order.as_ref()).await;
            is_pending(&repeat, "m1");
            assert_eq!(said(repeat), Value::Null, "{label}: no vault send_awaits");
            assert_eq!(send_status(&serving, "m1").await, before_status, "{label}");
            assert_eq!(
                run_status(&serving, "m1").await["state"],
                "pending",
                "{label}"
            );
        }
        assert_eq!(
            stored(&fixture).await,
            before_records,
            "{label}: a repeat writes no records"
        );
        assert_eq!(
            serving.asked(),
            before_asked,
            "{label}: no run asked by a repeat"
        );

        let mut total_asked = before_asked.len();
        for at in [6, 14, 30, 62, 122, 182, 242, 302] {
            fixture.time(first_refused + at * SECOND);
            total_asked += 1;
            serving.until_asked(total_asked).await;
        }
        assert!(
            first_refused + 302 * SECOND > end,
            "past the vault's five minutes"
        );
        assert_eq!(
            send_status(&serving, "m1").await["state"],
            "pending",
            "{label}: the vault's old deadline does not end it"
        );
        fixture.time(first_refused + 362 * SECOND);
        serving.until_asked(total_asked + 1).await;
        let session = serving.close().await;
        assert_eq!(texts(&session).await, ["first", "done"], "{label}");
        let (started, retractions) = started_and_ended(&session).await;
        assert_eq!(started, ["m1".to_owned()], "{label}: m1 ran once as itself");
        assert!(
            retractions.iter().all(|r| r.submission_id == "sub-m0"),
            "{label}: m1 was never retracted or ended: {retractions:?}"
        );
        assert_eq!(
            waits(&stored(&fixture).await),
            left_waits,
            "{label}: stored wait records never changed"
        );
    }
}

/// A helper refusal that is not a proven vault reload starts no five-minute vault wait: nothing is
/// stored, the sender is told nothing of the vault, and the session names no vault-wait format.
#[tokio::test]
async fn a_send_that_does_not_wait_for_the_vault_stores_and_names_no_wait() {
    let (fixture, serving) =
        Fixture::new_session("vault-not-reloading", vec![away(); 2], &["one"]).await;
    assert_eq!(said(serving.message("m1", "first").await), Value::Null);
    assert_eq!(said(serving.message("m1", "first").await), Value::Null);
    let status = send_status(&serving, "m1").await;
    assert!(status.get("send_awaits").is_none(), "{status}");
    fixture.time(START + 2 * SECOND);
    serving.until_asked(2).await;
    let session = serving.close().await;
    assert_eq!(waits(&stored(&fixture).await), []);
    let features = &session.head().features;
    let floor = broca_records::floor::SEND_WAITING_FEATURE;
    assert!(!features.iter().any(|name| name == floor), "{features:?}");
}

/// Any other refusal ends the wait for the vault at that moment. The send goes on by that
/// refusal's own rule, here past the vault's five minutes, and its sender is told nothing.
#[tokio::test]
async fn another_helpers_refusal_ends_the_wait_for_the_vault() {
    let saved_reset = Some(refused(
        "no_route",
        json!({
            "reason": "concurrency_full", "waiting_for": "saved_reset",
            "reset_at_ms": START + 12 * SECOND,
        }),
    ));
    for (label, other) in [("helper", away()), ("saved-reset", saved_reset)] {
        let mut refusals = vec![reloads(), other];
        refusals.extend(vec![away(); 8]);
        let (fixture, serving) =
            Fixture::new_session(&format!("vault-then-{label}"), refusals, &["hello"]).await;
        assert_eq!(said(serving.message("m1", "first").await), awaits(START));
        let mut now = START + 2 * SECOND;
        for asked in 2..=10 {
            fixture.time(now);
            serving.until_asked(asked).await;
            let status = send_status(&serving, "m1").await;
            assert_eq!(status["state"], "pending", "{label} at {now}");
            assert!(status.get("send_awaits").is_none(), "{label}: {status}");
            now += MINUTE;
        }
        assert!(now > DEADLINE + MINUTE);
        assert_eq!(
            waits(&stored(&fixture).await),
            [(START, true, START), (START, false, START + 2 * SECOND)],
            "{label}: stored at each change, not at each try"
        );
        fixture.time(now);
        serving.until_asked(11).await;
        let session = serving.close().await;
        assert_eq!(texts(&session).await, ["first", "hello"], "{label}");
        assert_eq!(started_and_ended(&session).await.1, [], "{label}");
    }
}

/// A refusal that no waiting can lift ends the send at once with its own code.
#[tokio::test]
async fn a_lasting_refusal_after_the_vaults_ends_the_send_with_its_own_code() {
    let lasting = Some(RunError::Config("no such model".into()));
    let (fixture, serving) =
        Fixture::new_session("vault-then-lasting", vec![reloads(), lasting], &[]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    fixture.time(START + 2 * SECOND);
    serving.until_asked(2).await;
    assert_eq!(send_status(&serving, "m1").await["state"], "finished");
    let run = run_status(&serving, "m1").await;
    assert_eq!(run["error"]["class"], "permanent");
    let session = serving.close().await;
    let (started, ended) = started_and_ended(&session).await;
    assert_eq!((started.len(), ended.len()), (0, 1));
    assert!(ended[0].ended.is_none());
}

/// When the vault refuses again after something else did, the first refusal still counts: the same
/// two times are announced, and past them the send ends at once.
#[tokio::test]
async fn a_later_refusal_by_the_vault_keeps_the_first_ones_times() {
    let refusals = vec![reloads(), away(), reloads(), away()];
    let (fixture, serving) = Fixture::new_session("vault-again", refusals, &[]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    for (asked, at, told) in [(2, 2, false), (3, 6, true), (4, 14, false)] {
        fixture.time(START + at * SECOND);
        serving.until_asked(asked).await;
        let status = send_status(&serving, "m1").await;
        let expected = if told { awaits(START) } else { Value::Null };
        assert_eq!(status["send_awaits"], expected, "at {at}");
    }
    serving.executor.refuse(vec![away(), reloads(), reloads()]);
    // Two tries of its wait for the other helper, the second one after the five minutes.
    fixture.time(DEADLINE - SECOND);
    serving.until_asked(5).await;
    assert_eq!(send_status(&serving, "m1").await["state"], "pending");
    fixture.time(DEADLINE + MINUTE);
    serving.until_asked(6).await;
    assert_eq!(send_status(&serving, "m1").await, not_delivered("m1"));
    fixture.time(DEADLINE + 10 * MINUTE);
    serving.stays_asked(6).await;
    drop(serving.close().await);
    let records = stored(&fixture).await;
    assert_eq!(
        waits(&records),
        [
            (START, true, START),
            (START, false, START + 2 * SECOND),
            (START, true, START + 6 * SECOND),
            (START, false, START + 14 * SECOND),
        ]
    );
    assert_eq!(ends(&records), [("sub-m1".to_owned(), DEADLINE + MINUTE)]);
}

/// A restart just before the end asks at once, and the end stays where it was. One after it ends
/// the send without a try.
#[tokio::test]
async fn a_restart_keeps_the_deadline() {
    let (fixture, serving) = Fixture::new_session("vault-restart", vec![reloads()], &[]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    drop(serving.close().await);
    fixture.time(DEADLINE - SECOND);
    let serving = fixture.serve(vec![reloads(); 5], &[], None, true).await;
    serving.until_asked(1).await;
    let status = send_status(&serving, "m1").await;
    assert_eq!(status["send_awaits"], awaits(START));
    fixture.time(DEADLINE - 1);
    serving.stays_asked(1).await;
    assert_eq!(send_status(&serving, "m1").await["state"], "pending");
    drop(serving.close().await);
    assert_eq!(waits(&stored(&fixture).await), [(START, true, START)]);

    fixture.time(DEADLINE + SECOND);
    let serving = fixture.serve(vec![None], &["one"], None, true).await;
    serving.stays_asked(0).await;
    let status = send_status(&serving, "m1").await;
    assert_eq!(status, not_delivered("m1"));
    let session = serving.close().await;
    let (started, ended) = started_and_ended(&session).await;
    assert_eq!((started.len(), ended.len()), (0, 1));
    assert!(session.operations().queue.is_empty());
}

/// After a restart, a send that stopped waiting for the vault before it is asked for like any
/// other, also when the vault's five minutes are long over.
#[tokio::test]
async fn a_restart_asks_for_a_send_that_no_longer_waits_for_the_vault() {
    let refusals = vec![reloads(), away()];
    let (fixture, serving) = Fixture::new_session("vault-restart-other", refusals, &[]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    fixture.time(START + 2 * SECOND);
    serving.until_asked(2).await;
    drop(serving.close().await);
    fixture.time(DEADLINE + MINUTE);
    let serving = fixture.serve(vec![away()], &["one"], None, true).await;
    serving.until_asked(1).await;
    assert_eq!(send_status(&serving, "m1").await["state"], "pending");
    fixture.time(DEADLINE + MINUTE + 2 * SECOND);
    serving.until_asked(2).await;
    let session = serving.close().await;
    assert_eq!(texts(&session).await, ["first", "one"]);
    assert_eq!(started_and_ended(&session).await.1, []);
}

/// Whichever record a crash leaves the log at, the words end up in the chat once or their send ends
/// once, never both. Which of the two depends only on the last stored wait and the clock.
#[tokio::test]
async fn a_restart_at_every_record_starts_the_send_once_or_ends_it_once() {
    let mut whole = Vec::new();
    for (label, refusals, tries) in [
        ("starts", vec![reloads(), away(), reloads()], 4),
        ("ends", vec![reloads(); 20], 1),
    ] {
        let label = format!("vault-cuts-{label}");
        let (fixture, serving) = Fixture::new_session(&label, refusals, &["one"]).await;
        is_pending(&serving.message("m1", "first").await, "m1");
        for asked in 2..=tries {
            fixture.time(START + ((2 << (asked - 1)) - 2) * SECOND);
            serving.until_asked(asked).await;
        }
        if tries == 1 {
            fixture.time(DEADLINE);
            until_ended(&fixture, 1).await;
        }
        drop(serving.close().await);
        let records = stored(&fixture).await;
        let records: Vec<_> = records
            .into_iter()
            .filter(|record| !matches!(record, Record::WriterOpened(_)))
            .collect();
        whole.push((fixture.parts.clone(), records));
    }
    let mut seen = [0; 3];
    for (parts, records) in &whole {
        let queued = |record: &Record| matches!(record, Record::QueuedSend(_));
        let from = records.iter().position(queued).unwrap();
        // The records of a run's start are one write, so a crash leaves all of them or none.
        let whole_write = |cut: &usize| {
            *cut == records.len()
                || matches!(
                    records[cut - 1],
                    Record::QueuedSend(_) | Record::SendWaiting(_)
                )
        };
        for cut in (from + 1..=records.len()).filter(whole_write) {
            for (at, over) in [(DEADLINE - MINUTE, false), (DEADLINE + MINUTE, true)] {
                let kept = &records[..cut];
                let mut fixture = Fixture::new(&format!("vault-cut-{cut}-{over}"));
                fixture.parts = parts.clone();
                let addr = SessionAddr(ADDR.into());
                let mut session =
                    Session::create(fixture.backend, addr, triple(), &deployment(), false)
                        .await
                        .unwrap();
                session.append(kept, true).await.unwrap();
                session.close().await.unwrap();
                fixture.time(at);
                let serving = fixture.serve(vec![], &["one"], None, true).await;
                // Opening the session settles the send before the first command is served.
                super::tests::idle(&serving.commands).await;
                let asked = serving.asked().len();
                let session = serving.close().await;
                let (started, ended) = started_and_ended(&session).await;
                let what = format!("cut {cut} at {at}: {:?}", kept.last().unwrap());
                let in_vain = matches!(waits(kept).last(), Some((_, true, _))) && over
                    || !ends(kept).is_empty();
                let begun = kept.iter().any(|r| matches!(r, Record::RunStart(_)));
                if in_vain && !begun {
                    assert_eq!((started.len(), ended.len(), asked), (0, 1, 0), "{what}");
                    seen[0] += 1;
                } else {
                    assert_eq!((started.len(), ended.len()), (1, 0), "{what}");
                    assert_eq!(texts(&session).await[0], "first", "{what}");
                    seen[usize::from(begun) + 1] += 1;
                }
                assert!(session.operations().queue.is_empty(), "{what}");
            }
        }
    }
    assert!(seen.iter().all(|count| *count >= 2), "{seen:?}");
}

/// While an interrupt's turn runs, the send behind it still ends when its sender was told, and that
/// turn goes on as if nothing had happened.
#[tokio::test]
async fn the_send_ends_on_time_while_an_interrupts_run_is_going() {
    let fixture = Fixture::new("vault-interrupt");
    let gate = Arc::new(Notify::new());
    let refusals = vec![reloads(), None, None];
    let serving = fixture
        .serve(refusals, &["now done", "two"], Some(gate.clone()), false)
        .await;
    is_pending(&serving.message("m1", "first").await, "m1");
    let interrupt = send_as(
        &serving.commands,
        "r2",
        request("now"),
        crate::session_cmd::SendKey::Minted,
        broca_protocol::Delivery::Interrupt,
    )
    .await;
    is_pending(&interrupt, "r2");
    until_out(&serving, 2).await;
    is_pending(&serving.message("m3", "third").await, "m3");
    fixture.time(DEADLINE - 1);
    let status = send_status(&serving, "m1").await;
    assert_eq!(status["send_awaits"], awaits(START), "it still waits");
    assert_eq!(ends(&stored(&fixture).await), []);
    fixture.time(DEADLINE);
    until_ended(&fixture, 1).await;
    assert_eq!(send_status(&serving, "m1").await, not_delivered("m1"));
    assert_eq!(run_status(&serving, "r2").await["state"], "active");
    fixture.time(DEADLINE + MINUTE);
    gate.notify_one();
    until_out(&serving, 3).await;
    gate.notify_one();
    let session = serving.close().await;
    assert_eq!(
        texts(&session).await,
        ["now", "now done", "third", "two"],
        "the words of the ended send never ran"
    );
    assert_eq!(
        ends(&stored(&fixture).await),
        [("sub-m1".to_owned(), DEADLINE)]
    );
}

/// A try that is still out at the deadline starts nothing, even when it brings the sign-in: the send
/// ends on time without waiting for the try to finish.
#[tokio::test]
async fn a_try_that_answers_after_the_deadline_starts_nothing() {
    for (label, back) in [("at-once", DEADLINE), ("later", DEADLINE + SECOND)] {
        let label = format!("vault-late-{label}");
        let (fixture, serving) =
            Fixture::new_session(&label, vec![reloads(), None, None], &["one", "two"]).await;
        is_pending(&serving.message("m1", "first").await, "m1");
        let hold = Arc::new(Notify::new());
        *serving.executor.hold.lock().unwrap() = Some(hold.clone());
        fixture.time(START + 2 * SECOND);
        until_out(&serving, 2).await;
        fixture.time(DEADLINE);
        until_ended(&fixture, 1).await;
        fixture.time(back);
        serving.executor.hold.lock().unwrap().take();
        hold.notify_one();
        super::tests::idle(&serving.commands).await;
        // Nothing is left that a new send would wait behind.
        let next = serving.message("m2", "second").await;
        assert!(matches!(next, SendOutcome::Active { .. }), "{next:?}");
        serving.until_asked(3).await;
        let session = serving.close().await;
        let (started, ended) = started_and_ended(&session).await;
        assert_eq!(started, ["m2"], "{label}");
        assert_eq!(ended.len(), 1, "{label}");
        assert_eq!(ended[0].submission_id, "sub-m1");
        let at = ended[0].ended.as_ref().map_or(0, |ended| ended.at_ms);
        assert_eq!(at, DEADLINE, "{label}");
        assert_eq!(texts(&session).await[0], "second", "{label}");
    }
}

/// A try that brings the sign-in at the last moment starts the run, and the deadline no longer
/// touches it.
#[tokio::test]
async fn a_run_that_started_in_time_outlives_the_deadline() {
    let fixture = Fixture::new("vault-in-time");
    let gate = Arc::new(Notify::new());
    let serving = fixture
        .serve(vec![reloads()], &["one"], Some(gate.clone()), false)
        .await;
    is_pending(&serving.message("m1", "first").await, "m1");
    let hold = Arc::new(Notify::new());
    *serving.executor.hold.lock().unwrap() = Some(hold.clone());
    fixture.time(START + 2 * SECOND);
    until_out(&serving, 2).await;
    fixture.time(DEADLINE - 1);
    hold.notify_one();
    broca_test_support::wait_until("the run starts", || async {
        let records = stored(&fixture).await;
        let started = |record: &Record| matches!(record, Record::RunStart(_));
        let started = records.iter().any(started);
        started
            .then_some(())
            .ok_or_else(|| format!("{} records", records.len()))
    })
    .await;
    fixture.time(DEADLINE + MINUTE);
    assert_eq!(send_status(&serving, "m1").await["state"], "active");
    gate.notify_one();
    let session = serving.close().await;
    assert_eq!(texts(&session).await, ["first", "one"]);
    assert_eq!(started_and_ended(&session).await.1, []);
}

/// The clock is read just before the start is written. A start that was let through then has
/// happened, also when its sync comes back after the deadline.
#[tokio::test]
async fn a_start_whose_sync_comes_back_late_has_happened() {
    use broca_session_loop::writer::Writer as _;
    use broca_session_store::backend::{before_next_log_sync_for_test, LocalBackend};
    let fixture = Fixture::new("vault-late-sync");
    let store = fixture.root.join("store");
    let backend: &'static LocalBackend = Box::leak(Box::new(LocalBackend::new(&store)));
    let addr = || SessionAddr(ADDR.into());
    let mut session = Session::create(backend, addr(), triple(), &deployment(), false)
        .await
        .unwrap();
    let shape = broca_session_store::synthetic::Shape::production(1);
    let mut runs = broca_session_store::synthetic::Runs::new(&shape, 0);
    let mut start = runs.start("m1").concat();
    for record in &mut start {
        if let Record::RunStart(start) = record {
            start.submission_id = Some("sub-m1".into());
        }
    }
    let (parts, clock) = (fixture.parts.clone(), fixture.clock.clone());
    let now = move || clock.now_ms();
    let media = broca_session_loop::PendingMedia::default();
    let mut index = crate::store_media::SessionIndex::new(&session, Some(backend));
    index.open(&mut session, &parts).await;
    let queued = Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        named_speaker: None,
        kept_notice: None,
        media: Vec::new(),
        submission_id: "sub-m1".into(),
        send_id: None,
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        message_marks: None,
    });
    session.append(&[queued], true).await.unwrap();

    let mut appends = crate::store_media::RunAppends {
        session: &mut session,
        tool_media: &media,
        index: &mut index,
        parts: &parts,
        restart_continued: None,
        ended_spend_pause: None,
        terminal: None,
        start_by: Some(crate::store_media::StartBy {
            bind: &BindIdentity::new("fixture-project", "fixture-harness", "fixture-session"),
            queued_start: None,
            selected: None,
            submission: "sub-m1",
            latest_ms: DEADLINE,
            now_ms: &now,
            account_allows: None,
        }),
    };
    fixture.time(DEADLINE + 1);
    let refused = appends.append(&start, true).await.unwrap_err();
    assert!(matches!(refused, SessionError::StartedTooLate));
    let refused = appends.append_input_media(&start, Vec::new(), true).await;
    assert!(matches!(refused, Err(SessionError::StartedTooLate)));
    fixture.time(DEADLINE);
    let clock_file = fixture.root.join("test-clock");
    let clock = fixture.clock.clone();
    before_next_log_sync_for_test(store, move || {
        std::fs::write(clock_file, json!({"now_ms": DEADLINE + MINUTE}).to_string())?;
        clock.refresh()?;
        Ok(())
    });
    appends.append(&start, true).await.unwrap();
    assert_eq!(fixture.clock.now_ms(), DEADLINE + MINUTE);
    drop(session);
    let reopened = Session::load(backend, addr(), &triple(), &deployment())
        .await
        .unwrap();
    assert!(reopened.operations().run.is_some());
    assert!(reopened.operations().queue.is_empty());
}

/// When the wait can't be stored nobody hears of it, and the send ends with the refusal.
#[tokio::test]
async fn a_wait_that_cannot_be_stored_ends_the_send() {
    let (fixture, serving) = Fixture::new_session("vault-no-store", vec![reloads()], &[]).await;
    let hold = Arc::new(Notify::new());
    *serving.executor.hold.lock().unwrap() = Some(hold.clone());
    let (answer, ()) = tokio::join!(serving.message("m1", "first"), async {
        until_out(&serving, 1).await;
        // A format that can't be named holds back every record that needs it.
        fixture.backend.refuse_features(true);
        hold.notify_one();
    });
    assert_eq!(said(answer), Value::Null);
    let status = send_status(&serving, "m1").await;
    assert_eq!(status["state"], "finished", "{status}");
    let run = run_status(&serving, "m1").await;
    assert_eq!(run["error"]["provider_code"], "transient");
    fixture.time(DEADLINE + MINUTE);
    serving.stays_asked(1).await;
    drop(serving.close().await);
    let records = stored(&fixture).await;
    assert_eq!((waits(&records), ends(&records)), (vec![], vec![]));
}

/// What else ends a queued send comes first, and the deadline ends nothing after it.
#[tokio::test]
async fn taking_back_or_replacing_the_send_goes_before_its_deadline() {
    let keyed = json!({"modes": ["idle_start"], "dedupe_key": "status"});
    let (fixture, serving) =
        Fixture::new_session("vault-replaced", vec![reloads(); 2], &["three"]).await;
    is_pending(&serving.order("m1", "first", keyed.clone()).await, "m1");
    let replacing = serving.order("m2", "second", keyed).await;
    assert_eq!(said(replacing), awaits(START), "it waits by itself");
    let status = send_status(&serving, "m1").await;
    assert_eq!(status["state"], "superseded", "{status}");
    is_pending(&serving.message("m3", "third").await, "m3");
    assert_eq!(serving.retract("m2").await, RetractOutcome::Retracted);
    serving.until_asked(3).await;
    fixture.time(DEADLINE + MINUTE);
    serving.stays_asked(3).await;
    assert_eq!(serving.asked_runs(), ["m1", "m2", "m3"]);
    let session = serving.close().await;
    assert_eq!(texts(&session).await, ["third", "three"]);
    assert_eq!(ends(&stored(&fixture).await), []);
}

fn waiting(submission: &str) -> Record {
    Record::SendWaiting(SendWaiting {
        submission_id: submission.into(),
        reason: SendWaitReason::CredentialVaultUnavailable,
        first_refused_ms: START,
        waiting: true,
        at_ms: START,
    })
}

/// A send whose own expiry passed before the deadline ends as expired. A chat that went on in
/// another session answers for what still waits in the old one, so nothing ends there. An end that
/// can't be written is put off, so that the actor doesn't wake for it again at once.
#[tokio::test]
async fn an_expiry_and_a_move_go_first_and_a_failed_end_is_put_off() {
    let fixture = Fixture::new("vault-precedence");
    let (executor, mut actor) = fixture.actor(vec![reloads()], &[], None, false).await;
    let mut direct = Direct {
        executor,
        actor: &mut actor,
    };
    direct.message("m1", "first").await;
    // The same send again under another name, with an expiry that passed long ago.
    let records = direct.actor.session.open_log_records().await.unwrap();
    let mut expired: Vec<Record> = Vec::new();
    for (_, mut record) in records {
        match &mut record {
            Record::QueuedSend(send) => send.submission_id = "sub-m2".into(),
            Record::DeliveryOrdered(ordered) => {
                ordered.submission_id = "sub-m2".into();
                ordered.order["expires_at_ms"] = json!(1);
            }
            _ => continue,
        }
        expired.push(record);
    }
    expired.push(waiting("sub-m2"));
    direct.actor.session.append(&expired, true).await.unwrap();
    assert_eq!(direct.actor.vault_wait_deadline(), Some(DEADLINE));
    assert!(direct.actor.idle_holds().contains(&"queued_send_wait"));

    let operations = &mut direct.actor.session.operations;
    operations.released_at_ms = Some(1);
    assert_eq!(direct.actor.vault_wait_deadline(), None);
    direct.actor.session.operations.released_at_ms = None;

    fixture.time(DEADLINE);
    direct.actor.vault_deadline_passed().await;
    let stored = stored(&fixture).await;
    assert_eq!(ends(&stored), [("sub-m1".to_owned(), DEADLINE)]);
    let as_expired = stored.iter().any(|record| {
        matches!(record, Record::SendEnded(ended)
            if ended.submission_id == "sub-m2" && ended.reason == Some(json!({"kind": "expired"})))
    });
    assert!(as_expired, "{stored:?}");
    assert_eq!(direct.actor.vault_wait_deadline(), None);
    assert_eq!(direct.asked(), ["m1"]);

    let mut third = expired;
    third.retain_mut(|record| match record {
        Record::QueuedSend(send) => {
            send.submission_id = "sub-m3".into();
            true
        }
        _ => false,
    });
    third.push(waiting("sub-m3"));
    direct.actor.session.append(&third, true).await.unwrap();
    fixture.backend.refuse_features(true);
    direct.actor.vault_deadline_passed().await;
    assert_eq!(
        direct.actor.vault_wait_deadline(),
        Some(DEADLINE + 15 * SECOND)
    );
    // Nothing asks for the send's run now, as for one behind a paused turn. Its end alone keeps the
    // actor, because a retired one would tell the sender too late.
    assert!(direct.actor.queued_send_wait.is_none());
    assert!(direct.actor.idle_holds().contains(&"queued_send_wait"));
}
