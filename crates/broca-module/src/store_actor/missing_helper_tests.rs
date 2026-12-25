//! A queued send whose run is refused because one of Model Runner's helpers isn't there for a
//! moment: the send waits in the queue and its run is asked for again. Time is the injected test
//! clock's, and whether there is a network is the test's to say.

use std::sync::atomic::Ordering;

use broca_core::{RoutingUnavailable, RunError};
use broca_session_store::backend::SessionAddr;
use serde_json::{json, Value};

use super::saved_reset_wait_tests::{
    is_pending, refused, started_and_ended, Fixture, Serving, START,
};
use super::tests::{deployment, request, send, send_as, texts, triple, ADDR};
use super::*;

const MINUTE: u64 = 60_000;

fn vault_away() -> Option<RunError> {
    Some(RunError::CredentialsUnavailable)
}

/// The delay before each new try: two seconds, doubling to a minute.
fn delays() -> impl Iterator<Item = u64> {
    [2_000, 4_000, 8_000, 16_000, 32_000]
        .into_iter()
        .chain(std::iter::repeat(MINUTE))
}

impl Serving {
    /// Moves the clock from `now` from one try to the next until `until`, and says at which it
    /// stopped.
    async fn tried_until(
        &self,
        fixture: &Fixture,
        mut now: u64,
        delays: &mut impl Iterator<Item = u64>,
        until: u64,
    ) -> u64 {
        while now < until {
            let asked = self.asked().len();
            now += delays.next().unwrap();
            fixture.time(now);
            self.until_asked(asked + 1).await;
        }
        now
    }
}

/// Every helper that can be away, and the times its run is asked for again.
#[tokio::test]
async fn a_queued_send_waits_for_a_helper_and_runs_when_it_answers() {
    for (label, error) in [
        ("vault", RunError::CredentialsUnavailable),
        (
            "vault-reloads",
            RunError::VaultReloadRefused("reloading".into()),
        ),
        ("catalog", RunError::Transient("not loaded yet".into())),
        (
            "routing",
            RunError::RoutingUnavailable(RoutingUnavailable::unreachable()),
        ),
        (
            "routing-starts",
            refused("routing_not_ready", json!({"retry_after_ms": 1_500})),
        ),
        (
            "selection",
            refused("account_selection_unavailable", json!({})),
        ),
    ] {
        let run = format!("waits-{label}");
        let submission = format!("sub-{run}");
        // The actor runs in a task of its own, so its lines are told apart by the send.
        let logs = broca_test_support::LogCapture::observe(move |event| {
            event.fields.get("submission_id") == Some(&submission)
                && event.message().starts_with("a queued send")
        });
        let (fixture, serving) =
            Fixture::new_session(&format!("helper-{label}"), vec![Some(error); 7], &["hello"])
                .await;
        is_pending(&serving.message(&run, "first").await, &run);
        serving.until_asked(1).await;
        let mut now = START;
        let reload_awaits = if label == "vault-reloads" {
            json!({
                "party": "runner",
                "reason": "credential_vault_unavailable",
                "since_ms": START,
                "deadline_ms": START + 5 * MINUTE,
            })
        } else {
            Value::Null
        };
        for (tried, delay) in delays().take(7).enumerate() {
            // Only a proven reloading vault is named as what the send waits for.
            let status = serving.send_status(&run).await;
            assert_eq!(status["state"], "pending", "{label}");
            assert_eq!(status["send_awaits"], reload_awaits, "{label}: {status}");
            fixture.time(now + delay - 1);
            serving.stays_asked(tried + 1).await;
            now += delay;
            fixture.time(now);
            serving.until_asked(tried + 2).await;
        }
        let session = serving.close().await;
        assert_eq!(texts(&session).await, ["first", "hello"], "{label}");
        assert_eq!(started_and_ended(&session).await, (vec![run], vec![]));
        let lines: Vec<_> = logs
            .events()
            .iter()
            .map(|event| event.message().to_owned())
            .collect();
        assert_eq!(
            lines,
            [
                "a queued send waits: its run was refused only for the moment",
                "a queued send stopped waiting"
            ],
            "{label}: one line when the wait begins and one when it ends"
        );
    }
}

#[tokio::test]
async fn a_send_ends_with_the_refusal_after_ten_minutes_and_the_next_one_runs() {
    let mut refusals = vec![vault_away(); 15];
    refusals.push(None);
    let (fixture, serving) = Fixture::new_session("helper-bound", refusals, &["next done"]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    serving.until_asked(1).await;
    is_pending(&serving.message("m2", "next").await, "m2");
    let mut delays = delays();
    // 62 seconds of short delays, then nine minutes.
    let now = serving
        .tried_until(&fixture, START, &mut delays, START + 9 * MINUTE)
        .await;
    assert_eq!(now, START + 542_000);
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    fixture.time(now + MINUTE);
    let asked = serving.asked().len();
    serving.until_asked(asked + 2).await;
    let asked = serving.asked();
    assert_eq!(asked[asked.len() - 2].0, "m1");
    assert_eq!(asked[asked.len() - 1].0, "m2");
    let (started, ended) = started_and_ended(&serving.close().await).await;
    assert_eq!(started, ["m2"]);
    assert_eq!(ended.len(), 1);
    assert_eq!(ended[0].submission_id, "sub-m1");
    let failure = serde_json::to_value(ended[0].failure.as_ref().unwrap()).unwrap();
    assert_eq!(failure["error"]["provider_code"], "transient");
}

/// A vault that says it is reloading has five minutes from the first time it said so, whatever else
/// the send waited for before, and whether or not there is a network. Just before their end the send
/// still waits for the vault with those times, and at their end it ends undelivered without running.
#[tokio::test]
async fn a_reloading_vault_has_five_minutes() {
    let reloads = || Some(RunError::VaultReloadRefused("reloading".into()));
    for (label, before, network) in [
        ("alone", 0, true),
        ("offline", 0, false),
        ("after-another-helper", 3, true),
    ] {
        let mut refusals = vec![vault_away(); before];
        refusals.extend(vec![reloads(); 100]);
        let (fixture, serving) =
            Fixture::new_session(&format!("helper-reload-{label}"), refusals, &[]).await;
        serving.executor.network.store(network, Ordering::SeqCst);
        is_pending(&serving.message("m1", "first").await, "m1");
        serving.until_asked(1).await;
        let mut delays = delays();
        let mut now = START;
        for asked in 1..=before {
            now += delays.next().unwrap();
            fixture.time(now);
            serving.until_asked(asked + 1).await;
        }
        // The last `before` loop step landed on the first refusal by the reloading vault.
        let first_reload = now;
        assert_eq!(
            serving.send_status("m1").await["send_awaits"]["since_ms"],
            first_reload
        );
        let end = first_reload + 5 * MINUTE;

        // Past the ten-second-last-try mark, where another helper's backoff also lands.
        let asked_before_jump = serving.asked().len();
        fixture.time(end - 1);
        serving.until_asked(asked_before_jump + 1).await;
        serving.stays_asked(asked_before_jump + 1).await;
        let status = serving.send_status("m1").await;
        assert_eq!(status["state"], "pending", "{label}: {status}");
        assert_eq!(
            status["send_awaits"]["reason"],
            "credential_vault_unavailable"
        );
        assert_eq!(status["send_awaits"]["since_ms"], first_reload, "{label}");
        assert_eq!(status["send_awaits"]["deadline_ms"], end, "{label}");

        fixture.time(end);
        broca_test_support::wait_until("the send ends at the vault's deadline", || async {
            let view = Session::view(
                fixture.backend,
                SessionAddr(ADDR.into()),
                &triple(),
                &deployment(),
            )
            .await
            .unwrap();
            let records = view.open_log_records().await.unwrap();
            let ended = records.iter().find_map(|(_, record)| match record {
                Record::Retraction(retraction) => retraction.ended.as_ref(),
                _ => None,
            });
            match ended {
                Some(ended) if ended.at_ms == end => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        let asked_after_end = serving.asked().len();
        fixture.time(end + 60 * MINUTE);
        serving.stays_asked(asked_after_end).await;
        let (started, ended) = started_and_ended(&serving.close().await).await;
        assert_eq!(started, [] as [&str; 0], "{label}");
        assert_eq!(ended.len(), 1, "{label}");
        assert!(ended[0].failure.is_some(), "{label}");
        let undelivered = ended[0].ended.as_ref().expect("an undelivered end");
        assert_eq!(
            undelivered.reason,
            json!({"kind": "credential_vault_unavailable"}),
            "{label}"
        );
        assert_eq!(undelivered.at_ms, end, "{label}");
    }
}

/// Without a network the vault can't renew a sign-in, for as long as that lasts. The ten minutes
/// begin once there is a network again.
#[tokio::test]
async fn only_time_with_a_network_counts() {
    let (fixture, serving) =
        Fixture::new_session("helper-offline", vec![vault_away(); 100], &[]).await;
    serving.executor.network.store(false, Ordering::SeqCst);
    is_pending(&serving.message("m1", "first").await, "m1");
    serving.until_asked(1).await;
    let mut delays = delays();
    let back = serving
        .tried_until(&fixture, START, &mut delays, START + 60 * MINUTE)
        .await;
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    serving.executor.network.store(true, Ordering::SeqCst);
    // The answer of the last try still says there was none, so one more minute doesn't count.
    let now = serving
        .tried_until(&fixture, back, &mut delays, back + 10 * MINUTE)
        .await;
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    let asked = serving.asked().len();
    fixture.time(now + MINUTE);
    serving.until_asked(asked + 1).await;
    fixture.time(now + 60 * MINUTE);
    serving.stays_asked(asked + 1).await;
    let (started, ended) = started_and_ended(&serving.close().await).await;
    assert_eq!(started, [] as [&str; 0]);
    assert!(ended[0].failure.is_some());
}

/// A computer that slept gave the helper no time to come back.
#[tokio::test]
async fn a_night_asleep_does_not_use_the_ten_minutes_up() {
    let (fixture, serving) =
        Fixture::new_session("helper-asleep", vec![vault_away(); 3], &["hello"]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    serving.until_asked(1).await;
    let morning = START + 8 * 60 * MINUTE;
    fixture.time(morning);
    serving.until_asked(2).await;
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    fixture.time(morning + 4_000);
    serving.until_asked(3).await;
    fixture.time(morning + 12_000);
    serving.until_asked(4).await;
    assert_eq!(texts(&serving.close().await).await, ["first", "hello"]);
}

/// What the send may have caused itself, what can't be written, what is final, and a used-up
/// account limit, whose refusal names a time.
#[tokio::test]
async fn every_other_refusal_ends_the_send_at_once() {
    let mut permanent = refused("routing_not_ready", json!({}));
    if let RunError::AccountSelectionRefused(refusal) = &mut permanent {
        refusal.class = broca_protocol::ErrorClass::Permanent;
    }
    for (label, error) in [
        ("lease-held", RunError::LeaseHeld("s1".into())),
        ("lease", RunError::Lease("no lease".into())),
        ("log", RunError::Log("disk full".into())),
        ("panicked", RunError::Panicked),
        ("config", RunError::Config("no such model".into())),
        ("lasting", RunError::WaitingCantHelp("scope_ended".into())),
        (
            "limit",
            refused(
                "account_pool_exhausted",
                json!({"reset_at_ms": START + 5_000}),
            ),
        ),
        ("hold", refused("account_hold", json!({"retry_after_s": 5}))),
        ("permanent", permanent),
    ] {
        let (fixture, serving) =
            Fixture::new_session(&format!("ends-{label}"), vec![Some(error)], &["hello"]).await;
        is_pending(&serving.message("m1", "first").await, "m1");
        serving.until_asked(1).await;
        fixture.time(START + 60 * MINUTE);
        serving.stays_asked(1).await;
        let (started, ended) = started_and_ended(&serving.close().await).await;
        assert_eq!(started, [] as [&str; 0], "{label}");
        assert_eq!(ended.len(), 1, "{label}");
        assert!(ended[0].failure.is_some(), "{label}");
    }
}

/// A send whose session scope has ended can't run, however long it waits. It ends at once, and so
/// does each one behind it with the same refusal; the first that can run starts, all without the
/// clock moving. Its sender reads the same transient refusal as before.
#[tokio::test]
async fn a_send_no_wait_can_help_ends_at_once_and_the_next_one_starts() {
    let ended_scope = || Some(RunError::WaitingCantHelp("scope_ended".into()));
    let fixture = Fixture::new("helper-lasting");
    let gate = Arc::new(tokio::sync::Notify::new());
    let serving = fixture
        .serve(
            vec![None, ended_scope(), ended_scope(), None],
            &["running", "done"],
            Some(gate.clone()),
            false,
        )
        .await;
    let first = send(&serving.commands, "r0", "before").await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    for run in ["m1", "m2", "m3"] {
        is_pending(&send(&serving.commands, run, run).await, run);
    }
    // Each notification lets one run answer: the one before, and the one that can start.
    gate.notify_one();
    broca_test_support::wait_until("the last send's run is asked for", || async {
        let asked = serving.asked_runs();
        (asked.len() == 4)
            .then_some(())
            .ok_or_else(|| format!("{asked:?}"))
    })
    .await;
    gate.notify_one();
    serving.until_asked(4).await;
    let asked = serving.asked();
    let (started, ended) = started_and_ended(&serving.close().await).await;
    let at_once = |run: &str| (run.to_owned(), START);
    assert_eq!(asked, ["r0", "m1", "m2", "m3"].map(at_once));
    assert_eq!(started, ["r0", "m3"]);
    assert_eq!(ended.len(), 2);
    for (end, submission) in ended.iter().zip(["sub-m1", "sub-m2"]) {
        assert_eq!(end.submission_id, submission);
        let failure = serde_json::to_value(end.failure.as_ref().unwrap()).unwrap();
        assert_eq!(failure["error"]["class"], "transient");
        assert_eq!(failure["error"]["provider_code"], "transient");
    }
}

#[tokio::test]
async fn an_interrupt_goes_ahead_of_the_waiting_send() {
    let (_fixture, serving) = Fixture::new_session(
        "helper-interrupt",
        vec![vault_away(), None, None],
        &["now done", "one"],
    )
    .await;
    is_pending(&serving.message("m1", "first").await, "m1");
    let outcome = send_as(
        &serving.commands,
        "r2",
        request("now"),
        crate::session_cmd::SendKey::Minted,
        broca_protocol::Delivery::Interrupt,
    )
    .await;
    is_pending(&outcome, "r2");
    // The clock hasn't moved.
    serving.until_asked(3).await;
    assert_eq!(serving.asked_runs(), ["m1", "r2", "m1"]);
    assert_eq!(
        texts(&serving.close().await).await,
        ["now", "now done", "first", "one"]
    );
}

#[tokio::test]
async fn taking_the_send_back_ends_the_wait_and_starts_the_next_one() {
    let (_fixture, serving) =
        Fixture::new_session("helper-retract", vec![vault_away()], &["two"]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    is_pending(&serving.message("m2", "second").await, "m2");
    serving.stays_asked(1).await;
    assert_eq!(serving.retract("m1").await, RetractOutcome::Retracted);
    serving.until_asked(2).await;
    assert_eq!(serving.asked_runs(), ["m1", "m2"]);
    assert_eq!(texts(&serving.close().await).await, ["second", "two"]);
}

/// Nothing about the wait is stored, so a restart asks at once and has its own ten minutes.
#[tokio::test]
async fn a_restart_asks_anew() {
    let (fixture, serving) = Fixture::new_session("helper-restart", vec![vault_away()], &[]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    serving.until_asked(1).await;
    let session = serving.close().await;
    assert_eq!(started_and_ended(&session).await, (vec![], vec![]));
    drop(session);
    fixture.time(START + 500);
    let serving = fixture
        .serve(vec![vault_away()], &["one"], None, true)
        .await;
    serving.until_asked(1).await;
    fixture.time(START + 2_500);
    serving.until_asked(2).await;
    let session = serving.close().await;
    assert_eq!(
        started_and_ended(&session).await,
        (vec!["m1".to_owned()], vec![])
    );
    assert_eq!(texts(&session).await, ["first", "one"]);
}
