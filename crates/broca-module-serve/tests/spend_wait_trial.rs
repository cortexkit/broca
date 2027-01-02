//! Opt-in Linux trial of the runner's waiting policy against the real Spending Tracker.

#![cfg(all(
    target_os = "linux",
    target_arch = "x86_64",
    debug_assertions,
    feature = "test-hooks",
    feature = "test-loopback-credentials"
))]

#[path = "spend_wait_trial/books.rs"]
mod books;
#[path = "spend_wait_trial/cards.rs"]
mod cards;
#[path = "spend_wait_trial/key_trial.rs"]
mod key_trial;
#[path = "spend_wait_trial/model.rs"]
mod model;
#[path = "spend_wait_trial/peers.rs"]
mod peers;
#[path = "spend_wait_trial/programs.rs"]
mod programs;
#[path = "spend_wait_trial/rig.rs"]
mod rig;
#[path = "common/stored_log.rs"]
mod stored_log;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use broca_protocol::session::UNSCOPED_SESSION_ROOT;
use broca_protocol::spend_budget::{LastLimits, Limits};
use broca_protocol::BindIdentity;
use broca_session_store::record::{Record, StepSpendQuestion};
use broca_test_support::{wait_for, wait_until};
use futures::FutureExt;
use serde_json::{json, Value};

use books::Hold;
use model::{Reply, MODEL, TOOL};
use peers::ACCOUNT;
use programs::Programs;
use rig::{Rig, RUNNER, TRACKER};

struct Sandbox(PathBuf);

impl Sandbox {
    fn new(case: &str) -> Self {
        // Keep case directory names short because Unix sockets allow shorter paths than files.
        let root = broca_test_support::scratch_root().join(case);
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("spend wait trial evidence folder: {}", self.0.display());
            let data = self.0.join("data/cortexkit");
            eprintln!(
                "{}",
                broca_test_support::rig_log_diagnostics(&data, &data.join("broca"))
            );
            let mut tracker = String::new();
            broca_test_support::append_file_tail(
                &mut tracker,
                "supervised Tracker stderr",
                &data.join("run/logs/astrocyte.stderr.log"),
            );
            if self.0.join("bin/ck-striatum").is_file() {
                broca_test_support::append_file_tail(
                    &mut tracker,
                    "supervised Routing stderr",
                    &data.join("run/logs/striatum.stderr.log"),
                );
            }
            eprintln!("{tracker}");
        } else {
            broca_test_support::remove_rig_dir(&self.0);
        }
    }
}

struct Chat<'a> {
    rig: &'a Rig,
    identity: BindIdentity,
}

impl<'a> Chat<'a> {
    fn main(rig: &'a Rig) -> Self {
        Self {
            rig,
            identity: rig.identity.clone(),
        }
    }

    fn second(rig: &'a Rig) -> Self {
        Self {
            rig,
            identity: BindIdentity::new(UNSCOPED_SESSION_ROOT, "spend-wait-trial", "other-chat"),
        }
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        self.rig
            .request_bound(&self.identity, RUNNER, method, params)
            .await
    }

    async fn send(&self, prompt: &str, declare_tools: bool) -> String {
        let mut params = json!({"send_id":prompt,"prompt":prompt,
            "model":{"provider":"openai","model":MODEL},
            "auth":{"method":"apikey","account":ACCOUNT}});
        if declare_tools {
            params["tools"] = json!([{"name":TOOL,"description":"Wait at a tool boundary.",
                "input_schema":{"type":"object"}}]);
        }
        let reply = self.call("session.send", params).await.unwrap();
        reply["run_id"]
            .as_str()
            .unwrap_or_else(|| panic!("send {prompt}: {reply}"))
            .to_owned()
    }

    async fn status(&self, run: &str) -> Result<Value, String> {
        self.call("run.status", json!({"run_id":run})).await
    }

    async fn wait_state(&self, run: &str, state: &str) -> Value {
        wait_until(state, || async {
            let status = self.status(run).await?;
            if status["state"] == state {
                Ok(status)
            } else {
                assert!(
                    !matches!(
                        status["state"].as_str(),
                        Some("completed" | "cancelled" | "error" | "interrupted")
                    ),
                    "expected {state} for {run}, got {status}"
                );
                Err(status.to_string())
            }
        })
        .await
    }

    async fn assert_paused(&self, run: &str, timed: bool) -> Value {
        let status = self.wait_state(run, "paused").await;
        assert_awaits(&status, timed);
        let head = self.call("session.head", json!({})).await.unwrap();
        assert_eq!(head["last_run_state"]["state"], "paused", "{head}");
        assert_awaits(&head["last_run_state"], timed);
        status
    }

    async fn assert_completed(&self, run: &str) {
        let status = self.wait_state(run, "completed").await;
        let head = self.call("session.head", json!({})).await.unwrap();
        assert_eq!(
            head["last_run_state"]["state"], "completed",
            "{status}\n{head}"
        );
    }

    async fn question(&self, run: &str) -> StepSpendQuestion {
        let records = stored_log::stored_log_records(&self.rig.state, &self.identity).await;
        eprintln!(
            "session records for {run}: {}",
            broca_test_support::record_kinds(records.iter().map(|(_, record)| record))
        );
        records
            .into_iter()
            .rev()
            .find_map(|(_, record)| match record {
                Record::StepSpendQuestion(question) if question.run_id() == run => Some(*question),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no durable spending question for {run}"))
    }

    async fn seed(&self, limited: bool) {
        let before = self.rig.model.count();
        self.rig.model.script([Reply::Text]);
        // The initial send determines which tools are available for the rest of the chat.
        let run = self.send("seed", true).await;
        self.assert_completed(&run).await;
        assert_eq!(self.rig.model.count(), before + 1);
        assert_billed(self.rig).await;
        if limited {
            wait_hold(self.rig, &run, "released seed hold", |hold| {
                hold.released_at_ms.is_some()
            })
            .await;
        } else {
            wait_usage(self.rig, &run).await;
            let holds = books::holds(&self.rig.ledger, &run).expect("read seed run's holds");
            assert!(holds.is_empty(), "seed {run}: {holds:?}");
        }
        assert_eq!(books::card_count(&self.rig.ledger).unwrap(), 0);
    }

    async fn reach_later_wait(&self) -> (String, Hold) {
        let before = self.rig.model.count();
        self.rig.model.script([Reply::Tool]);
        let run = self.send("tool-turn", false).await;
        wait_for(
            "step one hands its tool call to the fixture",
            self.rig.tool.arrived.notified(),
            || format!("model requests: {}", self.rig.model.count()),
        )
        .await;
        assert_eq!(self.rig.model.count(), before + 1);
        // The Tracker's rows can become visible after it answers. Keep the tool gated until
        // the hold is visible so the outage starts only after the first step was authorized.
        let hold = wait_hold(self.rig, &run, "open hold after step one", |hold| {
            hold.released_at_ms.is_none()
        })
        .await;
        self.rig.stop_tracker().await;
        self.rig.tool.release.notify_one();
        self.assert_paused(&run, false).await;
        assert_eq!(
            self.rig.model.count(),
            before + 1,
            "step two tried the model while the Tracker was away"
        );
        (run, hold)
    }

    async fn status_failure(&self, run: &str) -> Value {
        let status = self.wait_state(run, "error").await;
        assert_eq!(
            status["error"]["provider_code"], "spend_check_unavailable",
            "{status}"
        );
        let head = self.call("session.head", json!({})).await.unwrap();
        assert_eq!(head["last_run_state"]["state"], "error", "{head}");
        status
    }

    async fn print_failure(&self) {
        for (method, params) in [
            ("session.head", json!({})),
            ("run.status", json!({})),
            ("session.read", json!({})),
        ] {
            eprintln!("{method}: {:?}", self.call(method, params).await);
        }
        let records = stored_log::stored_records(&self.rig.state, &self.identity).await;
        eprintln!("{}", broca_test_support::record_kinds(&records));
        for record in records {
            match record {
                Record::RunStart(start) => eprintln!(
                    "run start: id={} queued_placement={:?} auth_selection={:?}",
                    start.run_id, start.queued_placement_id(), start.auth_selection
                ),
                Record::Pause(pause) => eprintln!("pause: {pause:?}"),
                Record::RunEnd(end) => eprintln!("end: {end:?}"),
                Record::StepSpendQuestion(question) => eprintln!(
                    "spending question: run={} step={} phase={:?} id={} start={} estimated_nanos={:?}",
                    question.run_id(), question.step_id(), question.phase(),
                    question.wire_request_id(), question.started_at_ms(), question.terms().est_cost_nanos()
                ),
                _ => {}
            }
        }
        eprintln!(
            "model requests={} billed_nanos={}",
            self.rig.model.count(),
            self.rig.model.billed_nanos()
        );
        eprintln!(
            "Broca usage export: {:?}",
            books::export_facts(&self.rig.state.join("run-index.db"))
        );
        eprintln!(
            "Tracker hold request IDs: {:?}",
            books::hold_keys(&self.rig.ledger)
        );
        eprintln!(
            "Tracker status: {:?}",
            self.rig
                .request(TRACKER, "spend.limits.status", json!({}))
                .await
        );
    }
}

fn assert_awaits(status: &Value, timed: bool) {
    let awaits = &status["awaits"];
    assert_eq!(awaits["party"], "runner", "{status}");
    assert_eq!(awaits["reason"], "spend_check", "{status}");
    let since = awaits["since_ms"]
        .as_u64()
        .unwrap_or_else(|| panic!("{status}"));
    assert_eq!(
        awaits["deadline_ms"].as_u64(),
        timed.then_some(since + 60_000),
        "{status}"
    );
}

async fn assert_billed(rig: &Rig) {
    let expected = rig.model.billed_nanos();
    assert!(expected > 0);
    wait_until(
        "Tracker has counted the model's actual billed amount",
        || async {
            let status = rig
                .request(TRACKER, "spend.limits.status", json!({}))
                .await?;
            let actual = &status["overall"]["day"]["priced_nanos"];
            if actual.as_u64() == Some(expected) {
                Ok(())
            } else {
                Err(format!("expected {expected}, tracker answered {status}"))
            }
        },
    )
    .await;
}

async fn wait_hold(rig: &Rig, run: &str, description: &str, ready: impl Fn(&Hold) -> bool) -> Hold {
    wait_until(description, || async {
        let mut holds = books::holds(&rig.ledger, run).map_err(|e| e.to_string())?;
        assert!(holds.len() <= 1, "duplicate holds for {run}: {holds:?}");
        if holds.first().is_some_and(&ready) {
            Ok(holds.pop().unwrap())
        } else {
            Err(format!("{run}: {holds:?}"))
        }
    })
    .await
}

async fn wait_usage(rig: &Rig, run: &str) {
    wait_until("Tracker ledger shows the completed run's usage", || async {
        if books::has_usage(&rig.ledger, run).map_err(|e| e.to_string())? {
            Ok(())
        } else {
            Err(format!("no ledger usage for {run}"))
        }
    })
    .await;
}

async fn complete_after_return(chat: &Chat<'_>, run: &str, previous: Hold) -> Hold {
    let rig = chat.rig;
    let before = rig.model.count();
    let holds_before = books::hold_count(&rig.ledger).expect("count all holds before retry");
    rig.model.script([Reply::Text]);
    rig.start_tracker().await;
    rig.tracker_ready(true).await;
    chat.assert_completed(run).await;
    assert_billed(rig).await;
    assert_eq!(rig.model.count(), before + 1);
    let hold = wait_hold(
        rig,
        run,
        "Tracker has saved the resumed step and terminal release",
        |hold| hold.released_at_ms.is_some() && hold.grants.len() > previous.grants.len(),
    )
    .await;
    assert_eq!(books::hold_count(&rig.ledger).unwrap(), holds_before);
    assert_eq!(hold.id, previous.id, "{previous:?} -> {hold:?}");
    assert_eq!(
        hold.grants.len(),
        previous.grants.len() + 1,
        "{previous:?} -> {hold:?}"
    );
    assert_eq!(books::card_count(&rig.ledger).unwrap(), 0);
    hold
}

fn contains_string(value: &Value, expected: &str) -> bool {
    match value {
        Value::String(value) => value == expected,
        Value::Array(values) => values.iter().any(|value| contains_string(value, expected)),
        Value::Object(object) => object
            .values()
            .any(|value| contains_string(value, expected)),
        _ => false,
    }
}

macro_rules! trial {
    ($name:ident, $directory:literal, $limited:literal, |$rig:ident, $chat:ident| $body:block) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[cfg_attr(
            not(spend_wait_trial_programs),
            ignore = "set SPEND_WAIT_TRIAL_PROGRAMS to the Linux packages and their SHA-256 files"
        )]
        async fn $name() {
            let sandbox = Sandbox::new($directory);
            let programs = Programs::stage(&sandbox.0);
            let $rig = Rig::start(sandbox.0.clone(), &programs, $limited).await;
            let $chat = Chat::main(&$rig);
            if let Err(failure) = std::panic::AssertUnwindSafe(async {
                $chat.seed($limited).await;
                $body
            })
            .catch_unwind()
            .await
            {
                let _ = std::panic::AssertUnwindSafe($chat.print_failure())
                    .catch_unwind()
                    .await;
                std::panic::resume_unwind(failure);
            }
        }
    };
}

trial!(
    case_01_tracker_restarts_between_steps,
    "s1",
    true,
    |rig, chat| {
        let (run, hold) = chat.reach_later_wait().await;
        let _ = chat.question(&run).await;
        complete_after_return(&chat, &run, hold).await;
        assert_eq!(rig.model.count(), 3);
    }
);

trial!(
    case_02_runner_is_killed_while_waiting,
    "s2",
    true,
    |rig, chat| {
        let (run, hold) = chat.reach_later_wait().await;
        let before = chat.question(&run).await;
        assert_eq!(before.terms().hold_id(), Some(hold.id.as_str()));
        let expected_request = before.terms().request_id().expect("saved extension ID");
        let expected_nanos = before
            .terms()
            .est_cost_nanos()
            .expect("saved priced estimate");
        rig.crash_runner().await;
        chat.assert_paused(&run, false).await;
        assert_eq!(rig.model.count(), 2);
        let restarted = chat.question(&run).await;
        assert_eq!(before, restarted);
        let restored = complete_after_return(&chat, &run, hold).await;
        let (request, nanos) = restored.grants.last().unwrap();
        assert_eq!(
            *nanos,
            Some(i64::try_from(expected_nanos).unwrap()),
            "{restored:?}"
        );
        assert_eq!(request, expected_request, "{restored:?}");
        assert_eq!(rig.model.count(), 3);
    }
);

trial!(
    case_03_new_message_expires_without_sending,
    "s3",
    true,
    |rig, chat| {
        rig.stop_tracker().await;
        let started = Instant::now();
        let prompt = "this message must remain after expiry";
        let run = chat.send(prompt, false).await;
        chat.assert_paused(&run, true).await;
        let error = chat.status_failure(&run).await;
        assert!(
            started.elapsed() >= Duration::from_secs(60),
            "ended early: {error}"
        );
        assert_eq!(rig.model.count(), 1);
        let history = chat.call("session.read", json!({})).await.unwrap();
        assert!(
            contains_string(&history, prompt),
            "queued message disappeared: {history}"
        );
        rig.start_tracker().await;
        rig.tracker_ready(true).await;
        assert_eq!(chat.status(&run).await.unwrap()["state"], "error");
        assert_eq!(rig.model.count(), 1);
        rig.model.script([Reply::Text]);
        let next = chat.send("new message after return", false).await;
        chat.assert_completed(&next).await;
        assert_billed(&rig).await;
        wait_hold(
            &rig,
            &next,
            "released hold for the new message after return",
            |hold| hold.released_at_ms.is_some(),
        )
        .await;
        assert_eq!(rig.model.count(), 2);
        assert!(books::holds(&rig.ledger, &run).unwrap().is_empty());
    }
);

trial!(
    case_04_stop_cancels_the_wait_and_releases_the_hold,
    "s4",
    true,
    |rig, chat| {
        let (run, hold) = chat.reach_later_wait().await;
        tokio::time::timeout(Duration::from_secs(10), async {
            chat.call("run.cancel", json!({"run_id":run,"at":"now"}))
                .await
                .unwrap();
            chat.wait_state(&run, "cancelled").await;
        })
        .await
        .expect("Stop must finish without waiting for the Tracker");
        assert_eq!(rig.model.count(), 2);
        rig.start_tracker().await;
        rig.tracker_ready(true).await;
        let now = wait_hold(
            &rig,
            &run,
            "Tracker has released the cancelled run's hold",
            |now| now.released_at_ms.is_some(),
        )
        .await;
        assert_eq!(now.id, hold.id, "{hold:?} -> {now:?}");
        assert_eq!(now.grants, hold.grants, "{hold:?} -> {now:?}");
        assert_eq!(rig.model.count(), 2);
        assert_eq!(books::card_count(&rig.ledger).unwrap(), 0);
    }
);

trial!(
    case_05_clean_restart_keeps_the_no_limit_answer,
    "s5",
    false,
    |rig, chat| {
        rig.set_enabled(RUNNER, false).await;
        let snapshot = rig.state.join("model-spending-v1.json");
        let saved: Value = serde_json::from_slice(&std::fs::read(&snapshot).unwrap()).unwrap();
        let model: LastLimits = serde_json::from_value(saved["model"].clone()).unwrap();
        assert_eq!(model.word(), Some(&Limits::None), "{saved}");
        rig.stop_tracker().await;
        rig.set_enabled(RUNNER, true).await;
        rig.runner_ready().await;
        assert!(
            !snapshot.exists(),
            "runner must consume its clean shutdown snapshot"
        );
        rig.model.script([Reply::Text]);
        let run = chat
            .send("continue without a configured limit", false)
            .await;
        chat.assert_completed(&run).await;
        assert_eq!(rig.model.count(), 2);
    }
);

trial!(
    case_06_damaged_ledger_ends_new_send_but_not_ongoing_turn,
    "s6",
    true,
    |rig, chat| {
        let other = Chat::second(&rig);
        other.seed(true).await;
        let (run, hold) = chat.reach_later_wait().await;
        let backup = rig.root.join("intact-store.db");
        books::damage(&rig.ledger, &backup);
        rig.start_tracker().await;
        wait_until(
            "Tracker explicitly refuses access to its damaged ledger",
            || async {
                let reply = rig.request(TRACKER, "spend.limits.status", json!({})).await;
                match reply {
                    Err(error) if error.contains("\"store_damaged\"") => Ok(()),
                    other => Err(format!("{other:?}")),
                }
            },
        )
        .await;
        let failed = tokio::time::timeout(Duration::from_secs(10), async {
            let failed = other.send("new message on the damaged ledger", false).await;
            other.status_failure(&failed).await
        })
        .await
        .expect("damaged ledger must refuse a new message without the 60-second wait");
        assert!(
            contains_string(&failed["error"], "database_damaged"),
            "{failed}"
        );
        chat.assert_paused(&run, false).await;
        assert_eq!(rig.model.count(), 3);
        rig.stop_tracker().await;
        books::restore(&rig.ledger, &backup);
        complete_after_return(&chat, &run, hold).await;
        assert_eq!(rig.model.count(), 4);
    }
);
