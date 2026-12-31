use super::{books, stored_log, Chat, Programs, Rig, Sandbox};
use crate::rig::APPROVALS;
use broca_protocol::RunFinishReason;
use broca_session_store::record::{Record, SpendLimitQuestion};
use broca_test_support::{wait_until, EVENT_HANG_GUARD};
use futures::FutureExt;
use serde_json::json;
use std::{path::PathBuf, time::Duration};

pub(super) async fn probe_card_flow(rig: &Rig) -> String {
    let chat = Chat::second(rig);
    let result = std::panic::AssertUnwindSafe(async {
        // The first spending check can answer without a card. The runner asks again after
        // 60 seconds; wait through that recheck only while preparing the fixture.
        let (run, card) = chat
            .open_card_with_guard(
                "Check that the Tracker can file a card",
                Duration::from_secs(90),
            )
            .await;
        chat.stop_card_turn(&run).await;
        chat.wait_closed_rows(&card).await;
        card
    })
    .catch_unwind()
    .await;
    let card = match result {
        Ok(card) => card,
        Err(failure) => {
            let _ = std::panic::AssertUnwindSafe(chat.print_failure())
                .catch_unwind()
                .await;
            std::panic::resume_unwind(failure);
        }
    };
    eprintln!("Tracker readiness probe filed and withdrew {card:?}");
    card.request_id
}

fn turn_cards(rig: &Rig) -> rusqlite::Result<Vec<books::Card>> {
    let mut cards = books::cards(&rig.ledger)?;
    cards.retain(|card| Some(&card.request_id) != rig.probe_request.as_ref());
    Ok(cards)
}

impl Chat<'_> {
    async fn try_consent_get(&self, card: &books::Card, state: &str) {
        let id = card.elicitation_id.as_deref().expect("filed card");
        match self
            .rig
            .request(APPROVALS, "consent.get", json!({"elicitation_id":id}))
            .await
        {
            Ok(consent) => {
                assert_eq!(consent["elicitation_id"], id, "{consent}");
                assert_eq!(consent["state"], state, "{consent}");
                eprintln!("Approvals consent.get: {consent}");
            }
            // The test client is not the requester. Observe Approvals' own store and its
            // answer to the real requester rather than granting the test its identity.
            Err(error) if error.contains(r#""code":"elicitation_not_owner""#) => {
                eprintln!("consent.get for Tracker-owned card {id}: {error}");
            }
            Err(error) => panic!("unexpected consent.get failure for {id}: {error}"),
        }
    }

    fn approval_state(&self, card: &books::Card) -> rusqlite::Result<String> {
        books::approval_state(
            &self.approval_store(),
            card.elicitation_id.as_deref().expect("filed card"),
        )
    }

    fn approval_store(&self) -> PathBuf {
        self.rig.root.join("data/cortexkit/ck-cingulate/store.db")
    }

    fn assert_only_open(&self, card: &books::Card) {
        let pending = books::pending_approvals(&self.approval_store()).unwrap();
        assert_eq!(pending, card.elicitation_id.as_slice());
    }

    async fn open_card(&self, prompt: &str) -> (String, books::Card) {
        self.open_card_with_guard(prompt, EVENT_HANG_GUARD).await
    }

    async fn open_card_with_guard(&self, prompt: &str, guard: Duration) -> (String, books::Card) {
        let run = self.send(prompt, false).await;
        let mut poll = tokio::time::interval(Duration::from_millis(100));
        let card = tokio::time::timeout(guard, async {
            loop {
                poll.tick().await;
                assert_eq!(
                    self.rig.model.count(),
                    0,
                    "{run} sent a model request before a card opened"
                );
                let Ok(rows) = turn_cards(self.rig) else {
                    continue;
                };
                let mut matching = rows.iter().filter(|row| {
                    row.request_id == run
                        || row
                            .request_id
                            .strip_prefix(&run)
                            .is_some_and(|suffix| suffix.starts_with(':'))
                });
                if let Some(row) = matching.next() {
                    assert!(matching.next().is_none(), "duplicate cards: {rows:?}");
                    if row.state == "pending" && row.elicitation_id.is_some() {
                        break row.id.clone();
                    }
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "Tracker did not file a card for {run} in {guard:?}; rows: {:?}",
                books::cards(&self.rig.ledger)
            )
        });
        let card = self.open_row(&run, &card).await;
        (run, card)
    }

    async fn open_row(&self, run: &str, card_id: &str) -> books::Card {
        let status = self.wait_state(run, "paused").await;
        assert_eq!(status["pause_reason"], "spend_limit", "{status}");
        let head = self.call("session.head", json!({})).await.unwrap();
        assert_eq!(head["last_run_state"]["state"], "paused", "{head}");
        let records = stored_log::stored_log_records(&self.rig.state, &self.identity).await;
        let pause = records
            .iter()
            .rev()
            .find_map(|(_, record)| match record {
                Record::Pause(pause) if pause.run_id == run => pause.spend_limit.as_deref(),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no durable spending limit pause: {records:?}"));
        assert!(matches!(pause.question, SpendLimitQuestion::BudgetOwner));
        assert_eq!(pause.detail.card_id.as_deref(), Some(card_id), "{pause:?}");
        let rows = books::cards(&self.rig.ledger).unwrap();
        let row = rows.into_iter().find(|row| row.id == card_id).unwrap();
        assert_eq!(row.request_id, pause.request_id, "{pause:?}; {row:?}");
        assert_eq!(row.state, "pending", "{row:?}");
        assert!(row.answered_at_ms.is_none(), "{row:?}");
        assert_eq!(self.approval_state(&row).unwrap(), "pending");
        self.try_consent_get(&row, "pending").await;
        assert_eq!(self.rig.model.count(), 0);
        eprintln!(
            "open card: run={run}, Tracker card={} request_id={} state={} sent_state={} elicitation_id={:?} answered_at_ms={:?}, Approvals=pending",
            row.id, row.request_id, row.state, row.sent_state, row.elicitation_id, row.answered_at_ms
        );
        row
    }

    async fn stop_card_turn(&self, run: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            let reply = self
                .call(
                    "run.cancel",
                    json!({"run_id":run,"reason":"person_stopped"}),
                )
                .await
                .unwrap();
            assert_eq!(reply, "ack");
            self.assert_card_turn_ended(run).await;
        })
        .await
        .expect("Stop must finish without waiting for card withdrawal");
    }

    async fn assert_card_turn_ended(&self, run: &str) {
        let status = self.wait_state(run, "cancelled").await;
        let head = self.call("session.head", json!({})).await.unwrap();
        assert_eq!(head["last_run_state"]["state"], "cancelled", "{head}");
        assert_eq!(self.rig.model.count(), 0, "{status}");
        let records = stored_log::stored_log_records(&self.rig.state, &self.identity).await;
        let mut end = None;
        let mut stop = None;
        for (seq, record) in &records {
            match record {
                Record::CancelRequest(cancel) if cancel.run_id == run => {
                    assert_eq!(cancel.reason.as_deref(), Some("person_stopped"));
                    stop = Some(seq);
                }
                Record::RunEnd(finished) if finished.run_id == run => {
                    assert_eq!(finished.reason, RunFinishReason::Cancelled);
                    assert!(end.replace(seq).is_none(), "second RunEnd for {run}");
                }
                Record::StepStart(step) if step.run_id == run => {
                    assert!(end.is_none(), "step started after {run} ended: {step:?}");
                }
                _ => {}
            }
        }
        assert!(
            stop.zip(end).is_some_and(|(stop, end)| stop < end),
            "{records:?}"
        );
        eprintln!(
            "cancelled turn: status={status}, head={head}, Stop seq={stop:?}, RunEnd seq={end:?}"
        );
    }

    async fn wait_closed_rows(&self, card: &books::Card) {
        wait_until(
            "Approvals withdrew the card and the Tracker recorded it",
            || async {
                let consent = self
                    .approval_state(card)
                    .map_err(|error| error.to_string())?;
                let rows = turn_cards(self.rig).map_err(|error| error.to_string())?;
                let row = rows.iter().find(|row| row.id == card.id);
                if consent == "withdrawn" {
                    if let Some(row) = row.filter(|row| row.state == "abandoned") {
                        assert_eq!(row.elicitation_id, card.elicitation_id);
                        assert_eq!(row.request_id, card.request_id);
                        eprintln!("closed card: Tracker={row:?}, Approvals={consent}");
                        return Ok(());
                    }
                }
                Err(format!("Tracker={rows:?}; Approvals={consent}"))
            },
        )
        .await;
    }

    async fn assert_closed(&self, run: &str, card: &books::Card, closure: Closure) {
        self.wait_closed_rows(card).await;
        self.try_consent_get(card, "withdrawn").await;
        let expected = Wire::Withdraw(card.request_id.clone());
        let id = card.elicitation_id.clone().expect("filed card");
        let wire = wait_until("Tracker socket has the closing budget exchange", || async {
            let wire = tracker_wire(self.rig)?;
            if wire.iter().any(|entry| matches!(entry, Wire::Withdrawn(_)))
                && wire.contains(&Wire::ApprovalWithdrawn(id.clone()))
            {
                Ok(wire)
            } else {
                Err(format!("{wire:?}"))
            }
        })
        .await;
        eprintln!("Tracker socket, in order: {wire:?}");
        let withdrawal = wire
            .iter()
            .position(|entry| entry == &expected)
            .unwrap_or_else(|| panic!("missing withdrawal for {run}: {wire:?}"));
        let withdrawn = wire[withdrawal + 1..]
            .iter()
            .find_map(|entry| match entry {
                Wire::Withdrawn(answer) => Some(*answer),
                _ => None,
            })
            .unwrap_or_else(|| panic!("missing reply to withdrawal for {run}: {wire:?}"));
        let holds = books::holds(&self.rig.ledger, run).unwrap();
        for entry in &wire {
            match entry {
                Wire::Withdraw(request) => assert_eq!(request, &card.request_id, "{wire:?}"),
                Wire::Release(id) => assert!(
                    holds.iter().any(|hold| &hold.id == id),
                    "release of unknown hold {id}: {wire:?}"
                ),
                _ => {}
            }
        }
        let approval_request = wire
            .iter()
            .position(|entry| matches!(entry, Wire::ApprovalWithdraw(actual) if actual == &id));
        let approval_reply = wire
            .iter()
            .position(|entry| matches!(entry, Wire::ApprovalWithdrawn(actual) if actual == &id));
        assert!(
            approval_request
                .zip(approval_reply)
                .is_some_and(|(request, reply)| request < reply),
            "no Approvals withdrawal exchange for {id}: {wire:?}"
        );
        // After restart a repeat may find nothing waiting. The matched Approvals RPC and
        // the two retained rows show that the same card really was withdrawn, not missing.
        if matches!(closure, Closure::Explicit) {
            assert_eq!(withdrawal, 0, "withdrawal was not first: {wire:?}");
            assert!(
                withdrawn,
                "Tracker did not confirm an explicit withdrawal: {wire:?}"
            );
        }
        assert_eq!(
            books::pending_approvals(&self.approval_store()).unwrap(),
            Vec::<String>::new()
        );
        eprintln!("Tracker holds for {run}: {holds:?}");
        assert_eq!(self.rig.model.count(), 0);
    }
}

enum Closure {
    Explicit,
    AfterRestart,
}

#[derive(Debug, PartialEq, Eq)]
enum Wire {
    Withdraw(String),
    Release(String),
    Withdrawn(bool),
    ApprovalWithdraw(String),
    ApprovalWithdrawn(String),
}

fn tracker_wire(rig: &Rig) -> Result<Vec<Wire>, String> {
    let trace = std::fs::read_to_string(rig.root.join("tracker-wire"))
        .map_err(|error| error.to_string())?;
    // Read only Tracker socket payloads, not its logs. strace prints JSON quotes escaped,
    // preceded by the binary frame header. Print only evidence for the closing RPCs.
    let mut wire = Vec::new();
    for line in trace[rig.wire_start..]
        .lines()
        .filter(|line| line.contains("<socket:["))
    {
        let line = line.replace(r#"\""#, "\"");
        if line.contains("read(") || line.contains("readv(") || line.contains("recv") {
            if let Some((_, rest)) = line.split_once(r#"{"method":"budget.withdraw""#) {
                let id = wire_string(rest, "request_id").ok_or_else(|| {
                    "Tracker socket withdrawal has no readable request ID".to_owned()
                })?;
                wire.push(Wire::Withdraw(id.to_owned()));
            } else if let Some((_, rest)) = line.split_once(r#"{"method":"budget.release""#) {
                let id = wire_string(rest, "hold_id")
                    .ok_or_else(|| "Tracker socket release has no readable hold ID".to_owned())?;
                wire.push(Wire::Release(id.to_owned()));
            } else if line.contains(r#""state":"withdrawn""#) {
                if let Some(id) = wire_string(&line, "elicitation_id") {
                    wire.push(Wire::ApprovalWithdrawn(id.to_owned()));
                }
            }
        } else if line.contains("write(") || line.contains("writev(") || line.contains("send") {
            if line.contains(r#""withdrawn":true"#) {
                wire.push(Wire::Withdrawn(true));
            } else if line.contains(r#""withdrawn":false"#) {
                wire.push(Wire::Withdrawn(false));
            } else if line.contains(r#""method":"consent.withdraw""#) {
                if let Some(id) = wire_string(&line, "elicitation_id") {
                    wire.push(Wire::ApprovalWithdraw(id.to_owned()));
                }
            }
        }
    }
    Ok(wire)
}

fn wire_string<'a>(line: &'a str, field: &str) -> Option<&'a str> {
    let (_, value) = line.split_once(&format!("\"{field}\":\""))?;
    value.split_once('"').map(|(value, _)| value)
}

macro_rules! card_trial {
    ($name:ident, $directory:literal, $cut:literal, |$rig:ident, $chat:ident| $body:block) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[cfg_attr(
            not(spend_wait_trial_programs),
            ignore = "set SPEND_WAIT_TRIAL_PROGRAMS to the Linux packages and their SHA-256 files"
        )]
        async fn $name() {
            let sandbox = Sandbox::new($directory);
            let programs = Programs::stage_cards(&sandbox.0);
            let $rig = Rig::start_cards(sandbox.0.clone(), &programs, $cut).await;
            let $chat = Chat::main(&$rig);
            if let Err(failure) = std::panic::AssertUnwindSafe(async $body).catch_unwind().await {
                eprintln!("Tracker cards: {:?}", books::cards(&$rig.ledger));
                eprintln!("Tracker closing exchange: {:?}", tracker_wire(&$rig));
                let _ = std::panic::AssertUnwindSafe($chat.print_failure())
                    .catch_unwind()
                    .await;
                std::panic::resume_unwind(failure);
            }
        }
    };
}

card_trial!(card_case_01_stop, "c1", false, |rig, chat| {
    let (run, card) = chat.open_card("Stop at this card").await;
    chat.stop_card_turn(&run).await;
    chat.assert_closed(&run, &card, Closure::Explicit).await;
});

card_trial!(card_case_02_restart_then_stop, "c2", false, |rig, chat| {
    let (run, card) = chat.open_card("Restart at this card").await;
    rig.crash_runner().await;
    assert_eq!(chat.open_row(&run, &card.id).await, card);
    assert_eq!(turn_cards(&rig).unwrap().len(), 1);
    chat.assert_only_open(&card);
    chat.stop_card_turn(&run).await;
    chat.assert_closed(&run, &card, Closure::Explicit).await;
    assert_eq!(turn_cards(&rig).unwrap().len(), 1);
});

card_trial!(card_case_03_restart_after_end, "c3", true, |rig, chat| {
    let (run, card) = chat.open_card("Crash after ending this turn").await;
    assert!(!rig.withdrawal_cut_reached());
    chat.stop_card_turn(&run).await;
    wait_until("withdrawal is held before transport", || async {
        rig.withdrawal_cut_reached()
            .then_some(())
            .ok_or_else(|| "cut marker not written".into())
    })
    .await;
    assert_eq!(turn_cards(&rig).unwrap(), std::slice::from_ref(&card));
    assert_eq!(chat.approval_state(&card).unwrap(), "pending");
    assert!(tracker_wire(&rig).unwrap().is_empty());
    rig.crash_runner().await;
    // Do not reopen the chat until startup has closed the old card without a new action.
    chat.assert_closed(&run, &card, Closure::AfterRestart).await;
    chat.assert_card_turn_ended(&run).await;
});

card_trial!(
    card_case_04_tracker_away_at_stop,
    "c4",
    false,
    |rig, chat| {
        let (run, card) = chat.open_card("Stop while Tracker is away").await;
        rig.stop_tracker().await;
        chat.stop_card_turn(&run).await;
        assert_eq!(chat.approval_state(&card).unwrap(), "pending");
        assert!(tracker_wire(&rig).unwrap().is_empty());
        rig.start_tracker().await;
        rig.card_tracker_ready().await;
        chat.assert_closed(&run, &card, Closure::AfterRestart).await;
        chat.assert_card_turn_ended(&run).await;
    }
);

card_trial!(card_case_05_next_message, "c5", false, |rig, chat| {
    let (run, card) = chat.open_card("Stop before sending again").await;
    chat.stop_card_turn(&run).await;
    chat.assert_closed(&run, &card, Closure::Explicit).await;
    let (next_run, next_card) = chat.open_card("The same chat goes on").await;
    assert_ne!(next_run, run);
    assert_ne!(next_card.id, card.id);
    assert_ne!(next_card.request_id, card.request_id);
    assert_ne!(next_card.elicitation_id, card.elicitation_id);
    let rows = turn_cards(&rig).unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        rows.iter()
            .filter(|row| row.state == "pending")
            .collect::<Vec<_>>(),
        [&next_card]
    );
    assert_eq!(chat.status(&run).await.unwrap()["state"], "cancelled");
    assert_eq!(chat.approval_state(&card).unwrap(), "withdrawn");
    chat.assert_only_open(&next_card);
});
