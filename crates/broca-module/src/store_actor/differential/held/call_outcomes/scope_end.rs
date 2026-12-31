//! A chat whose scope ends while a provider holds one of its calls. The runner closes the call, and
//! its provider is asked to stop working on it.

use super::super::cancel::Withdrawals;
use super::*;
use crate::held_withdrawals::HeldWithdrawals;
use crate::late_results_store::LateResultsStore;
use broca_core::tool_plane::LateResultRegistration;
use tokio_util::sync::CancellationToken;

mod session_hold;

struct Ended {
    side: Side,
    db: Arc<LateResultsStore>,
    transport: Arc<Withdrawals>,
    withdrawals: Arc<HeldWithdrawals>,
}

impl Ended {
    /// A run of three parallel calls: `held` has no answer, `late` was held too and has got its
    /// late result, and the third can't be sent because the scope is gone. Without `asks` the
    /// provider isn't asked to stop, as if broca stopped before it could: the withdrawals have no
    /// store to read the chat's plan from. The first withdrawals are refused with `refusals`.
    async fn new(asks: bool, refusals: &[&'static str]) -> Self {
        let side = Side::scripted(
            Cipher::None,
            Script::new(
                &[
                    ("held", Answer::Held),
                    ("late", Answer::Held),
                    ("unsent", Answer::ScopeGone),
                ],
                &["unsent"],
            ),
            vec![
                calls_step(&[("held", "read"), ("late", "read"), ("unsent", "read")]),
                super::super::super::super::tests::text_step("next", "done"),
            ],
        )
        .await;
        *side.executor.tools.5.lock().unwrap() = Some(LiveHeld {
            slots: side.executor.slots.clone(),
            sibling: RunCut::default(),
        });
        let db = Arc::new(LateResultsStore::open(&side.dir.join("late-results.db")).unwrap());
        let transport = Arc::new(Withdrawals::default());
        transport.1.lock().unwrap().extend(refusals);
        let withdrawals = HeldWithdrawals::new(db.clone(), transport.clone());
        withdrawals.bind_stopping_signal(CancellationToken::new());
        if asks {
            withdrawals.with_store_runtime(side.registry.store_runtime().unwrap());
        }
        side.executor.slots.with_withdrawals(withdrawals.clone());

        let mut request = planned_request(json!([{"type": "step_count", "n": 9}]));
        request.principal = Some(owner());
        request.scope = super::super::super::head_scope(owner());
        side.send_with_plan(request, false).await;
        side.script().all_sent(&["held", "late", "unsent"]).await;
        broca_test_support::wait_until("the provider holds two calls", || async {
            let status = side.status().await;
            match status["held_calls"].as_array().map_or(0, Vec::len) {
                2 => Ok(()),
                _ => Err(status.to_string()),
            }
        })
        .await;
        let calls = ["held", "late"].map(|id| {
            let call_key = side.script().sent_key(id);
            LateResultRegistration {
                lineage: call_key.rsplit_once(':').unwrap().0.into(),
                call_key,
                module: "tools".into(),
                bind: side.key.clone(),
                scope: None,
                routed: false,
            }
        });
        db.register_calls(&calls).unwrap();
        let late = ToolResult {
            tool_call_id: ToolCallId("late".into()),
            output: ToolOutput::Text {
                text: "in time".into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        };
        let stored = side.executor.slots.deposit(
            &side.key,
            &late.tool_call_id,
            &calls[1].call_key,
            late.clone(),
        );
        broca_test_support::wait_for("the late result is stored", stored, String::new)
            .await
            .unwrap();

        side.script().let_answer("unsent");
        broca_test_support::wait_until("the run ends with its scope", || async {
            let status = side.status().await;
            match status["state"] == "error" {
                true => Ok(()),
                false => Err(status.to_string()),
            }
        })
        .await;
        side.idle().await;
        Self {
            side,
            db,
            transport,
            withdrawals,
        }
    }

    fn asked(&self) -> Vec<String> {
        let asked = self.transport.0.lock().unwrap();
        asked.iter().map(|(key, _)| key.clone()).collect()
    }

    fn state(&self, id: &str) -> Option<(String, u32)> {
        let key = self.side.script().sent_key(id);
        self.db.withdrawal_state("tools", &key).unwrap()
    }
}

/// Only the provider of the call without an answer is asked, and only once, also by the recovery
/// of a later start. No call is sent again.
#[tokio::test]
async fn a_held_call_closed_by_the_end_of_its_scope_is_withdrawn_once() {
    let ended = Ended::new(true, &[]).await;
    broca_test_support::wait_until("the provider was asked", || async {
        match ended.state("held") {
            Some((state, 1)) if state == "done" => Ok(()),
            other => Err(format!("{other:?} {}", ended.withdrawals.health())),
        }
    })
    .await;
    let held = [ended.side.script().sent_key("held")];
    assert_eq!(ended.asked(), held);
    assert_eq!(ended.state("late"), Some(("watching".into(), 0)));

    ended.withdrawals.recover().await.unwrap();
    assert_eq!(ended.asked(), held);
    assert_eq!(ended.state("late"), None, "it can never owe one");
    let sent = ended.side.script().dispatched.lock().unwrap().len();
    assert_eq!(sent, 3);
    assert!(ended.side.registry.stop_and_seal().await);
}

/// broca stops after the run ended and before it could ask the provider. The next start does.
#[tokio::test]
async fn a_withdrawal_owed_since_the_scopes_end_survives_a_restart() {
    let ended = Ended::new(false, &[]).await;
    assert!(ended.asked().is_empty());
    assert_eq!(ended.state("held"), Some(("pending".into(), 0)));

    let db = Arc::new(LateResultsStore::open(ended.db.path()).unwrap());
    let withdrawals = HeldWithdrawals::new(db, ended.transport.clone());
    withdrawals.bind_stopping_signal(CancellationToken::new());
    withdrawals.with_store_runtime(ended.side.registry.store_runtime().unwrap());
    withdrawals.recover().await.unwrap();
    assert_eq!(ended.asked(), [ended.side.script().sent_key("held")]);
    assert_eq!(ended.state("held"), Some(("done".into(), 1)));
    assert!(ended.side.registry.stop_and_seal().await);
}

/// Right after a scope's end the daemon opens no route under it, so the provider can't be asked. It
/// is asked when the chat runs again, which its owner can only have it do with the scope reopened.
#[tokio::test]
async fn a_withdrawal_refused_at_the_scopes_end_goes_out_when_the_chat_runs_again() {
    let ended = Ended::new(true, &["scope_ended"]).await;
    broca_test_support::wait_until("the refused withdrawal stays owed", || async {
        match (ended.asked().len(), ended.state("held")) {
            (1, Some((state, 0))) if state == "pending" => Ok(()),
            other => Err(format!("{other:?} {}", ended.withdrawals.health())),
        }
    })
    .await;
    assert_eq!(ended.withdrawals.health()["scope_gone"], 0);

    let mut scope = super::super::super::head_scope(owner());
    let broca_protocol::SendScope::Stamped(reopened) = &mut scope else {
        unreachable!("the rig's scope is stamped");
    };
    reopened.scope.scope_epoch += 1;
    let mut request = request("go on");
    request.tools = None;
    request.principal = Some(owner());
    request.scope = scope;
    let sent = ended.side.registry.route_submission(
        &ended.side.key,
        crate::session_cmd::ActorSend {
            opening_agent_id: None,
            list_wait: Default::default(),
            session_class: None,
            retention: None,
            stop_sequences_named: false,
            conversation_key: None,
            title: None,
            run_id: Some(RunId("r2".into())),
            request: Box::new(request),
            kind: RunKind::FreshOrResume,
            key: SendKey::Minted,
            skip_materialization: false,
            delivery: broca_protocol::Delivery::Queue,
            plan: None,
            order: None,
        },
    );
    let sent = sent.await.unwrap();
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    broca_test_support::wait_until("the provider was asked again", || async {
        match ended.state("held") {
            Some((state, 1)) if state == "done" => Ok(()),
            other => Err(format!("{other:?} {}", ended.withdrawals.health())),
        }
    })
    .await;
    let held = ended.side.script().sent_key("held");
    assert_eq!(ended.asked(), [held.clone(), held]);
    ended.side.idle().await;
    assert!(ended.side.registry.stop_and_seal().await);
}

/// broca is killed after a run gave up its scope and before it closed the call that a provider
/// still held. Opening the chat ends the run with its scope and has the call withdrawn, though its
/// late result never comes, and though the account may be signed out by then. A read of the closed
/// chat has it opened first, rather than showing a run that waits.
#[tokio::test]
async fn opening_a_chat_whose_run_gave_up_its_scope_ends_the_run() {
    use broca_session_store::backend::{LocalBackend, SessionAddr};

    for signed_out in [false, true] {
        let side = Side::scripted(
            Cipher::None,
            Script::new(
                &[("held", Answer::Held), ("unsent", Answer::ScopeGone)],
                &["unsent"],
            ),
            vec![calls_step(&[("held", "read"), ("unsent", "read")])],
        )
        .await;
        let mut request = planned_request(json!([{"type": "step_count", "n": 9}]));
        request.principal = Some(owner());
        request.scope = super::super::super::head_scope(owner());
        side.send_with_plan(request, false).await;
        side.script().all_sent(&["held", "unsent"]).await;
        broca_test_support::wait_until("the provider holds the call", || async {
            let status = side.status().await;
            match status["held_calls"].as_array().map_or(0, Vec::len) {
                1 => Ok(()),
                _ => Err(status.to_string()),
            }
        })
        .await;
        // The store as it is while both calls wait, to which the refusal is added below.
        let killed = side.restarted().await;
        side.script().let_answer("unsent");
        broca_test_support::wait_until("the run ends with its scope", || async {
            let status = side.status().await;
            match status["state"] == "error" {
                true => Ok(()),
                false => Err(status.to_string()),
            }
        })
        .await;
        let refusal: Vec<Record> = side
            .records()
            .await
            .into_iter()
            .filter(|record| match record {
                Record::ToolReply(reply) => reply.result.tool_call_id.0 == "unsent",
                Record::ToolOutcome(outcome) => outcome.tool_call_id.0 == "unsent",
                _ => false,
            })
            .collect();
        assert_eq!(refusal.len(), 2);
        let runtime = killed.registry.store_runtime().unwrap();
        let class = runtime.class_of(&killed.key).unwrap().unwrap();
        let mut session = Session::load(
            LocalBackend::new(class.store_root(&killed.dir)),
            SessionAddr(broca_core::session_addr(&killed.key)),
            &crate::store_open::triple(&killed.key),
            runtime.deployment(),
        )
        .await
        .unwrap();
        Writer::append(&mut session, &refusal, true).await.unwrap();
        assert!(crate::store_actor::recovery_changes_reads(
            &session.operations
        ));
        drop(session);

        let held = side.script().sent_key("held");
        let db = Arc::new(LateResultsStore::open(&killed.dir.join("late-results.db")).unwrap());
        db.register_calls(&[LateResultRegistration {
            lineage: held.rsplit_once(':').unwrap().0.into(),
            call_key: held.clone(),
            module: "tools".into(),
            bind: killed.key.clone(),
            scope: None,
            routed: false,
        }])
        .unwrap();
        let transport = Arc::new(Withdrawals::default());
        let withdrawals = HeldWithdrawals::new(db.clone(), transport.clone());
        withdrawals.bind_stopping_signal(CancellationToken::new());
        withdrawals.with_store_runtime(runtime.clone());
        killed.executor.slots.with_withdrawals(withdrawals.clone());
        killed
            .executor
            .signed_out
            .store(signed_out, Ordering::SeqCst);

        assert!(killed.registry.slot_state(&killed.key).is_none());
        broca_test_support::wait_until("opening the chat ends its run", || async {
            let status = killed.status().await;
            match status["state"] == "error" {
                true => Ok(()),
                false => Err(status.to_string()),
            }
        })
        .await;
        let status = killed.status().await;
        assert_eq!(status["error"]["provider_code"], "scope_ended", "{status}");
        killed.idle().await;
        broca_test_support::wait_until("the provider was asked to stop", || async {
            match db.withdrawal_state("tools", &held).unwrap() {
                Some((state, 1)) if state == "done" => Ok(()),
                other => Err(format!("{other:?} {}", withdrawals.health())),
            }
        })
        .await;
        let sent = side.script().dispatched.lock().unwrap().len();
        assert_eq!(sent, 2, "no call is sent again");
        assert!(killed.executor.provider.inner.calls().is_empty());
        assert!(killed.registry.stop_and_seal().await);
        assert!(side.registry.stop_and_seal().await);
    }
}
