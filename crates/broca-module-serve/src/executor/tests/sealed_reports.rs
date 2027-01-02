use super::*;
use broca_module_serve::account_routing::{RoutingClient, RunReporter};
use broca_session_loop::{shared::ActorWriter, writer::Writer};
use broca_session_store::{
    record::{Pause, Record, RunEnd},
    synthetic::{Runs, Shape},
};

/// Sealing the ledger can remove the start of a running turn from memory before
/// the provider refuses a later step. Compare the reports with and without a seal.
async fn terminal_after_cut(seal: bool, pause: bool) {
    let mut session = store_session().await;
    let mut fixture = Runs::new(&Shape::production(6), 0);
    let id = "routed-turn";
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let routing = Arc::new(TerminalRouting {
        reports: Default::default(),
        supported: true,
    });
    let selection: broca_core::AuthSelection = serde_json::from_value(serde_json::json!({
        "auth_method":"apikey", "credential_id":"example-key",
        "account_decision":{"path":"routed", "admission_id":"example-admission"}
    }))
    .unwrap();
    let reporter = RunReporter::start_for_decision(
        Arc::new(RoutingClient::new(routing.clone(), Default::default())),
        selection.account_decision.as_ref().unwrap(),
        id.into(),
        None,
        writer.durable_head(),
        Some(writer.session_id()),
    )
    .unwrap();
    let execute = async move {
        let first = report_start(&writer, id);
        assert_eq!(first, Some(writer.next_seq()));
        for batch in fixture
            .start(id)
            .into_iter()
            .chain(fixture.tool_step(id, 1, 1))
        {
            writer.append(&batch, true).await.unwrap();
        }
        if seal {
            writer.seal_ledger(&Default::default(), 100).await.unwrap();
        }
        let mut failure = err_with_status(Some(if pause { 401 } else { 400 }));
        if !pause {
            // Only the provider's own proof of an empty balance counts against the key.
            reporter.attempt_recorded_on(
                writer.next_seq() - 1,
                &refused_for_an_empty_balance(),
                Some(&selection),
            );
        }
        let code = if pause {
            "invalid_api_key"
        } else {
            "billing_exhausted"
        };
        failure.provider_code = Some(code.into());
        if !pause {
            failure.class = ErrorClass::Permanent;
        }
        let error = Some(serde_json::to_value(&failure).unwrap().into());
        let terminal = if pause {
            Record::Pause(Pause {
                run_id: id.into(),
                reason: PauseReason::AuthRequired,
                ts_ms: Some(101),
                error,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            })
        } else {
            Record::RunEnd(RunEnd {
                run_id: id.into(),
                reason: RunFinishReason::Error,
                ts_ms: Some(101),
                error,
                usage: None,
                retries_used: 0,
                interrupt_reason: None,
            })
        };
        let terminal_seq = writer.append(&[terminal], true).await.unwrap();
        let run = writer.operations().run.as_ref().unwrap();
        assert_eq!(run.end_error.as_ref().unwrap()["provider_code"], code);
        let after = report_start(&writer, id);
        assert_eq!(after.is_some(), pause);
        assert!(store_terminal_error(&writer, id, after).await.is_none());
        assert!(store_terminal_error(&writer, "another-turn", first)
            .await
            .is_none());
        let outcome = if pause {
            run_outcome(
                RunFinishReason::Interrupted,
                Some(PauseReason::AuthRequired),
            )
        } else {
            run_outcome(RunFinishReason::Error, None)
        };
        let reported = report_routed_terminal_error(
            &reporter,
            Some(&selection),
            &outcome,
            store_terminal_error(&writer, id, first),
            terminal_seq,
        )
        .await
        .expect("routed terminal");
        if !pause {
            reporter.finish(terminal_seq, RunFinishReason::Error);
        }
        drop(reporter);
        if seal {
            // A second seal advances the log, but cannot make the previous
            // execution's pause or end reportable again.
            writer.seal_ledger(&Default::default(), 102).await.unwrap();
            assert!(writer.next_seq() > terminal_seq + 1);
            assert!(store_terminal_error(&writer, id, after).await.is_none());
        }
        (reported, code, terminal_seq)
    };
    let serve = async {
        while let Some(request) = link.next().await {
            link.serve(&mut session, request).await;
        }
    };
    let ((reported, code, seq), ()) = tokio::join!(execute, serve);
    assert_eq!(session.kept_run_start(id).is_none(), seal);
    broca_test_support::wait_until("all terminal observations", || async {
        if Arc::strong_count(&routing) == 1 {
            Ok(())
        } else {
            Err("reporter still running".into())
        }
    })
    .await;
    let reports = routing.reports.lock().unwrap();
    let kinds: Vec<_> = reports
        .iter()
        .map(|r| r["kind"].as_str().unwrap())
        .collect();
    let expected = if pause {
        vec!["credential_refused"]
    } else {
        vec!["attempt", "credential_refused", "run_finished"]
    };
    assert_eq!(kinds, expected, "sealed={seal}");
    let refused = &reports[usize::from(!pause)];
    assert_eq!(refused["provider_code"], code);
    assert_eq!(refused["credential_id"], "example-key");
    assert_eq!(refused["admission_id"], "example-admission");
    assert_eq!(
        refused["event_id"],
        format!("{}:{seq}:credential_refused", session.session_id())
    );
    assert_eq!(
        reported.as_ref().and_then(|e| e.provider_code.as_deref()),
        Some(code),
        "sealed={seal}"
    );
}

/// A request that Anthropic refused before any work, because the key's prepaid balance is empty.
fn refused_for_an_empty_balance() -> broca_protocol::ModelAttempt {
    let mut attempt: broca_protocol::ModelAttempt = serde_json::from_value(serde_json::json!({
        "attempt":0, "request_body_len":10, "request_body_sha256":"aa", "http_status":400,
        "response_body_len":0, "response_body_sha256":"bb", "ts_ms":100, "sent_at_ms":100,
        "transport":"https", "outcome":"http_error"
    }))
    .unwrap();
    attempt.account_observation.failure_received_at_ms = Some(100);
    attempt.account_observation.empty_balance_proof =
        Some(broca_protocol::provider::EmptyBalanceProof::Anthropic);
    attempt
}

#[tokio::test]
async fn account_report_sees_a_billing_refusal_after_sealing() {
    terminal_after_cut(false, false).await;
    terminal_after_cut(true, false).await;
}

#[tokio::test]
async fn account_report_sees_a_key_refusal_after_sealing() {
    terminal_after_cut(false, true).await;
    terminal_after_cut(true, true).await;
}
