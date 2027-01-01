use super::*;

fn payment_run(model: &str) -> Run {
    use cortexkit_role_routing::select::{RouteRef, RunnerRef};
    let (provider, name) = model.split_once('/').unwrap();
    let route = RouteRef::new(provider, name);
    Run {
        id: "run".into(),
        choice: Choice {
            select: SelectAnswer::new("decision", route.clone(), RunnerRef::new("broca", route), 1000, 100, 1000, "fixture"),
            model: model.into(),
            frozen: FrozenRow::default(),
            earlier: Default::default(),
            trust_id: None,
            entry: None,
            describe: RoleDescribe::new(vec![], false)
                .with_capability("report_outcomes")
                .with_capability("observe_credential_refused"),
            account: Some(serde_json::from_value(json!({
                "admission":{"id":"admission","state":"admitted"},
                "account":{"provider":provider,"method":"apikey","account_id":"a","credential_id":"apikey:a"},
                "pin":{"id":"pin","generation":1,"affinity_expires_at_ms":1000,"admission_valid_until_ms":1000,"lease_valid_until_ms":1000,"mode":"admit"},
                "reason":{"code":"headroom","decision_id":"decision","policy_version":"test","quota_age_band":"fresh"}
            })).unwrap()),
            refusal: None,
        },
        finished: false,
        dispatched: 1,
        input: vec![],
        output: vec![],
        costs: vec![],
        error: None,
        credential_refusal_proof: None,
        report_queued: false,
        renewals: 0,
        renewing: false,
        renew_at_ms: 1000,
        renew_failed: false,
        reset_at_ms: None,
        unmeasured_attempt: false,
        cleanup_admissions: vec![],
        renewal_refusal: None,
    }
}

fn payment_reply(code: &str) -> ProviderReply {
    crate::system_one::openai_decisions::http_error(
        &url::Url::parse("https://api.openai.com/v1/decisions").unwrap(),
        429,
        Some(123),
        json!({"error":{"code":code}}).to_string().as_bytes(),
    )
}

#[test]
fn losing_payment_error_cannot_queue_a_refusal_or_change_the_winner() {
    for code in ["credit_balance_exhausted", "insufficient_quota"] {
        let reply = payment_reply(code);
        let ProviderReply::ClassifiedError {
            error,
            credential_refusal_proof,
            ..
        } = &reply
        else {
            panic!("expected classified payment response")
        };
        assert_eq!(
            credential_refusal_proof.is_some(),
            code == "credit_balance_exhausted"
        );
        let mut run = payment_run(OPENAI_DECISIONS);
        run.choice.describe = run.choice.describe.with_capability("report_usage_run_id");
        run.note_error(
            ItemError::for_code(errors::AUTH_FAILED, "the winning sign-in failure"),
            None,
        );
        let (observation, proof) =
            attempt_observation(&mut run, OPENAI_DECISIONS, &reply, Some(error), 1, 200);
        let mut journal = Journal::default();
        journal.observe(observation.unwrap());
        run.note_error(error.clone(), proof);
        assert_eq!(journal.outbox.len(), 1);
        let params = &journal.outbox[0].params;
        assert_eq!(params["kind"], "attempt");
        for field in ["credential_id", "provider_code", "resets_at_ms"] {
            assert!(params.get(field).is_none());
        }
        let saved = json!(run);
        assert!(saved.get("credential_refusal_proof").is_none());
        let run: Run = serde_json::from_value(saved).unwrap();
        assert!(!run.proven_payment());
        assert_eq!(run.reset_at_ms, None);
        let report = json!(finished_report(&run, None, false));
        assert_eq!(report["runner_code"], "auth_failed");
        assert_eq!(report["refusal_class"], "credential_refused");
        assert!(report.get("reset_at_ms").is_none());
    }
}

#[test]
fn payment_writer_saves_and_replaces_proof_with_its_error() {
    let failure = ItemError::for_code(errors::ACCOUNT_NOT_ENTITLED, "provider denied payment");
    for (model, proof) in [
        (
            OPENAI_DECISIONS,
            CredentialRefusalProof::OpenAiPrepaidCredit,
        ),
        (CLEF, CredentialRefusalProof::WorkersAiEntitlement),
    ] {
        let mut fresh = payment_run(model);
        let mut old = payment_run(model);
        fresh.note_error(failure.clone(), Some(proof));
        old.note_error(failure.clone(), None);
        assert!(fresh.proven_payment());
        let mut value = json!(fresh);
        let old = json!(old);
        assert_eq!(value["error"], json!(failure));
        assert_eq!(value["credential_refusal_proof"], json!(proof));
        let mut loaded: Run = serde_json::from_value(value.clone()).unwrap();
        assert!(loaded.proven_payment());
        assert_eq!(
            value
                .as_object_mut()
                .unwrap()
                .remove("credential_refusal_proof"),
            Some(json!(proof))
        );
        assert_eq!(value, old);
        loaded.note_error(
            ItemError::for_code(errors::AUTH_FAILED, "losing sign-in"),
            None,
        );
        assert_eq!(json!(loaded), json!(fresh));

        // A stale proof attached to a different error is replaced or cleared with that error.
        value["error"] = json!(ItemError::for_code(
            errors::PROVIDER_ERROR,
            "earlier failure"
        ));
        let stale = match proof {
            CredentialRefusalProof::OpenAiPrepaidCredit => {
                CredentialRefusalProof::WorkersAiEntitlement
            }
            CredentialRefusalProof::WorkersAiEntitlement => {
                CredentialRefusalProof::OpenAiPrepaidCredit
            }
        };
        value["credential_refusal_proof"] = json!(stale);
        for new_proof in [None, Some(proof)] {
            let mut loaded: Run = serde_json::from_value(value.clone()).unwrap();
            assert!(!loaded.proven_payment());
            assert_eq!(json!(loaded), value);
            loaded.note_error(failure.clone(), new_proof);
            let saved = json!(loaded);
            let reloaded: Run = serde_json::from_value(saved.clone()).unwrap();
            assert_eq!(reloaded.credential_refusal_proof, new_proof);
            assert_eq!(
                saved,
                if new_proof.is_some() {
                    json!(fresh)
                } else {
                    old.clone()
                }
            );
        }
    }
}

#[test]
fn payment_fallback_reporting_uses_the_runs_own_full_item_error() {
    use CredentialRefusalProof::OpenAiPrepaidCredit;
    let payment = ItemError::for_code(errors::ACCOUNT_NOT_ENTITLED, "provider denied payment");
    let different = ItemError::for_code(errors::ACCOUNT_NOT_ENTITLED, "another payment failure");
    let auth = ItemError::for_code(errors::AUTH_FAILED, "provider denied sign-in");
    for (own, proof, chosen, refusal, reset) in [
        (
            &payment,
            Some(OpenAiPrepaidCredit),
            &different,
            false,
            false,
        ),
        (&payment, None, &auth, false, false),
        (&auth, None, &auth, true, true),
        (&payment, Some(OpenAiPrepaidCredit), &payment, true, true),
    ] {
        let mut run = payment_run(OPENAI_DECISIONS);
        run.note_error(own.clone(), proof);
        run.reset_at_ms = Some(999);
        let batch = StoredBatch {
            model: OPENAI_DECISIONS.into(),
            scope: None,
            identity: String::new(),
            args_digest: String::new(),
            frozen_row: String::new(),
            trust_id: None,
            ceiling_nanos: None,
            spent_nanos: 0,
            admitted_at_ms: 0,
            running: false,
            outcomes: vec![StoredOutcome {
                index: 0,
                outcome: Outcome::Failed(classify::stored_error_json(
                    chosen,
                    Some(ItemSpend::Nothing),
                )),
                input_tokens: None,
                output_tokens: None,
            }],
        };
        let report = json!(finished_report(&run, Some(&batch), false));
        assert_eq!(report["outcome"], "failed");
        assert_eq!(report["runner_code"], chosen.code);
        assert_eq!(
            report.get("refusal_class"),
            refusal.then(|| json!("credential_refused")).as_ref()
        );
        assert_eq!(
            report.get("reset_at_ms"),
            reset.then(|| json!(999)).as_ref()
        );
        assert_eq!(run.proven_payment(), proof.is_some());
        let loaded: Run = serde_json::from_value(json!(run)).unwrap();
        assert_eq!(loaded.credential_refusal_proof, proof);
        assert_eq!(json!(finished_report(&loaded, Some(&batch), false)), report);
    }
}

#[test]
fn payment_reader_keeps_but_ignores_saved_contradictions() {
    use CredentialRefusalProof::{OpenAiPrepaidCredit, WorkersAiEntitlement};
    for (model, proof, code, refusal, reset) in [
        (
            CLEF,
            OpenAiPrepaidCredit,
            errors::ACCOUNT_NOT_ENTITLED,
            false,
            false,
        ),
        (
            OPENAI_DECISIONS,
            WorkersAiEntitlement,
            errors::ACCOUNT_NOT_ENTITLED,
            false,
            false,
        ),
        (CLEF, WorkersAiEntitlement, errors::AUTH_FAILED, true, true),
        (
            CLEF,
            WorkersAiEntitlement,
            errors::ACCOUNT_LIMIT_EXHAUSTED,
            false,
            true,
        ),
        (
            CLEF,
            WorkersAiEntitlement,
            errors::PROVIDER_ERROR,
            false,
            true,
        ),
    ] {
        let mut run = payment_run(model);
        run.choice.describe = run.choice.describe.with_capability("report_usage_run_id");
        run.note_error(ItemError::for_code(code, "fixture"), None);
        run.reset_at_ms = Some(123);
        let mut value = json!(run);
        value["credential_refusal_proof"] = json!(proof);
        let loaded: Run = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(json!(loaded), value);
        let report = json!(finished_report(&loaded, None, false));
        assert_eq!(report["runner_code"], code);
        assert_eq!(
            report.get("refusal_class"),
            refusal.then(|| json!("credential_refused")).as_ref()
        );
        assert_eq!(
            report.get("reset_at_ms"),
            reset.then(|| json!(123)).as_ref()
        );
        let journal = Journal {
            runs: vec![loaded],
            ..Default::default()
        };
        assert_eq!(reselection_due(&journal, false), refusal);
    }
}

#[test]
fn rollback_reader_accepts_journal_row_with_proof() {
    // The run row from the rollback reader uses Serde’s default handling for unknown members.
    #[derive(Serialize, Deserialize)]
    struct RollbackRun {
        id: String,
        choice: Choice,
        finished: bool,
        dispatched: usize,
        input: Vec<Option<u64>>,
        output: Vec<Option<u64>>,
        costs: Vec<Option<u64>>,
        error: Option<ItemError>,
        report_queued: bool,
        renewals: u64,
        renewing: bool,
        renew_at_ms: u64,
        renew_failed: bool,
        reset_at_ms: Option<u64>,
        unmeasured_attempt: bool,
        #[serde(default)]
        cleanup_admissions: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        renewal_refusal: Option<Value>,
    }
    let mut run = payment_run(OPENAI_DECISIONS);
    run.note_error(
        ItemError::for_code(
            errors::ACCOUNT_NOT_ENTITLED,
            "provider denied prepaid credit",
        ),
        Some(CredentialRefusalProof::OpenAiPrepaidCredit),
    );
    let mut current = json!(run);
    let reverted: RollbackRun = serde_json::from_value(current.clone()).unwrap();
    assert!(current
        .as_object_mut()
        .unwrap()
        .remove("credential_refusal_proof")
        .is_some());
    assert_eq!(json!(reverted), current);
}
