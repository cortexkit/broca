use super::*;
use broca_records::{PaidCreditDetails, PaidCredits};
use broca_session_store::record::{AuthRefrozen, Warmed};

cipher_tests!(
    idle_warm_credits_follow_the_request_across_a_later_refreeze,
    a_refresh_charges_the_account_that_actually_sent_it,
    a_refresh_cannot_borrow_a_later_subscriptions_expiry_exemption,
    manual_warm_credit_details_do_not_require_a_reservation,
    a_fresh_run_without_an_attempt_cannot_warm_the_preceding_run,
);

fn selection(marked: bool, admission_id: &str) -> serde_json::Value {
    let mut selection = json!({
        "credential_id": "oauth:anthropic:synthetic",
        "account_ref": "synthetic",
        "account_decision": {"path": "routed", "admission_id": admission_id},
    });
    if marked {
        selection["account_decision"]["paid_credits"] = json!(true);
    }
    selection
}

fn finished_history(marked: bool, admission_id: &str) -> Converted {
    finished_history_at(marked, admission_id, crate::actor::epoch_ms())
}

fn finished_history_at(marked: bool, admission_id: &str, now: u64) -> Converted {
    let mut history = converted_at("finished-head", now);
    let start = history
        .records
        .iter_mut()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    start.auth_selection = Some(selection(marked, admission_id));
    history
}

async fn recorded_warms(actor: &StoreActor<LocalBackend>) -> Vec<(u64, Warmed)> {
    actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| match record {
            Record::Warmed(warm) => Some((seq, warm)),
            _ => None,
        })
        .collect()
}

async fn a_refresh_charges_the_account_that_actually_sent_it(cipher: Cipher) {
    const SENT_AT: u64 = 1_798_366_400_000;
    for (automatic, marked) in [(false, true), (false, false), (true, true), (true, false)] {
        let side = super::super::super::side(cipher).await;
        let mut history = finished_history_at(marked, "r1", SENT_AT);
        for record in &mut history.records {
            if let Record::RunStart(start) = record {
                start.auth_selection.as_mut().unwrap()["resolved_credential_id"] =
                    json!("oauth:anthropic:original-key");
            }
        }
        let end = history
            .records
            .iter()
            .position(|row| matches!(row, Record::RunEnd(_)))
            .unwrap();
        let mut other = selection(!marked, "r1");
        other["credential_id"] = json!("oauth:anthropic:later");
        other["account_ref"] = json!("later");
        other["resolved_credential_id"] = json!("oauth:anthropic:later-key");
        history.records.insert(
            end,
            Record::AuthRefrozen(AuthRefrozen {
                run_id: "r1".into(),
                ts_ms: None,
                auth_selection: other.clone(),
                replaces: None,
            }),
        );
        let clock = Arc::new(AtomicU64::new(SENT_AT));
        let executor = Arc::new(Warming {
            clock: Some(clock.clone()),
            paid: marked,
            ..Default::default()
        });
        let mut actor = head(&side, cipher, executor.clone(), history, clock.clone()).await;
        let outcome = if automatic {
            clock.store(actor.idle_warm_due().await.unwrap(), Ordering::SeqCst);
            warm(&mut actor).await
        } else {
            manual_warm(&mut actor).await
        };
        assert!(matches!(outcome, crate::actor::WarmOutcome::Warmed(_)));
        let segment = reopened_warm_segments(actor, &side, cipher, executor.clone()).await;
        let [segment] = segment.as_slice() else {
            panic!("expected one refresh");
        };
        assert_eq!(executor.sent.lock().unwrap().len(), 1);
        assert_eq!(segment.paid_credits, marked.then_some(PaidCredits));
        assert_eq!(segment.provider_paid_credits, None);
        assert_eq!(segment.account_decision.as_deref(), Some("routed"));
        assert_eq!(segment.run_id.0, "r1");
        assert_eq!(segment.usage.input_tokens, Some(3));
        assert_eq!(segment.usage.cached_input_tokens, Some(1000));
        assert!(!segment.usage_in_attempts);
        let fact = serde_json::to_value(segment).unwrap();
        assert_eq!(
            fact.get("paid_credits"),
            marked.then_some(json!(true)).as_ref()
        );
        assert!(fact.get("provider_paid_credits").is_none());
        assert_eq!(
            segment.admission_id.as_deref(),
            marked.then_some("warm-example")
        );
        {
            let configs = executor.warm_configs.lock().unwrap();
            assert_eq!(configs.len(), 1);
            let selected = configs[0].auth_selection.as_ref().unwrap();
            let sent = serde_json::to_value(selected).unwrap();
            assert_eq!(sent["account_ref"], "synthetic");
            assert_eq!(sent["account_decision"]["path"], "routed");
            assert_eq!(sent["account_decision"]["admission_id"], "r1");
            assert_eq!(
                sent["account_decision"].get("paid_credits"),
                marked.then_some(json!(true)).as_ref()
            );
            assert_eq!(selected.credential_id, "oauth:anthropic:synthetic");
            assert_eq!(
                segment.auth_selection.as_deref(),
                Some(selected.credential_id.as_str())
            );
            assert_eq!(segment.account_ref, selected.account_ref);
            assert_eq!(
                selected.resolved_credential_id.as_deref(),
                Some("oauth:anthropic:original-key")
            );
            assert_eq!(
                segment.resolved_credential_id,
                selected.resolved_credential_id
            );
            if automatic {
                let quotas = executor.quota_configs.lock().unwrap();
                assert_eq!(quotas.len(), 1);
                assert_eq!(quotas[0].auth_selection.as_ref(), Some(selected));
            } else {
                assert_eq!(segment.pricing_at_ms, Some(SENT_AT));
                assert_eq!(segment.occurred_at_ms, Some(SENT_AT));
                if marked && cipher == Cipher::None {
                    if let Some(dir) = std::env::var_os("BROCA_REFRESH_PAYER_SAMPLES") {
                        let dir = std::path::PathBuf::from(dir);
                        let selections = json!({"later": other, "sent": sent});
                        std::fs::write(dir.join("selections.json"), selections.to_string())
                            .unwrap();
                        std::fs::write(
                            dir.join("warm-fact.json"),
                            serde_json::to_vec(segment).unwrap(),
                        )
                        .unwrap();
                    }
                }
            }
        }
        side.registry.stop_and_seal().await;
    }
}

async fn a_refresh_cannot_borrow_a_later_subscriptions_expiry_exemption(cipher: Cipher) {
    let side = super::super::super::side(cipher).await;
    let mut history = finished_history(false, "r1");
    let end = history
        .records
        .iter()
        .position(|row| matches!(row, Record::RunEnd(_)))
        .unwrap();
    // The later account has not made a request. The expired prefix is still the earlier one's.
    history.records.insert(
        end,
        Record::AuthRefrozen(AuthRefrozen {
            run_id: "r1".into(),
            ts_ms: None,
            auth_selection: json!({"credential_id":"chatgpt:openai:later"}),
            replaces: None,
        }),
    );
    let executor = Arc::new(Warming::default());
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms() + 7_200_000));
    let mut actor = head(&side, cipher, executor.clone(), history, clock).await;
    assert!(matches!(
        manual_warm(&mut actor).await,
        crate::actor::WarmOutcome::Refused(broca_wire::WarmRefusal {
            detail: broca_wire::WarmRefusalDetail::CacheExpired { .. },
            ..
        })
    ));
    assert!(executor.sent.lock().unwrap().is_empty());
    assert!(recorded_warms(&actor).await.is_empty());
    side.registry.stop_and_seal().await;
}

/// Export only after reopening the session; then read the result after reopening SQLite too.
async fn reopened_warm_segments(
    actor: StoreActor<LocalBackend>,
    side: &super::super::super::Side,
    cipher: Cipher,
    executor: Arc<Warming>,
) -> Vec<broca_core::billing::SpendSegment> {
    let path = side.dir.join("warm-usage.sqlite");
    drop(broca_store::SqliteStore::open(&path).unwrap());
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE export_meta SET source_instance_id = ?1 WHERE id = 1",
            ["synthetic-refresh-payer"],
        )
        .unwrap();
    let index = Arc::new(broca_store::SqliteStore::open(&path).unwrap());
    let billing = crate::store_billing::StoreBilling { index };
    let actor = billing_recovery::reopen(actor, side, cipher, executor, billing.clone()).await;
    billing
        .insert(&actor.session, &bind(), &actor.parts, "r1")
        .await
        .unwrap();
    drop(actor);
    drop(billing);
    broca_store::SqliteStore::open(&path)
        .unwrap()
        .read_export_page(None, 1000)
        .unwrap()
        .facts
        .into_iter()
        .filter_map(|row| row.segment.as_session().filter(|s| s.warm).cloned())
        .collect()
}

async fn idle_warm_credits_follow_the_request_across_a_later_refreeze(cipher: Cipher) {
    for marked_at_send in [true, false] {
        let side = super::super::super::side(cipher).await;
        let mut history = finished_history(marked_at_send, "r1");
        let source = history
            .records
            .iter_mut()
            .rev()
            .find_map(|record| match record {
                Record::Attempt(attempt) => Some(attempt),
                _ => None,
            })
            .unwrap();
        // The source's provider statement belongs to its send, not to the warm.
        let mut details = source
            .billing
            .as_ref()
            .map_or_else(|| json!({}), |b| b.parse());
        details["provider_paid_credits"] = json!(true);
        source.billing = Some(details.into());
        let last_attempt = history
            .records
            .iter()
            .rposition(|r| matches!(r, Record::Attempt(_)))
            .unwrap();
        let end = history
            .records
            .iter()
            .position(|r| matches!(r, Record::RunEnd(_)))
            .unwrap();
        assert!(last_attempt < end);
        history.records.insert(
            end,
            Record::AuthRefrozen(AuthRefrozen {
                run_id: "r1".into(),
                ts_ms: None,
                auth_selection: selection(!marked_at_send, "r1"),
                replaces: None,
            }),
        );

        let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
        let executor = Arc::new(Warming {
            clock: Some(clock.clone()),
            ..Default::default()
        });
        let mut actor = head(&side, cipher, executor.clone(), history, clock.clone()).await;
        let run = actor.session.operations.run.as_ref().unwrap();
        assert_eq!(run.refrozen_auth, Some(selection(!marked_at_send, "r1")));
        clock.store(actor.idle_warm_due().await.unwrap(), Ordering::SeqCst);
        assert!(matches!(
            warm(&mut actor).await,
            crate::actor::WarmOutcome::Warmed(_)
        ));

        let records = recorded_warms(&actor).await;
        let [(seq, record)] = records.as_slice() else {
            panic!("expected one recorded refresh")
        };
        assert_eq!(record.run_id, "r1");
        assert_eq!(record.trigger.as_deref(), Some("keep_warm"));
        let expected = marked_at_send.then_some(PaidCredits);
        assert_eq!(
            PaidCreditDetails::from_billing(record.billing.as_ref()),
            PaidCreditDetails {
                paid_credits: expected,
                provider_paid_credits: None,
            }
        );
        let details = record.billing.as_ref().unwrap().parse();
        assert!(
            details["finished_at_ms"].is_u64(),
            "idle refreshes keep regular billing details"
        );
        assert!(details.get("admission_id").is_none());
        let segments = reopened_warm_segments(actor, &side, cipher, executor.clone()).await;
        let [segment] = segments.as_slice() else {
            panic!("expected one exported refresh")
        };
        assert_eq!(segment.segment_ordinal, *seq);
        assert_eq!(segment.paid_credits, expected);
        assert_eq!(segment.provider_paid_credits, None);
        assert_eq!(segment.admission_id, None);
        assert_eq!(segment.warm_outcome, None);
        assert_eq!(
            executor.sent.lock().unwrap().len(),
            1,
            "reopen makes no send"
        );
        side.registry.stop_and_seal().await;
    }
}

async fn manual_warm_credit_details_do_not_require_a_reservation(cipher: Cipher) {
    let second = broca_records::admission_id::second_admission_id("r1", 7);
    for (marked, statement, admission, count, expected_billing) in [
        (
            true,
            None,
            Some(second.as_str()),
            2,
            Some(json!({"paid_credits": true})),
        ),
        (
            false,
            Some(false),
            None,
            1,
            Some(json!({"provider_paid_credits": false})),
        ),
        (false, None, None, 1, None),
    ] {
        let side = super::super::super::side(cipher).await;
        let executor = Arc::new(Warming {
            provider_paid_credits: statement,
            ..Default::default()
        });
        let history = finished_history(marked, admission.unwrap_or("r1"));
        let mut actor = reopened(&side, history, cipher, executor.clone()).await;
        for _ in 0..count {
            assert!(matches!(
                manual_warm(&mut actor).await,
                crate::actor::WarmOutcome::Warmed(_)
            ));
        }
        let records = recorded_warms(&actor).await;
        let segments = reopened_warm_segments(actor, &side, cipher, executor.clone()).await;
        assert_eq!(records.len(), count);
        assert_eq!(segments.len(), count);
        let mut ids = std::collections::BTreeSet::new();
        for (seq, warm) in records {
            assert_eq!(warm.trigger, None);
            assert_eq!(
                warm.billing.as_ref().map(|details| details.parse()),
                expected_billing
            );
            let segment = segments.iter().find(|s| s.segment_ordinal == seq).unwrap();
            assert!(
                ids.insert(&segment.fact_id),
                "each refresh has its own fact id"
            );
            assert_eq!(segment.run_id.0, "r1");
            assert_eq!(segment.paid_credits, marked.then_some(PaidCredits));
            assert_eq!(segment.provider_paid_credits, statement);
            assert_eq!(segment.admission_id.as_deref(), admission);
            assert_eq!(segment.usage.cached_input_tokens, Some(1_000));
            assert_eq!(segment.warm_outcome, None);
        }
        assert_eq!(
            executor.sent.lock().unwrap().len(),
            count,
            "reopen makes no send"
        );
        side.registry.stop_and_seal().await;
    }
}

async fn manual_warm(actor: &mut StoreActor<LocalBackend>) -> crate::actor::WarmOutcome {
    let (reply, result) = tokio::sync::oneshot::channel();
    actor.warm(None, reply, false).await;
    finish_media(actor).await;
    if let Some(pending) = actor.warm.as_mut() {
        let sent = (&mut pending.task).await;
        actor.finish_warm(sent).await;
    }
    result.await.unwrap()
}

async fn a_fresh_run_without_an_attempt_cannot_warm_the_preceding_run(cipher: Cipher) {
    let side = super::super::super::side(cipher).await;
    let executor = Arc::new(Warming::default());
    let mut actor = reopened(
        &side,
        converted("cold-predecessor"),
        cipher,
        executor.clone(),
    )
    .await;
    let run = actor.session.operations.run.as_ref().unwrap();
    assert_eq!(run.run_id, "r2");
    assert!(run.step_attempt.is_none());
    let outcome = manual_warm(&mut actor).await;
    assert!(
        matches!(
            outcome,
            crate::actor::WarmOutcome::Refused(broca_wire::WarmRefusal {
                detail: broca_wire::WarmRefusalDetail::WarmPrefixUnavailable { .. },
                ..
            })
        ),
        "the most recent run has no request: {outcome:?}"
    );
    assert!(executor.sent.lock().unwrap().is_empty());
    assert!(recorded_warms(&actor).await.is_empty());
    side.registry.stop_and_seal().await;
}
