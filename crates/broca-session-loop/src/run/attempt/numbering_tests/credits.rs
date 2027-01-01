use broca_core::billing::attempt::{compute_attempt_facts, AttemptFact, StepAttemptBilling};
use broca_session_store::{record::AuthRefrozen, session::Appended};

use super::*;
use crate::billing::{attempt_at, run_billing_inputs, BillingInput};

const SOURCE: &str = "synthetic-source";

fn selection(marked: bool) -> AuthSelection {
    let mut decision = json!({"path": "routed"});
    if marked {
        decision["paid_credits"] = json!(true);
    }
    serde_json::from_value(json!({
        "credential_id": "synthetic-credential",
        "account_decision": decision,
    }))
    .unwrap()
}

fn incremental(
    records: &[(u64, Record)],
    bind: &BindIdentity,
    parts: &MemoryParts,
) -> Vec<AttemptFact> {
    let mut billing = BillingInput::default();
    let mut projection: Option<StepAttemptBilling> = None;
    let mut facts = Vec::new();
    let mut records = records.iter().peekable();
    while let Some((seq, record)) = records.next() {
        if let Some(attempt) = attempt_at(*seq, record, RUN) {
            projection.as_mut().unwrap().attempt(attempt);
        }
        let next = records.peek().map(|(seq, record)| (*seq, record));
        if let Some(frame) = billing.read(*seq, record, next, RUN, bind, parts).unwrap() {
            match &mut projection {
                Some(run) => facts.extend(run.apply(&frame, true)),
                None => projection = StepAttemptBilling::new(&frame, SOURCE),
            }
        }
    }
    facts
}

#[tokio::test]
async fn paid_credit_statements_belong_to_individual_sends_live_and_after_reopen() {
    let mut ids = None;
    for (marked, first, last) in [
        (true, Some(false), None),
        (false, None, Some(true)),
        (false, None, None),
    ] {
        let backend = MemoryBackend::default();
        let mut chat = Chat::new(&backend, MemoryParts::default()).await;
        let captured = Arc::new(Mutex::new(Vec::new()));
        let observer = Arc::clone(&captured);
        chat.session.add_append_observer(Box::new(move |appended| {
            if let Appended::Records { first, records, .. } = appended {
                observer
                    .lock()
                    .unwrap()
                    .extend((first..).zip(records.iter().cloned()));
            }
        }));
        chat.run(
            false,
            &[Reply::CreditReports(first, last)],
            Some(selection(marked)),
        )
        .await;
        let bind = BindIdentity::new("/synthetic", "ordinals", "s1");
        let live = incremental(&captured.lock().unwrap(), &bind, &chat.parts);
        assert_eq!(live.len(), 2);

        chat.session.close().await.unwrap();
        let reopened = Session::load(&backend, address(), &triple(), &key())
            .await
            .unwrap();
        let (records, evidence) = run_billing_inputs(&reopened, RUN, &bind, &chat.parts)
            .await
            .unwrap();
        let replay = compute_attempt_facts(&records, &RunId(RUN.into()), &evidence, SOURCE);
        assert_eq!(live, replay.attempts, "ids and full payloads must agree");
        let actual_ids: Vec<_> = live.iter().map(|fact| fact.fact_id.clone()).collect();
        assert_eq!(ids.get_or_insert_with(|| actual_ids.clone()), &actual_ids);

        for (fact, expected) in live.iter().zip([first, last]) {
            let payload = serde_json::to_value(fact).unwrap();
            assert_eq!(
                payload.get("paid_credits"),
                marked.then_some(Value::Bool(true)).as_ref()
            );
            assert_eq!(
                payload.get("provider_paid_credits"),
                expected.map(|value| json!(value)).as_ref()
            );
        }
        assert_eq!(
            live[0].usage_by_model, None,
            "no counts for the failed send"
        );
        let [share] = live[1].usage_by_model.as_deref().unwrap() else {
            panic!("one counted send")
        };
        assert_eq!(share.usage.input_tokens, Some(21));
        let [summary] = replay.segments.as_slice() else {
            panic!("one summary segment")
        };
        assert!(summary.usage_in_attempts);
        assert_eq!(summary.fact_id, share.segment_fact_id);
        assert_eq!(summary.usage.input_tokens, Some(21));
        assert_eq!(summary.paid_credits, None);
        assert_eq!(summary.provider_paid_credits, None);

        let records = reopened.open_log_records().await.unwrap();
        let attempts: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::Attempt(attempt) => Some(attempt),
                _ => None,
            })
            .collect();
        assert_eq!(attempts.len(), 2);
        if !marked && first.is_none() && last.is_none() {
            assert!(attempts.iter().all(|attempt| attempt.billing.is_none()));
        }
        let telemetry = attempts[1].telemetry.as_ref().unwrap().parse();
        assert_eq!(telemetry["cache_evidence"]["provider_paid_credits"], true);
        assert!(telemetry.get("provider_paid_credits").is_none());
    }
}

#[tokio::test]
async fn cut_and_crash_attempts_keep_only_the_choice_that_governed_the_send() {
    for marked in [true, false] {
        let (backend, crashed_backend) = (MemoryBackend::default(), MemoryBackend::default());
        let mut source = Chat::new(&backend, MemoryParts::default()).await;
        source
            .run(false, &[Reply::Answer], Some(selection(marked)))
            .await;
        let mut records = source.records().await;
        let boundary = records
            .iter()
            .position(|record| matches!(record, Record::StepStart(_)))
            .unwrap();
        records.truncate(boundary + 1);
        let mut crashed = Chat::new(&crashed_backend, source.parts).await;
        crashed.session.append(&records, true).await.unwrap();

        let run = Writer::operations(&crashed.session).run.as_ref().unwrap();
        let admission =
            crate::run::admission_of_start(run.start.as_ref().unwrap(), &crashed.parts).unwrap();
        let cut = cut_attempt_record(
            RUN,
            broca_core::SealedAttempt {
                step_id: StepId(1),
                attempt: attempt(0, AttemptOutcome::SealedInFlight),
                routed_model: None,
                request_facts: None,
            },
            false,
            &admission,
        )
        .unwrap();
        let cut = attempt_at(1, &cut, RUN).unwrap();
        assert_eq!(
            cut.credit_details.paid_credits,
            marked.then_some(PaidCredits)
        );
        assert_eq!(cut.credit_details.provider_paid_credits, None);
        assert_eq!(cut.stopped_usage, None);

        assert_crash_credit_mark(crashed, &crashed_backend, marked).await;
    }
}

fn refreeze(marked: bool, at_ms: u64) -> Record {
    Record::AuthRefrozen(AuthRefrozen {
        run_id: RUN.into(),
        ts_ms: Some(at_ms),
        auth_selection: serde_json::to_value(selection(marked)).unwrap(),
        replaces: None,
    })
}

async fn assert_crash_credit_mark(mut crashed: Chat<'_>, backend: &MemoryBackend, marked: bool) {
    crashed
        .session
        .append(&[refreeze(!marked, NOW + 2)], true)
        .await
        .unwrap();
    crashed.session.close().await.unwrap();
    let session = Session::load(backend, address(), &triple(), &key())
        .await
        .unwrap();
    let run = Writer::operations(&session).run.as_ref().unwrap();
    let latest = crate::run::mid_run::frozen_admission(run, &crashed.parts).unwrap();
    assert_eq!(
        selection_paid_credits(latest.auth_selection.as_ref()),
        (!marked).then_some(PaidCredits)
    );
    let recovered = crate::run::stopped_usage::crash_attempt(
        &session,
        &crashed.parts,
        &BindIdentity::new("/synthetic", "ordinals", "s1"),
        &latest,
        1,
        NOW + 3,
    )
    .await
    .unwrap()
    .expect("a durable step start without an attempt is recovered");
    let evidence = attempt_at(1, &recovered, RUN).unwrap();
    assert_eq!(
        evidence.credit_details.paid_credits,
        marked.then_some(PaidCredits)
    );
    assert_eq!(evidence.credit_details.provider_paid_credits, None);
    assert_eq!(evidence.outcome, "unknown");
}

#[tokio::test]
async fn crash_attempt_reads_the_credit_choice_in_the_step_start_checkpoint() {
    for (started_marked, refrozen_mark) in [(true, None), (false, Some(true)), (true, Some(false))]
    {
        let (backend, crashed_backend) = (MemoryBackend::default(), MemoryBackend::default());
        let mut source = Chat::new(&backend, MemoryParts::default()).await;
        source
            .run(false, &[Reply::Answer], Some(selection(started_marked)))
            .await;
        let records = source.records().await;
        let boundary = records
            .iter()
            .position(|record| matches!(record, Record::StepStart(_)))
            .unwrap();
        let mut crashed = Chat::new(&crashed_backend, source.parts).await;
        crashed
            .session
            .append(&records[..boundary], true)
            .await
            .unwrap();
        if let Some(marked) = refrozen_mark {
            crashed
                .session
                .append(&[refreeze(marked, NOW)], true)
                .await
                .unwrap();
        }
        crashed.session.seal(None, NOW + 1).await.unwrap();
        crashed.session.close().await.unwrap();
        crashed.session = Session::load(&crashed_backend, address(), &triple(), &key())
            .await
            .unwrap();
        assert!(crashed
            .session
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .all(|(_, record)| {
                !matches!(record, Record::RunStart(_) | Record::AuthRefrozen(_))
            }));
        crashed
            .session
            .append(&records[boundary..=boundary], true)
            .await
            .unwrap();
        assert_crash_credit_mark(
            crashed,
            &crashed_backend,
            refrozen_mark.unwrap_or(started_marked),
        )
        .await;
    }
}
