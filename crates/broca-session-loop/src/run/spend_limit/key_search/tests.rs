use super::*;
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::record::{KeySearchOutcome, KeySearchStage, StepSpendTerms};
use serde_json::json;
use std::sync::Mutex;

#[derive(Default)]
struct Services {
    cancel: tokio_util::sync::CancellationToken,
    events: Mutex<Vec<serde_json::Value>>,
    unavailable: bool,
    wider: bool,
    routing_wider: bool,
}

#[async_trait::async_trait]
impl key_search::Services for Services {
    type Allowed = ();

    fn no_hold_needed(&self) {}

    async fn question(
        &self,
        round: &Round<'_>,
        limited: &[KeySearchLimit],
    ) -> Result<RoutingAdmission, LoopError> {
        Ok(question(round, limited))
    }

    async fn route(&self, round: &Round<'_>, question: &RoutingAdmission) -> Routed {
        self.events
            .lock()
            .unwrap()
            .push(json!({"route":question.validated_key_search().unwrap().params_json()}));
        if self.unavailable {
            Routed::Waiting
        } else if self.routing_wider {
            Routed::Limit(wider())
        } else {
            Routed::Grant(grant(round), terms())
        }
    }

    async fn check(&self, grant: &KeySearchGrant, _: &StepSpendTerms) -> key_search::Checked<()> {
        self.events
            .lock()
            .unwrap()
            .push(json!({"check":grant.admission_id}));
        if self.wider {
            key_search::Checked::Refuse(wider())
        } else {
            key_search::Checked::Allow(())
        }
    }

    async fn return_grant(&self, grant: &KeySearchGrant) -> bool {
        let mut events = self.events.lock().unwrap();
        events.push(json!({"release_hold":grant.hold_id}));
        events.push(json!({"release_admission":grant.admission_id}));
        true
    }

    async fn abandon(&self, search: &KeySearch) {
        self.events
            .lock()
            .unwrap()
            .push(json!({"stop":search.round}));
    }

    fn cancelled(&self) -> &tokio_util::sync::CancellationToken {
        &self.cancel
    }
}

#[tokio::test]
async fn key_search_accepts_a_grant_without_asking_for_an_unneeded_hold() {
    let mut rig = crate::run::spend_limit::ApprovalTestRig::without_replies().await;
    let [_, mut placing, _, _] = stages(&rig.admission.run_id);
    let grant = placing.grant.as_mut().unwrap();
    grant.hold_id = None;
    grant.issuer = None;
    let expected = grant.admission_id.clone();
    let services = Services::default();
    let SearchEnd::Allowed(grant, ()) = key_search::resume(&mut rig.writer, &services, placing)
        .await
        .unwrap()
    else {
        panic!("a no-hold grant is an approval");
    };
    assert_eq!(grant.admission_id, expected);
    assert!(services.events.into_inner().unwrap().is_empty());
}

fn question(round: &Round<'_>, limited: &[KeySearchLimit]) -> RoutingAdmission {
    RoutingAdmission::for_key_search(json!({
        "auth_method":"apikey", "conversation_key_source":"session",
        "params":{
            "admission_id":round.admission_id(), "provider":"stub", "model":"m", "affinity_model":"m",
            "conversation_key":"fixture-chat", "candidates":{"accounts":[],"view_digest":"fixture-view"},
            "initial_input_bytes":0, "initial_input_estimated":true, "mode":"admit", "hold_wait_max_s":0,
            "other_key":{"admission_id":round.run_id,"limited_keys":limited.iter().map(|limit| &limit.credential_id).collect::<Vec<_>>()},
        }
    })).unwrap()
}

fn terms() -> StepSpendTerms {
    StepSpendTerms::read(Raw::Len(
        br#"{"card":"never","est_cost_nanos":17,"kind":"model"}"#,
    ))
    .unwrap()
}

fn grant(round: &Round<'_>) -> Box<KeySearchGrant> {
    Box::new(KeySearchGrant {
        auth_selection: json!({"credential_id":"b"}).into(),
        admission_id: round.admission_id(),
        hold_id: Some("hold-b".into()),
        issuer: Some("fixture-budget".into()),
    })
}

fn wider() -> Json {
    json!({"scope":"project","id":"p","limit_nanos":1,"later":[91]}).into()
}

fn stages(run_id: &str) -> [KeySearch; 4] {
    let round = Round {
        run_id,
        step_id: 1,
        number: 1,
    };
    let limited = vec![KeySearchLimit {
        credential_id: "a".into(),
        limit: json!({"scope":"sign_in","id":"a","limit_nanos":2}).into(),
    }];
    let asking = Round { ..round }.start(
        terms(),
        limited.clone(),
        key_search::StartAt::Ask(Box::new(question(&round, &limited))),
    );
    let placing = key_search::placing(asking.clone(), *grant(&round), terms());
    let outcome = KeySearchOutcome {
        limit: Some(wider()),
        keys_exhausted: None,
    };
    let returning = key_search::returning(placing.clone(), None, Some(outcome.clone()));
    let over = key_search::over(returning.clone(), outcome);
    [asking, placing, returning, over]
}

#[test]
fn key_search_dispatch_boundary_requires_its_grant_and_a_start_after_the_refreeze() {
    use broca_session_store::record::{AuthRefrozen, AuthReplaced, SteerPlace, StepStart};
    let run_id = "run-dispatch";
    let [_, placing, _, _] = stages(run_id);
    let grant = placing.grant.as_ref().unwrap().admission_id.clone();
    let steers = vec![SteerPlace {
        seq: 4,
        mid: Some("first-steer".into()),
    }];
    let start = StepStart {
        run_id: run_id.into(),
        step_id: 1,
        mid: Some("assistant-at-step-one".into()),
        started_at_ms: None,
        account_ref: None,
        answer_check: None,
        steers,
    };
    let refreeze = Record::AuthRefrozen(AuthRefrozen {
        run_id: run_id.into(),
        ts_ms: None,
        auth_selection: json!({"account_decision":{"admission_id":grant}}),
        replaces: Some(Box::new(AuthReplaced {
            admission_id: run_id.into(),
            hold_id: None,
            issuer: None,
            used: true,
        })),
    });
    let mut rows = vec![(5, Record::StepStart(start.clone())), (8, refreeze)];
    let state = |rows: &[_]| dispatch_boundary::replacement_before_dispatch(rows, run_id, 1);
    assert!(
        !state(&rows).owns(1),
        "a paid-key refreeze is not a search dispatch barrier"
    );
    rows.insert(1, (7, Record::KeySearch(Box::new(placing))));
    assert!(!dispatch_boundary::replacement_before_dispatch(&rows, run_id, 2).owns(2));
    let mut pending = state(&rows);
    assert!(pending.owns(1));
    let next = pending.take_start(1).unwrap();
    assert_eq!(next.mid, start.mid);
    assert_eq!(next.step_id, start.step_id);
    assert!(next.steers.is_empty());
    assert!(pending.take_start(1).is_none());
    rows.push((9, Record::StepStart(next)));
    assert!(
        !state(&rows).owns(1),
        "the adopted key may now have sent the request"
    );
}

#[test]
fn key_search_wake_keeps_the_existing_pause_instead_of_resuming_to_another_pause() {
    use broca_session_store::record::Resumed;
    let rows = |active| {
        let mut batch = vec![Record::Resumed(Resumed {
            run_id: "r".into(),
            resumed_from_seq: 20,
            messages: 2,
            model_steps: 1,
            tool_results: 0,
            redone: vec![],
            indeterminate: vec![],
            terminal_batch: None,
        })];
        dispatch::defer_resume_batch(active, &mut batch);
        batch
    };
    assert!(rows(true).is_empty());
    assert_eq!(rows(false).len(), 1);
}

#[tokio::test]
async fn key_search_resumes_from_every_record_and_returns_a_wider_refusal_before_ending() {
    use crate::run::spend_limit::ApprovalTestRig;
    use broca_session_store::keys::Cipher;
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for index in 0..4 {
            let mut rig = ApprovalTestRig::key_search_fixture(cipher).await;
            let sequence = stages(&rig.admission.run_id);
            let records = sequence[..=index]
                .iter()
                .cloned()
                .map(|stage| Record::KeySearch(Box::new(stage)))
                .collect::<Vec<_>>();
            rig.writer.append(&records, true).await.unwrap();
            rig.writer.seal(None, 100).await.unwrap();
            let mut reopened = rig.reopened_key_search(cipher).await;
            let saved = run_state(&reopened).key_search().cloned().unwrap();
            assert_eq!(saved, sequence[index]);
            let services = Services {
                wider: true,
                ..Default::default()
            };
            let result = key_search::resume(&mut reopened, &services, saved)
                .await
                .unwrap();
            let SearchEnd::Over(over) = result else {
                panic!("the recorded project limit must end the search");
            };
            assert_eq!(over.stage, KeySearchStage::Over);
            assert_eq!(
                over.outcome
                    .as_ref()
                    .and_then(|outcome| outcome.limit.as_ref()),
                Some(&wider())
            );
            let events = services.events.into_inner().unwrap();
            let expected: &[&str] = match index {
                0 => &["route", "check", "release_hold", "release_admission"],
                1 => &["check", "release_hold", "release_admission"],
                2 => &["release_hold", "release_admission"],
                _ => &[],
            };
            assert_eq!(
                events
                    .iter()
                    .map(|event| event.as_object().unwrap().keys().next().unwrap().as_str())
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
}

#[tokio::test]
async fn key_search_wider_limit_from_routing_never_checks_or_releases_a_grant() {
    use broca_session_store::keys::Cipher;
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let mut rig = crate::run::spend_limit::ApprovalTestRig::key_search_fixture(cipher).await;
        let [asking, _, _, _] = stages(&rig.admission.run_id);
        let services = Services {
            routing_wider: true,
            ..Default::default()
        };
        let SearchEnd::Over(over) = key_search::resume(&mut rig.writer, &services, asking)
            .await
            .unwrap()
        else {
            panic!("the wider limit must end the search");
        };
        assert_eq!(over.outcome.unwrap().limit, Some(wider()));
        let events = services.events.into_inner().unwrap();
        assert_eq!(events.len(), 1);
        assert!(events[0]["route"].is_object());
    }
}

#[tokio::test]
async fn key_search_repeats_the_exact_routing_body_and_stops_before_acting_in_every_stage() {
    use crate::run::spend_limit::ApprovalTestRig;
    use broca_session_store::keys::Cipher;
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let mut rig = ApprovalTestRig::key_search_fixture(cipher).await;
        let stages = stages(&rig.admission.run_id);
        let wait = Services {
            unavailable: true,
            ..Default::default()
        };
        for _ in 0..2 {
            assert!(matches!(
                key_search::resume(&mut rig.writer, &wait, stages[0].clone())
                    .await
                    .unwrap(),
                SearchEnd::Waiting
            ));
        }
        let requests = wait.events.into_inner().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            serde_json::to_vec(&requests[0]).unwrap(),
            serde_json::to_vec(&requests[1]).unwrap()
        );
        for stage in stages {
            let stop = Services::default();
            stop.cancel.cancel();
            assert!(matches!(
                key_search::resume(&mut rig.writer, &stop, stage)
                    .await
                    .unwrap(),
                SearchEnd::Stopped
            ));
            assert_eq!(stop.events.into_inner().unwrap(), [json!({"stop":1})]);
        }
    }
}
#[test]
fn key_search_prices_old_cache_reads_as_input_and_keeps_other_usage() {
    let usage = broca_protocol::Usage {
        input_tokens: Some(11),
        cached_input_tokens: Some(13),
        cache_write_tokens: Some(3),
        output_tokens: Some(2),
        ..Default::default()
    };
    let priced = super::without_cache_reads(usage);
    assert_eq!(priced.input_tokens, Some(24));
    assert_eq!(priced.cached_input_tokens, None);
    assert_eq!(priced.cache_write_tokens, Some(3));
    assert_eq!(priced.output_tokens, Some(2));
}
