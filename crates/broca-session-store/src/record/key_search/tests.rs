use super::{KeySearchStage::*, *};
use crate::codec::{put_opt, put_rep, put_req, Message, Raw, Value};
use crate::record::{AuthRefrozen, Record, Stream};
use serde_json::json;

const PRIVATE: &str = "fixture-private-key";

fn saved_question() -> serde_json::Value {
    serde_json::from_str(include_str!("question.json")).unwrap()
}

fn routing(value: serde_json::Value) -> Box<RoutingAdmission> {
    Box::new(RoutingAdmission::read(Raw::Len(value.to_string().as_bytes())).unwrap())
}

fn limit() -> KeySearchLimit {
    KeySearchLimit {
        credential_id: PRIVATE.into(),
        limit: json!({"scope": "sign_in", "id": PRIVATE, "later_member": {"value": 4}}).into(),
    }
}

pub(crate) fn fixture(run_id: &str, stage: KeySearchStage) -> KeySearch {
    let terms = |json: &str| StepSpendTerms::read(Raw::Len(json.as_bytes())).unwrap();
    KeySearch {
        run_id: run_id.into(),
        step_id: 1,
        round: 1,
        terms: terms(r#"{"est_cost_nanos":42,"kind":"model"}"#),
        limited: vec![limit()],
        stage,
        question: (stage == Asking).then(|| routing(saved_question())),
        grant: matches!(stage, Placing | Returning).then(|| {
            Box::new(KeySearchGrant {
                auth_selection: json!({
                    "credential_id": "new-credential",
                    "account_decision": {"admission_id": "new-admission", "path": "routed"},
                    "later_member": [1, 2],
                })
                .into(),
                admission_id: "new-admission".into(),
                hold_id: Some("private-hold".into()),
                issuer: Some("private-issuer".into()),
            })
        }),
        grant_terms: (stage == Placing).then(|| terms(r#"{"est_cost_nanos":84,"kind":"model"}"#)),
        outcome: (stage == Over).then(|| {
            Box::new(KeySearchOutcome {
                limit: Some(json!({"scope": "future_scope", "future_member": [1]}).into()),
                keys_exhausted: Some(true),
            })
        }),
    }
}

pub(crate) fn returning_with_limit(run_id: &str) -> KeySearch {
    KeySearch {
        outcome: Some(Box::new(KeySearchOutcome {
            limit: Some(json!({"scope": "project", "future_member": [1]}).into()),
            keys_exhausted: None,
        })),
        ..fixture(run_id, Returning)
    }
}

fn wire(search: &KeySearch, stage: u64) -> Vec<u8> {
    let mut body = Vec::new();
    put_req(&mut body, 1, false, &search.run_id);
    put_req(&mut body, 2, false, &search.step_id);
    put_req(&mut body, 3, false, &search.round);
    put_req(&mut body, 4, false, &search.terms);
    put_rep(&mut body, 5, false, &search.limited);
    put_req(&mut body, 6, false, &stage);
    put_opt(&mut body, 7, false, &search.question);
    put_opt(&mut body, 8, false, &search.grant);
    put_opt(&mut body, 9, false, &search.grant_terms);
    put_opt(&mut body, 10, false, &search.outcome);
    body
}

fn assert_refused(search: KeySearch, stage: u64, case: &str) {
    let err = Record::decode(125, &wire(&search, stage)).expect_err(case);
    assert!(!format!("{err} {err:?}").contains(PRIVATE));
}

#[test]
fn key_search_stages_and_field_numbers_round_trip() {
    for (search, tag) in [
        (fixture(PRIVATE, Asking), 1),
        (fixture(PRIVATE, Placing), 2),
        (fixture(PRIVATE, Returning), 3),
        (returning_with_limit(PRIVATE), 3),
        (fixture(PRIVATE, Over), 4),
    ] {
        let record = Record::KeySearch(Box::new(search.clone()));
        assert_eq!(record.kind(), 125);
        assert_eq!(record.stream(), Stream::Ledger);
        let body = wire(&search, tag);
        assert_eq!(record.encode_body(), body);
        assert_eq!(Record::decode(125, &body).unwrap(), record);
        assert_eq!(
            serde_json::to_value(&record).unwrap(),
            json!({"kind": "KeySearch"})
        );
        for value in [PRIVATE, "new-credential", "private-hold", "private-issuer"] {
            assert!(!format!("{record:?}").contains(value));
        }
    }
}

#[test]
fn key_search_stage_requires_exactly_its_fields() {
    for (stage, tag) in [(Asking, 1), (Placing, 2), (Returning, 3), (Over, 4)] {
        let search = fixture(PRIVATE, stage);
        let mut bad = search.clone();
        bad.question = bad.question.is_none().then(|| routing(saved_question()));
        assert_refused(bad, tag, "question presence differs from asking");
        let mut bad = search.clone();
        bad.grant = bad
            .grant
            .is_none()
            .then(|| fixture(PRIVATE, Placing).grant.unwrap());
        assert_refused(bad, tag, "grant presence differs from placing or returning");
        let mut bad = search.clone();
        bad.grant_terms = bad.grant_terms.is_none().then(|| search.terms.clone());
        assert_refused(bad, tag, "grant terms presence differs from placing");
        if stage != Returning {
            let mut bad = search;
            bad.outcome = bad
                .outcome
                .is_none()
                .then(|| returning_with_limit(PRIVATE).outcome.unwrap());
            assert_refused(
                bad,
                tag,
                "asking and placing forbid outcomes; over needs one",
            );
        }
    }
    for tag in [0, 5, 255] {
        assert_refused(fixture(PRIVATE, Over), tag, "unknown stage");
    }
}

#[test]
fn key_search_returning_outcome_requires_a_limit_and_forbids_exhaustion() {
    for (limit, keys_exhausted) in [(false, None), (false, Some(true)), (true, Some(true))] {
        let mut search = returning_with_limit(PRIVATE);
        let outcome = search.outcome.as_mut().unwrap();
        if !limit {
            outcome.limit = None;
        }
        outcome.keys_exhausted = keys_exhausted;
        assert_refused(search, 3, "returning can retain only the wider limit");
    }
}

#[test]
fn key_search_round_and_limited_keys_are_bounded() {
    let mut search = fixture(PRIVATE, Over);
    search.round = 0;
    assert_refused(search.clone(), 4, "round zero");
    search.round = 2;
    search.limited.push(limit());
    assert_refused(search.clone(), 4, "repeated key");
    search.limited = vec![KeySearchLimit {
        credential_id: String::new(),
        ..limit()
    }];
    assert_refused(search.clone(), 4, "empty key");
    search.limited.clear();
    assert_eq!(KeySearch::decode(&search.encode()).unwrap(), search);
    search.limited = (0..64)
        .map(|key| KeySearchLimit {
            credential_id: key.to_string(),
            ..limit()
        })
        .collect();
    assert_eq!(KeySearch::decode(&search.encode()).unwrap(), search);
    search.limited.push(limit());
    assert_refused(search, 4, "65 distinct keys");
}

#[test]
fn key_search_other_key_is_a_strict_admit_without_first_step_members() {
    let assert_question = |params: serde_json::Value, case| {
        let mut bad = fixture(PRIVATE, Asking);
        bad.question = Some(routing(params));
        assert_refused(bad, 1, case);
    };
    let mut missing = saved_question();
    missing["params"]
        .as_object_mut()
        .unwrap()
        .remove("other_key");
    assert_question(missing, "an asking record needs other_key");
    for (other_key, case) in [
        (json!(null), "null other_key"),
        (json!(["admission", [PRIVATE]]), "an array is not other_key"),
        (
            json!({"admission_id": "", "limited_keys": [PRIVATE]}),
            "empty admission",
        ),
        (
            json!({"admission_id": "a", "limited_keys": [PRIVATE], "unknown": true}),
            "unknown member",
        ),
        (json!({"admission_id": "a", "limited_keys": []}), "no keys"),
        (
            json!({"admission_id": "a", "limited_keys": [""]}),
            "empty key",
        ),
        (
            json!({"admission_id": "a", "limited_keys": [PRIVATE, PRIVATE]}),
            "repeated key",
        ),
        (
            json!({"admission_id": "a", "limited_keys": (0..65).map(|id| id.to_string()).collect::<Vec<_>>()}),
            "65 distinct keys",
        ),
    ] {
        let mut saved = saved_question();
        saved["params"]["other_key"] = other_key;
        assert_question(saved, case);
    }
    for (field, value) in [
        ("caller", json!({"runner": "broca"})),
        ("request_input_tokens", json!(3)),
        ("expected_cache_read_tokens", json!(1)),
        ("run_id", json!("new-admission")),
        ("mode", json!("peek")),
    ] {
        let mut saved = saved_question();
        saved["params"][field] = value;
        assert_question(saved, field);
    }
    let mut at_limit = saved_question();
    at_limit["params"]["other_key"]["limited_keys"] =
        json!((0..64).map(|id| id.to_string()).collect::<Vec<_>>());
    let mut search = fixture(PRIVATE, Asking);
    search.question = Some(routing(at_limit));
    assert_eq!(KeySearch::decode(&search.encode()).unwrap(), search);
}

#[test]
fn ordinary_admission_still_requires_a_caller() {
    let mut ordinary = saved_question();
    let params = ordinary["params"].as_object_mut().unwrap();
    params.remove("other_key");
    params.remove("card");
    assert!(RoutingAdmission::from_json(ordinary.clone(), "new-admission", false).is_err());
    ordinary["params"]["caller"] = json!(null);
    assert!(RoutingAdmission::from_json(ordinary.clone(), "new-admission", false).is_err());
    ordinary["params"]["caller"] = json!({"runner": "broca"});
    assert!(RoutingAdmission::from_json(ordinary, "new-admission", false).is_ok());
}

#[test]
fn key_search_validates_limit_and_grant_without_dropping_unknown_json_members() {
    for bad_limit in [json!(["sign_in"]), json!({}), json!({"scope": "sign_in"})] {
        let mut search = fixture(PRIVATE, Over);
        search.limited[0].limit = bad_limit.clone().into();
        assert_refused(search, 4, "invalid limited key's limit");
        let mut search = fixture(PRIVATE, Over);
        search.outcome.as_mut().unwrap().limit = Some(bad_limit.into());
        assert_refused(search, 4, "invalid wider limit");
    }
    let mut search = fixture(PRIVATE, Over);
    search.outcome.as_mut().unwrap().keys_exhausted = Some(false);
    assert_refused(search.clone(), 4, "keys_exhausted must be true or absent");
    search.outcome.as_mut().unwrap().keys_exhausted = None;
    assert_eq!(KeySearch::decode(&search.encode()).unwrap(), search);

    let sample = fixture(PRIVATE, Returning);
    for field in ["admission_id", "hold_id", "issuer"] {
        let mut bad = sample.clone();
        let grant = bad.grant.as_mut().unwrap();
        let mut selection = grant.auth_selection.parse();
        selection[field] = json!(PRIVATE);
        grant.auth_selection = selection.into();
        assert_refused(bad, 3, field);
    }
    let mut bad = sample.clone();
    bad.grant.as_mut().unwrap().admission_id = PRIVATE.into();
    assert_refused(bad, 3, "nested account_decision admission must match too");
    let mut good = sample;
    let grant = good.grant.as_mut().unwrap();
    let mut selection = grant.auth_selection.parse();
    selection["admission_id"] = json!(grant.admission_id);
    selection["hold_id"] = json!(grant.hold_id);
    selection["issuer"] = json!(grant.issuer);
    grant.auth_selection = selection.into();
    assert_eq!(KeySearch::decode(&good.encode()).unwrap(), good);
}

#[test]
fn key_search_auth_replaces_is_skippable_and_pairs_hold_with_issuer() {
    crate::message! {
        #[derive(Clone, PartialEq)]
        struct EarlierAuthRefrozen {
            1 req run_id: String,
            2 opt ts_ms: u64,
            3 req auth_selection: serde_json::Value,
        }
    }
    let mut auth = AuthRefrozen {
        run_id: "run".into(),
        ts_ms: None,
        auth_selection: json!({"credential_id": "present-key"}),
        replaces: None,
    };
    let legacy_body = auth.encode();
    for (hold, issuer) in [
        (None, None),
        (Some(PRIVATE), Some(PRIVATE)),
        (Some(PRIVATE), None),
        (None, Some(PRIVATE)),
    ] {
        auth.replaces = Some(Box::new(AuthReplaced {
            admission_id: PRIVATE.into(),
            hold_id: hold.map(str::to_owned),
            issuer: issuer.map(str::to_owned),
            used: true,
        }));
        let body = auth.encode();
        assert_eq!(
            EarlierAuthRefrozen::decode(&body).unwrap().encode(),
            legacy_body
        );
        if hold.is_some() == issuer.is_some() {
            assert_eq!(AuthRefrozen::decode(&body).unwrap(), auth);
        } else {
            let err = AuthRefrozen::decode(&body).expect_err("unpaired hold and issuer");
            assert!(!format!("{err} {err:?}").contains(PRIVATE));
        }
        assert!(!format!("{auth:?}").contains(PRIVATE));
        assert_eq!(serde_json::to_value(&auth).unwrap().get("replaces"), None);
    }
    assert!(AuthRefrozen::decode(&legacy_body)
        .unwrap()
        .replaces
        .is_none());
}
