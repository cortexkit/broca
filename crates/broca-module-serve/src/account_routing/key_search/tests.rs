use super::*;

fn refuse(code: &str, detail: Value) -> Result<Vec<u8>, Vec<u8>> {
    Err(serde_json::to_vec(&json!({"code":code,"detail":detail})).unwrap())
}

#[test]
fn key_search_only_old_router_admission_field_refusal_can_end_without_a_decision() {
    for (decision, field, out_of_keys) in [
        (None, "other_key.admission_id", true),
        (Some("chosen"), "other_key.admission_id", false),
        (None, "other_key.limited_keys", false),
    ] {
        let mut params = json!({"admission_id":"alternate"});
        if let Some(decision) = decision {
            params["decision_id"] = json!(decision);
        }
        let answer = decode_other_key(refuse("invalid_request", json!({"field":field})), &params);
        if out_of_keys {
            assert!(matches!(
                answer,
                OtherKeyAnswer::NoOtherKey {
                    keys_exhausted: false
                }
            ));
        } else {
            assert!(matches!(answer, OtherKeyAnswer::Refused(_)));
        }
    }
}

#[test]
fn key_search_keeps_routings_open_wider_limit_and_exhaustion_answer_separate() {
    let wider = json!({"scope":"project","id":"team","period":"day","limit_nanos":100,
        "spent_nanos":90,"resets_at_ms":1000,"future_member":{"detail":"evidence"}});
    let params = json!({"admission_id":"alternate","decision_id":"chosen"});
    let answer = decode_other_key(refuse(SPEND_LIMIT_REACHED, json!({"limit":wider})), &params);
    assert!(matches!(answer, OtherKeyAnswer::WiderLimit(limit) if limit.parse() == wider));
    for keys_exhausted in [true, false] {
        assert!(
            matches!(decode_other_key(refuse("no_other_key", json!({"keys_exhausted": keys_exhausted})), &params), OtherKeyAnswer::NoOtherKey { keys_exhausted: answer } if answer == keys_exhausted)
        );
    }
    assert!(matches!(
        decode_other_key(refuse("spend_check_unavailable", json!({})), &params),
        OtherKeyAnswer::Waiting
    ));
}

#[test]
fn key_search_keeps_the_request_decision_separate_from_the_grant_reason() {
    let params = json!({
        "provider":"stub", "admission_id":"alternate", "decision_id":"caller-decision",
        "candidates":{"accounts":[{"account_id":"spare","credential_id":"b"}]},
        "other_key":{"admission_id":"present","limited_keys":["a"]},
    });
    let answer = json!({"result": {
        "admission":{"id":"alternate","state":"reserved"},
        "account":{"provider":"stub","account_id":"spare","credential_id":"b","method":"apikey"},
        "reason":{"decision_id":"acd_routings_reason"}
    }});
    let answer = decode_other_key(Ok(serde_json::to_vec(&answer).unwrap()), &params);
    let OtherKeyAnswer::Chosen(answer) = answer else {
        panic!("a route reason need not echo the request decision");
    };
    assert!(
        matches!(*answer, AccountForOutcome::Chosen { decision_id: Some(id), budget_hold: None, .. } if id == "acd_routings_reason")
    );
    assert_eq!(params["decision_id"], "caller-decision");
}
