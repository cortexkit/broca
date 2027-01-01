//! Replay the account choices, not the charges. In Routing's accompanying notes a
//! pin is the saved account choice for a conversation, shared by successive runs.
//! A new answer for the same sign-in can change who pays without changing the pin.

use super::*;

#[tokio::test]
async fn replay_paid_credit_choices() {
    use cortexkit_role_routing::account::AccountForAnswer;
    use cortexkit_role_routing::account_continue::ContinueAnswer;
    let rows = [
        ("01-admission", true, true),
        ("02-admission-caller", true, true),
        ("03-admission-no-limit", true, false),
        ("04-run-on-plan", false, false),
        ("05-renewal-extra", true, true),
        ("06-side-question", true, true),
        ("07-renewal-plan", false, false),
        ("08-offer", true, false),
        ("09-resumed-after-offer", true, true),
    ];
    let mut offer = None;
    let mut same_login = Vec::new();
    let mut parent_hold = None;
    let mut checked = 0;
    let mut marked = 0;
    let mut typed_renewals = 0;
    for (name, paid, held) in rows {
        let file = |suffix: &str| {
            std::fs::read(format!(
                "tests/samples/route-paid-credits-v1/{name}.{suffix}.json"
            ))
            .unwrap()
        };
        let bytes = file("reply");
        let mut raw: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(raw["result"]["budget_hold"].is_object(), held);
        assert_eq!(
            raw["result"]
                .as_object_mut()
                .unwrap()
                .remove("paid_credits"),
            paid.then_some(json!(true))
        );
        let unmarked = serde_json::to_vec(&raw).unwrap();
        if name == "08-offer" {
            let mut actual = classify_continue_reply(Ok(bytes));
            let ContinueOutcome::Answered(ContinueAnswer::Offer(o)) = &mut actual else {
                panic!("missing offer")
            };
            assert!(o.paid_credits);
            o.paid_credits = false;
            assert_eq!(actual, classify_continue_reply(Ok(unmarked)));
            let ContinueOutcome::Answered(ContinueAnswer::Offer(o)) = actual else {
                panic!("offer missing: {actual:?}")
            };
            assert_eq!(o.account, "account-1");
            assert_eq!(o.credential_id, "credential-1");
            assert!(o.limits.is_some());
            offer = Some(o.decision_id.clone());
        } else {
            let mut actual = classify_account_for_reply_at(Ok(bytes.clone()), 1_800_000_000_000);
            let AccountForOutcome::Chosen {
                paid_credits,
                budget_hold,
                ..
            } = &mut actual
            else {
                panic!("missing admission")
            };
            assert_eq!(*paid_credits, paid);
            if matches!(
                name,
                "04-run-on-plan" | "05-renewal-extra" | "07-renewal-plan"
            ) {
                same_login.push(*paid_credits);
            }
            if name == "05-renewal-extra" {
                parent_hold = budget_hold.clone();
            }
            if name == "06-side-question" {
                let parent = &parent_hold.as_ref().unwrap().hold_id;
                let side = &budget_hold.as_ref().unwrap().hold_id;
                assert_eq!(parent, "fixture-budget-hold");
                assert_eq!(side, "fixture-side-question-hold");
                assert_ne!(parent, side);
            }
            *paid_credits = false;
            assert_eq!(
                actual,
                classify_account_for_reply_at(Ok(unmarked.clone()), 1_800_000_000_000)
            );
            raw["result"]["paid_credits"] = json!(false);
            assert_eq!(
                actual,
                classify_account_for_reply_at(
                    Ok(serde_json::to_vec(&raw).unwrap()),
                    1_800_000_000_000
                )
            );
            let AccountForOutcome::Chosen {
                account_id,
                credential_id,
                decision_id,
                budget_hold,
                limits,
                ..
            } = actual
            else {
                panic!("choice missing: {actual:?}")
            };
            assert_eq!(account_id, "account-1");
            assert_eq!(credential_id, "credential-1");
            assert!(limits.is_some());
            assert_eq!(
                budget_hold.as_ref().map(|h| h.hold_id.as_str()),
                raw["result"]["budget_hold"]["hold_id"].as_str()
            );
            assert_eq!(
                decision_id.as_deref(),
                raw["result"]["reason"]["decision_id"].as_str()
            );
            if name == "09-resumed-after-offer" {
                assert!(offer.is_some());
                assert_eq!(decision_id, offer);
            }
            if name.contains("renewal") {
                let request: Value = serde_json::from_slice(&file("request")).unwrap();
                let mut parsed = Vec::new();
                for body in [bytes, unmarked] {
                    let routing = FakeRouting::answering(Ok(Ok(body)));
                    let result: Result<AccountForAnswer, _> = client(&routing)
                        .classifier_rpc("route.account_for", &request["params"])
                        .await;
                    assert_eq!(routing.methods(), ["route.account_for"]);
                    parsed.push(result.unwrap());
                }
                assert_eq!(parsed[0].paid_credits, paid);
                parsed[0].paid_credits = false;
                assert_eq!(parsed[0], parsed[1]);
                assert_eq!(parsed[0].budget_hold, budget_hold);
                typed_renewals += 1;
            }
        }
        checked += 1;
        marked += usize::from(paid);
    }
    assert_eq!((checked, marked, typed_renewals), (9, 7, 2));
    assert_eq!(same_login, [false, true, false]);
}
