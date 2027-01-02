use super::*;

pub(super) async fn drive(
    subject: &BrocaSubject,
    session: &str,
    route: &BrocaRoute,
    tracker: tokio::task::JoinHandle<()>,
) -> Result<SpendingKeyTrace, HarnessError> {
    let mut fields = subject
        .send_fields_with_plan(
            session,
            true,
            &Map::from_iter([("fork_callers".into(), json!([OWNER_MODULE]))]),
        )
        .ok_or_else(|| HarnessError::new("side-question fixture has no plan"))?;
    fields.extend(Map::from_iter([
        (
            "model".into(),
            json!({"provider":"openai","model":format!("{PLAN_MODEL_PREFIX}{session}")}),
        ),
        ("auth".into(), json!({"method":"apikey"})),
        (
            "prompt".into(),
            json!("Answer briefly before the side question."),
        ),
        ("send_id".into(), json!("key-search-parent")),
    ]));
    let receipt = response(route, "session.send", Value::Object(fields)).await?;
    let run = &receipt["run_id"];
    broca_test_support::wait_until("side question's parent is complete", || async {
        match route.request("run.status", json!({"run_id":run})).await {
            Ok(Reply::Response(result)) if result["state"] == "completed" => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    let fork = response(route, "session.fork_prepare", json!({})).await?;
    let reply = route
        .request(
            "session.fork_ask",
            json!({"fork_id":fork["fork_id"],
        "ask_id":"key-search-side","question":"This question cannot be paid for."}),
        )
        .await
        .map_err(|error| HarnessError::new(format!("side question: {error:?}")))?;
    let outcome = match reply {
        Reply::Error(error) => json!({"state":"error","error":error}),
        Reply::Response(body) => body,
    };
    assert_eq!(
        outcome["error"]["detail"]["routing_code"], "spend_limit_reached",
        "{outcome}"
    );
    let mut fixture = subject
        .shared
        .key_search_fixtures
        .lock()
        .unwrap()
        .remove(session)
        .unwrap();
    let models = subject
        .shared
        .routed_http_requests
        .lock()
        .unwrap()
        .get(session)
        .cloned()
        .unwrap_or_default();
    assert_eq!(models.len(), 1, "refused side question reached the model");
    assert_eq!(models[0].credential_id.as_deref(), Some(A));
    let asked: Vec<_> = fixture
        .events
        .iter()
        .filter(|e| e["kind"] == "account_for")
        .collect();
    assert_eq!(
        asked.len(),
        2,
        "head and pinned fork admissions: {:?}",
        fixture.events
    );
    assert_eq!(asked[1]["params"]["requested_account"]["credential_id"], A);
    assert!(fixture
        .events
        .iter()
        .all(|e| !e["params"]["other_key"].is_object()));
    assert!(fixture
        .events
        .iter()
        .all(|e| e["kind"] != "budget_verdict" && e["kind"] != "card"));
    assert!(
        fixture.holds.is_empty(),
        "the refused fork reserved a hold: {:?}",
        fixture.holds
    );
    eprintln!("SideQuestion: model=1 ({A}); Routing=2 (head and pinned fork); Tracker=0; cards=0; holds=0; result={outcome}");
    fixture
        .events
        .push(json!({"kind":"model","credential_id":A,"step":1}));
    tracker.abort();
    Ok(SpendingKeyTrace::new(fixture.events, outcome))
}

async fn response(route: &BrocaRoute, method: &str, params: Value) -> Result<Value, HarnessError> {
    match route.request(method, params).await {
        Ok(Reply::Response(body)) => Ok(body),
        other => Err(HarnessError::new(format!("{method}: {other:?}"))),
    }
}
