//! A send that is sent again to a run paused for a sign-in. The run was started under a model list,
//! and goes on or ends under that same list.
//!
//! The run uses an Antigravity sign-in. Its requests name a Google Cloud project that only the
//! sign-in knows, so a run started without the sign-in has to take that setting from it later.

use super::*;

const SIGN_IN: &str = "antigravity:google";

/// A list whose one model is reached through an Antigravity sign-in.
fn antigravity(trust_id: Option<&str>) -> Arc<CatalogCache> {
    let mut response: FusiformCatalogResponse = serde_json::from_value(json!({
        "source": "test", "resolved_at_ms": 1, "catalog_version": 1,
        "models": {"google/listed": {
            "existence": "present",
            "limit.context": 32_000, "limit.output": 1111,
            "capability.attachment": false, "capability.tool_call": true,
            "capability.reasoning": true,
            "capability.reasoning_options": [{"type": "effort", "values": ["low", "high"]}],
            "wire.family": "google.code_assist",
            "route.reasoning_default": "high",
            "route.reasoning_wire_ids": {"high": "listed-high", "low": "listed-low"},
        }},
    }))
    .unwrap();
    response.trust_id = trust_id.map(str::to_owned);
    let cache = Arc::new(CatalogCache::empty());
    cache
        .install_for_test(response, CatalogSource::Fusiform)
        .unwrap();
    cache
}

async fn start_google(computer: &Computer, url: &str, record: CatalogTrust) -> (Broca, Arc<Lists>) {
    let lists = Lists::new();
    let source = Source(lists.clone());
    let overrides = json!({"providers": {"google": {"base_url": url}}}).to_string();
    let overrides =
        broca_module_serve::provider_overrides::ProviderOverrides::parse(&overrides).unwrap();
    let broca = computer.start_with(url, record, |mut executor, trust| {
        assert!(lists.trust.set(trust.clone()).is_ok());
        executor.routing = None;
        executor
            .with_provider_overrides(overrides)
            .with_send_list(SendList::new(trust.reader.clone(), source))
    });
    (broca.await, lists)
}

/// What the vault answers when the runner asks for the sign-in: its token and `project`, or
/// that the person has to sign in again. An empty `project` is a sign-in that has none.
fn vault_has(computer: &Computer, project: Option<&str>) {
    let reply = match project {
        Some(project) => json!({"result": {
            "payload": stand_in_token(1).into_bytes(), "record_version": 1,
            "account_id": "person", "hosts": ["127.0.0.1"],
            "project_id": Some(project).filter(|project| !project.is_empty()),
        }}),
        None => json!({"result": {"error": {"class": "permanent", "code": "needs_reauth"}}}),
    };
    let mut vault = computer.vault.record.lock().unwrap();
    vault
        .credential_replies
        .insert(SIGN_IN.into(), [reply].into());
}

async fn ask_google(
    broca: &Broca,
    id: &str,
    text: &str,
    how: How,
) -> Result<SendResponse, ServeError> {
    ask_model(broca, None, id, text, how, ("google", None)).await
}

/// The answer of a turn that ends with `done`.
async fn finish(request: Request) {
    let answer = json!({"response": {
        "candidates": [{"index": 0, "finishReason": "STOP",
            "content": {"role": "model", "parts": [{"text": "done"}]}}],
        "usageMetadata": {"promptTokenCount": 1, "candidatesTokenCount": 1, "totalTokenCount": 2},
    }});
    let open = request.open(format!("data: {answer}\n\n")).await;
    open.finish().await;
}

/// The project of each time the settings of `run` were replaced, after checking that this
/// happened before the run's resume was written.
fn replaced_projects(records: &[Record], run: &str) -> Vec<String> {
    let resumed = records
        .iter()
        .position(|record| matches!(record, Record::Resumed(resumed) if resumed.run_id == run));
    let mut projects = Vec::new();
    for (at, record) in records.iter().enumerate() {
        if let Record::ConfigRefrozen(config) = record {
            assert_eq!(config.run_id, run);
            assert!(at < resumed.unwrap());
            let project = config.render_config["project_id"].as_str().unwrap();
            projects.push(project.to_owned());
        }
    }
    projects
}

fn starts_of(records: &[Record]) -> Vec<(&str, Option<&str>)> {
    let starts = records.iter().filter_map(|record| match record {
        Record::RunStart(start) => Some((start.run_id.as_str(), stored_id(start))),
        _ => None,
    });
    starts.collect()
}

/// The run's sender sends again once the sign-in is back. Under the list the run was started from
/// it goes on, whatever list is installed by then. It takes the project of the sign-in only if it
/// had sent nothing yet: after a request, the project it started with is the one it keeps.
#[tokio::test]
async fn a_retry_after_a_sign_in_goes_on_under_the_runs_own_list() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::sign_ins::a_retry_after_a_sign_in_goes_on_under_the_runs_own_list",
    ) {
        return;
    }
    for called in [false, true] {
        let _list = install_catalog(antigravity(Some(A)));
        let computer = Computer::new(&format!("sign-in-current-{called}")).await;
        let mut model = Model::start().await;
        let (broca, lists) = start_google(&computer, &model.url, verified(A)).await;
        vault_has(&computer, called.then_some("before"));
        let first = ask_google(&broca, "first", "hello", QUEUE).await;
        assert!(is_active(&first, "first"), "{first:?}");
        if called {
            let request = model.next().await;
            assert_eq!(request.body["project"], "before");
            vault_has(&computer, None);
            request.refuse_the_sign_in().await;
        }
        broca.status_in("first", &["paused"]).await;

        // A new send would have to refresh this list first.
        let _other = install_catalog(antigravity(Some(B)));
        broca.trust.expire_permission();
        vault_has(&computer, Some("after"));
        let again = ask_google(&broca, "first", "hello", QUEUE).await;
        assert_eq!(format!("{again:?}"), format!("{first:?}"));
        let request = model.next().await;
        let project = if called { "before" } else { "after" };
        assert_eq!(request.body["project"], project);
        let limit = &request.body["request"]["generationConfig"]["maxOutputTokens"];
        assert_eq!(limit, 1111);
        finish(request).await;
        assert_eq!(broca.ended("first").await["state"], "completed");

        let records = broca.records().await;
        assert_eq!(starts_of(&records), [("first", Some(A))]);
        let replaced = replaced_projects(&records, "first");
        assert_eq!(replaced, if called { vec![] } else { vec!["after"] });
        assert_eq!(lists.reads(), 0);
        broca.stop().await;
    }
}

/// The run's list is gone when its sender sends again. The run ends for it, whether or not the
/// sign-in is back: nothing is sent, the list isn't read again, and the run takes no setting of
/// the sign-in. The send still belongs to that run and gets its end from then on.
#[tokio::test]
async fn a_retry_after_a_sign_in_ends_a_run_whose_list_is_gone() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::sign_ins::a_retry_after_a_sign_in_ends_a_run_whose_list_is_gone",
    ) {
        return;
    }
    for (name, seen, cause) in [
        ("withdrawn", withdrawn(), None),
        ("replaced", verified(B), Some("model_list_replaced")),
    ] {
        for back in [false, true] {
            let _list = install_catalog(antigravity(Some(A)));
            let computer = Computer::new(&format!("sign-in-{name}-{back}")).await;
            let mut model = Model::start().await;
            let (broca, lists) = start_google(&computer, &model.url, verified(A)).await;
            vault_has(&computer, None);
            let first = ask_google(&broca, "first", "hello", QUEUE).await;
            assert!(is_active(&first, "first"), "{first:?}");
            broca.status_in("first", &["paused"]).await;

            // A refresh would find a list that a new send may use.
            lists.serve(Served::List(antigravity(Some(B))));
            turn(&broca.trust, Some(seen.clone()));
            if back {
                vault_has(&computer, Some("after"));
            }
            let before = broca.records().await.len();
            if cause.is_none() {
                let refusal = refused(ask_google(&broca, "stop", "stop", INTERRUPT).await);
                assert_eq!(refusal["code"], "catalog_withdrawn");
                assert_eq!(broca.records().await.len(), before);
                broca.status_in("first", &["paused"]).await;
            }
            let again = ask_google(&broca, "first", "hello", QUEUE).await;
            assert_eq!(format!("{again:?}"), format!("{first:?}"));
            let answers = broca.answers("first").await;
            let records = broca.records().await;
            assert!(
                matches!(&records[before..], [Record::RunEnd(_)]),
                "{name}, {back}: {:?}",
                &records[before..]
            );
            let since_ms = journal(&records, "first").ended_at_ms.unwrap();
            assert_ended_without_request(&answers, &sampled(cause), since_ms);
            assert_eq!(starts_of(&records), [("first", Some(A))]);

            let replay = ask_google(&broca, "first", "hello", QUEUE).await;
            assert!(
                matches!(&replay, Ok(SendResponse::Finished { run_id, .. }) if run_id == "first"),
                "{replay:?}"
            );
            let changed = ask_google(&broca, "first", "other words", QUEUE).await;
            assert!(
                matches!(changed, Err(ServeError::SendIdReuse { .. })),
                "{changed:?}"
            );
            assert_eq!(broca.records().await.len(), records.len());
            model.assert_no_request();
            assert_eq!(lists.reads(), 0, "{name}, {back}");
            broca.stop().await;
        }
    }
}

/// A sign-in that comes back without a project can't write the run's first request. The run ends
/// saying so, like a new send with that sign-in.
#[tokio::test]
async fn a_retry_after_a_sign_in_without_a_project_ends_the_run_with_that_reason() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::sign_ins::a_retry_after_a_sign_in_without_a_project_ends_the_run_with_that_reason",
    ) {
        return;
    }
    let _list = install_catalog(antigravity(Some(A)));
    let computer = Computer::new("sign-in-no-project").await;
    let mut model = Model::start().await;
    let (broca, _lists) = start_google(&computer, &model.url, verified(A)).await;
    vault_has(&computer, None);
    let first = ask_google(&broca, "first", "hello", QUEUE).await;
    assert!(is_active(&first, "first"), "{first:?}");
    broca.status_in("first", &["paused"]).await;
    vault_has(&computer, Some(""));
    ask_google(&broca, "first", "hello", QUEUE).await.unwrap();
    let ended = broca.ended("first").await;
    let message = ended["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("without a Google Cloud project"),
        "{ended}"
    );
    model.assert_no_request();
    broca.stop().await;
}
