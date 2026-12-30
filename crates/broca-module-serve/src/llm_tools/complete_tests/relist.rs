use std::sync::atomic::AtomicBool;

use fusiform_protocol::{CatalogTrust, CatalogTrustFormat, CatalogTrustState};

use super::*;
use crate::catalog_refresh::PollError;
use crate::catalog_trust::{ListSource, TestTrust};

const A: &str = "da901bdf022dd24ed3800951da1ff502";
const B: &str = "eb902bdf022dd24ed3800951da1ff503";
const KEY: &str = "prepared";

fn verified(id: &str) -> CatalogTrust {
    CatalogTrust {
        format: CatalogTrustFormat::V1,
        state: CatalogTrustState::Verified,
        id: id.into(),
        since_ms: 0,
        key_list_seq: 0,
        reason: String::new(),
    }
}

struct Lists {
    refreshed: AtomicBool,
    stalls: bool,
}

#[async_trait]
impl ListSource for Arc<Lists> {
    fn installed(&self) -> Option<Option<String>> {
        Some(Some(
            if self.refreshed.load(Ordering::Acquire) {
                B
            } else {
                A
            }
            .into(),
        ))
    }

    async fn refresh(&self) -> Result<(), PollError> {
        if self.stalls {
            return std::future::pending().await;
        }
        self.refreshed.store(true, Ordering::Release);
        Ok(())
    }
}

fn rig_with_list(
    root: &std::path::Path,
    owner: &str,
    select: Arc<FakeSelect>,
    sessions: Arc<FakeSessions>,
    list: Arc<SendList>,
) -> Rig {
    let store = SystemOneStore::open(root.join("system-one.db"))
        .unwrap()
        .with_feature_floor(root.join(broca_records::FEATURE_FLOOR_FILENAME));
    let mut rig = rig_on(Arc::new(store), owner, select, sessions);
    Arc::get_mut(&mut rig.complete).unwrap().send_list = Some(list);
    rig
}

async fn prepared(
    tag: &str,
    stalls: bool,
) -> (std::path::PathBuf, Arc<SendList>, Arc<Lists>, TestTrust) {
    let root = broca_test_support::scratch_root().join(format!("completion-relist-{tag}"));
    std::fs::create_dir_all(&root).unwrap();
    let trust = TestTrust::open(&root, verified(A));
    let lists = Arc::new(Lists {
        refreshed: AtomicBool::new(false),
        stalls,
    });
    let list = SendList::new(trust.reader.clone(), lists.clone());
    let sessions = Arc::new(FakeSessions::default());
    sessions
        .refusals
        .lock()
        .unwrap()
        .push_back(ServeError::Transient("no run started".into()));
    let rig = rig_with_list(
        &root,
        "first",
        FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
        sessions,
        list.clone(),
    );
    let result = refusal(&rig.call(text_call(), Some(KEY)).await.unwrap_err());
    assert_eq!(result["detail"]["no_spend"], true);
    assert_eq!(row(&rig).trust_id.as_deref(), Some(A));
    assert!(row(&rig).outcomes.is_empty());
    drop(rig);
    trust.answer(Some(verified(B)));
    trust.expire_permission();
    (root, list, lists, trust)
}

fn row(rig: &Rig) -> broca_store::system_one::StoredBatch {
    let call = admit(
        Some(&principal()),
        &flow_scope(),
        &arguments(text_call()),
        Some(KEY),
    )
    .unwrap();
    rig.store.lookup(STORE_ROLE, &call.key).unwrap().unwrap()
}

#[tokio::test]
async fn completion_relist_gets_a_new_routing_price_and_replays() {
    let (root, list, lists, _) = prepared("succeeds", false).await;
    let price = Price::metered(RatesPerMtok::new(number("7"), number("23")));
    let mut ended = completed("Blue", Some(10), Some(5));
    ended["usage"]["by_model"][0]["model"] = json!("claude-opus");
    let rig = rig_with_list(
        &root,
        "second",
        FakeSelect::answering(Ok(route("anthropic", "claude-opus", Some(price)))),
        FakeSessions::ending(vec![ended]),
        list,
    );
    let answer = rig.call(text_call(), Some(KEY)).await.unwrap();
    assert!(lists.refreshed.load(Ordering::Acquire));
    assert_eq!(rig.sessions.sent().len(), 1);
    assert_eq!(rig.sessions.sent()[0].request.model.model_id, "claude-opus");
    assert_eq!(rig.select.asked.lock().unwrap().len(), 1);
    let saved = row(&rig);
    assert_eq!(saved.trust_id.as_deref(), Some(B));
    let price: Frozen = serde_json::from_str(&saved.frozen_row).unwrap();
    assert_eq!(price.input_rate, 7_000_000_000);
    assert_eq!(saved.spent_nanos, 185_000);
    assert_eq!(
        rig.call(text_call(), Some(KEY)).await.unwrap().get(),
        answer.get()
    );
    assert_eq!(rig.sessions.sent().len(), 1);
    assert_eq!(rig.select.asked.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn completion_relist_joins_a_started_key_without_refreshing_its_price() {
    let root = broca_test_support::scratch_root().join("completion-relist-started");
    std::fs::create_dir_all(&root).unwrap();
    let trust = TestTrust::open(&root, verified(A));
    let lists = Arc::new(Lists {
        refreshed: AtomicBool::new(false),
        stalls: false,
    });
    let list = SendList::new(trust.reader.clone(), lists.clone());
    let sessions = FakeSessions::ending(vec![completed("Blue", Some(10), Some(5))]);
    *sessions.read_errors.lock().unwrap() = 1;
    let first = rig_with_list(
        &root,
        "first",
        FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
        sessions.clone(),
        list.clone(),
    );
    first.call(text_call(), Some(KEY)).await.unwrap_err();
    assert_eq!(sessions.sent().len(), 1);
    assert!(row(&first).outcomes.is_empty());
    drop(first);
    trust.answer(Some(verified(B)));
    trust.expire_permission();
    let resumed = rig_with_list(
        &root,
        "second",
        FakeSelect::answering(Err(RoutingCallError::Unavailable(
            "do not price a started run".into(),
        ))),
        sessions.clone(),
        list,
    );
    assert!(resumed
        .call(text_call(), Some(KEY))
        .await
        .unwrap()
        .get()
        .contains("Blue"));
    assert!(resumed.select.asked.lock().unwrap().is_empty());
    assert!(!lists.refreshed.load(Ordering::Acquire));
    assert_eq!(sessions.sent().len(), 1);
    let stored = row(&resumed);
    assert_eq!(stored.trust_id.as_deref(), Some(A));
    assert_eq!(stored.spent_nanos, 105_000);
}

/// A run started under the key on another model than the approved one. The approval can't use it,
/// but the run may have cost money, so the refusal must not say that nothing was spent.
#[tokio::test]
async fn completion_relist_leaves_the_cost_of_a_run_on_another_model_unknown() {
    let root = broca_test_support::scratch_root().join("completion-relist-other-model");
    std::fs::create_dir_all(&root).unwrap();
    let trust = TestTrust::open(&root, verified(A));
    let lists = Arc::new(Lists {
        refreshed: AtomicBool::new(false),
        stalls: false,
    });
    let list = SendList::new(trust.reader.clone(), lists);
    let sessions = FakeSessions::ending(vec![completed("Blue", Some(10), Some(5))]);
    // The run starts, and its end can't be read, so the key has no recorded outcome.
    *sessions.read_errors.lock().unwrap() = 1;
    let rig = rig_with_list(
        &root,
        "first",
        FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
        sessions.clone(),
        list,
    );
    rig.call(text_call(), Some(KEY)).await.unwrap_err();
    assert_eq!(sessions.sent().len(), 1);
    let mut approved = approved_call(&rig);
    let mut route: Value = serde_json::from_str(&approved.frozen_row).unwrap();
    route["model"]["model"] = json!("claude-opus");
    approved.frozen_row = route.to_string();
    let refused = refusal(
        &rig.complete
            .approved(approved, &flow_scope())
            .await
            .unwrap_err(),
    );
    assert_eq!(refused["code"], "no_route");
    assert_eq!(refused["detail"]["cost_unknown"], true, "{refused}");
    assert!(refused["detail"].get("no_spend").is_none(), "{refused}");
    assert_eq!(sessions.sent().len(), 1);
}

/// A queued send that ended undelivered is the key's outcome, also when the record is resumed after
/// the model list changed: the repeat neither says the call is still running nor prices it again.
#[tokio::test]
async fn completion_relist_records_a_queued_send_that_was_never_delivered() {
    for (index, (seen, sent)) in withdrawal::undelivered_ends()
        .into_iter()
        .zip(withdrawal::undelivered_ends())
        .enumerate()
    {
        let (root, list, _, _) = prepared(&format!("undelivered-{index}"), false).await;
        let sessions = Arc::new(FakeSessions {
            status_refusal: Mutex::new(Some(seen)),
            ..Default::default()
        });
        sessions.refusals.lock().unwrap().push_back(sent);
        let rig = rig_with_list(
            &root,
            "second",
            FakeSelect::answering(Err(RoutingCallError::Unavailable(
                "do not price an ended send".into(),
            ))),
            sessions.clone(),
            list,
        );
        let first = rig.call(text_call(), Some(KEY)).await.unwrap_err();
        let answer = refusal(&first);
        assert_eq!(answer["detail"]["no_spend"], true, "{index}: {answer}");
        let saved = row(&rig);
        assert_eq!(saved.outcomes.len(), 1, "{index}");
        assert_eq!(saved.spent_nanos, 0, "{index}");
        let again = rig.call(text_call(), Some(KEY)).await.unwrap_err();
        assert_eq!(again, first, "{index}");
        assert_eq!(row(&rig).outcomes.len(), 1, "{index}");
        assert!(rig.select.asked.lock().unwrap().is_empty());
        assert!(sessions.sent().is_empty());
        assert!(sessions.refusals.lock().unwrap().is_empty());
    }
}

/// The prepared call as the person approved it, on the route its record holds.
fn approved_call(rig: &Rig) -> Approved {
    let call = admit(
        Some(&principal()),
        &flow_scope(),
        &arguments(text_call()),
        Some(KEY),
    )
    .unwrap();
    Approved {
        batch_id: held_batch_id(&call.key),
        batch_scope: call.scope,
        principal: Some(principal()),
        request: call.identity,
        args_digest: call.digest,
        frozen_row: row(rig).frozen_row,
    }
}

/// The person's approval stands for the model it named. A call that still runs on that model isn't
/// asked about again, whether its model list is the one it was held with or a newer one.
#[tokio::test]
async fn completion_relist_runs_an_approved_call_on_its_model() {
    for newer in [false, true] {
        let tag = format!("approved-{newer}");
        let (root, list, _, trust) = prepared(&tag, false).await;
        if !newer {
            trust.answer(Some(verified(A)));
        }
        let rig = rig_with_list(
            &root,
            "approved",
            FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
            FakeSessions::ending(vec![completed("Blue", Some(10), Some(5))]),
            list,
        );
        let approved = approved_call(&rig);
        let answer = rig.complete.approved(approved, &flow_scope()).await;
        assert!(answer.unwrap().get().contains("Blue"), "{tag}");
        assert_eq!(rig.sessions.sent().len(), 1, "{tag}");
        let asked = rig.select.asked.lock().unwrap().len();
        assert_eq!(asked, usize::from(newer), "{tag}");
        let list_id = if newer { B } else { A };
        assert_eq!(row(&rig).trust_id.as_deref(), Some(list_id), "{tag}");
    }
}

#[tokio::test]
async fn completion_relist_cannot_substitute_another_model_under_approval() {
    let (root, list, _, _) = prepared("approval", false).await;
    let rig = rig_with_list(
        &root,
        "approved",
        FakeSelect::answering(Ok(route("anthropic", "claude-opus", Some(metered())))),
        Arc::new(FakeSessions::default()),
        list,
    );
    let approved = approved_call(&rig);
    let refused = refusal(
        &rig.complete
            .approved(approved, &flow_scope())
            .await
            .unwrap_err(),
    );
    assert_eq!(refused["code"], "no_route");
    assert_eq!(refused["detail"]["no_spend"], true);
    assert!(rig.select.asked.lock().unwrap()[0].pin.is_some());
    assert!(rig.sessions.sent().is_empty());
    assert_eq!(row(&rig).trust_id.as_deref(), Some(A));
}

#[tokio::test]
async fn completion_relist_rechecks_routing_and_the_ceiling() {
    for (tag, result, code) in [
        (
            "too-expensive",
            Ok(route(
                "anthropic",
                "claude-sonnet",
                Some(Price::metered(RatesPerMtok::new(
                    number("7"),
                    number("5000"),
                ))),
            )),
            "cost_exceeded",
        ),
        (
            "missing",
            Err(RoutingCallError::Refused {
                code: "no_route".into(),
                message: "no model serves this request".into(),
                detail: Value::Null,
            }),
            "no_route",
        ),
    ] {
        let (root, list, _, _) = prepared(tag, false).await;
        let rig = rig_with_list(
            &root,
            "second",
            FakeSelect::answering(result),
            Arc::new(FakeSessions::default()),
            list,
        );
        let resumed = refusal(&rig.call(text_call(), Some(KEY)).await.unwrap_err());
        let fresh = refusal(&rig.call(text_call(), Some("new-key")).await.unwrap_err());
        assert_eq!(resumed, fresh);
        assert_eq!(resumed["code"], code);
        assert_eq!(resumed["detail"]["no_spend"], true);
        assert_eq!(row(&rig).trust_id.as_deref(), Some(A));
        assert_eq!(row(&rig).spent_nanos, 0);
        assert!(rig.sessions.sent().is_empty());
    }
}

#[tokio::test]
async fn completion_relist_does_not_wait_for_a_stalled_refresh() {
    let (root, list, _, _) = prepared("stalls", true).await;
    let rig = rig_with_list(
        &root,
        "second",
        FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
        Arc::new(FakeSessions::default()),
        list,
    );
    let result = tokio::time::timeout(Duration::from_secs(4), rig.call(text_call(), Some(KEY)))
        .await
        .unwrap()
        .unwrap_err();
    let result = refusal(&result);
    assert_eq!(result["code"], "provider_error");
    assert_eq!(result["detail"]["no_spend"], true);
    assert_eq!(result["detail"]["class"], "transient");
    assert!(rig.select.asked.lock().unwrap().is_empty());
    assert!(rig.sessions.sent().is_empty());
    assert_eq!(row(&rig).spent_nanos, 0);
}

#[tokio::test]
async fn completion_relist_checks_the_new_provider_before_replacing_the_row() {
    #[derive(Default)]
    struct PrivateContent(Mutex<Vec<String>>);

    #[async_trait]
    impl Gate for PrivateContent {
        async fn admit(&self, _: &SendScope, provider: &str) -> Result<(), Vec<u8>> {
            self.0.lock().unwrap().push(provider.into());
            if provider == "openai" {
                Err(br#"{"code":"private_content_refused"}"#.to_vec())
            } else {
                Ok(())
            }
        }
    }

    let (root, list, _, _) = prepared("private-content", false).await;
    let rig = rig_with_list(
        &root,
        "second",
        FakeSelect::answering(Ok(route("openai", "gpt-5", Some(metered())))),
        FakeSessions::ending(vec![completed("Blue", Some(10), Some(5))]),
        list,
    );
    let before = row(&rig);
    let gate = PrivateContent::default();
    let refused = rig
        .complete
        .answer(
            Some(&principal()),
            &flow_scope(),
            &arguments(text_call()),
            Some(KEY),
            &gate,
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(refusal(&refused)["code"], "private_content_refused");
    assert_eq!(*gate.0.lock().unwrap(), ["openai"]);
    assert_eq!(rig.select.asked.lock().unwrap().len(), 1);
    assert_relist_did_not_send_or_replace(&rig, &before);
}

#[tokio::test]
async fn completion_relist_refuses_if_the_list_changes_after_selection() {
    struct ChangesList<'a>(&'a Lists, &'a TestTrust);

    #[async_trait]
    impl Gate for ChangesList<'_> {
        async fn admit(&self, _: &SendScope, _: &str) -> Result<(), Vec<u8>> {
            let Self(lists, trust) = self;
            assert!(lists.refreshed.load(Ordering::Acquire));
            lists.refreshed.store(false, Ordering::Release);
            trust.answer(Some(verified(A)));
            trust.expire_permission();
            Ok(())
        }
    }

    let (root, list, lists, trust) = prepared("list-changes", false).await;
    let rig = rig_with_list(
        &root,
        "second",
        FakeSelect::answering(Ok(route("anthropic", "claude-opus", Some(metered())))),
        FakeSessions::ending(vec![completed("Blue", Some(10), Some(5))]),
        list,
    );
    let before = row(&rig);
    let refused = refusal(
        &rig.complete
            .answer(
                Some(&principal()),
                &flow_scope(),
                &arguments(text_call()),
                Some(KEY),
                &ChangesList(&lists, &trust),
                None,
            )
            .await
            .unwrap_err(),
    );
    assert_eq!(refused["code"], "provider_error");
    assert_eq!(refused["message"], list_admission::UNAVAILABLE);
    assert_eq!(refused["detail"]["class"], "transient");
    assert_eq!(refused["detail"]["no_spend"], true);
    assert_eq!(rig.select.asked.lock().unwrap().len(), 1);
    assert_relist_did_not_send_or_replace(&rig, &before);
}

fn assert_relist_did_not_send_or_replace(rig: &Rig, before: &broca_store::system_one::StoredBatch) {
    let after = row(rig);
    assert_eq!(after.frozen_row, before.frozen_row);
    assert_eq!(after.trust_id.as_deref(), Some(A));
    assert_eq!(after.model, before.model);
    assert_eq!(after.spent_nanos, 0);
    assert!(after.outcomes.is_empty());
    assert!(!after.running);
    assert!(rig.sessions.sent().is_empty());
}
