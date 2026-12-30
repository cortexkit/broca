use super::*;
use crate::catalog_trust::{FrozenListId, TestTrust};
use cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN;
use fusiform_protocol::{CatalogTrust, CatalogTrustFormat, CatalogTrustState};

const ADMISSION_BLOCK: (&str, &str) = (CATALOG_WITHDRAWN, "routing refused the list");
// The fixture charges $0.042 per million input tokens, and the paid item reports 10 tokens.
const PAID_NANOS: u64 = 420;

fn follow_list_trust(rig: &RoutedRig, root: &std::path::Path) -> TestTrust {
    let trust = TestTrust::open(
        root,
        CatalogTrust {
            format: CatalogTrustFormat::V1,
            state: CatalogTrustState::Verified,
            id: "b5c5d3e41310b47d2bf2e7e3663c8c4f".into(),
            since_ms: 0,
            key_list_seq: 0,
            reason: String::new(),
        },
    );
    rig.service
        .routing
        .as_ref()
        .unwrap()
        .client
        .follow_list_trust(trust.reader.clone());
    trust
}

async fn leave_one_item_open(rig: &RoutedRig, params: &str) -> Value {
    rig.provider
        .script("paid", vec![Script::Answer(answered(Some(10)))]);
    rig.provider.script("open", vec![Script::Unconnected]);
    let answer = call(rig, params).await.unwrap();
    serde_json::from_str(answer.get()).unwrap()
}

fn assert_partial_reply(rig: &RoutedRig, first: &Value, blocked: &Value) {
    assert_eq!(blocked["items"][0], first["items"][0]);
    assert_eq!(blocked["items"][0]["answers"]["q"]["noul"], 0.5);
    assert_eq!(blocked["usage"]["input_tokens"], 10);
    assert_eq!(blocked["cost_usd"], 0.00000042);
    assert_list_error(&blocked["items"][1]["error"]);
    assert_eq!(rig.provider.calls("paid"), 1);
    assert_eq!(rig.provider.calls("open"), 1);
    assert_eq!(
        rig.store
            .lookup(STORE_ROLE, "routed")
            .unwrap()
            .unwrap()
            .spent_nanos,
        PAID_NANOS
    );
}

fn assert_list_error(error: &Value) {
    assert_eq!(error["code"], "provider_error", "{error}");
    assert_eq!(error["class"], "transient", "{error}");
    assert!(error.get("retry_after_ms").is_none());
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|message| message.contains("model list was withdrawn")),
        "{error}"
    );
}

#[tokio::test(start_paused = true)]
async fn withdrawn_readmission_returns_the_paid_answer_without_sending_again() {
    let _clock = ManualClock::new();
    let rig = routed_rig(true, true);
    let root = broca_test_support::scratch_root().join("classifier-readmission-list-block");
    std::fs::create_dir_all(&root).unwrap();
    let trust = follow_list_trust(&rig, &root);
    let params = routed_request(&["paid", "open"]);
    let first = leave_one_item_open(&rig, &params).await;
    let before = rig.store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
    rig.router.clear();

    *rig.router.admission_refused.lock().unwrap() = Some(ADMISSION_BLOCK);
    let answer = call(&rig, &params).await.unwrap();
    assert_partial_reply(&rig, &first, &serde_json::from_str(answer.get()).unwrap());
    assert_eq!(rig.router.bodies("route.account_for").len(), 1);
    assert!(rig.router.bodies("route.select").is_empty());
    assert!(rig.router.bodies("route.account_observe").is_empty());
    assert_eq!(
        rig.store
            .lookup(STORE_ROLE, "routed")
            .unwrap()
            .unwrap()
            .outcomes,
        before.outcomes
    );
    trust.writes_ended().await;
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test(start_paused = true)]
async fn withdrawn_replay_of_unknown_admission_returns_stored_answers() {
    let _clock = ManualClock::new();
    let rig = routed_rig(true, true);
    let root = broca_test_support::scratch_root().join("classifier-admission-replay-list-block");
    std::fs::create_dir_all(&root).unwrap();
    let trust = follow_list_trust(&rig, &root);
    let params = routed_request(&["paid", "open"]);
    let first = leave_one_item_open(&rig, &params).await;
    let before = rig.store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
    rig.router.clear();

    rig.router
        .lose_first_admission_before_grant
        .store(true, Ordering::SeqCst);
    let unavailable = call(&rig, &params).await.unwrap_err();
    assert_eq!(unavailable["code"], "routing_unavailable");
    let requests = rig.router.bodies("route.account_for");
    assert_eq!(requests.len(), 1);
    rig.router.clear();

    *rig.router.admission_refused.lock().unwrap() = Some(ADMISSION_BLOCK);
    let answer = call(&rig, &params).await.unwrap();
    assert_partial_reply(&rig, &first, &serde_json::from_str(answer.get()).unwrap());
    assert_eq!(rig.router.bodies("route.account_for"), requests);
    assert!(rig.router.bodies("route.select").is_empty());
    assert!(rig.router.bodies("route.account_observe").is_empty());
    assert_eq!(
        rig.store
            .lookup(STORE_ROLE, "routed")
            .unwrap()
            .unwrap()
            .outcomes,
        before.outcomes
    );
    trust.writes_ended().await;
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test(start_paused = true)]
async fn routing_list_block_on_renewal_preserves_the_answer_and_spend() {
    let _clock = ManualClock::new();
    let root = broca_test_support::scratch_root().join("classifier-renewal-list-block");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("system-one.db");
    let store = Arc::new(SystemOneStore::open(&path).unwrap());
    let rig = routed_rig_with_store(store.clone(), Router::new(true, true));
    let trust = follow_list_trust(&rig, &root);
    let check = trust.reader.request_check(FrozenListId::known(None));
    check.check().await.unwrap();
    let reads = trust.reads();

    let (reply, _) =
        refusals::renewal_reply(&rig, CATALOG_WITHDRAWN, json!({"retry_after_ms": 60000})).await;
    assert_list_error(&reply["items"][1]["error"]);
    let spent = |store: &SystemOneStore| {
        store
            .lookup(STORE_ROLE, "routed")
            .unwrap()
            .unwrap()
            .spent_nanos
    };
    assert_eq!(spent(&store), PAID_NANOS);
    assert_eq!(spent(&SystemOneStore::open(&path).unwrap()), PAID_NANOS);
    trust.answer_legacy();
    check.check().await.unwrap();
    assert_eq!(trust.reads(), reads + 1);
    drop((rig, store));
    trust.writes_ended().await;
    broca_test_support::remove_rig_dir(&root);
}
