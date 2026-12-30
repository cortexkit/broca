//! The trust id a stored batch keeps with its prices: the id of the model list they were read
//! from, through every path that stores a row, and never the id of the list that replaced it.

use super::*;
use crate::llm_tools::held_images_tests::{stamp, Marked};
use broca_store::grants::GrantsStore;
use broca_store::system_one::StoredBatch;
use std::path::{Path, PathBuf};

const A: &str = "b5c5d3e41310b47d2bf2e7e3663c8c4f";
const B: &str = "c6d6e4f52421c58e3c03f8f4774d9d50";
const V16: &str = broca_records::floor::CATALOG_TRUST_FEATURE;
const RATE: i64 = UNMARKED_LIST.input_rate_nanos;

/// The list that replaces the first one in these tests.
const REPLACEMENT: ModelList = ModelList {
    trust_id: Some(B),
    input_rate_nanos: 7_000_000,
};

fn first_list(trust_id: Option<&'static str>) -> ModelList {
    ModelList {
        trust_id,
        ..UNMARKED_LIST
    }
}

fn state_root(label: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let root = broca_test_support::scratch_root().join(format!(
        "system-one-trust-id-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn floor(root: &Path) -> PathBuf {
    root.join(broca_records::FEATURE_FLOOR_FILENAME)
}

fn floor_names_trust_ids(root: &Path) -> bool {
    broca_records::read_floor(&floor(root))
        .unwrap()
        .contains(V16)
}

fn open(root: &Path) -> SystemOneStore {
    SystemOneStore::open(root.join("system-one.db"))
        .unwrap()
        .with_feature_floor(floor(root))
}

fn open_grants(root: &Path) -> GrantsStore {
    GrantsStore::open(root.join("grants.db"))
        .unwrap()
        .with_feature_floor(floor(root))
}

fn assert_row(row: &StoredBatch, trust_id: Option<&str>, input_rate_nanos: i64) {
    assert_eq!(row.trust_id.as_deref(), trust_id);
    let prices: Value = serde_json::from_str(&row.frozen_row).unwrap();
    assert_eq!(prices["input_rate_nanos"], input_rate_nanos);
}

fn routed_row(rig: &RoutedRig) -> StoredBatch {
    rig.store.lookup(STORE_ROLE, "routed").unwrap().unwrap()
}

fn routed_journal(rig: &RoutedRig) -> Value {
    let routing = rig.store.routing(STORE_ROLE, "routed").unwrap().unwrap();
    serde_json::from_str(&routing.runs).unwrap()
}

/// A stand-in that presents no credential, so a model tool may use it without a vault.
struct NoCredential(Arc<StandIn>);

#[async_trait]
impl ClassifierProvider for NoCredential {
    fn egress_host(&self) -> String {
        self.0.egress_host()
    }

    fn credential_id(&self) -> Option<String> {
        None
    }

    async fn call(&self, body: String) -> ProviderReply {
        self.0.call(body).await
    }
}

/// One process serving fixed-credential batches from the store in `root`, under `list`.
fn fixed_service(root: &Path, list: ModelList) -> (Arc<SystemOne>, Arc<StandIn>) {
    let provider = Arc::new(StandIn::default());
    let catalog = FrozenCatalog::new(catalog().0.clone());
    *catalog.list.lock().unwrap() = list;
    let service = SystemOne::new(
        Arc::new(open(root)),
        format!("process-{:?}", list.trust_id),
        Arc::new(catalog),
        vec![ModelPin::jev(Arc::new(NoCredential(provider.clone())))],
        Config::default(),
        Arc::default(),
    );
    (Arc::new(service), provider)
}

fn fixed_request() -> String {
    json!({"batch_id":"fixed","model":JEV,
        "questions":{"q":{"type":"noul","instructions":"true?"}},"items":[{"state":"x"}]})
    .to_string()
}

#[tokio::test]
async fn a_batch_keeps_the_id_of_the_list_that_priced_it() {
    for first in [None, Some(A)] {
        let root = state_root("fixed");
        let (service, provider) = fixed_service(&root, first_list(first));
        provider.script("x", vec![Script::Unconnected]);
        service
            .clone()
            .spawn_legacy_call_for_test(fixed_request(), test_scope())
            .await
            .unwrap();
        let live = service
            .store()
            .lookup(STORE_ROLE, "fixed")
            .unwrap()
            .unwrap();
        assert_row(&live, first, RATE);
        assert_eq!(floor_names_trust_ids(&root), first.is_some());
        drop(service);

        // After a restart under another list, the item that was never answered is asked again.
        let (service, provider) = fixed_service(&root, REPLACEMENT);
        let reopened = service
            .store()
            .lookup(STORE_ROLE, "fixed")
            .unwrap()
            .unwrap();
        assert_row(&reopened, first, RATE);
        provider.script("x", vec![Script::Answer(answered(Some(7)))]);
        service
            .clone()
            .spawn_legacy_call_for_test(fixed_request(), test_scope())
            .await
            .unwrap();
        assert_eq!(provider.calls("x"), 1);
        let resumed = service
            .store()
            .lookup(STORE_ROLE, "fixed")
            .unwrap()
            .unwrap();
        assert_row(&resumed, first, RATE);

        // A model tool that admits a recorded batch again takes its prices and id from the row.
        let recorded = StoredBatch {
            frozen_row: json!({"input_rate_nanos":RATE,"charge_basis":"metered_api"}).to_string(),
            ..resumed
        };
        let admitted = service
            .admit_tool(&fixed_request(), Some(&recorded))
            .unwrap();
        assert_eq!(admitted.trust_id.as_deref(), first);
        let admitted = service.admit_tool(&fixed_request(), None).unwrap();
        assert_eq!(admitted.trust_id.as_deref(), Some(B));
        drop(service);
        broca_test_support::remove_rig_dir(root);
    }
}

#[tokio::test]
async fn a_batch_with_an_id_is_refused_when_the_feature_floor_cannot_be_raised() {
    let root = state_root("floor");
    // A directory where the floor file belongs can't be read or replaced as a floor.
    std::fs::create_dir(floor(&root)).unwrap();
    let (service, provider) = fixed_service(&root, first_list(Some(A)));
    let refusal = service
        .clone()
        .spawn_legacy_call_for_test(fixed_request(), test_scope())
        .await
        .unwrap_err();
    let refusal: Value = serde_json::from_slice(&refusal).unwrap();
    assert_eq!(refusal["code"], "internal_error");
    assert!(provider.calls.lock().unwrap().is_empty());
    assert_eq!(service.store().lookup(STORE_ROLE, "fixed").unwrap(), None);

    let rig = routed_rig_with_store(Arc::new(open(&root)), Router::new(true, true));
    *rig.catalog.list.lock().unwrap() = first_list(Some(A));
    let refusal = call(&rig, &routed_request(&["x"])).await.unwrap_err();
    assert_eq!(refusal["code"], "internal_error");
    assert!(rig.provider.calls.lock().unwrap().is_empty());
    let routing = rig.store.routing(STORE_ROLE, "routed").unwrap().unwrap();
    assert!(!routing.runs.contains(A) && !routing.choice.contains(A));
    assert_eq!(routed_row(&rig).trust_id, None);
    drop((service, rig));
    broca_test_support::remove_rig_dir(root);
}

/// Routing's choice waits in the batch's journal until an account is admitted, so the journal
/// must keep the id too.
#[tokio::test]
async fn a_routed_choice_keeps_its_id_while_it_waits_for_an_account() {
    for first in [None, Some(A)] {
        let root = state_root("routed");
        let router = Router::new(true, true);
        router
            .lose_first_admission_before_grant
            .store(true, Ordering::SeqCst);
        let rig = routed_rig_with_store(Arc::new(open(&root)), router.clone());
        *rig.catalog.list.lock().unwrap() = first_list(first);
        call(&rig, &routed_request(&["x"])).await.unwrap_err();
        let selected = &routed_journal(&rig)["selected"];
        assert_eq!(selected.get("trust_id"), first.map(|id| json!(id)).as_ref());
        assert_eq!(routed_row(&rig).frozen_row, "{}", "no choice is frozen yet");
        assert_eq!(routed_row(&rig).trust_id, None);
        assert_eq!(floor_names_trust_ids(&root), first.is_some());
        drop(rig);

        let rig = routed_rig_with_store(Arc::new(open(&root)), router);
        *rig.catalog.list.lock().unwrap() = REPLACEMENT;
        rig.provider
            .script("x", vec![Script::Answer(answered(Some(7)))]);
        call(&rig, &routed_request(&["x"])).await.unwrap();
        assert_row(&routed_row(&rig), first, RATE);
        drop(rig);
        broca_test_support::remove_rig_dir(root);
    }
}

/// When an account fails before any answer, routing chooses once more, from the list of that
/// moment. The row takes that choice's prices and id together, or keeps both of its own.
#[tokio::test]
async fn a_replaced_choice_brings_its_own_id() {
    for first in [None, Some(A)] {
        for refused in [false, true] {
            let root = state_root("reselected");
            let rig = routed_rig_with_store(Arc::new(open(&root)), Router::new(true, true));
            *rig.catalog.list.lock().unwrap() = first_list(first);
            *rig.catalog.next_list.lock().unwrap() = Some(REPLACEMENT);
            rig.router
                .refuse_reselection
                .store(refused, Ordering::SeqCst);
            // A refused sign-in is tried twice before its account is given up.
            let failure = Script::Status(401, None);
            let answer = Script::Answer(answered(Some(7)));
            rig.provider
                .script("x", vec![failure.clone(), failure, answer]);
            let reply = call(&rig, &routed_request(&["x"])).await;
            assert_eq!(reply.is_err(), refused);
            assert_eq!(rig.router.selects.load(Ordering::SeqCst), 2);
            let (trust_id, rate) = if refused {
                (first, RATE)
            } else {
                (Some(B), REPLACEMENT.input_rate_nanos)
            };
            assert_row(&routed_row(&rig), trust_id, rate);
            assert_eq!(routed_journal(&rig)["reselection"]["choice"]["trust_id"], B);
            assert!(
                floor_names_trust_ids(&root),
                "the journal names an id even where the row has none"
            );
            drop(rig);
            broca_test_support::remove_rig_dir(root);
        }
    }
}

/// A call held for the person's consent runs later at the prices it was held with, so it keeps
/// their id while the list changes under it.
#[tokio::test]
async fn an_approved_tool_call_stores_the_id_it_was_held_with() {
    for first in [None, Some(A)] {
        for model in [Some(JEV), None] {
            let root = state_root("held");
            let rig = tool::ToolRig::with_stores(Arc::new(Marked), open(&root), open_grants(&root));
            *rig.catalog.list.lock().unwrap() = first_list(first);
            rig.call(&stamp(), "held", model).await.unwrap();
            let held = rig.held("held");
            assert_eq!(held.trust_id.as_deref(), first);
            assert_eq!(floor_names_trust_ids(&root), first.is_some());
            *rig.catalog.list.lock().unwrap() = REPLACEMENT;
            rig.approve(&held).await;
            assert_eq!(rig.provider.calls("sample"), 1);
            let row = rig
                .store
                .lookup(LLM_CLASSIFY_STORE_ROLE, &held.batch_id)
                .unwrap()
                .unwrap();
            assert_row(&row, first, RATE);
            drop(rig);
            broca_test_support::remove_rig_dir(root);
        }
    }
}

/// The live catalog reads a row and its id from one copy of the process's list.
#[test]
fn the_live_catalog_names_the_list_a_row_was_read_from() {
    let _gate = broca_catalog::runtime::test_catalog_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (trust_id, context) in [(None, 1_000), (Some(A), 2_000), (Some(B), 3_000)] {
        let row = json!({
            "existence": "present",
            "model.kind": "decision",
            "limit.context": context,
        });
        let cache = Arc::new(broca_catalog::CatalogCache::empty());
        cache
            .install_for_test(
                broca_catalog::FusiformCatalogResponse {
                    trust_id: trust_id.map(str::to_owned),
                    source: "test".into(),
                    resolved_at_ms: 1,
                    catalog_version: 1,
                    models: [(JEV.to_owned(), serde_json::from_value(row).unwrap())].into(),
                    withheld: vec![],
                    uncertain: vec![],
                    wire_corrections: vec![],
                },
                broca_catalog::CatalogSource::Fusiform,
            )
            .unwrap();
        broca_catalog::install_global_catalog_cache(cache);
        let listed = LiveCatalog.listed(JEV).unwrap();
        assert_eq!(listed.trust_id.as_deref(), trust_id);
        assert_eq!(listed.row, LiveCatalog.row(JEV).unwrap());
        assert_eq!(listed.row.context_tokens, Some(context));
    }
}
