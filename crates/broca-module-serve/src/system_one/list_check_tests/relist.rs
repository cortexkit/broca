use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::catalog_refresh::PollError;
use crate::catalog_trust::{ListSource, SendList};

struct Refreshed {
    installed_b: AtomicBool,
    rate_b: Option<i64>,
    stalls: bool,
}

#[async_trait::async_trait]
impl ListSource for Arc<Refreshed> {
    fn installed(&self) -> Option<Option<String>> {
        Some(Some(
            if self.installed_b.load(Ordering::Acquire) {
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
        self.installed_b.store(true, Ordering::Release);
        Ok(())
    }
}

impl BatchCatalog for Refreshed {
    fn row(&self, catalog_id: &str) -> Option<ModelBatchRow> {
        self.listed(catalog_id).map(|listed| listed.row)
    }

    fn listed(&self, catalog_id: &str) -> Option<ListedRow> {
        let b = self.installed_b.load(Ordering::Acquire);
        let mut row = Installed(A).row(catalog_id)?;
        if b {
            row.input_rate_nanos = Some(self.rate_b?);
        }
        Some(ListedRow {
            row,
            trust_id: Some(if b { B } else { A }.into()),
        })
    }
}

fn role(kind: Kind) -> &'static str {
    match kind {
        Kind::Classify => STORE_ROLE,
        Kind::Extract => super::super::extract::STORE_ROLE,
    }
}

const NEW_RATE: i64 = 330_000_000;

#[test]
fn relist_classifier_price_keeps_legacy_encoding_and_decoding() {
    use super::super::classify::{FrozenRow, StoredPrices};
    let legacy = r#"{"input_rate_nanos":110000000,"output_rate_nanos":0}"#;
    let mut row: StoredPrices = serde_json::from_str(legacy).unwrap();
    assert_eq!(serde_json::to_string(&row).unwrap(), legacy);
    let new = FrozenRow {
        input_rate_nanos: Some(NEW_RATE),
        ..row.current
    };
    row.earlier.replace(row.current, new, [0].into_iter());
    row.current = new;
    let bytes = serde_json::to_string(&row).unwrap();
    assert_eq!(serde_json::from_str::<FrozenRow>(&bytes).unwrap(), new);
    let row: StoredPrices = serde_json::from_str(&bytes).unwrap();
    assert_eq!(
        row.cost([(0, (Some(10), None)), (1, (Some(10), None))]),
        Some(4_400)
    );
}

async fn prepared(kind: Kind, tag: &str, cap: Option<f64>) -> (Rig, Value) {
    let rig = Rig::new(&format!("relist-{kind:?}-{tag}")).await;
    kind.answers(&rig.cloudflare, "already answered");
    rig.trust.withdraw_after_answers(1);
    let reply = batch_result(
        rig.process(A),
        kind,
        "batch",
        &["already answered", kind.state()],
        cap,
    )
    .await
    .unwrap();
    assert_blocked(&reply["items"][1]);
    assert_eq!(rig.sent(), 1);
    rig.turn(verified(B));
    (rig, reply)
}

fn reopen(rig: &Rig, rate_b: Option<i64>, stalls: bool) -> (Arc<SystemOne>, Arc<Refreshed>) {
    let catalog = Arc::new(Refreshed {
        installed_b: AtomicBool::new(false),
        rate_b,
        stalls,
    });
    let list = SendList::new(rig.trust.reader.clone(), catalog.clone());
    (
        Arc::new(
            rig.service("reopened", catalog.clone())
                .with_send_list(list),
        ),
        catalog,
    )
}

#[tokio::test]
async fn extractor_refuses_a_remote_image_before_checking_the_model_list() {
    let rig = Rig::new("relist-extractor-invalid-image").await;
    rig.turn(verified(B));
    let (service, catalog) = reopen(&rig, Some(NEW_RATE), false);
    let body = json!({"method": OP_EXTRACT_RUN, "params": {
        "batch_id": "invalid", "model": CLAIRIC, "fields": {"total": {"type": "number"}},
        "items": [{"state": "Find the total", "images": ["https://images.invalid/invoice.png"]}]
    }})
    .to_string();
    let refusal = service
        .answer_extractor(body.as_bytes(), Some(&principal()), &stamp())
        .await
        .unwrap_err();
    let refusal: Refusal = serde_json::from_slice(&refusal).unwrap();
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(refusal.field(), Some("items[0].images[0]"));
    assert_eq!(rig.trust.reads(), 0);
    assert!(!catalog.installed_b.load(Ordering::Acquire));
    assert_eq!(rig.sent(), 0);
    assert!(service
        .store()
        .lookup(role(Kind::Extract), "invalid")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn classifier_and_extractor_relist_only_unanswered_items() {
    for kind in [Kind::Classify, Kind::Extract] {
        let (rig, previous) = prepared(kind, "answers", None).await;
        kind.succeeds(&rig.cloudflare);
        let (service, catalog) = reopen(&rig, Some(NEW_RATE), false);
        let states = ["already answered", kind.state()];
        let reply = batch_result(service.clone(), kind, "batch", &states, None)
            .await
            .unwrap();
        assert!(catalog.installed_b.load(Ordering::Acquire));
        assert_eq!(reply["items"][0], previous["items"][0]);
        assert!(reply["items"][1]["answers"].is_object(), "{reply}");
        assert_eq!(reply["cost_usd"].as_f64(), Some(0.0000044));
        assert_eq!(rig.sent(), 2);
        let stored = service
            .store()
            .lookup(role(kind), "batch")
            .unwrap()
            .unwrap();
        assert_eq!(stored.trust_id.as_deref(), Some(B));
        assert_eq!(stored.spent_nanos, 4_400);
        assert!(stored.frozen_row.contains(&NEW_RATE.to_string()));
        assert!(stored.frozen_row.contains("earlier"));
        rig.turn(verified(A));
        let replay = batch_result(service, kind, "batch", &states, None)
            .await
            .unwrap();
        assert_eq!(replay, reply);
        assert_eq!(rig.sent(), 2);
    }
}

#[tokio::test]
async fn classifier_and_extractor_relist_recheck_service_and_ceiling() {
    for kind in [Kind::Classify, Kind::Extract] {
        for rate in [None, Some(9_000_000_000_000)] {
            let cap = Some(0.01);
            let (rig, _) = prepared(
                kind,
                if rate.is_none() { "removed" } else { "ceiling" },
                cap,
            )
            .await;
            let (service, _) = reopen(&rig, rate, false);
            let states = ["already answered", kind.state()];
            let resumed = batch_result(service.clone(), kind, "batch", &states, cap).await;
            let fresh = batch_result(service.clone(), kind, "fresh", &[kind.state()], cap).await;
            let code = |result: &Result<Value, Value>| match result {
                Ok(reply) => {
                    reply["items"].as_array().unwrap().last().unwrap()["error"]["code"].clone()
                }
                Err(error) => error["code"].clone(),
            };
            assert!(code(&resumed).is_string(), "{resumed:?}");
            assert_eq!(code(&resumed), code(&fresh));
            if rate.is_some() {
                assert_eq!(code(&resumed), "cost_exceeded");
            }
            assert_eq!(rig.sent(), 1);
            let stored = service
                .store()
                .lookup(role(kind), "batch")
                .unwrap()
                .unwrap();
            assert_eq!(stored.trust_id.as_deref(), Some(A));
            assert_eq!(stored.spent_nanos, 1_100);
        }
    }
}

#[tokio::test]
async fn classifier_and_extractor_stop_waiting_for_a_relist() {
    for kind in [Kind::Classify, Kind::Extract] {
        let (rig, previous) = prepared(kind, "timeout", None).await;
        let (service, _) = reopen(&rig, Some(NEW_RATE), true);
        let reply = tokio::time::timeout(
            Duration::from_secs(4),
            batch_result(
                service.clone(),
                kind,
                "batch",
                &["already answered", kind.state()],
                None,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reply["items"][0], previous["items"][0]);
        assert_eq!(reply["items"][1]["error"]["code"], "provider_error");
        assert_eq!(reply["items"][1]["error"]["class"], "transient");
        assert_eq!(rig.sent(), 1);
        assert_eq!(
            service
                .store()
                .lookup(role(kind), "batch")
                .unwrap()
                .unwrap()
                .spent_nanos,
            1_100
        );
    }
}

#[tokio::test]
async fn named_classifier_relist_without_a_usable_list_keeps_only_saved_work() {
    let kind = Kind::Classify;
    let (rig, previous) = prepared(kind, "withdrawn", None).await;
    rig.turn(CatalogTrust {
        state: CatalogTrustState::Withdrawn,
        since_ms: 1,
        ..verified(A)
    });
    let (service, _) = reopen(&rig, Some(NEW_RATE), false);
    let before = service
        .store()
        .lookup(STORE_ROLE, "batch")
        .unwrap()
        .unwrap();
    let replay = batch_items(
        service.clone(),
        kind,
        "batch",
        &["already answered", kind.state()],
    )
    .await;
    let fresh = batch_items(service.clone(), kind, "fresh", &[kind.state()]).await;
    assert_eq!(replay[0], previous["items"][0]);
    for item in [&replay[1], &fresh[0]] {
        assert_eq!(item["error"]["code"], "provider_error");
        assert_eq!(item["error"]["class"], "transient");
        assert_eq!(item["error"]["message"], list_admission::UNAVAILABLE);
    }
    assert_eq!(rig.sent(), 1);
    assert!(service
        .store()
        .lookup(STORE_ROLE, "fresh")
        .unwrap()
        .is_none());
    let after = service
        .store()
        .lookup(STORE_ROLE, "batch")
        .unwrap()
        .unwrap();
    assert_eq!(after.frozen_row, before.frozen_row);
    assert_eq!(after.trust_id.as_deref(), Some(A));
    assert_eq!(after.outcomes, before.outcomes);
    assert_eq!(after.spent_nanos, 1_100);
}

#[tokio::test]
async fn named_classifier_and_extraction_tool_refuse_a_stale_row_in_passing() {
    let rig = Rig::new("relist-stale-classifier-and-tool").await;
    let lists = Arc::new(Refreshed {
        installed_b: AtomicBool::new(false),
        rate_b: Some(NEW_RATE),
        stalls: false,
    });
    let list = SendList::new(rig.trust.reader.clone(), lists.clone());
    // The catalog can still return A's row after the list check moves to B.
    let service = Arc::new(
        rig.service("stale-row", Arc::new(Installed(A)))
            .with_send_list(list),
    );
    let tools = service.fork_for_tools();
    let extractor = tools.tool_extractor().unwrap();
    let params = json!({
        "batch_id": "extract", "model": CLAIRIC, "max_cost_usd": 1,
        "fields": {"total": {"type": "number"}}, "items": [{"state": "Find the total"}]
    })
    .to_string();
    let admission = extractor.admit_tool(&params, None).unwrap();
    assert_eq!(admission.trust_id.as_deref(), Some(A));
    rig.turn(verified(B));

    let refused = batch_result(
        service,
        Kind::Classify,
        "classify",
        &["Is it urgent?"],
        None,
    )
    .await
    .unwrap_err();
    let scope = BatchScope::Run {
        agent_id: "agent".into(),
        run_id: "run".into(),
    };
    let tool_refused = extractor
        .execute_tool(
            &params,
            ToolScope {
                batch: &scope,
                project_id: None,
            },
            "digest",
            &admission,
            None,
            &images::PreparedImages(vec![None]),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal_spend(&tool_refused), Ok(RefusalSpend::NoSpend));
    for refusal in [refused, serde_json::to_value(tool_refused).unwrap()] {
        assert_eq!(refusal["code"], "provider_error");
        assert_eq!(refusal["message"], list_admission::UNAVAILABLE);
        assert_eq!(refusal["detail"]["class"], "transient");
    }
    assert!(lists.installed_b.load(Ordering::Acquire));
    assert_eq!(rig.sent(), 0);
}

#[tokio::test]
async fn named_classifier_relist_checks_spend_before_replacing_the_row() {
    let kind = Kind::Classify;
    let remaining = kind.state();
    let request = serde_json::from_value(json!({
        "batch_id": "batch", "model": CLEF, "items": [{"state": remaining}],
        "questions": {"q": {"type": "noul", "instructions": "Urgent?"}}
    }))
    .unwrap();
    let estimate = classify::estimate(&request, 0, NEW_RATE)
        .unwrap()
        .cost_nanos;
    // The new estimate fits by itself, but the paid item used 1,100 nanos of the ceiling.
    let cap = Some((estimate + 500) as f64 / 1e9);
    let (rig, _) = prepared(kind, "spent", cap).await;
    kind.succeeds(&rig.cloudflare);
    let (service, _) = reopen(&rig, Some(NEW_RATE), false);
    let before = service
        .store()
        .lookup(STORE_ROLE, "batch")
        .unwrap()
        .unwrap();
    let refusal = batch_result(
        service.clone(),
        kind,
        "batch",
        &["already answered", remaining],
        cap,
    )
    .await
    .unwrap_err();
    assert_eq!(refusal["code"], "cost_exceeded");
    assert_eq!(rig.sent(), 1);
    let after = service
        .store()
        .lookup(STORE_ROLE, "batch")
        .unwrap()
        .unwrap();
    assert_eq!(after.frozen_row, before.frozen_row);
    assert_eq!(after.trust_id.as_deref(), Some(A));
    assert_eq!(after.outcomes, before.outcomes);
    assert_eq!(after.spent_nanos, 1_100);

    let fresh = batch_result(service, kind, "fresh", &[remaining], cap)
        .await
        .unwrap();
    assert!(fresh["items"][0]["answers"].is_object(), "{fresh}");
    assert_eq!(rig.sent(), 2);
}
