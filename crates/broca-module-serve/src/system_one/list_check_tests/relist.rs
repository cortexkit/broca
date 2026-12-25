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
        let stored = service.store.lookup(role(kind), "batch").unwrap().unwrap();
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
            let stored = service.store.lookup(role(kind), "batch").unwrap().unwrap();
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
                .store
                .lookup(role(kind), "batch")
                .unwrap()
                .unwrap()
                .spent_nanos,
            1_100
        );
    }
}
