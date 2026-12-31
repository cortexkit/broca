use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    Arc,
};

use tokio::sync::Notify;

use super::send_check::{Order, YesFor};
use super::{build_provider_http_client, ProviderError, ProviderHttpClient};
use crate::{HandoffCheck, HandoffClaim};

#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::transport) struct Counts {
    pub(in crate::transport) preparations: usize,
    pub(in crate::transport) claims: usize,
    pub(in crate::transport) successful_claims: usize,
    pub(in crate::transport) dropped_unused: usize,
}

pub(in crate::transport) struct TestGate {
    state: Arc<ClaimState>,
    preparations: AtomicUsize,
    refuse_at: Option<usize>,
    hold_at: Option<usize>,
    on_claim: Option<Arc<dyn Fn() + Send + Sync>>,
    pub(in crate::transport) held: Notify,
    pub(in crate::transport) release: Notify,
}

// Claims share revocation and counters without keeping the gate itself alive.
struct ClaimState {
    order: Order,
    revoked: AtomicBool,
    claims: AtomicUsize,
    successful_claims: AtomicUsize,
    dropped_unused: AtomicUsize,
}

impl TestGate {
    pub(in crate::transport) fn new(order: &Order) -> Self {
        Self {
            state: Arc::new(ClaimState {
                order: order.clone(),
                revoked: AtomicBool::new(false),
                claims: AtomicUsize::new(0),
                successful_claims: AtomicUsize::new(0),
                dropped_unused: AtomicUsize::new(0),
            }),
            preparations: AtomicUsize::new(0),
            refuse_at: None,
            hold_at: None,
            on_claim: None,
            held: Notify::new(),
            release: Notify::new(),
        }
    }

    /// Refuse the numbered preparation (counting from one).
    pub(in crate::transport) fn refuse_at(mut self, preparation: usize) -> Self {
        self.refuse_at = Some(preparation);
        self
    }

    /// Signal `held` during the numbered preparation and wait for `release` before answering.
    pub(in crate::transport) fn hold_at(mut self, preparation: usize) -> Self {
        self.hold_at = Some(preparation);
        self
    }

    /// Run a nonblocking callback once a claim succeeds, before returning to the sender.
    pub(in crate::transport) fn on_claim(
        mut self,
        callback: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        self.on_claim = Some(Arc::new(callback));
        self
    }

    pub(in crate::transport) fn revoke(&self) {
        self.state.revoked.store(true, SeqCst);
    }

    pub(in crate::transport) fn counts(&self) -> Counts {
        Counts {
            preparations: self.preparations.load(SeqCst),
            claims: self.state.claims.load(SeqCst),
            successful_claims: self.state.successful_claims.load(SeqCst),
            dropped_unused: self.state.dropped_unused.load(SeqCst),
        }
    }
}

pub(in crate::transport) fn preparation_refused() -> ProviderError {
    serde_json::from_value(serde_json::json!({
        "class": "permanent",
        "message": "Handoff preparation refused this model request.",
        "provider_code": "handoff_preparation_refused",
    }))
    .unwrap()
}

pub(in crate::transport) fn claim_refused() -> ProviderError {
    serde_json::from_value(serde_json::json!({
        "class": "permanent",
        "message": "Handoff permission was revoked before the claim.",
        "provider_code": "handoff_claim_refused",
    }))
    .unwrap()
}

#[async_trait::async_trait]
impl HandoffCheck for TestGate {
    async fn prepare(&self) -> Result<Box<dyn HandoffClaim>, ProviderError> {
        self.state.order.lock().unwrap().push("prepare");
        let number = self.preparations.fetch_add(1, SeqCst) + 1;
        if self.hold_at == Some(number) {
            self.held.notify_one();
            self.release.notified().await;
        }
        if self.refuse_at == Some(number) || self.state.revoked.load(SeqCst) {
            return Err(preparation_refused());
        }
        Ok(Box::new(TestClaim {
            state: Arc::clone(&self.state),
            on_claim: self.on_claim.clone(),
            used: false,
        }))
    }
}

struct TestClaim {
    state: Arc<ClaimState>,
    on_claim: Option<Arc<dyn Fn() + Send + Sync>>,
    used: bool,
}

impl HandoffClaim for TestClaim {
    fn claim(mut self: Box<Self>) -> Result<(), ProviderError> {
        self.used = true;
        self.state.order.lock().unwrap().push("claim");
        self.state.claims.fetch_add(1, SeqCst);
        if self.state.revoked.load(SeqCst) {
            return Err(claim_refused());
        }
        self.state.successful_claims.fetch_add(1, SeqCst);
        if let Some(callback) = &self.on_claim {
            callback();
        }
        Ok(())
    }
}

impl Drop for TestClaim {
    fn drop(&mut self) {
        if !self.used {
            self.state.dropped_unused.fetch_add(1, SeqCst);
        }
    }
}

impl Counts {
    pub(super) fn successful(count: usize) -> Self {
        Self {
            preparations: count,
            claims: count,
            successful_claims: count,
            dropped_unused: 0,
        }
    }
}

pub(super) async fn ask_both(client: &ProviderHttpClient) {
    client.ask_send_check().await.unwrap();
    client
        .send_check
        .prepare_handoff()
        .await
        .unwrap()
        .unwrap()
        .claim()
        .unwrap();
}

#[tokio::test]
async fn both_builder_orders_keep_both_checks() {
    for handoff_first in [false, true] {
        let order = Order::default();
        let callback_ran = Arc::new(AtomicBool::new(false));
        let gate = Arc::new(TestGate::new(&order).on_claim({
            let callback_ran = Arc::clone(&callback_ran);
            move || callback_ran.store(true, SeqCst)
        }));
        let catalog = YesFor::new(1, &order);
        let client = build_provider_http_client();
        let client = if handoff_first {
            client
                .with_handoff_check(gate.clone())
                .with_send_check(catalog)
        } else {
            client
                .with_send_check(catalog)
                .with_handoff_check(gate.clone())
        };

        ask_both(&client).await;
        assert_eq!(*order.lock().unwrap(), ["check", "prepare", "claim"]);
        assert_eq!(gate.counts(), Counts::successful(1));
        assert!(callback_ran.load(SeqCst));
    }
}

#[tokio::test]
async fn replacing_a_clones_gate_leaves_its_parent_and_other_runs_unchanged() {
    let order = Order::default();
    let gate = Arc::new(TestGate::new(&order));
    let replacement = Arc::new(TestGate::new(&order).refuse_at(1));
    let root = build_provider_http_client();
    let parent = root
        .clone()
        .with_send_check(YesFor::new(3, &order))
        .with_handoff_check(gate.clone());
    let other_run = parent.clone();
    let changed = parent.clone().with_handoff_check(replacement.clone());

    changed.ask_send_check().await.unwrap();
    assert_eq!(
        changed.send_check.prepare_handoff().await.err(),
        Some(preparation_refused())
    );
    ask_both(&parent).await;
    ask_both(&other_run).await;
    root.ask_send_check().await.unwrap();
    assert!(!root.send_check.is_set());
    assert!(root.send_check.prepare_handoff().await.unwrap().is_none());
    assert_eq!(gate.counts(), Counts::successful(2));
    assert_eq!(
        replacement.counts(),
        Counts {
            preparations: 1,
            ..Counts::default()
        }
    );
    assert_eq!(
        *order.lock().unwrap(),
        ["check", "prepare", "check", "prepare", "claim", "check", "prepare", "claim"]
    );
}

#[tokio::test]
async fn a_gate_works_without_a_catalog_check_but_catalog_ask_does_not_use_it() {
    let order = Order::default();
    let gate = Arc::new(TestGate::new(&order));
    let client = build_provider_http_client().with_handoff_check(gate.clone());

    assert!(client.send_check.is_set());
    assert!(client.send_check.has_handoff());
    assert!(!client.send_check.catalog_only().is_set());
    client.ask_send_check().await.unwrap();
    assert_eq!(gate.counts(), Counts::default());
    assert!(order.lock().unwrap().is_empty());

    let claim = client.send_check.prepare_handoff().await.unwrap().unwrap();
    gate.revoke();
    assert_eq!(claim.claim().unwrap_err(), claim_refused());
    assert_eq!(
        gate.counts(),
        Counts {
            preparations: 1,
            claims: 1,
            ..Counts::default()
        }
    );
    assert_eq!(*order.lock().unwrap(), ["prepare", "claim"]);
}

#[tokio::test]
async fn neither_catalog_projection_nor_prepared_claim_keeps_the_gate_alive() {
    let order = Order::default();
    let gate = Arc::new(TestGate::new(&order));
    let client = build_provider_http_client()
        .with_send_check(YesFor::new(1, &order))
        .with_handoff_check(gate.clone());
    let projection = client.send_check.catalog_only();
    let claim = client.send_check.prepare_handoff().await.unwrap().unwrap();

    drop(client);
    assert_eq!(Arc::strong_count(&gate), 1);
    assert!(projection.is_set());
    projection.ask().await.unwrap();
    assert!(projection.prepare_handoff().await.unwrap().is_none());
    drop(claim);
    assert_eq!(
        gate.counts(),
        Counts {
            preparations: 1,
            dropped_unused: 1,
            ..Counts::default()
        }
    );
    assert_eq!(*order.lock().unwrap(), ["prepare", "check"]);
}

#[tokio::test]
async fn a_preparation_can_wait_for_release_without_claiming() {
    let order = Order::default();
    let gate = Arc::new(TestGate::new(&order).hold_at(1));
    let client = build_provider_http_client().with_handoff_check(gate.clone());
    let prepare = client.send_check.prepare_handoff();
    tokio::pin!(prepare);
    broca_test_support::wait_for(
        "handoff preparation to wait for release",
        async {
            tokio::select! {
                _ = gate.held.notified() => (),
                _ = &mut prepare => panic!("preparation finished before release"),
            }
        },
        || format!("{:?}", gate.counts()),
    )
    .await;
    assert_eq!(
        gate.counts(),
        Counts {
            preparations: 1,
            ..Counts::default()
        }
    );
    assert!(futures::poll!(&mut prepare).is_pending());

    gate.release.notify_one();
    prepare.await.unwrap().unwrap().claim().unwrap();
    assert_eq!(gate.counts(), Counts::successful(1));
    assert_eq!(*order.lock().unwrap(), ["prepare", "claim"]);
}

#[test]
fn client_debug_shows_only_check_presence() {
    let order = Order::default();
    let request_data = "a private model prompt".to_owned();
    let gate = Arc::new(TestGate::new(&order).on_claim({
        let request_data = request_data.clone();
        move || assert!(!request_data.is_empty())
    }));
    let client = build_provider_http_client()
        .with_send_check(YesFor::new(0, &order))
        .with_handoff_check(gate.clone());

    let debug = format!("{client:?}");
    assert!(debug.contains("send_check: SendCheck { catalog: true, handoff: true }"));
    assert!(!debug.contains(&request_data));
    assert!(order.lock().unwrap().is_empty());
    assert_eq!(gate.counts(), Counts::default());
}
