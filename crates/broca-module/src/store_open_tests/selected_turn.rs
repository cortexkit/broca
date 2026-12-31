use std::sync::Mutex;

use broca_protocol::{BindPrincipal, Delivery, SendScope};
use broca_session_store::backend::SessionBackend as _;
use broca_store::session_address::{ScopeReservation, SessionAddressError};
use broca_store::SessionAddressResolver;
use cortexkit_role_llm_runner::selected_turn;
use serde_json::json;

use super::*;
use crate::serve::{SendRequest, ServeError, ServeHandler as _};

#[derive(Default)]
struct AddressReservations(Mutex<Vec<BindIdentity>>);

impl SessionAddressResolver for AddressReservations {
    fn resolve_session_address(
        &self,
        bind: &BindIdentity,
        _: Option<&Path>,
        _: Option<&ScopeReservation>,
    ) -> Result<BindIdentity, SessionAddressError> {
        Ok(bind.clone())
    }

    fn scope_reservation(
        &self,
        _: &BindIdentity,
    ) -> Result<Option<ScopeReservation>, SessionAddressError> {
        Ok(None)
    }

    fn reserve_for_creation(
        &self,
        bind: &BindIdentity,
        _: Option<&ScopeReservation>,
    ) -> Result<(), SessionAddressError> {
        self.0.lock().unwrap().push(bind.clone());
        Ok(())
    }
}

#[tokio::test]
async fn selected_turn_at_missing_address_does_not_reserve_or_create_a_chat() {
    let root = state_root("selected-turn-missing-address");
    let runtime = runtime(&root).await;
    let registry = LineageRegistry::new(Arc::new(DefaultOpener::new(
        Arc::new(FileLeaseStore::new(root.join("leases"))),
        Arc::new(NoRuns),
        Arc::new(StoreSlot::loaded(runtime.clone())),
    )));
    registry.enable_selected_turns_for_test();
    let reservations = Arc::<AddressReservations>::default();
    registry.set_session_address_resolver(reservations.clone());
    let session = key(&root, "absent");
    let addr = SessionAddr(broca_core::session_addr(&session));
    let mut request: broca_protocol::SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "fixture", "model_id": "chosen"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "try again"}]}],
    }))
    .unwrap();
    request.principal = Some(BindPrincipal::Direct);
    request.scope = SendScope::DaemonWithoutScopes;
    let send = SendRequest {
        session: session.clone(),
        opening_agent_id: None,
        list_wait: Default::default(),
        session_class: None,
        retention: None,
        conversation_key: None,
        run_id: None,
        send_id: Some("replacement".into()),
        title: None,
        request: Box::new(request),
        skip_materialization: false,
        kind: crate::executor::RunKind::FreshOrResume,
        delivery: Delivery::Queue,
        stop_sequences_named: false,
        plan: None,
        order: None,
    };
    let params = json!({
        "delivery": "selected_turn", "send_id": "replacement", "prompt": "try again",
        "model": {"provider": "fixture", "model": "chosen"},
        "replaces": {"send_id": "missing"},
    });
    let selected = selected_turn::decode(params.as_object().unwrap(), true)
        .unwrap()
        .unwrap();
    let result = registry.send_selected(send.clone(), selected).await;
    assert!(
        matches!(result, Err(ServeError::ReplacedSendUnproven { send_id }) if send_id == "missing")
    );
    // A refused first send can discard its draft on close, but it must never have
    // entered creation, which first reserves the address under the session lease.
    assert!(reservations.0.lock().unwrap().is_empty());
    for class in StorageClass::ALL {
        assert!(runtime
            .backend(class)
            .read_head(&addr)
            .await
            .unwrap()
            .is_none());
    }

    // The same address and opener are eligible to create for an ordinary send.
    // The fixture executor declines all runs; that occurs after taking the reservation.
    let _ = registry.send(send).await;
    assert_eq!(reservations.0.lock().unwrap().as_slice(), &[session]);
    assert!(registry.stop_and_seal().await);
    drop(registry);
    drop(runtime);
    broca_test_support::remove_rig_dir(&root);
}
