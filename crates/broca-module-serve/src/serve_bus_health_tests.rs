use super::*;
use subc_protocol::session::HealthStatus;

pub(crate) async fn probe(
    connector: &NatsConnector,
    vault: &VaultGauge,
) -> (HealthStatus, Option<String>) {
    let (status, detail, _) = reply(Some(connector), vault).await;
    (status, detail)
}

/// The status, detail and summary of the reply to a real health request.
async fn reply(
    connector: Option<&NatsConnector>,
    vault: &VaultGauge,
) -> (HealthStatus, Option<String>, Option<String>) {
    let registry = LineageRegistry::new(Arc::new(test_openers::RefusingOpener));
    let (writer, mut reader) = broca_diagnostics::channel(1, Default::default());
    let request = Frame::build(
        FrameType::Request,
        control_flags(),
        0,
        0,
        1,
        serde_json::to_vec(&ModuleControlRequest::HealthCheck {}).unwrap(),
    )
    .unwrap();
    handle_control_request(
        request,
        &writer,
        &mut Routes::new(false),
        &registry,
        vault,
        connector,
        None,
    )
    .await
    .unwrap();
    let response = reader.recv().await.unwrap();
    let ModuleControlResponse::HealthCheck {
        status,
        detail,
        summary,
        ..
    } = serde_json::from_slice(&response.body).unwrap()
    else {
        panic!("expected a health response");
    };
    (status, detail, summary)
}

/// Without a key for new chats, the health reply carries the sentence for a person two minutes
/// after the vault connected. When the vault goes away, the reply says that instead, and it says
/// nothing when no key is needed.
#[tokio::test(start_paused = true)]
async fn the_health_reply_says_that_new_chats_have_no_key() {
    use crate::store_key::{KeyMissing, NO_KEY, TEST_SLOT, VAULT_LOCKED};
    use broca_module::store_open::StoreSlot;
    let slot = || StoreSlot::awaiting_key(std::path::Path::new("/unused"), None);
    let connected = VaultGauge::with_state(VaultGauge::CONNECTED);
    let says_no_key = |detail: &Option<String>| {
        detail
            .as_ref()
            .is_some_and(|detail| detail.contains(NO_KEY))
    };
    TEST_SLOT.set(Some((slot(), KeyMissing::default())));

    let (_, detail, summary) = reply(None, &connected).await;
    assert_eq!((summary, says_no_key(&detail)), (None, false));
    tokio::time::advance(std::time::Duration::from_secs(120)).await;
    let (status, detail, summary) = reply(None, &connected).await;
    assert_eq!(status, HealthStatus::Degraded);
    assert_eq!(summary.as_deref(), Some(NO_KEY));
    assert!(says_no_key(&detail), "{detail:?}");

    let (_, _, summary) = reply(None, &VaultGauge::disconnected()).await;
    assert_eq!(summary.as_deref(), Some(health_reasons::VAULT_AWAY));

    let locked = slot();
    locked.set_vault_locked(true);
    TEST_SLOT.set(Some((locked, KeyMissing::default())));
    let (status, _, summary) = reply(None, &connected).await;
    assert_eq!(status, HealthStatus::Degraded);
    assert_eq!(summary.as_deref(), Some(VAULT_LOCKED), "at once");
    let (_, _, summary) = reply(None, &VaultGauge::disconnected()).await;
    assert_eq!(summary.as_deref(), Some(health_reasons::VAULT_AWAY));

    let plain = slot().creating(broca_session_store::keys::Cipher::None);
    TEST_SLOT.set(Some((plain, KeyMissing::default())));
    reply(None, &connected).await;
    tokio::time::advance(std::time::Duration::from_secs(120)).await;
    let (_, _, summary) = reply(None, &connected).await;
    assert_eq!(summary, None, "plain chats need no key");
}
