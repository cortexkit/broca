//! What ends the wait of a request that arrives before the module's first key.

use std::future::Future;
use std::pin::pin;

use broca_module::registry::LineageOpener;
use broca_module::store_open::first_keys::FIRST_KEYS_WAIT;

use super::selection_tests::{grant, ListedKeys};
use super::*;
use crate::account_routing::ListingCache;

/// A vault that doesn't answer yet, or refuses.
struct Without(broca_subc::VaultError);

#[async_trait]
impl DeploymentKeySource for Without {
    async fn read(&self, _: &str) -> broca_subc::VaultGet {
        broca_subc::VaultGet::replied(Err(broca_subc::VaultError::NotFound))
    }

    async fn list(&self) -> Result<broca_subc::vault::ScopedList, broca_subc::VaultError> {
        Err(self.0.clone())
    }
}

async fn encrypted(name: &str) -> Rig {
    let rig = Rig::with_slot(name, |root| StoreSlot::awaiting_key(root, None)).await;
    rig.slot.expect_keys();
    rig
}

fn new_chat(rig: &Rig) -> BindIdentity {
    BindIdentity::new(rig.root.join("project"), "runner", "new")
}

/// A wait also ends when its time is up, so a loader that forgets a request would go unnoticed.
/// The paused clock passes over that time at once, and shows that it did.
async fn ends(wait: impl Future<Output = ()>) {
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    wait.await;
    let waited = start.elapsed();
    assert!(
        waited < FIRST_KEYS_WAIT,
        "no answer ended the wait: {waited:?}"
    );
    tokio::time::resume();
}

async fn finishes(loading: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, loading)
        .await
        .expect("the loader still runs")
        .unwrap();
}

#[tokio::test]
async fn a_request_for_an_encrypted_chat_waits_until_the_key_has_loaded() {
    let rig = encrypted("first-key").await;
    let listing = Arc::new(ListingCache::default());
    let chat = new_chat(&rig);
    let mut waiting = pin!(rig.slot.first_keys_for(&chat));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    grant(&listing, &[1]);
    let loader = rig.loader(Some(Arc::new(ListedKeys(listing.clone()))));
    let loading = tokio::spawn(loader.run_following(rig.registry.clone(), listing, || async {}));
    ends(waiting).await;
    assert!(
        rig.opener.store_creating().is_ok(),
        "the chat can be created"
    );
    rig.registry.begin_stop();
    finishes(loading).await;
}

#[tokio::test]
async fn only_a_request_that_needs_a_key_waits() {
    let plain = Rig::new("first-key-plain").await;
    plain.slot.expect_keys();
    let waits = |chat: BindIdentity| {
        let slot = plain.slot.clone();
        async move { futures::poll!(pin!(slot.first_keys_for(&chat))).is_pending() }
    };
    assert!(!waits(new_chat(&plain)).await, "a new plain chat");
    let stored = plain.paused("plain", Cipher::None).await;
    assert!(!waits(stored).await, "a stored plain chat");
    let stored = plain.paused("encrypted", Cipher::XChaCha20Poly1305).await;
    assert!(waits(stored).await, "a stored encrypted chat");

    let nobody_loads = Rig::with_slot("first-key-nobody", |root| {
        StoreSlot::awaiting_key(root, None)
    })
    .await;
    let chat = new_chat(&nobody_loads);
    let wait = futures::poll!(pin!(nobody_loads.slot.first_keys_for(&chat)));
    assert!(wait.is_ready(), "no loader is at work");
}

/// A vault that says why there is no key ends the wait; the caller then gets the refusal.
#[tokio::test]
async fn a_vault_without_a_key_for_us_ends_the_wait() {
    use broca_subc::VaultError;
    let no_identity = VaultError::NoConsumerIdentity {
        credential_id: String::new(),
    };
    for (name, refusal) in [("locked", VaultError::VaultLocked), ("nobody", no_identity)] {
        let rig = encrypted(&format!("first-key-{name}")).await;
        let listing = Arc::new(ListingCache::default());
        let loader = rig.loader(Some(Arc::new(Without(refusal))));
        let loading =
            tokio::spawn(loader.run_following(rig.registry.clone(), listing, || async {}));
        ends(rig.slot.first_keys_for(&new_chat(&rig))).await;
        rig.registry.begin_stop();
        finishes(loading).await;
    }
    for (name, grants) in [("no-grant", &[][..]), ("unreadable", &[7])] {
        let rig = encrypted(&format!("first-key-{name}")).await;
        let listing = Arc::new(ListingCache::default());
        grant(&listing, grants);
        let loader = rig.loader(Some(Arc::new(ListedKeys(listing.clone()))));
        let loading =
            tokio::spawn(loader.run_following(rig.registry.clone(), listing, || async {}));
        ends(rig.slot.first_keys_for(&new_chat(&rig))).await;
        rig.registry.begin_stop();
        finishes(loading).await;
    }
    let rig = encrypted("first-key-no-vault").await;
    let loading = tokio::spawn(rig.loader(None).run(rig.registry.clone()));
    ends(rig.slot.first_keys_for(&new_chat(&rig))).await;
    finishes(loading).await;
}

/// A vault that never answers holds a request for the first seconds after the start, and later
/// ones not at all.
#[tokio::test]
async fn a_silent_vault_holds_requests_only_right_after_the_start() {
    let rig = Rig::with_slot("first-key-silent", |root| {
        StoreSlot::awaiting_key(root, None)
    })
    .await;
    tokio::time::pause();
    rig.slot.expect_keys();
    let listing = Arc::new(ListingCache::default());
    let silent = Without(broca_subc::VaultError::Transport("not there".into()));
    let loader = rig.loader(Some(Arc::new(silent)));
    let loading = tokio::spawn(loader.run_following(rig.registry.clone(), listing, || async {}));
    let start = tokio::time::Instant::now();
    let chat = new_chat(&rig);
    rig.slot.first_keys_for(&chat).await;
    let waited = start.elapsed();
    assert!(waited >= FIRST_KEYS_WAIT, "{waited:?}");
    assert!(waited < FIRST_KEYS_WAIT * 2, "{waited:?}");
    assert!(futures::poll!(pin!(rig.slot.first_keys_for(&chat))).is_ready());
    rig.registry.begin_stop();
    loading.await.unwrap();
}
