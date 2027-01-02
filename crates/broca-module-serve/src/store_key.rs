//! The session store's deployment key: read from the vault when the module starts, kept in
//! memory only, and used to open the session store's runtime.
//!
//! Each deployment key is a static vault record, `opaque:broca-deployment:<key-id>`. Setup, or the
//! operator, grants `reserved:broca` an exact `read` on it, and broca's manifest declares a read of
//! the category `llm-runner`, which covers further keys. Its value is 32 random bytes written
//! as 64 lowercase hex characters. New encrypted data uses the lowest readable key in the
//! scoped vault listing; existing sessions open under the key that wrapped them.
//!
//! The module starts without waiting for the key. Right after the start a request for an encrypted
//! session waits for the vault's first answer (`StoreSlot::first_keys_for`). While no key has
//! loaded after that, it is refused `key_unavailable`, a transient refusal. Plain sessions in the
//! session store are served all the time. The read is retried with backoff until it succeeds, and the
//! key is then installed with no restart. The key never reaches disk or a log: only its id is
//! logged or reported, and the vault's reply is never echoed, since a reply that fails to decode
//! can carry its value.

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use broca_module::store_open::{StoreRuntimeSetup, StoreSlot};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::SessionAddr;
use broca_session_store::keys::DeploymentKey;

mod follow;
pub mod restore;

const CREDENTIAL_PREFIX: &str = "opaque:broca-deployment:";

/// The vault record that holds deployment key `key_id`.
pub fn credential_id(key_id: u16) -> String {
    format!("{CREDENTIAL_PREFIX}{key_id}")
}

fn granted_keys(listing: &broca_subc::vault::ScopedList) -> BTreeSet<u16> {
    listing
        .credentials
        .iter()
        .filter_map(|row| {
            let id = row.id.strip_prefix(CREDENTIAL_PREFIX)?.parse().ok()?;
            (row.id == credential_id(id) && row.operations.iter().any(|op| op == "read"))
                .then_some(id)
        })
        .collect()
}

/// Why the deployment key isn't loaded. Says nothing of the key's value, and carries no text the
/// vault sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyUnavailable {
    /// The module reads no vault, so the key can't be read.
    NoVault,
    /// The vault holds no such record, or broca holds no read grant on it: the vault answers both
    /// the same way.
    NotFound,
    /// No answer came from the vault: it isn't running, isn't registered yet, or its route
    /// failed.
    Unreachable,
    /// This process has no supervised consumer identity, so no grant covers its read.
    NoConsumerIdentity,
    /// The vault is locked: the key loads once a person has unlocked it.
    Locked,
    /// The vault refused the read some other way.
    Refused,
    /// The record's value isn't 64 lowercase hex characters.
    Malformed,
    /// The session store couldn't be opened with the key: its setup parts didn't load.
    Open,
}

impl KeyUnavailable {
    /// The reason as logs name it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoVault => "no_vault",
            Self::NotFound => "not_found",
            Self::Unreachable => "unreachable",
            Self::NoConsumerIdentity => "no_consumer_identity",
            Self::Locked => "vault_locked",
            Self::Refused => "refused",
            Self::Malformed => "malformed",
            Self::Open => "open_failed",
        }
    }
}

/// The 32 bytes `value` encodes: exactly 64 lowercase hex characters. Anything else is
/// `Malformed`; the error never repeats the value.
pub fn decode_key(value: &str) -> Result<[u8; 32], KeyUnavailable> {
    let digits = value.as_bytes();
    if digits.len() != 64
        || !digits
            .iter()
            .all(|d| matches!(d, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(KeyUnavailable::Malformed);
    }
    let nibble = |digit: u8| match digit {
        b'0'..=b'9' => digit - b'0',
        _ => digit - b'a' + 10,
    };
    let mut key = [0u8; 32];
    let (pairs, _) = digits.as_chunks::<2>();
    for (byte, [high, low]) in key.iter_mut().zip(pairs) {
        *byte = (nibble(*high) << 4) | nibble(*low);
    }
    Ok(key)
}

/// Where the deployment key is read from: the vault, by grant (`credential.get_scoped`).
#[async_trait]
pub trait DeploymentKeySource: Send + Sync {
    async fn read(&self, credential_id: &str) -> broca_subc::VaultGet;

    async fn list(&self) -> Result<broca_subc::vault::ScopedList, broca_subc::VaultError> {
        Err(broca_subc::VaultError::NotFound)
    }

    async fn supports_own_record_state(&self) -> bool {
        false
    }

    async fn own_record_state(
        &self,
        _credential_id: &str,
    ) -> Result<broca_subc::vault::OwnRecordState, broca_subc::VaultError> {
        Err(broca_subc::VaultError::NotFound)
    }

    /// Resolves when a vault that refused as locked may be open.
    async fn unlocked(&self) {
        std::future::pending().await
    }
}

#[async_trait]
impl DeploymentKeySource for broca_subc::VaultClient {
    async fn read(&self, credential_id: &str) -> broca_subc::VaultGet {
        // A static record: nothing is minted or refreshed, so no lifetime is asked for.
        self.get_scoped(credential_id, None).await
    }

    async fn list(&self) -> Result<broca_subc::vault::ScopedList, broca_subc::VaultError> {
        self.list_scoped().await
    }

    async fn supports_own_record_state(&self) -> bool {
        broca_subc::VaultClient::supports_own_record_state(self).await
    }

    async fn own_record_state(
        &self,
        credential_id: &str,
    ) -> Result<broca_subc::vault::OwnRecordState, broca_subc::VaultError> {
        broca_subc::VaultClient::own_record_state(self, credential_id).await
    }

    async fn unlocked(&self) {
        broca_subc::VaultClient::unlocked(self).await
    }
}

/// Reads deployment key `key_id` once. A missing record or grant is `NotFound`: a state of the
/// deployment, not a credential that went bad, so nothing is reported to the vault about it.
pub async fn read_key(
    source: &dyn DeploymentKeySource,
    key_id: u16,
) -> Result<DeploymentKey, KeyUnavailable> {
    use broca_subc::VaultError;
    let read = source.read(&credential_id(key_id)).await;
    let token = match read.result {
        Ok(token) => token,
        Err(VaultError::NotFound) => return Err(KeyUnavailable::NotFound),
        Err(VaultError::VaultLocked) => return Err(KeyUnavailable::Locked),
        Err(VaultError::NoConsumerIdentity { .. }) => {
            return Err(KeyUnavailable::NoConsumerIdentity)
        }
        Err(_) if !read.vault_replied => return Err(KeyUnavailable::Unreachable),
        Err(VaultError::Unavailable { .. }) => return Err(KeyUnavailable::Unreachable),
        // The vault answered with something that doesn't decode, such as a payload that isn't
        // text: the record's value is malformed.
        Err(VaultError::Protocol(_)) => return Err(KeyUnavailable::Malformed),
        Err(_) => return Err(KeyUnavailable::Refused),
    };
    Ok(DeploymentKey::new(key_id, &decode_key(&token.token)?))
}

/// How long the loader waits between reads that didn't load the key: `first`, doubling up to
/// `max`.
#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    pub first: Duration,
    pub max: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            first: Duration::from_secs(1),
            max: Duration::from_secs(60),
        }
    }
}

/// Loads deployment keys into `slot` and installs the session store's runtime there.
pub struct KeyLoader {
    /// `None` when the module reads no vault, so the key can't load.
    pub source: Option<Arc<dyn DeploymentKeySource>>,
    pub slot: Arc<StoreSlot>,
    pub setup: StoreRuntimeSetup,
    pub backoff: Backoff,
}

impl KeyLoader {
    pub async fn run(self, registry: broca_module::LineageRegistry) {
        self.run_following(registry, Arc::default(), || async {})
            .await;
    }

    async fn recover_without_vault(&self, registry: &broca_module::LineageRegistry) {
        if let Err(error) = self.slot.open_without_key(&self.setup).await {
            tracing::warn!(target: "lifecycle", %error, "could not open store recovery runtime");
        }
        warn_no_key(KeyUnavailable::NoVault);
        self.slot.first_keys_settled();
        recover_sessions(registry, None).await;
        registry.complete_part_names().await;
    }
}

#[cfg(test)]
mod recovery_tests;

/// What a recovery pass leaves for the pass after the key loads.
enum Left {
    Nothing,
    /// The sessions the pass deferred or failed; it finished every other one.
    Sessions(Vec<(StorageClass, SessionAddr)>),
    /// The pass could not list its candidates, so none of them is known to be done.
    Everything,
}

/// Opens durable recovery candidates, not just sessions refused by commands during key loading:
/// every candidate, or with `left` only the sessions an earlier pass left unfinished.
async fn recover_sessions(
    registry: &broca_module::LineageRegistry,
    left: Option<&[(StorageClass, SessionAddr)]>,
) -> Left {
    let sweep = match left {
        Some(left) => registry.recover_store_sessions_left(left).await,
        None => registry.recover_store_crash_orphans().await,
    };
    match sweep {
        Ok(mut sweep) => {
            let _shape_warm = registry.start_recovery_shape_warm(&mut sweep);
            let opened_for = sweep
                .opened_for
                .iter()
                .map(|(owed, count)| format!("{owed}={count}"))
                .collect::<Vec<_>>()
                .join(",");
            tracing::info!(target: "lifecycle", inspected = sweep.inspected,
                recovered = sweep.recovered, retired = sweep.retired, lease_held = sweep.lease_held,
                deferred = sweep.deferred, failed = sweep.failed.len(), %opened_for,
                warm_armed = sweep.warm_armed,
                "store restart resume candidate sweep complete");
            for error in sweep.failed {
                tracing::warn!(target: "lifecycle", %error, "could not recover a store session");
            }
            if sweep.inventory_failed || sweep.stopped {
                Left::Everything
            } else if sweep.deferred == 0 {
                Left::Nothing
            } else {
                Left::Sessions(sweep.unfinished)
            }
        }
        Err(error) => {
            tracing::warn!(target: "lifecycle", %error, "store recovery could not list candidate sessions");
            Left::Everything
        }
    }
}

fn warn_missing(key_id: u16, reason: KeyUnavailable) {
    tracing::warn!(
        target: "session_storage",
        key_id,
        reason = reason.as_str(),
        "deployment key is not loaded; sessions wrapped with it are refused key_unavailable until it loads",
    )
}

fn warn_no_key(reason: KeyUnavailable) {
    tracing::warn!(target: "session_storage", reason = reason.as_str(),
        "no deployment key is available; new encrypted sessions are refused key_unavailable");
}

/// The slot health reports on, once the module has published one.
static PUBLISHED: OnceLock<RwLock<Option<Arc<StoreSlot>>>> = OnceLock::new();

/// Makes `slot` the one health reports on.
pub fn publish(slot: Arc<StoreSlot>) {
    *PUBLISHED
        .get_or_init(RwLock::default)
        .write()
        .unwrap_or_else(|e| e.into_inner()) = Some(slot);
}

/// `{key_id, loaded, new_sessions, phases}` for the published slot: which deployment key the session store
/// uses for new encrypted data, whether it has loaded, and the mode the sessions it creates
/// take (`"encrypted"` or `"plain"`), and process-lifetime storage/run-loop timings and seal
/// statistics. Null in a process that published none.
pub fn health() -> serde_json::Value {
    PUBLISHED
        .get()
        .and_then(|published| published.read().ok()?.clone())
        .map_or(serde_json::Value::Null, |slot| health_of(&slot))
}

/// How long the vault may be connected without any key loading before health says so. A key
/// normally loads within seconds of the vault's registration.
const NO_KEY_GRACE: Duration = Duration::from_secs(120);

/// What a person reads while no key loads. The sentence has to end with its `ck` command: the
/// daemon drops one with words after the command.
pub(crate) const NO_KEY: &str = "Model Runner has no key to store new chats with, so they can't \
                                 start. To set it up again, run `ck setup`.";

/// What a person reads while the vault is locked. It ends with its `ck` command as [`NO_KEY`]
/// does.
pub(crate) const VAULT_LOCKED: &str = "Chats can't start or go on while Credential Vault is \
                                       locked. Unlock it with `ck auth unlock`.";

/// Since when the vault has been connected while new chats had no key.
#[derive(Default)]
pub(crate) struct KeyMissing(std::sync::Mutex<Option<tokio::time::Instant>>);

impl KeyMissing {
    /// Whether to report the missing key at `now`. `missing` is false once a key loads, and while
    /// the vault itself is away, which health reports in its own words.
    pub(crate) fn observe(&self, missing: bool, now: tokio::time::Instant) -> bool {
        let mut since = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !missing {
            *since = None;
            return false;
        }
        now.duration_since(*since.get_or_insert(now)) >= NO_KEY_GRACE
    }
}

/// Whether `slot` can't start a new chat for want of a key. Plain chats need none.
fn needs_key(slot: &StoreSlot) -> bool {
    slot.new_sessions() != broca_session_store::keys::Cipher::None && !slot.key_loaded()
}

/// What health says about `slot`'s missing key at `now`. A locked vault is said at once, since it
/// stays locked until a person acts; any other cause may pass by itself, so it gets its time.
fn missing_key_sentence(
    slot: &StoreSlot,
    missing: &KeyMissing,
    vault_connected: bool,
    now: tokio::time::Instant,
) -> Option<&'static str> {
    let needed = vault_connected && needs_key(slot);
    let locked = needed && slot.vault_locked();
    let long_missing = missing.observe(needed && !locked, now);
    if locked {
        return Some(VAULT_LOCKED);
    }
    long_missing.then_some(NO_KEY)
}

/// What health says when the published slot has no key, given whether the vault is connected.
pub(crate) fn key_missing(vault_connected: bool) -> Option<&'static str> {
    static MISSING: KeyMissing = KeyMissing(std::sync::Mutex::new(None));
    #[cfg(test)]
    if let Some(missing) = TEST_SLOT.with_borrow(|test| {
        let (slot, missing) = test.as_ref()?;
        let now = tokio::time::Instant::now();
        Some(missing_key_sentence(slot, missing, vault_connected, now))
    }) {
        return missing;
    }
    let slot = PUBLISHED
        .get()
        .and_then(|published| published.read().ok()?.clone())?;
    let now = tokio::time::Instant::now();
    missing_key_sentence(&slot, &MISSING, vault_connected, now)
}

#[cfg(test)]
thread_local! {
    /// Stands in for the published slot on this thread, with a wait of its own, so that a test of
    /// the health reply doesn't meet the slot and the probes of other tests in the process.
    pub(crate) static TEST_SLOT: std::cell::RefCell<Option<(StoreSlot, KeyMissing)>> =
        const { std::cell::RefCell::new(None) };
}

/// Deployment-key state and process-lifetime storage/run-loop timings and seal statistics.
pub fn health_of(slot: &StoreSlot) -> serde_json::Value {
    let (key_id, loaded) = slot.write_key_state();
    serde_json::json!({
        "key_id": key_id,
        "loaded": loaded,
        "new_sessions": slot.new_sessions().label(),
        "phases": broca_session_store::metrics::snapshot(),
    })
}

/// The zero-work phase shape pinned by both key-state and served-health goldens.
#[cfg(test)]
pub(crate) fn empty_phases_golden() -> serde_json::Value {
    let mut phases = serde_json::json!({});
    for phase in [
        "open",
        "append",
        "sync",
        "seal",
        "media_wait",
        "run_prepare",
        "request_prepare",
        "media_fold",
        "read",
        "entries_page",
        "collection",
        "collection_sweep",
    ] {
        phases[phase] = serde_json::json!({"count": 0, "total_us": 0, "max_us": 0, "last_us": 0});
    }
    phases["seal"].as_object_mut().unwrap().extend(
        serde_json::json!({
            "transcript_records": 0, "ledger_records": 0, "kept_records": 0,
            "transcript_bytes": 0, "ledger_bytes": 0, "index_entries": 0,
            "merged_entries": 0, "forced_merges": 0,
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    phases
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

    #[test]
    fn a_key_is_exactly_64_lowercase_hex_characters() {
        let key = decode_key(HEX).unwrap();
        assert_eq!(key, std::array::from_fn::<u8, 32, _>(|i| i as u8));
        assert_eq!(decode_key(&"ff".repeat(32)).unwrap(), [0xff; 32]);
        for malformed in [
            String::new(),
            HEX[..62].to_string(),
            format!("{HEX}00"),
            HEX.to_uppercase(),
            format!("{}\n", &HEX[..63]),
            format!(" {}", &HEX[1..]),
            HEX.replacen('a', "g", 1),
            "é".repeat(32),
        ] {
            assert_eq!(decode_key(&malformed), Err(KeyUnavailable::Malformed));
        }
    }

    /// Two minutes with a connected vault and no key are reported. A key, or a vault that goes
    /// away, ends the report and starts the two minutes over.
    #[test]
    fn a_missing_key_is_reported_after_two_minutes_until_one_loads() {
        let missing = KeyMissing::default();
        let start = tokio::time::Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        assert!(!missing.observe(true, at(0)));
        assert!(!missing.observe(true, at(119)));
        assert!(missing.observe(true, at(120)));
        assert!(!missing.observe(false, at(130)));
        assert!(!missing.observe(true, at(140)));
        assert!(!missing.observe(true, at(259)));
        assert!(missing.observe(true, at(260)));

        use broca_session_store::keys::Cipher;
        let root = std::path::Path::new("/unused");
        assert!(needs_key(&StoreSlot::awaiting_key(root, None)));
        assert!(!needs_key(
            &StoreSlot::awaiting_key(root, None).creating(Cipher::None)
        ));
        // The daemon drops a longer summary, and one with words after its `ck` command.
        assert!(NO_KEY.chars().count() <= 200 && NO_KEY.ends_with("`ck setup`."));
        assert!(VAULT_LOCKED.chars().count() <= 200 && VAULT_LOCKED.ends_with("`ck auth unlock`."));
    }

    #[test]
    fn the_record_is_named_by_the_key_id() {
        assert_eq!(credential_id(1), "opaque:broca-deployment:1");
        assert_eq!(credential_id(12), "opaque:broca-deployment:12");
    }

    /// Health names the mode new sessions take, as the slot was configured.
    #[test]
    fn health_names_the_mode_of_new_sessions() {
        const CHILD_TEST: &str = "BROCA_ISOLATED_STORE_HEALTH_TEST";
        const TEST: &str = "store_key::tests::health_names_the_mode_of_new_sessions";
        if std::env::var(CHILD_TEST).as_deref() != Ok(TEST) {
            // Other tests can finish real storage work before this golden reads lifetime metrics.
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
                .env(CHILD_TEST, TEST)
                .stdin(std::process::Stdio::null())
                .output()
                .expect("spawn the isolated store health test");
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "store health golden failed: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        use broca_session_store::keys::Cipher;
        let root = std::path::Path::new("/unused");
        let phases = empty_phases_golden();
        assert_eq!(
            health_of(&StoreSlot::awaiting_key(root, 2)),
            serde_json::json!({"key_id": 2, "loaded": false, "new_sessions": "encrypted", "phases": phases})
        );
        assert_eq!(
            health_of(&StoreSlot::awaiting_key(root, 2).creating(Cipher::None)),
            serde_json::json!({"key_id": 2, "loaded": false, "new_sessions": "plain", "phases": phases})
        );
        publish(Arc::new(StoreSlot::awaiting_key(root, 2)));
        assert_eq!(
            health(),
            serde_json::json!({"key_id": 2, "loaded": false, "new_sessions": "encrypted", "phases": phases})
        );
    }
}
