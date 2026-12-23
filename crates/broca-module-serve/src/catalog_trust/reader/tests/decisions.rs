//! What a check permits for held data, from the raw file or status reply to the result, and
//! again after a restart from the saved trust state.

use super::super::super::decision::{CatalogData, DataUse};
use super::super::super::tests as observations;
use super::*;

use cortexkit_role_llm_runner::errors::causes;
use serde_json::json;
use CatalogData::{Frozen, NoCopy, SavedCopy};
use CatalogTrustState::{FirstReleasePending, Verified, Withdrawn};

const WITHDRAWN: DataUse = DataUse::Blocked(None);
const REPLACED: DataUse = DataUse::Blocked(Some(causes::MODEL_LIST_REPLACED));
const UNREADABLE: DataUse = DataUse::Blocked(Some(causes::TRUST_RECORD_UNREADABLE));

const ALL_DATA: [CatalogData<'static>; 7] = [
    NoCopy,
    SavedCopy(None),
    SavedCopy(Some(ID_A)),
    SavedCopy(Some(ID_B)),
    Frozen(None),
    Frozen(Some(ID_A)),
    Frozen(Some(ID_B)),
];

fn record_since(state: CatalogTrustState, id: &str, since_ms: i64) -> CatalogTrust {
    CatalogTrust {
        since_ms,
        ..record(state, id)
    }
}

fn status_with(trust: Value) -> Value {
    let mut body = observations::legacy_status();
    body["trust"] = trust;
    body
}

fn status_record(record: &CatalogTrust) -> Value {
    let mut trust = serde_json::to_value(record).unwrap();
    trust["proof_pending"] = false.into();
    status_with(trust)
}

/// Read `record` as the trust file. A check allows the file only 100 ms, which a busy computer
/// can miss, so these tests read it first and then start with what was read.
async fn file_observation(record: CatalogTrust) -> TrustObservation {
    let source = observations::source(
        Some("injected-file".into()),
        move |_| Ok(record.clone()),
        |_| async { panic!("reading the file must not ask status") },
    );
    let read = source.read_file(Instant::now() + EVENT_HANG_GUARD).await;
    TrustObservation::Record(read.expect("the injected file is readable"))
}

fn observed(observation: TrustObservation) -> impl Observe {
    move |_| ready(observation.clone())
}

async fn from_file(record: CatalogTrust) -> impl Observe {
    observed(file_observation(record).await)
}

fn from_status(body: Value) -> CatalogTrustSource {
    observations::source(
        None,
        |_| panic!("there is no file to read"),
        move |_| ready(Some(body.clone())),
    )
}

fn service_down() -> CatalogTrustSource {
    observations::source(
        None,
        |_| panic!("there is no file to read"),
        |_| ready(None),
    )
}

/// Start on the saved state, check once, let any requested write finish, then stop cleanly.
async fn boot(root: &Path, source: impl Observe + 'static) -> TrustDecision {
    let r = reader(DiskStore::new(root.to_owned()), &Clock::new(), source);
    let decision = r.check().await.decision;
    let requested = r.state.lock().unwrap().save_revision;
    if requested != 0 {
        saved(&r).await;
    }
    stop(r).await;
    decision
}

fn permits_only_unmarked(decision: &TrustDecision) {
    assert_eq!(decision.data_use(SavedCopy(None)), DataUse::Current);
    assert_eq!(decision.data_use(Frozen(None)), DataUse::Current);
    for data in ALL_DATA {
        if !matches!(data, SavedCopy(None) | Frozen(None)) {
            assert_ne!(decision.data_use(data), DataUse::Current, "{data:?}");
        }
    }
}

fn blocks_all(decision: &TrustDecision, expected: DataUse) {
    for data in ALL_DATA {
        assert_eq!(decision.data_use(data), expected, "{decision:?}, {data:?}");
    }
}

#[test]
fn each_decision_judges_missing_saved_and_frozen_data() {
    use DataUse::{Current, NoCatalog, Refresh};

    let verified = |since_ms| TrustDecision::Verified(record_since(Verified, ID_A, since_ms));
    for (decision, expected) in [
        // Unmarked data would be current at `since_ms=0`, so "no saved copy" is not judged as
        // a copy whose id is missing.
        (
            verified(0),
            [
                NoCatalog, Current, Current, Refresh, Current, Current, REPLACED,
            ],
        ),
        (
            verified(1),
            [
                NoCatalog, Refresh, Current, Refresh, REPLACED, Current, REPLACED,
            ],
        ),
        (TrustDecision::Withdrawn, [WITHDRAWN; 7]),
        (
            TrustDecision::Pending,
            [
                NoCatalog, NoCatalog, NoCatalog, NoCatalog, NoCatalog, REPLACED, REPLACED,
            ],
        ),
        (
            TrustDecision::Legacy,
            [
                NoCatalog, Current, Refresh, Refresh, Current, REPLACED, REPLACED,
            ],
        ),
        // Without a saved copy this is still the ordinary missing catalog, although nothing
        // answered: the saved confirmation proves that this computer's Model Catalog serves no
        // trust record, so there is none that could be reported as unreadable.
        (
            TrustDecision::SavedLegacy,
            [
                NoCatalog, Current, UNREADABLE, UNREADABLE, Current, UNREADABLE, UNREADABLE,
            ],
        ),
        (TrustDecision::Unreadable, [UNREADABLE; 7]),
    ] {
        for (data, expected) in ALL_DATA.into_iter().zip(expected) {
            assert_eq!(decision.data_use(data), expected, "{decision:?}, {data:?}");
        }
    }
}

#[tokio::test]
async fn a_valid_record_from_file_or_status_gives_its_own_state() {
    for (name, state, expected) in [
        (
            "verified",
            Verified,
            TrustDecision::Verified(record(Verified, ID_A)),
        ),
        ("withdrawn", Withdrawn, TrustDecision::Withdrawn),
        ("pending", FirstReleasePending, TrustDecision::Pending),
    ] {
        let record = record(state, ID_A);
        let file = root(&format!("trust-own-state-file-{name}"));
        assert_eq!(boot(&file, from_file(record.clone()).await).await, expected);
        let status = root(&format!("trust-own-state-status-{name}"));
        let reply = from_status(status_record(&record));
        assert_eq!(boot(&status, reply).await, expected);
    }
}

#[tokio::test]
async fn only_a_status_reply_without_trust_confirms_legacy_use() {
    let legacy = observations::legacy_status();
    let confirmed = root("trust-confirms-legacy");
    assert_eq!(
        boot(&confirmed, from_status(legacy.clone())).await,
        TrustDecision::Legacy
    );
    permits_only_unmarked(&boot(&confirmed, service_down()).await);

    let mut coded = legacy.clone();
    coded["code"] = "unavailable".into();
    let mut incomplete = legacy.clone();
    incomplete.as_object_mut().unwrap().remove("recent_polls");
    let mut unknown_format = observations::verified_status()["trust"].clone();
    unknown_format["format"] = "cortexkit-catalog-trust/v2".into();
    for (name, body) in [
        ("error-envelope", observations::envelope(&legacy, true)),
        ("error-code", coded),
        ("non-object", json!([])),
        ("empty", json!({})),
        ("incomplete", incomplete),
        ("null-trust", status_with(Value::Null)),
        ("malformed-trust", status_with(json!({}))),
        ("unknown-format", status_with(unknown_format)),
    ] {
        let unconfirmed = root(&format!("trust-no-confirmation-{name}"));
        blocks_all(
            &boot(&unconfirmed, from_status(body.clone())).await,
            UNREADABLE,
        );
        assert!(!on_disk(&unconfirmed).legacy_confirmed, "{name}");
        blocks_all(&boot(&unconfirmed, service_down()).await, UNREADABLE);

        // A reply that is no answer falls back to the earlier confirmation. A live status
        // with an unusable trust value does not, but leaves it for the next offline check.
        let live = boot(&confirmed, from_status(body)).await;
        if name.ends_with("trust") || name == "unknown-format" {
            blocks_all(&live, UNREADABLE);
        } else {
            permits_only_unmarked(&live);
        }
        permits_only_unmarked(&boot(&confirmed, service_down()).await);
    }
}

#[tokio::test]
async fn a_start_without_proof_or_an_answer_permits_nothing() {
    let disk_root = root("trust-no-proof");
    blocks_all(&boot(&disk_root, service_down()).await, UNREADABLE);
}

#[tokio::test]
async fn unmarked_data_from_before_the_upgrade_is_current_until_trust_first_changes() {
    let disk_root = root("trust-upgrade");
    let upgraded: CatalogTrust = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/catalog-trust/upgraded-file.json"
    ))
    .unwrap();
    let live = boot(&disk_root, from_status(status_record(&upgraded))).await;
    permits_only_unmarked(&live);
    permits_only_unmarked(&boot(&disk_root, from_file(upgraded).await).await);

    let changed = boot(&disk_root, from_file(record_since(Verified, ID_A, 1)).await).await;
    assert_eq!(changed.data_use(SavedCopy(None)), DataUse::Refresh);
    assert_eq!(changed.data_use(Frozen(None)), REPLACED);
}

#[tokio::test]
async fn only_a_saved_verified_record_ends_a_withdrawal() {
    for by_file in [true, false] {
        let disk_root = root(&format!("trust-clears-by-file-{by_file}"));
        // The computer worked with an older Model Catalog before, so a confirmation exists.
        boot(&disk_root, from_status(observations::legacy_status())).await;
        blocks_all(
            &boot(&disk_root, from_file(record(Withdrawn, ID_A)).await).await,
            WITHDRAWN,
        );

        let clock = Clock::new();
        let (r, next) = scripted(
            DiskStore::new(disk_root.clone()),
            &clock,
            TrustObservation::Record(record(FirstReleasePending, ID_B)),
        );
        assert_eq!(r.check().await.decision, TrustDecision::Pending);
        for (observation, expected) in [
            (TrustObservation::Legacy, WITHDRAWN),
            (TrustObservation::InvalidStatus, UNREADABLE),
            (TrustObservation::NoAnswer, UNREADABLE),
        ] {
            *next.lock().unwrap() = observation;
            clock.advance(1_000);
            blocks_all(&r.check().await.decision, expected);
        }
        saved(&r).await;
        stop(r).await;

        let legacy = || from_status(observations::legacy_status());
        blocks_all(&boot(&disk_root, legacy()).await, WITHDRAWN);
        blocks_all(&boot(&disk_root, service_down()).await, UNREADABLE);
        blocks_all(
            &boot(&disk_root, from_status(status_with(Value::Null))).await,
            UNREADABLE,
        );
        blocks_all(&boot(&disk_root, legacy()).await, WITHDRAWN);
        assert!(held_on_disk(&disk_root));

        let verified = record(Verified, ID_B);
        let observation = if by_file {
            file_observation(verified.clone()).await
        } else {
            from_status(status_record(&verified))
                .observe(Instant::now())
                .await
        };
        assert_eq!(
            boot(&disk_root, observed(observation)).await,
            TrustDecision::Verified(verified)
        );
        assert!(!held_on_disk(&disk_root));
        permits_only_unmarked(&boot(&disk_root, legacy()).await);
    }
}

#[tokio::test]
async fn pending_permits_nothing_and_neither_creates_nor_clears_a_hold() {
    for earlier in [Verified, Withdrawn] {
        let disk_root = root(&format!("trust-pending-after-{earlier:?}"));
        boot(&disk_root, from_file(record(earlier, ID_A)).await).await;
        let pending = record(FirstReleasePending, ID_B);
        assert_eq!(
            boot(&disk_root, from_file(pending).await).await,
            TrustDecision::Pending
        );
        assert_eq!(held_on_disk(&disk_root), earlier == Withdrawn);
        let legacy = boot(&disk_root, from_status(observations::legacy_status())).await;
        if earlier == Withdrawn {
            blocks_all(&legacy, WITHDRAWN);
        } else {
            permits_only_unmarked(&legacy);
        }
    }
}

#[tokio::test]
async fn legacy_after_a_verified_record_is_permitted_only_while_it_answers() {
    let disk_root = root("trust-verified-then-legacy");
    boot(&disk_root, from_file(record(Verified, ID_A)).await).await;
    let live = boot(&disk_root, from_status(observations::legacy_status())).await;
    permits_only_unmarked(&live);
    assert_eq!(live.data_use(SavedCopy(Some(ID_A))), DataUse::Refresh);
    assert_eq!(live.data_use(Frozen(Some(ID_A))), REPLACED);
    blocks_all(&boot(&disk_root, service_down()).await, UNREADABLE);
}

#[tokio::test]
async fn the_first_record_ends_offline_permission_before_it_is_saved() {
    for state in [Verified, FirstReleasePending] {
        let disk_root = root(&format!("trust-first-record-{state:?}"));
        permits_only_unmarked(&boot(&disk_root, from_status(observations::legacy_status())).await);
        permits_only_unmarked(&boot(&disk_root, service_down()).await);

        let mut disk = DiskStore::new(disk_root.clone());
        let (stall_record, staged, release) = stall();
        disk.before_publish = Box::new(move |save| {
            assert!(save.ever_observed);
            stall_record()
        });
        let clock = Clock::new();
        let first = TrustObservation::Record(record(state, ID_A));
        let (r, next) = scripted(disk, &clock, first);
        r.check().await;
        wait_for("first record to stage", staged.notified(), String::new).await;
        *next.lock().unwrap() = TrustObservation::NoAnswer;
        clock.advance(1_000);
        blocks_all(&r.check().await.decision, UNREADABLE);
        let earlier = on_disk(&disk_root);
        assert!(earlier.legacy_confirmed && !earlier.ever_observed);

        // One release for the record, and one for the write that ends the process cleanly.
        release.send(()).unwrap();
        release.send(()).unwrap();
        saved(&r).await;
        stop(r).await;
        blocks_all(&boot(&disk_root, service_down()).await, UNREADABLE);
    }
}

#[tokio::test]
async fn a_delayed_legacy_write_does_not_restore_offline_permission() {
    let disk_root = root("trust-delayed-legacy-write");
    let mut disk = DiskStore::new(disk_root.clone());
    let (stall_legacy, staged, release) = stall();
    disk.before_publish = Box::new(move |save| {
        if save.ever_observed {
            Ok(())
        } else {
            stall_legacy()
        }
    });
    let clock = Clock::new();
    let (r, next) = scripted(disk, &clock, TrustObservation::Legacy);
    permits_only_unmarked(&r.check().await.decision);
    wait_for("confirmation to stage", staged.notified(), String::new).await;
    *next.lock().unwrap() = TrustObservation::Record(record(Verified, ID_A));
    clock.advance(1_000);
    r.check().await;
    saved(&r).await;

    release.send(()).unwrap();
    wait_for_staged_files_to_be_removed(&disk_root).await;
    *next.lock().unwrap() = TrustObservation::NoAnswer;
    clock.advance(1_000);
    blocks_all(&r.check().await.decision, UNREADABLE);
    stop(r).await;
    assert!(on_disk(&disk_root).ever_observed);
    blocks_all(&boot(&disk_root, service_down()).await, UNREADABLE);
}

#[tokio::test]
async fn a_crash_right_after_a_withdrawal_is_saved_still_blocks_after_a_downgrade() {
    for by_file in [true, false] {
        let disk_root = root(&format!("trust-crash-by-file-{by_file}"));
        boot(&disk_root, from_status(observations::legacy_status())).await;
        let withdrawn = record(Withdrawn, ID_A);
        let observation = if by_file {
            file_observation(withdrawn).await
        } else {
            from_status(status_record(&withdrawn))
                .observe(Instant::now())
                .await
        };
        let r = reader(
            DiskStore::new(disk_root.clone()),
            &Clock::new(),
            observed(observation),
        );
        blocks_all(&r.check().await.decision, WITHDRAWN);

        // Copy what is on disk while the first process still runs, so nothing it does later
        // can reach the state the next start finds.
        let rebooted = root(&format!("trust-crash-image-by-file-{by_file}"));
        std::fs::copy(disk_root.join(store::FILE), rebooted.join(store::FILE)).unwrap();
        let legacy = boot(&rebooted, from_status(observations::legacy_status())).await;
        blocks_all(&legacy, WITHDRAWN);
        blocks_all(&boot(&rebooted, service_down()).await, UNREADABLE);
    }
}
