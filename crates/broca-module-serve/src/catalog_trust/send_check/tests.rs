use super::*;

use fusiform_protocol::{CatalogTrustFormat, CatalogTrustState};

const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn record(state: CatalogTrustState, id: &str, since_ms: i64) -> CatalogTrust {
    CatalogTrust {
        format: CatalogTrustFormat::V1,
        state,
        id: id.into(),
        since_ms,
        key_list_seq: 0,
        reason: String::new(),
    }
}

fn trust(name: &str, record: CatalogTrust) -> TestTrust {
    let root = broca_test_support::scratch_root().join(name);
    broca_owner_only::create_dir(&root).unwrap();
    TestTrust::open(&root, record)
}

/// The code and cause of the refusal, or `None` for a yes.
async fn asked(trust: &TestTrust, list: Option<&str>) -> Option<(String, Option<String>)> {
    let check = trust.reader.request_check(FrozenListId::known(list));
    let error = check.check().await.err()?;
    assert_eq!(error.class, ErrorClass::Transient);
    assert_eq!((error.retry_after_secs, error.resets_at_ms), (None, None));
    if error.cause.is_some() {
        assert!(!error.message.contains("withdrawn"), "{}", error.message);
    }
    Some((error.provider_code.unwrap(), error.cause))
}

fn blocked(cause: Option<&str>) -> Option<(String, Option<String>)> {
    Some(("catalog_withdrawn".into(), cause.map(str::to_owned)))
}

#[tokio::test]
async fn a_request_is_judged_by_the_list_its_run_froze() {
    let trust = trust("request-check", record(CatalogTrustState::Verified, A, 0));
    assert_eq!(asked(&trust, Some(A)).await, None);
    assert_eq!(asked(&trust, None).await, None);
    let replaced = blocked(Some("model_list_replaced"));
    assert_eq!(asked(&trust, Some(B)).await, replaced);

    trust.answer(Some(record(CatalogTrustState::Verified, B, 5)));
    assert_eq!(asked(&trust, Some(A)).await, None, "still permitted");
    trust.expire_permission();
    assert_eq!(asked(&trust, Some(A)).await, replaced);
    assert_eq!(asked(&trust, None).await, replaced);
    assert_eq!(asked(&trust, Some(B)).await, None);

    trust.answer(Some(record(CatalogTrustState::FirstReleasePending, B, 6)));
    trust.expire_permission();
    assert_eq!(asked(&trust, Some(B)).await, replaced);
    assert_eq!(asked(&trust, None).await, Some(("transient".into(), None)));

    trust.answer_legacy();
    trust.expire_permission();
    assert_eq!(asked(&trust, Some(B)).await, replaced);
    assert_eq!(asked(&trust, None).await, None);

    trust.answer(None);
    trust.expire_permission();
    let unreadable = blocked(Some("trust_record_unreadable"));
    assert_eq!(asked(&trust, Some(B)).await, unreadable);
    assert_eq!(asked(&trust, None).await, unreadable);

    trust.answer(Some(record(CatalogTrustState::Withdrawn, B, 7)));
    trust.expire_permission();
    assert_eq!(asked(&trust, Some(B)).await, blocked(None));
    assert_eq!(asked(&trust, None).await, blocked(None));
}

/// A run stopped by the check ends with the errors that the runner contract's samples in
/// `catalog-withdrawn.json` record. One that finds no catalog ends with the error a queued send
/// gets for that.
#[tokio::test]
async fn a_blocked_requests_error_is_the_contracts() {
    let samples: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/catalog-trust/catalog-withdrawn.json"
    ))
    .unwrap();
    let ran = |case: &&serde_json::Value| case.get("send_status").is_none();
    let samples: Vec<_> = samples["runs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(ran)
        .map(|case| case["status"]["error"].clone())
        .collect();
    let trust = trust("request-errors", record(CatalogTrustState::Withdrawn, A, 1));
    let error = async |list| {
        trust.expire_permission();
        let check = trust.reader.request_check(FrozenListId::known(list));
        serde_json::to_value(check.check().await.unwrap_err()).unwrap()
    };
    let withdrawn = error(Some(A)).await;
    trust.answer(Some(record(CatalogTrustState::Verified, B, 2)));
    let replaced = error(Some(A)).await;
    trust.answer(None);
    let unreadable = error(Some(A)).await;
    assert_eq!([withdrawn, replaced, unreadable], *samples);

    trust.answer(Some(record(CatalogTrustState::FirstReleasePending, B, 3)));
    let no_catalog = serde_json::to_value(no_catalog_error()).unwrap();
    assert_eq!(error(None).await, no_catalog);
    assert_eq!(
        no_catalog,
        serde_json::json!({
            "class": "transient",
            "message": "transient admission failure: broca could not start a run for your \
                        message right now. Try again.",
            "provider_code": "transient",
        })
    );
}

/// Catalog refusing a page as withdrawn ends a permission that had not expired yet.
#[tokio::test]
async fn a_newer_withdrawal_ends_a_permission_at_once() {
    let trust = trust(
        "request-overtaken",
        record(CatalogTrustState::Verified, A, 0),
    );
    assert_eq!(asked(&trust, Some(A)).await, None);
    trust.reader.note_withdrawal();
    assert_eq!(asked(&trust, Some(A)).await, blocked(None));
}

/// The list is withdrawn while a request is being checked: after the check has a yes for it and
/// before the request can use that yes.
#[tokio::test]
async fn a_permission_that_ends_before_it_is_used_is_asked_for_again() {
    let verified = record(CatalogTrustState::Verified, A, 0);
    let overtaken = trust("request-overtaken-unused", verified.clone());
    overtaken.withdraw_at_next_answer();
    assert_eq!(asked(&overtaken, Some(A)).await, blocked(None));

    let expired = trust("request-expired-unused", verified);
    assert_eq!(asked(&expired, Some(A)).await, None);
    expired.answer(Some(record(CatalogTrustState::Withdrawn, A, 1)));
    expired.expire_next_answers(1);
    assert_eq!(asked(&expired, Some(A)).await, blocked(None));
}

/// Every answer is a yes that expires unused, one second after it was asked for. The third one
/// uses up the three seconds that all repetitions share.
#[tokio::test(start_paused = true)]
async fn permissions_that_keep_ending_unused_are_refused_after_three_seconds() {
    let trust = trust(
        "request-never-used",
        record(CatalogTrustState::Verified, A, 0),
    );
    let answers = trust.expire_next_answers(10);
    let unreadable = blocked(Some("trust_record_unreadable"));
    assert_eq!(asked(&trust, Some(A)).await, unreadable);
    assert_eq!(answers.load(std::sync::atomic::Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn fork_trust_wait_is_shared_by_the_early_check_and_transport() {
    let trust = trust(
        "fork-check-budget",
        record(CatalogTrustState::Verified, A, 0),
    );
    let check = trust.reader.fork_check(Some(A));
    let answers = trust.expire_next_answers(2);
    check.check().await.unwrap();
    assert_eq!(answers.load(std::sync::atomic::Ordering::SeqCst), 3);

    // Work outside the check does not spend the remaining second.
    tokio::time::advance(Duration::from_secs(20)).await;
    check.check().await.unwrap();

    let answers = trust.expire_next_answers(1);
    let error = check.check().await.unwrap_err();
    assert_eq!(error.cause.as_deref(), Some("trust_record_unreadable"));
    assert_eq!(answers.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_request_before_the_settings_are_frozen_is_refused() {
    let trust = trust(
        "request-unfrozen",
        record(CatalogTrustState::Verified, A, 0),
    );
    let list = FrozenListId::default();
    let check = trust.reader.request_check(list.clone());
    let error = check.check().await.unwrap_err();
    assert_eq!(error.cause.as_deref(), Some("trust_record_unreadable"));
    list.fill(Some(A));
    check.check().await.unwrap();
}

/// Nobody can say anything about the list for five seconds, as when the computer is busy or Model
/// Catalog restarts. The run goes on with its request. A withdrawal found then still stops it.
#[tokio::test(start_paused = true)]
async fn a_run_waits_for_an_answer_that_is_only_late() {
    let verified = record(CatalogTrustState::Verified, A, 0);
    let withdrawn = record(CatalogTrustState::Withdrawn, A, 1);
    // A withdrawal is also given up to three seconds to reach the disk, which this clock skips.
    for (name, later, expected, at_most) in [
        ("late-yes", verified.clone(), None, 6),
        ("late-no", withdrawn, blocked(None), 8),
    ] {
        let trust = trust(name, verified.clone()).with_full_patience();
        trust.answer(None);
        let check = trust.reader.run_check(FrozenListId::known(Some(A)));
        let answer = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            trust.answer(Some(later));
        };
        let began = Instant::now();
        let (checked, ()) = tokio::join!(check.check(), answer);
        let refusal = checked
            .err()
            .map(|error| (error.provider_code.unwrap(), error.cause));
        assert_eq!(refusal, expected, "{name}");
        let waited = began.elapsed().as_secs();
        assert!((5..=at_most).contains(&waited), "{name}: {waited}");
    }
}

/// How long each kind of request waits when no answer comes at all.
#[tokio::test(start_paused = true)]
async fn an_answer_that_never_comes_ends_each_wait_in_time() {
    let verified = record(CatalogTrustState::Verified, A, 0);
    let trust = trust("never-answered", verified).with_full_patience();
    trust.answer(None);
    let list = || FrozenListId::known(Some(A));
    let run = trust.reader.run_check(list());
    let request = trust.reader.request_check(list());
    let warm = trust.reader.warm_check(list());
    for (check, seconds) in [(run, 15), (request, 3), (warm, 0)] {
        let began = Instant::now();
        let error = check.check().await.unwrap_err();
        assert_eq!(error.cause.as_deref(), Some("trust_record_unreadable"));
        assert_eq!(began.elapsed().as_secs(), seconds);
        trust.expire_permission();
    }
}
