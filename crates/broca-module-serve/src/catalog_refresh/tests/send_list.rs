//! What a new send is told about the model list, with the refresh that really runs behind it.

use super::*;
use crate::catalog_trust::{CatalogTrustReader, ListSource, SendList};
use broca_core::run::{CatalogWithdrawn, RunError};
use broca_module::executor::SendListCheck as _;
use broca_module::{SendListWait, DUE_TURN_LIST_LIMIT, SEND_LIST_LIMIT};
use cortexkit_role_llm_runner::errors::causes;

/// The answers of a [`SendList`], in the words of the send's caller.
#[derive(Debug, PartialEq)]
enum Answer {
    Admitted,
    Transient,
    /// Also transient for the sender, but a queued send ends with it instead of waiting.
    TransientNoWait,
    Withdrawn(Option<&'static str>),
}

fn answer(result: Result<(), RunError>) -> Answer {
    match result {
        Ok(()) => Answer::Admitted,
        Err(RunError::Transient(_)) => Answer::Transient,
        Err(RunError::WaitingCantHelp(_)) => Answer::TransientNoWait,
        Err(RunError::CatalogWithdrawn(CatalogWithdrawn { cause })) => {
            Answer::Withdrawn(cause.map(|cause| {
                let known = [
                    causes::MODEL_LIST_REFRESH_FAILED,
                    causes::TRUST_RECORD_UNREADABLE,
                ];
                known.into_iter().find(|known| *known == cause).unwrap()
            }))
        }
        Err(other) => panic!("{other:?}"),
    }
}

/// Every pair of a trust answer and a saved list, with what Model Catalog serves when it is asked
/// again. `reads` says whether it is asked at all: a list that may be used is used without it, so
/// a send works while Model Catalog is down.
#[tokio::test]
async fn a_send_is_answered_by_the_list_in_force_after_at_most_one_refresh() {
    use TrustObservation::{InvalidStatus, Legacy, NoAnswer, Record};
    let (a, b) = (verified(5), replacement_trust());
    let since_zero = verified(0);
    let pending: CatalogTrust = serde_json::from_str(include_str!(
        "../../../tests/fixtures/catalog-trust/first-release-pending-file.json"
    ))
    .unwrap();
    let refusal: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/catalog-trust/withdrawn-catalog-get.json"
    ))
    .unwrap();
    let marked = Some(marked_response(6, 9, &a));
    let unmarked = Some(full_response(6, 9));
    let serves = |page: FusiformCatalogResponse| {
        let page = serde_json::to_value(page).unwrap();
        vec![Ok(page), Ok(wrapped_refusal("no_coverage"))]
    };
    let fails = || vec![Ok(wrapped_refusal("unavailable"))];
    let unreadable = || Answer::Withdrawn(Some(causes::TRUST_RECORD_UNREADABLE));
    let refresh_failed = || Answer::Withdrawn(Some(causes::MODEL_LIST_REFRESH_FAILED));

    for (case, saved, seen, replies, expected) in [
        (
            "current",
            &marked,
            Record(a.clone()),
            vec![],
            Answer::Admitted,
        ),
        (
            "unmarked since zero",
            &unmarked,
            Record(since_zero.clone()),
            vec![],
            Answer::Admitted,
        ),
        (
            "replaced",
            &marked,
            Record(b.clone()),
            serves(marked_response(7, 10, &b)),
            Answer::Admitted,
        ),
        (
            "replaced, unread",
            &marked,
            Record(b.clone()),
            fails(),
            refresh_failed(),
        ),
        (
            "unmarked, unread",
            &unmarked,
            Record(b.clone()),
            fails(),
            refresh_failed(),
        ),
        (
            "no copy",
            &None,
            Record(b.clone()),
            serves(marked_response(7, 10, &b)),
            Answer::Admitted,
        ),
        (
            "no copy, unread",
            &None,
            Record(b.clone()),
            fails(),
            Answer::Transient,
        ),
        (
            "no copy since zero, unread",
            &None,
            Record(since_zero),
            fails(),
            Answer::Transient,
        ),
        (
            "withdrawn",
            &marked,
            Record(withdrawn()),
            vec![],
            Answer::Withdrawn(None),
        ),
        (
            "no copy, withdrawn",
            &None,
            Record(withdrawn()),
            vec![],
            Answer::Withdrawn(None),
        ),
        (
            "withdrawn while read",
            &marked,
            Record(b.clone()),
            vec![Ok(refusal)],
            Answer::Withdrawn(None),
        ),
        (
            "pending",
            &marked,
            Record(pending.clone()),
            vec![],
            Answer::TransientNoWait,
        ),
        (
            "no copy, pending",
            &None,
            Record(pending),
            vec![],
            Answer::TransientNoWait,
        ),
        ("bad status", &marked, InvalidStatus, vec![], unreadable()),
        ("no answer", &marked, NoAnswer, vec![], unreadable()),
        ("older catalog", &unmarked, Legacy, vec![], Answer::Admitted),
        (
            "older catalog, marked",
            &marked,
            Legacy,
            serves(full_response(5, 8)),
            Answer::Admitted,
        ),
        (
            "older catalog, marked, unread",
            &marked,
            Legacy,
            fails(),
            Answer::Transient,
        ),
        (
            "older catalog, no copy, unread",
            &None,
            Legacy,
            fails(),
            Answer::Transient,
        ),
    ] {
        let dir = test_dir();
        if let Some(saved) = saved {
            test_pass_cache(&dir).refresh(saved.clone()).unwrap();
        }
        // Opened again, as a start reads the copy from disk.
        let cache = test_pass_cache(&dir);
        let reads = replies.len();
        let route = scripted_route(replies);
        let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || seen.clone());
        let trust = poller.trust.clone().unwrap();
        let list = SendList::new(trust, poller);
        assert_eq!(
            answer(list.may_admit(SEND_LIST_LIMIT).await),
            expected,
            "{case}"
        );
        assert_eq!(route.arguments.lock().unwrap().len(), reads, "{case}");
        // What isn't a send reads the list only once a check has permitted it.
        assert_eq!(
            list.is_proven().await,
            expected == Answer::Admitted,
            "{case}"
        );
    }
}

/// A send doesn't wait as long as a refresh may take. The refresh goes on without it, and the
/// same send is admitted once the new list is there.
#[tokio::test(start_paused = true)]
async fn a_send_stops_waiting_after_three_seconds_and_leaves_the_refresh_running() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    cache.refresh(marked_response(6, 9, &verified(5))).unwrap();
    let b = replacement_trust();
    let page = serde_json::to_value(marked_response(7, 10, &b)).unwrap();
    let route = scripted_route(vec![Ok(page), Ok(wrapped_refusal("no_coverage"))]);
    let gate = hold_next_call(&route);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(b.clone())
    });
    let list = SendList::new(poller.trust.clone().unwrap(), poller);
    let started = Instant::now();
    let refused = answer(list.may_admit(SEND_LIST_LIMIT).await);
    assert_eq!(
        refused,
        Answer::Withdrawn(Some(causes::MODEL_LIST_REFRESH_FAILED))
    );
    assert!(started.elapsed() <= Duration::from_secs(3));
    gate.release.add_permits(1);
    assert_eq!(
        answer(list.may_admit(SEND_LIST_LIMIT).await),
        Answer::Admitted
    );
    assert_eq!(route.arguments.lock().unwrap().len(), 2);
}

/// A queued send whose turn has come waits for a refresh that takes nearly all of the time a
/// refresh may take.
#[tokio::test(start_paused = true)]
async fn a_due_turn_waits_as_long_as_a_refresh_may_take() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    cache.refresh(marked_response(6, 9, &verified(5))).unwrap();
    let b = replacement_trust();
    let page = serde_json::to_value(marked_response(7, 10, &b)).unwrap();
    let route = scripted_route(vec![Ok(page), Ok(wrapped_refusal("no_coverage"))]);
    let gate = hold_next_call(&route);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(b.clone())
    });
    let list = SendList::new(poller.trust.clone().unwrap(), poller);
    let nearly = REQUESTED_REFRESH_BUDGET - Duration::from_millis(100);
    let slow = async {
        tokio::time::sleep(nearly).await;
        gate.release.add_permits(1);
    };
    let started = Instant::now();
    let (found, ()) = tokio::join!(list.may_admit(DUE_TURN_LIST_LIMIT), slow);
    assert_eq!(answer(found), Answer::Admitted);
    assert!(started.elapsed() >= nearly);
}

/// A send that can't have its list checked for a moment waits for that, because nobody has said
/// anything against the list. The list isn't read again for it. A queued send waits longer, since
/// ending it would lose its message.
#[tokio::test(start_paused = true)]
async fn a_send_waits_while_nobody_can_say_whether_the_list_is_trusted() {
    for (silent, limit) in [(2, SEND_LIST_LIMIT), (10, DUE_TURN_LIST_LIMIT)] {
        let dir = test_dir();
        let cache = test_pass_cache(&dir);
        let current = verified(5);
        cache.refresh(marked_response(6, 9, &current)).unwrap();
        let route = scripted_route(vec![]);
        let silence_ends = Instant::now() + Duration::from_secs(silent);
        let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
            if Instant::now() < silence_ends {
                TrustObservation::NoAnswer
            } else {
                TrustObservation::Record(current.clone())
            }
        });
        let list = SendList::new(poller.trust.clone().unwrap(), poller);
        assert_eq!(answer(list.may_admit(limit).await), Answer::Admitted);
        assert!(Instant::now() >= silence_ends);
        assert!(route.arguments.lock().unwrap().is_empty());
    }
}

/// The installed list, which a send that only checks it once more never has read again.
struct Installed(&'static str);

#[async_trait::async_trait]
impl ListSource for Installed {
    fn installed(&self) -> Option<Option<String>> {
        Some(Some(self.0.into()))
    }

    async fn refresh(&self) -> Result<(), PollError> {
        panic!("the list was read again")
    }
}

/// Right before its run starts, a send that never had to wait has all of its three seconds left.
/// If its list can't be checked now, it still goes back to waiting after the time of one check,
/// and holds up the sends behind it no longer than that.
#[tokio::test(start_paused = true)]
async fn the_check_before_a_run_starts_takes_no_longer_than_one_check() {
    // Without a source to ask for the trust record, no check gets an answer.
    let trust = CatalogTrustReader::open_locked(&test_dir()).await;
    let list = SendList::new(trust, Installed("a"));
    let started = Instant::now();
    let check = |left| {
        assert_eq!(left, SEND_LIST_LIMIT);
        list.permits(Some("a"), left)
    };
    let may_start = SendListWait::default().check_before_start(check).await;
    assert!(!may_start);
    assert_eq!(started.elapsed(), Duration::from_secs(1));
}
