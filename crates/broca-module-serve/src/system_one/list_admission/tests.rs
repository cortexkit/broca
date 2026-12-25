use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fusiform_protocol::{CatalogTrust, CatalogTrustFormat, CatalogTrustState};
use tokio::time::{advance, Instant};

use super::*;
use crate::catalog_refresh::PollError;
use crate::catalog_trust::{ListSource, TestTrust};

const ID: &str = "da901bdf022dd24ed3800951da1ff502";

fn trust(tag: &str) -> TestTrust {
    let root = broca_test_support::scratch_root().join(tag);
    std::fs::create_dir_all(&root).unwrap();
    TestTrust::open(
        &root,
        CatalogTrust {
            format: CatalogTrustFormat::V1,
            state: CatalogTrustState::Verified,
            id: ID.into(),
            since_ms: 0,
            key_list_seq: 0,
            reason: String::new(),
        },
    )
}

/// Zero means the first refresh is needed, one means the list is installed, and two means
/// the same list needs to be fetched again but the catalog does not answer.
struct Lists(AtomicUsize);

#[async_trait::async_trait]
impl ListSource for Arc<Lists> {
    fn installed(&self) -> Option<Option<String>> {
        (self.0.load(Ordering::Acquire) == 1).then(|| Some(ID.into()))
    }

    async fn refresh(&self) -> Result<(), PollError> {
        if self.0.load(Ordering::Acquire) != 0 {
            return std::future::pending().await;
        }
        advance(Duration::from_secs(2)).await;
        self.0.store(1, Ordering::Release);
        Ok(())
    }
}

#[tokio::test]
async fn still_current_refuses_the_same_installed_id_after_withdrawal() {
    let trust = trust("same-id-withdrawn");
    let list = SendList::new(trust.reader.clone(), Arc::new(Lists(AtomicUsize::new(1))));
    assert_eq!(current(&list).await.unwrap().as_deref(), Some(ID));
    assert!(still_current(&list, Some(ID)));

    trust.refuse_as_withdrawn();
    assert_eq!(list.list_id().as_deref(), Some(ID));
    assert_eq!(list.permits_now(Some(ID)), Some(false));
    assert!(!still_current(&list, Some(ID)));
}

#[tokio::test(start_paused = true)]
async fn relist_wait_shares_three_seconds_between_checks() {
    let trust = trust("relist-wait-budget");
    let lists = Arc::new(Lists(AtomicUsize::new(0)));
    let list = SendList::new(trust.reader.clone(), lists.clone());
    let mut wait = Wait::new();

    let started = Instant::now();
    assert_eq!(wait.current(&list).await.unwrap().as_deref(), Some(ID));
    let first = started.elapsed();
    assert!(first >= Duration::from_secs(2));

    lists.0.store(2, Ordering::Release);
    let started = Instant::now();
    assert!(wait.current(&list).await.is_err());
    let second = started.elapsed();
    assert!(second > Duration::ZERO);
    assert!(first + second <= Duration::from_secs(3));
}

/// The answer about the list runs out right after the check that let the work in has used it.
struct Expiring(Arc<TestTrust>, AtomicUsize);

#[async_trait::async_trait]
impl ListSource for Expiring {
    fn installed(&self) -> Option<Option<String>> {
        if self.1.fetch_add(1, Ordering::SeqCst) == 1 {
            self.0.expire_permission();
        }
        Some(Some(ID.into()))
    }

    async fn refresh(&self) -> Result<(), PollError> {
        panic!("the list is current");
    }
}

#[tokio::test]
async fn a_good_list_is_asked_about_again_when_its_answer_runs_out_between_two_looks() {
    let trust = Arc::new(trust("answer-runs-out"));
    let source = Expiring(trust.clone(), AtomicUsize::new(0));
    let list = SendList::new(trust.reader.clone(), source);
    let reads = trust.reads();
    assert_eq!(current(&list).await.unwrap().as_deref(), Some(ID));
    assert_eq!(trust.reads(), reads + 2, "the record was read again");
}
