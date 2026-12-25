use super::*;

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

use broca_test_support::{wait_until_sync, EVENT_HANG_GUARD};
use serde_json::json;
use tokio::time::sleep;

const VERIFIED_FILE: &str = include_str!("../../tests/fixtures/catalog-trust/verified-file.json");
const VERIFIED_STATUS: &str =
    include_str!("../../tests/fixtures/catalog-trust/verified-status.json");

fn verified() -> CatalogTrust {
    serde_json::from_str(VERIFIED_FILE).unwrap()
}

pub(super) fn verified_status() -> Value {
    serde_json::from_str(VERIFIED_STATUS).unwrap()
}

pub(super) fn legacy_status() -> Value {
    let mut body = verified_status();
    body.as_object_mut().unwrap().remove("trust").unwrap();
    body
}

pub(super) fn envelope(body: &Value, is_error: bool) -> Value {
    json!({"content": [{"type": "text", "text": body.to_string()}], "isError": is_error})
}

#[async_trait::async_trait]
impl<F, Fut> StatusRequest for F
where
    F: Fn(Instant) -> Fut + Send + Sync,
    Fut: Future<Output = Option<Value>> + Send,
{
    async fn request(&self, deadline: Instant) -> Option<Value> {
        self(deadline).await
    }
}

pub(super) fn source(
    path: Option<PathBuf>,
    read: impl Fn(&Path) -> io::Result<CatalogTrust> + Send + Sync + 'static,
    status: impl StatusRequest + 'static,
) -> CatalogTrustSource {
    CatalogTrustSource {
        path,
        file_read: Arc::new(read),
        file_slot: Arc::new(Semaphore::new(1)),
        status: Box::new(status),
    }
}

fn temp_path(name: &str) -> PathBuf {
    broca_test_support::scratch_root().join(format!("catalog-trust-{name}.json"))
}

#[test]
fn trust_path_uses_data_home_not_the_explicit_state_root() {
    let data_home = broca_test_support::scratch_root().join("data-home");
    let runner_root = broca_test_support::scratch_root().join("runner-root");
    let from = |data_var: &str| {
        trust_path_with(|key| {
            if key == data_var {
                Some(data_home.clone().into_os_string())
            } else if key == crate::state_root::STATE_ROOT_ENV {
                Some(runner_root.clone().into_os_string())
            } else {
                None
            }
        })
    };
    let suffix = Path::new("cortexkit")
        .join("fusiform")
        .join("catalog-trust.json");
    assert_eq!(from("XDG_DATA_HOME"), Some(data_home.join(&suffix)));
    assert_eq!(
        from("HOME"),
        Some(data_home.join(".local").join("share").join(suffix))
    );
}

#[tokio::test(start_paused = true)]
async fn unusable_data_home_with_state_root_skips_file_io_and_asks_status_at_once() {
    let runner_root = broca_test_support::scratch_root().join("explicit-runner-root");
    for data_home in [None, Some("relative")] {
        let env = |key: &str| match key {
            crate::state_root::STATE_ROOT_ENV => Some(runner_root.clone().into_os_string()),
            "XDG_DATA_HOME" => data_home.map(OsString::from),
            _ => None,
        };
        assert_eq!(
            crate::state_root::resolve_state_root_with(env).unwrap(),
            runner_root
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let source = source(
            trust_path_with(env),
            |_| panic!("the reader must not open a file without an absolute data home"),
            {
                let calls = calls.clone();
                move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    std::future::ready(Some(legacy_status()))
                }
            },
        );
        let started = Instant::now();
        assert_eq!(source.observe(started).await, TrustObservation::Legacy);
        assert_eq!(Instant::now(), started);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn status_distinguishes_legacy_from_a_present_unusable_trust_value() {
    let legacy = legacy_status();
    assert_eq!(decode_status(legacy.clone()), TrustObservation::Legacy);
    assert_eq!(
        decode_status(envelope(&legacy, false)),
        TrustObservation::Legacy
    );
    assert_eq!(
        decode_status(envelope(&verified_status(), false)),
        TrustObservation::Record(verified())
    );
    assert_eq!(
        decode_status(verified_status()),
        TrustObservation::Record(verified())
    );

    let mut unknown_format = verified_status()["trust"].clone();
    unknown_format["format"] = json!("cortexkit-catalog-trust/v2");
    let mut unknown_state = verified_status()["trust"].clone();
    unknown_state["state"] = json!("unknown");
    let mut missing_proof = verified_status()["trust"].clone();
    missing_proof
        .as_object_mut()
        .unwrap()
        .remove("proof_pending");
    for raw in [
        Value::Null,
        json!({}),
        json!(false),
        unknown_format,
        unknown_state,
        missing_proof,
    ] {
        let mut status = legacy.clone();
        status["trust"] = raw;
        assert_eq!(
            decode_status(envelope(&status, false)),
            TrustObservation::InvalidStatus,
            "{status}"
        );
    }
}

#[test]
fn error_envelopes_and_non_status_bodies_are_not_legacy() {
    let legacy = legacy_status();
    let mut refusal = legacy.clone();
    refusal["code"] = json!("unavailable");
    let mut invalid = vec![
        envelope(&legacy, true),
        envelope(&refusal, false),
        refusal,
        json!({"content": [{"type": "text", "text": "not JSON"}]}),
        json!({}),
        json!([]),
        Value::Null,
    ];
    for required in [
        "source",
        "catalog_version",
        "model_count",
        "era_count",
        "recent_polls",
    ] {
        let mut incomplete = legacy.clone();
        incomplete
            .as_object_mut()
            .unwrap()
            .remove(required)
            .unwrap();
        invalid.push(incomplete);
    }
    for body in invalid {
        assert_eq!(
            decode_status(body.clone()),
            TrustObservation::NoAnswer,
            "{body}"
        );
    }
}

/// Runs `check` until it says that the file was read in time. The reads happen on a thread of
/// their own and against the real clock, so on a busy computer one of them can outlast
/// [`FILE_BUDGET`]. Such a run says nothing about the rule, and the check runs again.
async fn until_read_in_time<Fut: Future<Output = bool>>(mut check: impl FnMut() -> Fut) {
    tokio::time::timeout(EVENT_HANG_GUARD, async { while !check().await {} })
        .await
        .expect("no run read the file in time");
}

#[tokio::test]
async fn file_missing_at_first_is_retried_and_used_as_soon_as_it_is_readable() {
    let path = temp_path("becomes-readable");
    until_read_in_time(|| async {
        let reads = Arc::new(AtomicUsize::new(0));
        let source = source(
            Some(path.clone()),
            {
                let reads = reads.clone();
                move |path| {
                    let first = reads.fetch_add(1, Ordering::SeqCst) == 0;
                    let result = read_catalog_trust(path);
                    if first {
                        assert_eq!(result.as_ref().unwrap_err().kind(), io::ErrorKind::NotFound);
                        std::fs::write(path, VERIFIED_FILE).unwrap();
                    }
                    result
                }
            },
            |_| std::future::ready(Some(legacy_status())),
        );
        let started = Instant::now();
        let observed = source.observe(started).await;
        let in_time = started.elapsed() < FILE_BUDGET;
        // A read that was given up on may still be writing the file.
        while source.file_slot.available_permits() == 0 {
            sleep(Duration::from_millis(1)).await;
        }
        std::fs::remove_file(&path).unwrap();
        if in_time {
            assert_eq!(observed, TrustObservation::Record(verified()));
            assert_eq!(reads.load(Ordering::SeqCst), 2);
        }
        in_time
    })
    .await;
}

#[tokio::test]
async fn published_file_limit_and_unknown_tags_fall_back_to_one_status() {
    let path = temp_path("file-limit");
    let mut limit = VERIFIED_FILE.as_bytes().to_vec();
    limit.resize(65_536, b' ');
    let mut too_big = limit.clone();
    too_big.push(b' ');
    let cases = [
        (limit, true),
        (too_big, false),
        (
            VERIFIED_FILE.replace("trust/v1", "trust/v2").into_bytes(),
            false,
        ),
        (
            VERIFIED_FILE
                .replace("\"verified\"", "\"unknown\"")
                .into_bytes(),
            false,
        ),
    ];
    for (bytes, valid) in cases {
        std::fs::write(&path, bytes).unwrap();
        until_read_in_time(|| async {
            let reads = Arc::new(AtomicUsize::new(0));
            let calls = Arc::new(AtomicUsize::new(0));
            let source = source(
                Some(path.clone()),
                {
                    let reads = reads.clone();
                    move |path| {
                        reads.fetch_add(1, Ordering::SeqCst);
                        read_catalog_trust(path)
                    }
                },
                {
                    let calls = calls.clone();
                    move |_| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        std::future::ready(Some(legacy_status()))
                    }
                },
            );
            let started = Instant::now();
            let result = source.observe(started).await;
            let elapsed = started.elapsed();
            let (reads, calls) = (reads.load(Ordering::SeqCst), calls.load(Ordering::SeqCst));
            if valid {
                if elapsed >= FILE_BUDGET {
                    return false;
                }
                assert_eq!(result, TrustObservation::Record(verified()));
                assert_eq!((reads, calls), (1, 0));
                return true;
            }
            if elapsed >= CHECK_WINDOW {
                return false;
            }
            assert_eq!(result, TrustObservation::Legacy);
            assert!(
                elapsed >= FILE_BUDGET,
                "status was called before the file window ended"
            );
            assert_eq!(calls, 1);
            // An unreadable file is read again within its time.
            reads > 1
        })
        .await;
    }
    std::fs::remove_file(path).unwrap();
}

#[tokio::test(start_paused = true)]
async fn status_uses_timely_reply_immediately_and_discards_late_replies() {
    for delay_ms in [730, 850, 1100] {
        let started = Instant::now();
        let delay = Duration::from_millis(delay_ms);
        let calls = Arc::new(AtomicUsize::new(0));
        let (send, receive) = oneshot::channel();
        let pending_reply = Mutex::new(Some(receive));
        let remote = tokio::spawn(async move {
            sleep_until(started + delay).await;
            send.send(verified_status()).is_ok()
        });
        let source = source(None, |_| panic!("no file path"), {
            let calls = calls.clone();
            move |deadline| {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(deadline - started, Duration::from_millis(800));
                let reply = pending_reply.lock().unwrap().take().unwrap();
                async { reply.await.ok() }
            }
        });
        let result = source.observe(started).await;
        assert_eq!(started.elapsed(), delay.min(Duration::from_millis(800)));
        let timely = delay_ms < 800;
        if timely {
            assert_eq!(result, TrustObservation::Record(verified()));
        } else {
            assert_eq!(result, TrustObservation::NoAnswer);
        }
        assert_eq!(
            remote.await.unwrap(),
            timely,
            "late reply still had a listener"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn status_cannot_outlast_the_one_second_check_window() {
    let started = Instant::now() - Duration::from_millis(400);
    let source = source(
        None,
        |_| panic!("no file path"),
        move |deadline| async move {
            assert_eq!(deadline - started, Duration::from_secs(1));
            sleep(Duration::from_millis(700)).await;
            Some(verified_status())
        },
    );
    assert_eq!(source.observe(started).await, TrustObservation::NoAnswer);
    assert_eq!(started.elapsed(), Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn stalled_read_does_not_block_runtime_or_later_checks() {
    for status_answers in [true, false] {
        let (entered_tx, entered) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let reads = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let first = source(
            Some(temp_path("stalled")),
            {
                let reads = reads.clone();
                move |_| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    entered_tx.send(()).unwrap();
                    release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(EVENT_HANG_GUARD)
                        .unwrap();
                    Ok(verified())
                }
            },
            {
                let calls = calls.clone();
                move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if status_answers {
                            sleep(Duration::from_millis(80)).await;
                            Some(legacy_status())
                        } else {
                            std::future::pending().await
                        }
                    }
                }
            },
        );
        let started = Instant::now();
        let observation = first.observe(started);
        tokio::pin!(observation);
        assert!(futures::poll!(&mut observation).is_pending());
        entered.recv_timeout(EVENT_HANG_GUARD).unwrap();

        let other_calls = Arc::new(AtomicUsize::new(0));
        let mut later = source(
            first.path.clone(),
            {
                let reads = reads.clone();
                move |_| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok(verified())
                }
            },
            {
                let other_calls = other_calls.clone();
                move |_| {
                    other_calls.fetch_add(1, Ordering::SeqCst);
                    std::future::ready(Some(verified_status()))
                }
            },
        );
        later.file_slot = first.file_slot.clone();
        for _ in 0..3 {
            let now = Instant::now();
            assert_eq!(
                later.observe(now).await,
                TrustObservation::Record(verified())
            );
            assert_eq!(
                Instant::now(),
                now,
                "a check waited behind the stalled file call"
            );
        }
        assert_eq!(
            tokio::spawn(async { "runtime still running" })
                .await
                .unwrap(),
            "runtime still running"
        );
        assert_eq!(
            observation.await,
            if status_answers {
                TrustObservation::Legacy
            } else {
                TrustObservation::NoAnswer
            }
        );
        assert_eq!(
            started.elapsed(),
            Duration::from_millis(if status_answers { 180 } else { 900 })
        );
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        assert_eq!(first.file_slot.available_permits(), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(other_calls.load(Ordering::SeqCst), 3);

        release.send(()).unwrap();
        wait_until_sync("file worker to relinquish its slot", || {
            (first.file_slot.available_permits() == 1)
                .then_some(())
                .ok_or_else(|| "file slot held".to_owned())
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!first.path.as_ref().unwrap().exists());
    }
}
