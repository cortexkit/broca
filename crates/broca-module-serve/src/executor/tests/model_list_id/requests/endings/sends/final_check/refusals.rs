//! Runs that are refused before their start, under a list that may not be in use any more.

use super::*;
use broca_module::{SendListWait, SEND_LIST_LIMIT};

/// A list with another model of the send's provider.
fn without_the_model() -> Arc<CatalogCache> {
    let mut response: FusiformCatalogResponse = serde_json::from_value(json!({
        "source": "test", "resolved_at_ms": 1, "catalog_version": 1,
        "models": {"deepseek/other": {
            "existence": "present",
            "wire.npm": {"value": "@ai-sdk/openai-compatible", "from": "test"},
            "wire.api": {"value": "https://provider.invalid/v1", "from": "test"},
        }},
    }))
    .unwrap();
    response.trust_id = Some(A.into());
    let cache = Arc::new(CatalogCache::empty());
    cache
        .install_for_test(response, CatalogSource::Fusiform)
        .unwrap();
    cache
}

/// The list doesn't know the send's model, which only shows once the vault has answered. If the
/// list may still be used then, that is the send's answer. If it was withdrawn or replaced
/// meanwhile, it isn't: the send is refused as withdrawn, or starts under the list that knows the
/// model. A sign-in often takes longer than one check of the list lasts, so it makes no difference
/// whether the change is known already.
#[tokio::test]
async fn a_refusal_from_a_list_that_went_out_of_use_is_not_the_sends_answer() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::refusals::a_refusal_from_a_list_that_went_out_of_use_is_not_the_sends_answer",
    ) {
        return;
    }
    for (name, seen, known) in [
        ("in-use", verified(A), true),
        ("withdrawn", withdrawn(), true),
        ("replaced", verified(B), true),
        ("in-use", verified(A), false),
        ("withdrawn", withdrawn(), false),
        ("replaced", verified(B), false),
    ] {
        let _list = install_catalog(without_the_model());
        let computer = Computer::new(&format!("old-list-{name}-{known}")).await;
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, lists) = start(&computer, &model.url, verified(A), &router).await;
        let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
        let send = asking(&broca, "sent", QUEUE);
        at_the_vault.await.unwrap();
        if name == "replaced" {
            broca_catalog::install_global_catalog_cache(list(Some(B), 2222));
        }
        turn(&broca.trust, Some(seen));
        if known {
            check_now(&broca).await;
        }
        release.send(()).unwrap();
        let answer = send.await.unwrap();
        match name {
            "in-use" => {
                let unknown = json!({
                    "code": "model_unknown",
                    "detail": {"class": "permanent", "provider": "deepseek", "model": "listed"},
                });
                assert_eq!(refused(answer), unknown);
                assert_eq!(router.log(), ["asked sent", "released sent"]);
            }
            "withdrawn" => {
                let withdrawn = json!({"code": "catalog_withdrawn", "detail": {}});
                assert_eq!(refused(answer), withdrawn);
            }
            _ => {
                assert!(is_active(&answer, "sent"), "{name}, {known}: {answer:?}");
                assert_eq!(runs_to_its_end(&broca, &mut model, "sent").await, 2222);
                let run = journal(&broca.records().await, "sent");
                assert_eq!(run.trust_id.as_deref(), Some(B));
            }
        }
        router.assert_none_live().await;
        model.assert_no_request();
        assert_eq!(lists.reads(), 0, "{name}");
        stop(broca).await;
    }
}

/// The run was refused, and whether its list may still be used can't be learnt. The send is decided
/// again after one check, as long as it has time to wait for its list. When it has none left, its
/// sender is told at once that the list can't be checked, and the send isn't decided again.
#[tokio::test(start_paused = true)]
async fn a_refusal_whose_list_cannot_be_checked_is_decided_again_only_with_time_left() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::refusals::a_refusal_whose_list_cannot_be_checked_is_decided_again_only_with_time_left",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let state = broca_test_support::scratch_root().join("old-list-unchecked");
    broca_owner_only::create_dir(&state).unwrap();
    // Without a source to ask for the trust record, no check gets an answer.
    let trust = broca_module_serve::catalog_trust::CatalogTrustReader::open_locked(&state).await;
    for spent in [Duration::ZERO, SEND_LIST_LIMIT] {
        let wait = SendListWait::default();
        let spend = |_| async {
            tokio::time::sleep(spent).await;
            true
        };
        assert!(wait.check_before_start(spend).await);
        let lists = SendList::new(trust.clone(), Source(Lists::new()));
        let send = SendStart::new("sent", wait.clone(), lists);
        let model_list = AdmissionList::for_send(Some(send.clone()));
        model_list.read().unwrap();

        let began = tokio::time::Instant::now();
        let answer = send.refused(&model_list, None).await;
        if spent.is_zero() {
            assert!(answer.is_none(), "{answer:?}");
            assert!(wait.is_undecided());
            assert_eq!(began.elapsed(), Duration::from_secs(1));
        } else {
            let Some(RunError::CatalogWithdrawn(refusal)) = answer else {
                panic!("{answer:?}");
            };
            assert_eq!(refusal.cause.as_deref(), Some("trust_record_unreadable"));
            assert!(!wait.is_undecided());
            assert_eq!(began.elapsed(), Duration::ZERO);
        }
        let account = wait.account_time();
        assert!(account.routing.is_zero() && account.vault.is_zero());
    }
}
