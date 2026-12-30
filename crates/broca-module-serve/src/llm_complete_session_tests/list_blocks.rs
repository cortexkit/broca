use super::*;
use broca_module_serve::catalog_trust::TestTrust;
use broca_module_serve::llm_tools::complete::{Complete, Select, STORE_ROLE};
use broca_store::system_one::{StoredBatch, SystemOneStore};
use fusiform_protocol::{CatalogTrust, CatalogTrustFormat, CatalogTrustState};
use serde_json::Value;

const A: &str = "b5c5d3e41310b47d2bf2e7e3663c8c4f";
const B: &str = "c6d6e4f52421c58e3c03f8f4774d9d50";

fn verified(id: &str) -> CatalogTrust {
    CatalogTrust {
        format: CatalogTrustFormat::V1,
        state: CatalogTrustState::Verified,
        id: id.into(),
        since_ms: 0,
        key_list_seq: 0,
        reason: String::new(),
    }
}

struct NoSelect;

#[async_trait::async_trait]
impl Select for NoSelect {
    async fn select(
        &self,
        _: &cortexkit_role_routing::select::SelectRequest,
    ) -> Result<
        cortexkit_role_routing::select::SelectAnswer,
        broca_module_serve::account_routing::RoutingCallError,
    > {
        panic!("a completion already owns its route")
    }
}

async fn call(service: Arc<Complete>) -> Result<Box<serde_json::value::RawValue>, Vec<u8>> {
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    service
        .answer(
            Some(&basal),
            &completion_scope(&basal),
            &completion_arguments(),
            Some("list-block"),
            &AnyProvider,
            None,
        )
        .await
}

async fn start(root: &std::path::Path, url: &str, trust: &TestTrust, resume: bool) -> TierServeRig {
    let (executor, subc) = stand_in_executor(root).await;
    let rig = TierServeRig::start_in(
        root,
        Some(url),
        executor.with_catalog_trust(trust.reader.clone()),
        Some(subc),
        None,
    )
    .await;
    if resume {
        rig.registry.enable_restart_resumes();
    }
    rig
}

fn stored(root: &std::path::Path) -> StoredBatch {
    let path = root.join("system-one.db");
    // This rig makes one completion, with a call key scoped by the tool. A finished run can
    // already be closed in the session registry, but its batch row is still here.
    let key: String =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
            .query_row(
                "SELECT batch_id FROM batch WHERE role = ?1",
                [STORE_ROLE],
                |row| row.get(0),
            )
            .unwrap();
    SystemOneStore::open(path)
        .unwrap()
        .lookup(STORE_ROLE, &key)
        .unwrap()
        .unwrap()
}

fn refusal(body: &[u8]) -> Value {
    let value: Value = serde_json::from_slice(body).unwrap();
    assert_eq!(value["code"], "provider_error", "{value}");
    assert_eq!(value["detail"]["class"], "transient", "{value}");
    assert!(value["detail"].get("retry_after_ms").is_none(), "{value}");
    value
}

#[tokio::test]
async fn llm_complete_reports_spend_only_for_attempts_that_were_not_blocked() {
    if !run_catalog_drift_child(
        "list_blocks::llm_complete_reports_spend_only_for_attempts_that_were_not_blocked",
    ) {
        return;
    }
    let _catalog = install_tier_catalog_under(false, Some(A));
    for (after_attempt, sends) in [(false, 0), (true, 1)] {
        let root = fresh_vault_root("llm-complete-blocked-attempt");
        let trust = Arc::new(TestTrust::open(
            &root,
            verified(if after_attempt { A } else { B }),
        ));
        let turn = trust.clone();
        let http = resume_http_fixture_with_response(move |_| {
            turn.answer(Some(verified(B)));
            turn.expire_permission();
            // The first attempt began a response but didn't report billable counts.
            Some((200, concat!(
                "data: {\"id\":\"cut\",\"choices\":[{\"index\":0,\"delta\":",
                "{\"role\":\"assistant\",\"content\":\"partial text\"},\"finish_reason\":null}]}\n\n",
            ).to_owned()))
        }).await;
        let rig = start(&root, &http.url, &trust, false).await;
        let tool = completion_on(&root, &rig.registry);
        let body = call(tool.clone()).await.unwrap_err();
        let result = refusal(&body);
        assert!(
            result["message"]
                .as_str()
                .unwrap()
                .contains("model list changed"),
            "{result}"
        );
        let (mark, debit) = if after_attempt {
            ("cost_unknown", 10_000_000)
        } else {
            ("no_spend", 0)
        };
        assert_eq!(result["detail"][mark], true, "{result}");
        assert_eq!(http.requests.lock().unwrap().len(), sends);
        assert_eq!(stored(&root).spent_nanos, debit);
        drop(tool);
        rig.close().await;

        let rig = start(&root, &http.url, &trust, true).await;
        let tool = completion_with_select(&root, &rig.registry, Some(Arc::new(NoSelect)));
        assert_eq!(call(tool.clone()).await.unwrap_err(), body);
        assert_eq!(http.requests.lock().unwrap().len(), sends);
        assert_eq!(stored(&root).spent_nanos, debit);
        drop(tool);
        rig.close().await;
        trust.writes_ended().await;
        broca_test_support::remove_rig_dir(root);
    }
}

#[tokio::test]
async fn llm_complete_rejoins_the_original_run_after_the_list_is_replaced() {
    use broca_session_store::record::Record;

    const TEST: &str =
        "list_blocks::llm_complete_rejoins_the_original_run_after_the_list_is_replaced";
    const CHILD_ROOT: &str = "BROCA_TEST_COMPLETE_CRASH_ROOT";
    const CHILD_HTTP: &str = "BROCA_TEST_COMPLETE_CRASH_HTTP";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = std::path::PathBuf::from(root);
        let _catalog = install_tier_catalog_under(false, Some(A));
        let trust = TestTrust::open(&root, verified(A));
        let http = std::env::var(CHILD_HTTP).unwrap();
        let rig = start(&root, &http, &trust, false).await;
        let interrupted = tokio::spawn(call(completion_on(&root, &rig.registry)));
        let session = broca_test_support::wait_until("the completion session is open", || {
            std::future::ready(
                rig.registry
                    .open_sessions()
                    .into_iter()
                    .find(|key| key.session.starts_with("llm-complete:"))
                    .ok_or_else(|| "not opened".to_owned()),
            )
        })
        .await;
        std::fs::write(
            root.join("completion-session.json"),
            serde_json::to_vec(&session).unwrap(),
        )
        .unwrap();
        panic!(
            "the child completed instead of being killed: {:?}",
            interrupted.await
        );
    }
    if !run_catalog_drift_child(TEST) {
        return;
    }
    let root = fresh_vault_root("llm-complete-list-restart");
    let hold = Arc::new(tokio::sync::Notify::new());
    let http = tier_http_fixture(vec![None], false, Some(hold)).await;
    let sent = || http.requests.lock().unwrap().len();
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("executor::tests::{TEST}"),
            "--nocapture",
        ])
        .env(CHILD_ROOT, &root)
        .env(CHILD_HTTP, &http.url)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let session: BindIdentity =
        broca_test_support::wait_until("the original completion is sent", || {
            std::future::ready((|| {
                if sent() != 1 {
                    return Err("not sent".to_owned());
                }
                let bytes = std::fs::read(root.join("completion-session.json"))
                    .map_err(|error| error.to_string())?;
                serde_json::from_slice(&bytes).map_err(|error| error.to_string())
            })())
        })
        .await;
    assert!(stored(&root).outcomes.is_empty());
    child.kill().await.unwrap();
    SystemOneStore::open(root.join("system-one.db"))
        .unwrap()
        .release_abandoned()
        .unwrap();

    let _catalog = install_tier_catalog_under(false, Some(B));
    let trust = TestTrust::open(&root, verified(B));
    let restarted_http = resume_http_fixture().await;
    let rig = start(&root, &restarted_http.url, &trust, true).await;
    let tool = completion_with_select(&root, &rig.registry, Some(Arc::new(NoSelect)));
    // Open the session as the restart loader does, so the original run can resume. The tool
    // still has no stored answer and must read that same run when the key is repeated.
    rig.registry.route_warm(&session, None).await.unwrap();
    broca_test_support::wait_until("the original run ends on the replaced list", || async {
        let view = rig.runtime.current_view(&session).await.unwrap().unwrap();
        if view
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .any(|(_, record)| matches!(record, Record::RunEnd(_)))
        {
            Ok(())
        } else {
            Err("the original run has not ended".into())
        }
    })
    .await;
    let body = call(tool.clone()).await.unwrap_err();
    let result = refusal(&body);
    assert!(
        result["message"]
            .as_str()
            .unwrap()
            .contains("model list changed"),
        "{result}"
    );
    assert_eq!(
        result["detail"]["cost_unknown"], true,
        "the first request may have been billed: {result}"
    );
    assert_eq!(stored(&root).spent_nanos, 10_000_000);
    assert_eq!(call(tool.clone()).await.unwrap_err(), body);
    assert_eq!(sent(), 1);
    assert!(restarted_http.requests.lock().unwrap().is_empty());
    let view = rig.runtime.current_view(&session).await.unwrap().unwrap();
    let records = view.open_log_records().await.unwrap();
    let starts: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .collect();
    let [original] = starts.as_slice() else {
        panic!("expected one run, found {}", starts.len())
    };
    assert_eq!(
        original.run_choices.as_ref().unwrap()["config"]["trust_id"],
        A
    );
    let error = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) if end.run_id == original.run_id => end.error.as_ref(),
            _ => None,
        })
        .unwrap()
        .parse();
    assert_eq!(error["provider_code"], "catalog_withdrawn");
    assert_eq!(error["cause"], "model_list_replaced");
    drop(tool);
    rig.close().await;

    let reopened = start(&root, &restarted_http.url, &trust, true).await;
    let tool = completion_with_select(&root, &reopened.registry, Some(Arc::new(NoSelect)));
    assert_eq!(call(tool.clone()).await.unwrap_err(), body);
    assert_eq!(stored(&root).spent_nanos, 10_000_000);
    assert_eq!(sent(), 1);
    assert!(restarted_http.requests.lock().unwrap().is_empty());
    drop(tool);
    reopened.close().await;
    trust.writes_ended().await;
    broca_test_support::remove_rig_dir(root);
}
