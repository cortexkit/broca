//! Import a chat through the service, then check who can send and which model answers
//! after the owner applies the chat's first plan.

use super::*;
use cortexkit_role_llm_runner::{errors, read::HeadModel};
use sha2::{Digest, Sha256};

pub(super) const PROVIDER: &str = "mock";
// The Chat wire uses the catalog model ID; include the mock's namespace in that ID so the
// HTTP fixture can observe both identities without reading the plan or a runner reply.
pub(super) const MODEL: &str = "mock/conformance-adopted-history";

pub(super) fn case(name: &str) -> bool {
    name.starts_with("adopt_import_")
}

pub(super) fn session(name: &str) -> bool {
    name.strip_prefix("cf-").is_some_and(case)
}

pub(super) fn select_model(plan: &mut Value) {
    plan["model"] = json!({"provider":PROVIDER, "model":MODEL});
}

pub(super) fn observe_model(request: &Value) -> Result<HeadModel, HarnessError> {
    let (wire_id, provider) = request["model"]
        .as_str()
        .and_then(|id| id.split_once('/').map(|(provider, _)| (id, provider)))
        .ok_or_else(|| {
            HarnessError::new(format!(
                "the imported chat's model request has no provider namespace in its model: {}",
                request["model"]
            ))
        })?;
    Ok(HeadModel::new(provider, wire_id))
}

fn export(session: &str) -> Vec<u8> {
    // The imported prompt carries the HTTP fixture's session marker even when the runner
    // calls a different model than the plan selected.
    serde_json::to_vec(&json!({
        "info": {"id":"ses_adopt_import"},
        "messages": [
            {"id":"msg_u1", "type":"user", "time":{"created":1000},
             "text":format!("{SESSION_MARKER}{session} Report the observed temperature.")},
            {"id":"msg_a1", "type":"assistant", "time":{"created":2000,"completed":2500},
             "content":[{"type":"text","text":"It was twelve degrees."}]},
            {"id":"msg_u2", "type":"user", "time":{"created":3000},
             "text":"Note the time of the reading."},
            {"id":"msg_a2", "type":"assistant", "time":{"created":4000,"completed":4500},
             "content":[{"type":"text","text":"The reading was taken at noon."}]}
        ]
    }))
    .expect("the synthetic OpenCode export encodes")
}

pub(super) async fn import(
    subject: &BrocaSubject,
    handle: &Live,
    session: &str,
    owner: &RouteStamp,
) -> Result<(Map<String, Value>, String), HarnessError> {
    let route = subject.session_route(handle, session, owner).await?;
    let folder = broca_module::store_import::default_import_folder(&handle.state_root);
    let path = folder.join(format!("{session}.json"));
    let bytes = export(session);
    std::fs::create_dir_all(&folder)
        .and_then(|()| std::fs::write(&path, &bytes))
        .map_err(|error| HarnessError::new(format!("writing the OpenCode import: {error}")))?;
    let params = json!({
        "import_id": session,
        "source": {
            "harness": "opencode2", "path": path, "session": "ses_adopt_import",
            "sha256": format!("{:x}", Sha256::digest(&bytes)),
        },
        "origin": {"kind":"import", "source_ref":"test:ses_adopt_import"},
        "tag_floor": 40,
    });
    match route.request("session.import", params).await {
        Ok(Reply::Response(_)) => {}
        Ok(Reply::Error(error)) => {
            return Err(HarnessError::new(format!(
                "session.import refused: {error:?}"
            )));
        }
        Err(error) => return Err(HarnessError::new(format!("session.import: {error:?}"))),
    }

    // Keep the plan structurally valid but describe a different tool than the real fetch
    // returns. Admission must refuse the stale composition, not the shape of the request.
    let mut bad = Value::Object(
        subject
            .host_plan(session, false)
            .ok_or_else(|| HarnessError::new("no plan for the OpenCode import"))?,
    );
    bad["composition"]["providers"][0]["tools"][0]["name"] = json!("stale_scripted_tool");
    bad["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &bad["composition"]
    )
    .expect("the stale composition is a valid object"));
    Ok((bad.as_object().unwrap().clone(), errors::PLAN_STALE.into()))
}

pub(super) fn pins() -> impl Iterator<Item = &'static str> {
    include_str!("../golden/llm_runner_01086.applicability.txt").lines()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kits_adopt_import_cases_pass() {
    for (name, env_key) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        if !sibling_bin(name, env_key).is_file() {
            assert!(!require_subc(), "{name} is missing");
            println!("SKIP: {name} is missing; BROCA_REQUIRE_SUBC=1 makes that a failure");
            return;
        }
    }
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");
    let scratch = broca_test_support::scratch_root()
        .join(format!("broca-kit-adopt-import-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    let subject = BrocaSubject::new(&scratch).await;
    let shared = subject.shared.clone();
    let options = SuiteOptions::new().only(case).with_progress(move |event| {
        shared.case_evidence.lock().unwrap().progress(event);
    });
    let report = Box::pin(run_suite_with(&subject, &scratch.join("suite"), options))
        .await
        .expect("the suite set up");
    println!("{}", report.render());
    let expected: Vec<_> = expected_native_case_pins()
        .into_iter()
        .filter(|(name, _)| case(name))
        .collect();
    assert_eq!(expected.len(), 5);
    assert!(expected
        .iter()
        .all(|(_, outcome)| *outcome == CaseOutcome::Passed));
    let actual: Vec<_> = report
        .cases
        .iter()
        .map(|report| (report.case, report.outcome.clone()))
        .collect();
    assert_eq!(actual, expected);
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}
