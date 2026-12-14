use super::*;
use broca_module::executor::StoreRunMode;
use broca_session_loop::parts::{DeploymentParts, SharedParts};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr, SessionBackend},
    codec::{Digest, Id128},
    head::SessionTriple,
    keys::DeploymentKey,
    session::Session,
};

const ADDRESS: &str = "0123456789abcdef";

/// A storage image taken while the provider has received a request, before it answered it.
/// The older executable receives the exact authenticated head and WAL frames, not a run config
/// reconstructed by the test. The loopback provider stays up across the rollback.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct RollbackImage {
    root: String,
    head: (Vec<u8>, u64),
    logs: Vec<([u8; 16], Vec<u8>)>,
    objects: Vec<(String, Vec<u8>)>,
    parts: Vec<([u8; 32], Vec<u8>)>,
    context_limit: Option<u64>,
    cap: u64,
    run_id: String,
}

impl RollbackImage {
    pub(super) async fn capture(
        backend: &MemoryBackend,
        triple: &SessionTriple,
        parts: &SharedParts,
        context_limit: Option<u64>,
        cap: u64,
    ) -> Self {
        let addr = SessionAddr(ADDRESS.into());
        let head = backend.read_head(&addr).await.unwrap().unwrap();
        let mut logs = Vec::new();
        for id in backend.log_names(&addr) {
            let end = backend.log_end(&addr, &id).await.unwrap();
            logs.push((id.0, backend.read_log(&addr, &id, 0..end).await.unwrap()));
        }
        let mut objects = Vec::new();
        for name in backend.object_names(&addr) {
            let bytes = backend.get_object(&addr, &name).await.unwrap().unwrap();
            objects.push((name, bytes));
        }
        let view = Session::view(backend, addr, triple, &DeploymentKey::new(1, &[7; 32]))
            .await
            .unwrap();
        let run = view.operations.run.as_ref().unwrap();
        let start = run.start.as_ref().unwrap();
        let parts = start
            .setup
            .iter()
            .map(|reference| {
                let value = broca_session_loop::parts::value(parts, reference).unwrap();
                let (bytes, digest) = broca_session_loop::parts::canonical(&value).unwrap();
                assert_eq!(digest, reference.digest);
                (digest.0, bytes)
            })
            .collect();
        Self {
            root: triple.project_root.clone(),
            head,
            logs,
            objects,
            parts,
            cap,
            context_limit,
            run_id: run.run_id.clone(),
        }
    }
}

// The rollback script also compiles this test against the 0.4.235 sources. Keep the driver
// independent of new fields. Request bytes are checked by the parent that serves loopback HTTP;
// the old runner's Magic Context Setup still prefers an explicit caller cap when one was sent.
#[tokio::test]
async fn resume_saved_limits() {
    let Some(path) = std::env::var_os("BROCA_TEST_RESUME_SAVED_LIMITS") else {
        return;
    };
    let image: RollbackImage = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(ADDRESS.into());
    backend
        .write_head(&addr, &image.head.0, None, image.head.1)
        .await
        .unwrap();
    for (id, log) in image.logs {
        backend.set_log(&addr, &Id128(id), log);
    }
    for (name, value) in image.objects {
        backend.set_object(&addr, &name, value);
    }
    let triple = SessionTriple {
        project_root: image.root,
        harness: "test".into(),
        session: "session".into(),
    };
    let mut session = Session::load(backend, addr, &triple, &DeploymentKey::new(1, &[7; 32]))
        .await
        .unwrap();
    let parts = SharedParts::new(Box::new(DeploymentParts::loaded(
        image
            .parts
            .into_iter()
            .map(|(digest, bytes)| (Digest(digest), Arc::from(bytes))),
    )));
    let run = session.operations.run.as_ref().unwrap();
    let config = broca_session_loop::run::run_config_of_run(run, &parts).unwrap();
    assert_eq!(config.context_limit, image.context_limit);
    assert_eq!(config.frozen_render_config["max_output_tokens"], image.cap);
    let root = fresh_vault_root("rollback-limits");
    let account = config
        .auth_selection
        .as_ref()
        .unwrap()
        .account_ref
        .as_deref()
        .unwrap();
    let vault = CapturingVaultDaemon::start_expiring(
        &root,
        ExpiryScript {
            account_id: Some(if account == "chatgpt-a" {
                "chatgpt-a"
            } else {
                "chatgpt-b"
            }),
            chatgpt_jwt: true,
            ..Default::default()
        },
    )
    .await;
    let executor = executor_with_capturing_vault(&root, &vault).await;
    let mut job = drift_request(std::path::Path::new(&triple.project_root));
    job.run_id = broca_protocol::RunId(image.run_id);
    job.model = config.model;
    let end = serve_store_run(&executor, &mut session, &parts, job, StoreRunMode::Resume).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    vault.assert_healthy();
    drop(executor);
    drop(vault);
    std::fs::remove_dir_all(root).unwrap();
}
