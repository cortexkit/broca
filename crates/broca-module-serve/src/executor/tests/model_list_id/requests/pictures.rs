//! A run whose request needs a stored picture, with and without a check of its model list.

use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_protocol::content::{ContentBlock, MediaKind, MediaRef};
use broca_session_store::record::Placement;
use broca_session_store::session::NewInputMedia;
use sha2::Digest as _;

/// A PNG of one pixel.
const PIXEL: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";

/// List A, with one model that takes pictures.
fn picture_list() -> Arc<CatalogCache> {
    let mut response: FusiformCatalogResponse = serde_json::from_value(json!({
        "source": "test", "resolved_at_ms": 1, "catalog_version": 1,
        "withheld": [], "uncertain": [],
        "models": {"anthropic/listed": {
            "existence": "present",
            "wire.npm": {"value": "@ai-sdk/anthropic", "from": "test"},
            "wire.api": {"value": "https://provider.invalid/v1", "from": "test"},
            "limit.context": 200_000,
            "limit.output": 4096,
            "capability.attachment": true,
            "capability.input_modalities": ["text", "image"],
            "capability.reasoning": false,
            "capability.tool_call": true,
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

/// The run of `session` up to its first request, with a picture stored in its message.
async fn cut_with_a_picture(
    session: &Session<&'static MemoryBackend>,
) -> Session<&'static MemoryBackend> {
    let bytes = STANDARD.decode(PIXEL).unwrap();
    let picture = MediaRef {
        kind: MediaKind::Image,
        mime: "image/png".into(),
        byte_size: bytes.len() as u64,
        sha256: format!("{:x}", sha2::Sha256::digest(&bytes)),
        width: Some(1),
        height: Some(1),
    };
    let cut = cut_before_the_first_answer(session).await;
    let records = cut.open_log_records().await.unwrap();
    let mut records: Vec<_> = records.into_iter().map(|(_, record)| record).collect();
    let (record, block) = records
        .iter_mut()
        .enumerate()
        .find_map(|(at, record)| match record {
            Record::Input(input) if input.placement == Placement::RunInput => {
                let content = &mut Arc::make_mut(&mut input.message).content;
                content.push(ContentBlock::Media(picture.clone()));
                Some((at, content.len() as u32 - 1))
            }
            _ => None,
        })
        .unwrap();
    let media = NewInputMedia {
        record,
        message: 0,
        block,
        part: None,
        bytes,
    };
    let mut cut = store_session().await;
    cut.append_input_media(&records, vec![media], true)
        .await
        .unwrap();
    // Opened again, as after a restart, so that the picture is read back from the records.
    let backend: &'static MemoryBackend = cut.backend();
    let address = cut.address().clone();
    drop(cut);
    // The identity `store_session` creates its session with.
    let triple = broca_session_store::head::SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "session".into(),
    };
    let key = broca_session_store::keys::DeploymentKey::new(1, &[7; 32]);
    Session::load(backend, address, &triple, &key)
        .await
        .unwrap()
}

/// The request waits for the session's pictures whether or not its model list is checked. The
/// picture is then sent. If the pictures can't be had, the run ends with that error, and nothing
/// is sent.
#[tokio::test]
async fn a_request_waits_for_its_stored_picture_also_when_its_list_is_checked() {
    if !run_catalog_drift_child(
        "model_list_id::requests::pictures::a_request_waits_for_its_stored_picture_also_when_its_list_is_checked",
    ) {
        return;
    }
    let _list = install_catalog(picture_list());
    for checked in [false, true] {
        let name = format!("picture-{checked}");
        let trust = trust(&name, record(CatalogTrustState::Verified, A, 3));
        let rig = Rig::start_with(
            &name,
            resume_http_fixture().await,
            |executor| match checked {
                true => executor.with_catalog_trust(trust.reader.clone()),
                false => executor,
            },
        )
        .await;
        let request = |mode| {
            let mut req = rig.request("pictured");
            req.model = broca_protocol::ModelHandle::new("anthropic", "listed");
            if mode == StoreRunMode::Resume {
                req.input.clear();
            }
            req
        };
        let auth = broca_protocol::AuthRequest {
            method: "apikey".into(),
            account: None,
            pool: None,
            credential_id: None,
        };
        let mut session = store_session().await;
        let (mode, control) = (StoreRunMode::Fresh, Default::default());
        let first = serve_store_run_with_control(
            &rig.executor,
            &mut session,
            &rig.parts,
            request(mode),
            mode,
            control,
            Some(auth),
        );
        let first = first.await.result.unwrap();
        assert_eq!(first.reason, RunFinishReason::Completed);
        assert_eq!(rig.sent().len(), 1);

        for arrives in [true, false] {
            let label = format!("checked {checked}, arrives {arrives}");
            let mut cut = cut_with_a_picture(&session).await;
            let backend: &'static MemoryBackend = cut.backend();
            let mut index = broca_module::store_media::SessionIndex::new(&cut, Some(backend));
            index.open(&mut cut, &rig.parts).await;
            assert!(index.ready(), "{label}");
            let (deliver, media) = tokio::sync::oneshot::channel();
            let mode = StoreRunMode::Resume;
            let mut run = Box::pin(serve_store_run_with_media(
                &rig.executor,
                &mut cut,
                &rig.parts,
                request(mode),
                mode,
                Default::default(),
                None,
                None,
                media,
            ));
            if arrives {
                // Nothing shows from outside that the run waits. One that doesn't is refused its
                // request, or sends it, well within this time.
                let time = tokio::time::sleep(Duration::from_secs(1));
                tokio::select! {
                    end = &mut run => panic!("{label}: the run didn't wait: {:?}", end.result),
                    () = time => {}
                }
                assert!(rig.sent().is_empty(), "{label}");
                assert!(deliver.send(index.for_run()).is_ok());
            } else {
                drop(deliver);
            }
            let end = run.await.result.unwrap();
            let sent = rig.sent();
            if arrives {
                assert_eq!(end.reason, RunFinishReason::Completed, "{label}");
                let [body] = &sent[..] else {
                    panic!("{label}: {} requests", sent.len())
                };
                let body = String::from_utf8_lossy(body);
                assert!(body.contains(PIXEL), "{label}: {body}");
                continue;
            }
            assert_eq!(end.reason, RunFinishReason::Error, "{label}");
            assert!(sent.is_empty(), "{label}");
            let records = cut.open_log_records().await.unwrap();
            let error = records.into_iter().find_map(|(_, record)| match record {
                Record::RunEnd(end) => end.error,
                _ => None,
            });
            let error = error.unwrap().parse();
            assert_eq!(
                error["provider_code"], "store_media_unavailable",
                "{label}: {error}"
            );
            assert_eq!(
                error["message"], "the session's media index ended before it was ready",
                "{label}: {error}"
            );
        }
        rig.close().await;
    }
}
