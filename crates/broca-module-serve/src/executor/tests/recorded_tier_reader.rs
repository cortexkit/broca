use super::*;
use broca_module::executor::StoreRunMode;
use broca_session_loop::parts::{MemoryParts, Parts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionBackend};
use broca_session_store::head;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{PartKind, Record};
use broca_session_store::session::Session;

const V15: &str = "record-fields/v15";

/// Replay the session log through the first `StepStart`, before it records a response.
/// Copy the writer's prefix, then replace only the logical tier fields in the render part to
/// exercise legacy recordings and recordings from a later writer without changing wire bytes.
pub(super) async fn assert_recovery(
    executor: &LiveLoopExecutor,
    original: &Session<&'static MemoryBackend>,
    parts: &SharedParts,
    mut req: broca_core::RunRequest,
    http: &ResumeHttpFixture,
) {
    let records = original.open_log_records().await.unwrap();
    let prefix = cut_before_reply(records.into_iter().map(|(_, record)| record));
    assert!(original.head().features.iter().any(|name| name == V15));

    let provider = req.model.provider_module_id.clone();
    let marked_level = if provider == "anthropic-platform" {
        "standard"
    } else {
        "future-tier"
    };
    req.input.clear();
    let original_count = http.requests.lock().unwrap().len();
    for applied in [None, Some(marked_level)] {
        let (mut session, parts) = reopen_edited(&prefix, parts, |value| {
            assert!(
                value.get("service_tier_requested").is_none(),
                "fresh {provider}: {value}"
            );
            assert_eq!(
                value["service_tier_applied"], "standard",
                "fresh {provider}: {value}"
            );
            forget_levels(value);
            if let Some(level) = applied {
                value["service_tier_requested"] = "standard".into();
                value["service_tier_applied"] = level.into();
            }
        })
        .await;
        let run = session.operations.run.as_ref().unwrap();
        let config = broca_session_loop::run::run_config_of_run(run, &parts).unwrap();
        assert_eq!(config.model.provider_module_id, provider);
        let requested = applied.map(|_| "standard");
        assert_eq!(
            config.frozen_render_config["service_tier_requested"].as_str(),
            requested
        );
        assert_eq!(
            config.frozen_render_config["service_tier_applied"].as_str(),
            applied
        );
        let decoded = decode_recorded_render_config(&config);
        if applied == Some("future-tier") {
            assert_eq!(frozen_abstract_routing_tier(&config), applied);
            assert!(
                decoded.is_err(),
                "an unknown stored level must not authorize dispatch"
            );
        } else {
            let decoded = decoded.unwrap();
            assert_eq!(
                decoded.service_tier_requested.map(|level| level.as_str()),
                requested
            );
            assert_eq!(
                decoded.service_tier_applied.map(|level| level.as_str()),
                applied
            );
        }
        if applied == Some("standard") {
            assert_eq!(frozen_abstract_routing_tier(&config), applied);
        }
        let next_seq = session.next_seq();
        let end = Box::pin(serve_store_run(
            executor,
            &mut session,
            &parts,
            req.clone(),
            StoreRunMode::Resume,
        ))
        .await;
        assert_eq!(
            session.head().features.iter().any(|name| name == V15),
            applied.is_some()
        );
        if applied == Some("future-tier") {
            let error = session
                .records_from(next_seq)
                .await
                .unwrap()
                .into_iter()
                .find_map(|(_, record)| match record {
                    Record::RunEnd(end) => end.error,
                    _ => None,
                })
                .expect("the reader records why the run cannot resume");
            assert_eq!(
                error.parse()["provider_code"],
                "frozen_render_config_unverifiable"
            );
        }
        let mut captured = http.requests.lock().unwrap();
        let resumed = captured.split_off(original_count);
        if applied == Some("future-tier") {
            assert!(
                resumed.is_empty(),
                "an unknown stored level reached the provider"
            );
            assert_eq!(end.result.unwrap().reason, RunFinishReason::Interrupted);
        } else {
            assert_eq!(
                end.result.unwrap().reason,
                RunFinishReason::Completed,
                "{provider}: {applied:?}"
            );
            let [resumed] = resumed.as_slice() else {
                panic!("expected one resumed request")
            };
            let first = captured.last().unwrap();
            assert_eq!(resumed.body, first.body, "{provider}: {applied:?}");
            assert_eq!(resumed.headers.lines().next(), first.headers.lines().next());
        }
    }
}

/// The first run's records up to its first `StepStart`: the log left when a crash stops the run
/// before the provider answers.
pub(super) fn cut_before_reply(records: impl IntoIterator<Item = Record>) -> Vec<Record> {
    let mut cut = Vec::new();
    for record in records {
        let started = matches!(record, Record::StepStart(_));
        cut.push(record);
        if started {
            return cut;
        }
    }
    panic!("the run started no step");
}

/// Make a render config look as it did before renders stored their service level.
pub(super) fn forget_levels(render: &mut serde_json::Value) {
    let render = render.as_object_mut().unwrap();
    render.remove("service_tier_requested");
    render.remove("service_tier_applied");
}

/// Reopen the log `cut`, whose one run has its render config as `edit` leaves it. The session
/// needs the reader feature for stored levels only when the edited render has them.
pub(super) async fn reopen_edited(
    cut: &[Record],
    parts: &SharedParts,
    edit: impl Fn(&mut serde_json::Value),
) -> (Session<&'static MemoryBackend>, SharedParts) {
    let mut records = cut.to_vec();
    let start = records
        .iter_mut()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    let mut copied_parts = MemoryParts::default();
    let mut marked = false;
    for part in &mut start.setup {
        let mut value = parts.get(part).unwrap();
        if part.kind == PartKind::RenderConfig {
            edit(&mut value);
            marked = value.get("service_tier_applied").is_some();
        }
        *part = copied_parts.put(part.kind, &value).unwrap();
    }
    // The conversation takes its historical render config from the setup stub, whereas
    // the resumed run takes its config from RunStart. Both must name the copied part.
    let setup = start.setup.clone();
    let stub = records
        .iter_mut()
        .find_map(|record| match record {
            Record::SetupStub(stub) => Some(stub),
            _ => None,
        })
        .expect("the first run introduces its setup parts");
    stub.parts = setup;
    let session = reopen_prefix(&records, marked).await;
    (session, SharedParts::new(Box::new(copied_parts)))
}

async fn reopen_prefix(records: &[Record], marked: bool) -> Session<&'static MemoryBackend> {
    let mut session = store_session().await;
    let addr = session.address().clone();
    let triple = session.head().triple.clone();
    let key = DeploymentKey::new(1, &[7; 32]);
    let backend = *session.backend();
    if marked {
        drop(session);
        // Seed the feature on the fixture's authenticated head before any marked start.
        let (bytes, version) = backend.read_head(&addr).await.unwrap().unwrap();
        let (mut head, data_key) = head::open(&bytes, &key).unwrap();
        head.features.push(V15.into());
        backend
            .write_head(
                &addr,
                &head::seal(&head, &data_key),
                Some(version),
                version + 1,
            )
            .await
            .unwrap();
        session = Session::load(backend, addr.clone(), &triple, &key)
            .await
            .unwrap();
    }
    session.append(records, true).await.unwrap();
    drop(session);
    let reader = Session::load(backend, addr, &triple, &key).await.unwrap();
    assert_eq!(
        reader.head().features.iter().any(|name| name == V15),
        marked
    );
    reader
}
