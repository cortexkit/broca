use std::sync::Mutex;

use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use broca_session_store::synthetic::{Runs, Shape};

use super::*;
use crate::parts::{decodes_on_this_thread, DecodedParts, MemoryParts, PartReadError};

mod model_change;

/// Setup parts that share decoded values, as a deployment's do, and note each read that asks the
/// store itself.
#[derive(Default)]
struct Noted {
    inner: MemoryParts,
    decoded: DecodedParts,
    checked: Mutex<Vec<Digest>>,
}

impl Parts for Noted {
    fn put(&mut self, kind: PartKind, value: &Value) -> Result<PartRef, String> {
        self.inner.put(kind, value)
    }

    fn get(&self, part: &PartRef) -> Result<Value, String> {
        self.inner.get(part)
    }

    fn get_checked(&self, part: &PartRef) -> Result<Value, PartReadError> {
        self.checked.lock().unwrap().push(part.digest);
        self.inner.get_checked(part)
    }

    fn decoded(&self) -> Option<DecodedParts> {
        Some(self.decoded.clone())
    }
}

/// A session of one short run for each of `configs`, which that run froze.
async fn session<'a>(
    backend: &'a MemoryBackend,
    parts: &mut dyn Parts,
    configs: &[&Value],
) -> Session<&'a MemoryBackend> {
    let mut session = Session::create(
        backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "episodes".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    let mut runs = Runs::new(&Shape::production(2), 0);
    for (at, config) in configs.iter().enumerate() {
        let run_id = format!("r{at}");
        let mut batches = vec![vec![Record::SetupStub(SetupStub {
            parts: vec![parts.put(PartKind::RenderConfig, config).unwrap()],
            model: broca_session_store::synthetic::model(),
            tool_names: Vec::new(),
            render_key: None,
        })]];
        batches.extend(runs.start(&run_id));
        batches.extend(runs.finish(&run_id, 1));
        for batch in batches {
            session.append(&batch, false).await.unwrap();
        }
    }
    session
}

fn configs(episodes: &[EpisodeRenderInput]) -> Vec<&Value> {
    episodes
        .iter()
        .map(|episode| &*episode.frozen_config)
        .collect()
}

/// Runs that froze the same settings share one decoded value, also from a store that shares no
/// decoded values itself, and the list a compacted chat's requests carry shares them too.
#[tokio::test]
async fn runs_with_the_same_settings_share_one_decoded_value() {
    let backend = MemoryBackend::default();
    let mut parts = MemoryParts::default();
    let (high, low) = (json!({"effort": "high"}), json!({"effort": "low"}));
    let session = session(&backend, &mut parts, &[&high, &low, &high, &high]).await;

    let before = decodes_on_this_thread();
    let episodes = render_episodes(&session, &parts).unwrap();
    assert_eq!(
        decodes_on_this_thread() - before,
        2,
        "one per distinct value"
    );
    assert_eq!(configs(&episodes), [&high, &low, &high, &high]);
    for at in [2, 3] {
        assert!(Arc::ptr_eq(
            &episodes[at].frozen_config,
            &episodes[0].frozen_config
        ));
    }

    let history = Arc::new(RenderHistory::from(episodes));
    let sent = crate::compaction::prompt::KeptPrompt::default().request_episodes(&history, None);
    assert!(sent.raw_ordinals && !history.raw_ordinals);
    for (sent, own) in sent.iter().zip(history.iter()) {
        assert!(Arc::ptr_eq(&sent.frozen_config, &own.frozen_config));
    }
}

/// A checked list asks the store itself for each distinct part once, although decoded copies of
/// all of them are held, and a part the store lost refuses the list.
#[tokio::test]
async fn a_checked_list_reads_each_distinct_part_from_the_store_once() {
    let backend = MemoryBackend::default();
    let mut parts = Noted::default();
    let (high, low) = (json!({"effort": "high"}), json!({"effort": "low"}));
    let session = session(&backend, &mut parts, &[&high, &low, &high, &low]).await;
    let digest = |value: &Value| crate::parts::canonical(value).unwrap().1;

    let held = render_episodes(&session, &parts).unwrap();
    assert!(parts.checked.lock().unwrap().is_empty());
    for _ in 0..2 {
        let checked = signed_floor::render_episodes_checked(&session, &parts).unwrap();
        assert_eq!(
            std::mem::take(&mut *parts.checked.lock().unwrap()),
            [digest(&high), digest(&low)]
        );
        assert_eq!(checked, held);
        assert!(Arc::ptr_eq(
            &checked[3].frozen_config,
            &held[1].frozen_config
        ));
    }

    parts.inner.parts.remove(&digest(&low));
    assert!(matches!(
        signed_floor::render_episodes_checked(&session, &parts),
        Err(LoopError::Parts(detail)) if detail.starts_with("run r1's historical render config")
    ));
}
