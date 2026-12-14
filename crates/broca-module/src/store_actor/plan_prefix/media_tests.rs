use super::*;

use broca_core::compaction_v2::{
    conditions::RECORDED_PLAN_VERSION,
    protocol::{
        read::Role as ViewRole,
        view::{Edit, EditOp, InsertAt, InsertedImage, InsertedMessage, View},
    },
};
use broca_protocol::{BindIdentity, MediaRef};
use broca_session_loop::parts::SharedParts;
use broca_session_store::{
    backend::MemoryBackend,
    record::ViewApplied,
    session::{message_media, Session},
};
use serde_json::json;

use crate::store_media::tests::{addr, deployment, photo, said, start, step_start, triple, Store};

type ReaderFactory = Arc<dyn Fn() -> &'static MemoryBackend + Send + Sync>;
const INSERTED_PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

async fn compacted_preview(store: &mut Store, hidden: Vec<String>) {
    let manifest = serde_json::from_value(json!({
        "plan": r#"{"compaction_item":{"provider":"ck-mc","preset":"default"},"render_tags":true}"#,
        "plan_identity":"plan", "composition_digest":"composition", "tools":[],
        "system_text":"You are a worker.", "system_digest":"system", "join_version":1,
        "role_versions":{}, "declarations":[], "fetches":[]
    }))
    .unwrap();
    let mut setup = vec![store.config.clone()];
    let rest =
        broca_session_loop::run::manifest_parts(&manifest, &mut store.parts, &mut setup).unwrap();
    let mut record = start("compacted", setup);
    let Record::RunStart(run) = &mut record else {
        unreachable!();
    };
    run.compaction_plan_version = Some(RECORDED_PLAN_VERSION);
    run.run_choices = Some(json!({"manifest":rest}));
    store
        .append(vec![record, step_start("compacted", 1)], true)
        .await;
    let mut edits = Vec::new();
    for mid in hidden {
        edits.push(Edit::new(1, EditOp::Drop { mid, part: None }));
    }
    edits.push(Edit::new(
        1,
        EditOp::Insert {
            at: InsertAt::Start,
            message: InsertedMessage::new("memory", ViewRole::User, vec!["view memory".into()])
                .with_images(vec![InsertedImage::new("image/png", INSERTED_PNG)]),
        },
    ));
    let view = View::seal(1, edits);
    store
        .append(
            vec![
                broca_session_loop::compaction::view_record(None, &view.clone().into(), None)
                    .unwrap(),
                Record::ViewApplied(ViewApplied {
                    step_id: 1,
                    version: view.version,
                    checksum: view.checksum.to_string(),
                    head_kept: Some(true),
                }),
            ],
            true,
        )
        .await;
}

struct Fixture {
    backend: &'static MemoryBackend,
    session: Session<&'static MemoryBackend>,
    index: crate::store_media::SessionIndex,
    key: BindIdentity,
    parts: SharedParts,
    readers: ReaderFactory,
    shapes: broca_core::request_shape::RequestShapes,
    hidden: String,
    kept: String,
}

fn digest_of(message: &Message) -> String {
    message_media(message)[0].2.sha256.clone()
}

impl Fixture {
    async fn new() -> Self {
        Self::with_saved_index(true).await
    }

    async fn with_saved_index(save: bool) -> Self {
        let mut store = Store::new().await;
        let hidden = photo("hidden screenshot", 0);
        let kept = photo("visible screenshot", 1);
        let hidden_mid = store.run("first", hidden.clone(), Some(0)).await;
        if !save {
            store.session.set_media_index_source(Box::new(|| None));
        }
        store.seal().await;
        store.run("second", kept.clone(), Some(1)).await;
        compacted_preview(&mut store, vec![hidden_mid]).await;
        let Store {
            backend,
            session,
            index,
            parts,
            ..
        } = store;
        Self {
            backend,
            session,
            index,
            key: crate::store_actor::tests::bind(),
            parts: SharedParts::new(Box::new(parts)),
            readers: Arc::new(move || backend),
            shapes: Default::default(),
            hidden: digest_of(&hidden),
            kept: digest_of(&kept),
        }
    }

    fn preview(&self) -> HistoryPreview<'_, &'static MemoryBackend> {
        HistoryPreview {
            session: &self.session,
            key: &self.key,
            parts: &self.parts,
            readers: Some(&self.readers),
            media: self.index.for_run(),
            media_snapshot: self.index.pin(&self.session),
            request_shapes: &self.shapes,
            restart_shapes: None,
        }
    }

    async fn request(&self) -> (CallOptions, FrozenRenderConfig, bool) {
        let (opts, config, tags) = broca_session_loop::run::next_history_request(
            &self.session,
            &self.parts,
            &self.key,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(opts.applied_view_version, 1);
        assert!(tags);
        let refs: Vec<&MediaRef> = opts
            .prompt
            .iter()
            .flat_map(message_media)
            .map(|(_, _, reference)| reference)
            .collect();
        assert!(!refs.iter().any(|reference| reference.sha256 == self.hidden));
        assert!(refs.iter().any(|reference| reference.sha256 == self.kept));
        assert!(refs
            .iter()
            .any(|reference| opts.view_media.get(&reference.sha256).is_some()));
        (opts, render_config(&config, None).unwrap(), tags)
    }
}

#[tokio::test]
async fn media_candidate_does_not_reread_the_log_at_the_pinned_position() {
    let fixture = Fixture::new().await;
    let (opts, config, tags) = fixture.request().await;
    let through = fixture.session.next_seq() - 1;
    let before = fixture.backend.log_reads();
    fixture
        .preview()
        .shape_body(&config, &opts, tags, through, &mut Default::default())
        .await
        .unwrap();
    assert_eq!(
        fixture.backend.log_reads() - before,
        0,
        "candidate reread the log"
    );
}

#[tokio::test]
async fn pinned_candidate_media_matches_the_full_fold_at_the_same_position() {
    let fixture = Fixture::new().await;
    let (opts, config, tags) = fixture.request().await;
    let through = fixture.session.next_seq() - 1;
    let view = Session::view_at(
        fixture.backend,
        addr(),
        &triple(),
        &deployment(),
        &fixture.session.position(),
    )
    .await
    .unwrap();
    let pinned = HistoryPreview {
        session: &view,
        ..fixture.preview()
    };
    let replayed = HistoryPreview {
        session: &view,
        media_snapshot: None,
        ..fixture.preview()
    };
    assert!(pinned
        .media_snapshot
        .as_ref()
        .unwrap()
        .index_at(&view, through, fixture.readers.as_ref())
        .is_some());

    let mut joined = opts.clone();
    joined.prompt.push(said("new input"));
    for opts in [&opts, &joined] {
        let expected = replayed
            .shape_body(&config, opts, tags, through, &mut Default::default())
            .await
            .unwrap();
        let actual = pinned
            .shape_body(&config, opts, tags, through, &mut Default::default())
            .await
            .unwrap();
        assert_eq!(actual, expected);
        let body = std::str::from_utf8(&actual).unwrap();
        assert!(body.contains(INSERTED_PNG));
        assert!(body.contains("visible screenshot"));
        assert!(!body.contains("hidden screenshot"));
        assert_eq!(body.matches(r#""type":"base64""#).count(), 2);
    }

    let before = fixture.backend.log_reads();
    let historical = pinned
        .shape_body(&config, &opts, tags, through - 1, &mut Default::default())
        .await
        .unwrap();
    assert!(fixture.backend.log_reads() > before);
    assert_eq!(
        historical,
        replayed
            .shape_body(&config, &opts, tags, through - 1, &mut Default::default())
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn first_media_comparison_reuses_the_build_after_open_without_a_saved_index() {
    use crate::store_actor::{send_preview::SendPhases, tests::executor, StoreActor};
    use broca_session_store::codec::Digest;
    use sha2::Digest as _;

    let fixture = Fixture::with_saved_index(false).await;
    let (opts, config, tags) = fixture.request().await;
    let through = fixture.session.next_seq() - 1;
    let body = fixture
        .preview()
        .shape_body(&config, &opts, tags, through, &mut Default::default())
        .await
        .unwrap();
    let sent = request_shape::from_body(config.family_id, &body).unwrap();
    let Record::Attempt(mut attempt) = crate::store_media::tests::attempt("compacted", 1) else {
        unreachable!();
    };
    attempt.sent_at_ms = Some(1);
    attempt.request_body_sha256 = Digest(sha2::Sha256::digest(&body).into());
    attempt.telemetry = Some(json!({"sent_on_primary": true}).into());

    let mut session = Session::load(fixture.backend, addr(), &triple(), &deployment())
        .await
        .unwrap();
    session
        .append(&[Record::Attempt(attempt.clone())], true)
        .await
        .unwrap();
    drop(session);
    let backend = fixture.backend;
    let session = Session::load(backend, addr(), &triple(), &deployment())
        .await
        .unwrap();
    let mut actor = StoreActor::new(
        fixture.key,
        session,
        Arc::new(executor(vec![], None)),
        Box::new(fixture.parts),
    )
    .with_readers(Arc::new(move || backend));
    actor.media_open().await;
    assert!(actor.media.unbuilt());
    actor.request_shapes.remember(
        broca_core::render::request_digest_hex(&body),
        Arc::new(sent),
    );

    let last = actor.last_send().await.unwrap().unwrap();
    let mut phases = SendPhases::default();
    let first = actor
        .compare_send_history(&last, 1, &[], None, &mut phases)
        .await;
    assert_eq!(phases.preview.history.request_replays, 0);
    assert_eq!(phases.preview.history.media_folds, 0);
    let pinned = actor.history_preview();
    assert!(pinned.media_snapshot.is_some());
    let full = HistoryPreview {
        media_snapshot: None,
        ..actor.history_preview()
    };
    let mut phases = Default::default();
    assert_eq!(
        Some(first),
        full.history_rides(&attempt, last.replay_seq, &[], &mut phases)
            .await
    );
    assert_eq!(phases.media_folds, 1);
    let through = actor.session.next_seq() - 1;
    assert_eq!(
        pinned
            .shape_body(&config, &opts, tags, through, &mut Default::default())
            .await
            .unwrap(),
        full.shape_body(&config, &opts, tags, through, &mut Default::default())
            .await
            .unwrap()
    );
}
