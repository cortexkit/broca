//! A chat whose compaction view moves with it to another computer and back, by the operations a
//! move calls. The compaction provider keeps nothing about the chat that broca could contradict:
//! what `Setup` names as the applied view is all it goes on from.

use std::collections::BTreeMap;
use std::sync::Mutex;

use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::session::moves::{self, Export};
use broca_wire::agent_data::{errors::ErrorBody, refs::Refs, Op};

use super::tag_map_tests::closed;
use super::*;
use crate::cut_state::{refusal, CutStore};
use crate::move_files::{
    FileCutArtifacts, MoveDriver, MoveObservation, MovePlans, PlannedSession, RefKind,
};
use crate::serve::{ServeHandler, SessionReadRequest};

/// The streams that both computers read and write, by the ref they carry.
type Streams = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;

/// Carries the one session a test moves. What a cut's plan is made of in the service (the index,
/// the session door, the checks of its answers) isn't here: this only hands over the stream.
struct Carrier {
    registry: LineageRegistry,
    root: std::path::PathBuf,
    session: BindIdentity,
    streams: Streams,
}

fn failed(error: impl std::fmt::Debug) -> ErrorBody {
    refusal("unavailable", format!("{error:?}"), Value::Null)
}

#[async_trait]
impl MoveDriver for Carrier {
    async fn cache_store_stream(
        &self,
        _: &str,
        _: &PlannedSession,
        _: Op,
    ) -> Result<(), ErrorBody> {
        Ok(())
    }

    async fn verify_store(&self, _: &PlannedSession, _: &std::path::Path) -> Result<(), ErrorBody> {
        Ok(())
    }

    async fn plan(
        &self,
        _: &str,
        refs: &Refs,
        _: Option<&Refs>,
        op: Op,
    ) -> Result<MovePlans, ErrorBody> {
        let runtime = self.registry.store_runtime().unwrap();
        let addr = SessionAddr(broca_core::session_addr(&self.session));
        let reference = refs.iter().next().unwrap().r#ref.clone();
        let arrives = matches!(op, Op::Import | Op::Activate);
        let bytes = if arrives {
            self.streams.lock().unwrap()[&reference].clone()
        } else {
            let class = runtime.class_of(&self.session).map_err(failed)?.unwrap();
            let backend = LocalBackend::for_state_root(class.store_root(&self.root), &self.root);
            // After the freeze, what the cut holds is the version before it.
            let fence = self.root.join("session-store-moves/fences").join(&addr.0);
            let frozen: Option<broca_records::move_fence::Freeze> =
                broca_records::move_fence::read_json(&fence.with_extension("moving"))
                    .map_err(failed)?;
            let (_, current) = backend.read_stored_head(&addr).map_err(failed)?.unwrap();
            let version = frozen.and_then(|frozen| frozen.store_head_version);
            let deployment = runtime.deployment();
            let version = version.unwrap_or(current);
            let export = Export::pinned(&backend, &addr, version, class.name(), deployment);
            moves::append_stream(&[], &export.await.map_err(failed)?)
        };
        let digest = broca_records::move_fence::digest(&bytes);
        let plan = PlannedSession {
            kind: RefKind::Session,
            store_prefix: None,
            hold: None,
            reference,
            session: self.session.clone(),
            end_offset: bytes.len() as u64,
            sealed_digest: arrives.then(|| digest.clone()),
            digest,
            bytes,
            format: moves::FORMAT.into(),
            lineage_id: "chat".into(),
            local_archive: None,
            divergence: None,
            divergence_reason: None,
            busy_run_id: None,
        };
        Ok(vec![plan].into())
    }

    async fn export(&self, reference: &str, frozen: &[u8]) -> Result<(), ErrorBody> {
        let mut streams = self.streams.lock().unwrap();
        streams.insert(reference.into(), frozen.to_vec());
        Ok(())
    }

    fn reply(
        &self,
        _: Op,
        _: &[PlannedSession],
        _: &[MoveObservation],
    ) -> Result<Value, ErrorBody> {
        Ok(json!({}))
    }
}

struct NoIndex;

impl broca_core::SessionRefIndex for NoIndex {
    fn record_session(&self, _: &str, _: &BindIdentity) -> Result<(), String> {
        Ok(())
    }
}

/// Moves the session of `from` to `to` as the cut numbered `cut`, with every step of a finished
/// move.
async fn move_chat(from: &Side, to: &Side, cut: u8) {
    closed(from).await;
    let streams = Streams::default();
    let artifacts = |side: &Side| {
        let driver = Carrier {
            registry: side.registry.clone(),
            root: side.dir.clone(),
            session: from.key.clone(),
            streams: streams.clone(),
        };
        let root = side.dir.clone();
        FileCutArtifacts::new(
            root,
            side.registry.clone(),
            Arc::new(NoIndex),
            Arc::new(driver),
        )
    };
    let (source, receiver) = (artifacts(from), artifacts(to));
    let key = &from.key;
    let root = key.project_root.to_string_lossy();
    let named = broca_wire::agent_data::session_reference(&key.harness, &root, &key.session);
    let params = json!({"cutId": format!("{cut:032x}"), "refs": [named]});
    let mut release = params.clone();
    release["holder"] = json!("the other computer");
    for (side, artifacts, op, params) in [
        (from, &source, "prepare", &params),
        (from, &source, "export", &params),
        (to, &receiver, "import", &params),
        (to, &receiver, "activate", &params),
        (from, &source, "release", &release),
    ] {
        CutStore::new(&side.dir)
            .execute(
                "reserved:entorhinal",
                &format!("agent_data.{op}"),
                params,
                artifacts,
            )
            .await
            .unwrap_or_else(|error| panic!("{op}: {error:?}"));
    }
}

/// A side whose session is `of`'s, over the scripted replies `texts`.
async fn side_of(of: Option<&Side>, texts: &[&str]) -> Side {
    let steps = texts.iter().map(|text| text_step(text, text)).collect();
    let mut side = side(steps, false, true).await;
    if let Some(of) = of {
        side.key = of.key.clone();
    }
    side
}

/// Sends `text` and waits for its run to end. What the provider was told in the run's `Setup`,
/// and the request that the model was sent.
async fn turn(side: &Side, text: &str, first: bool) -> (Value, String) {
    SETUPS.with_borrow_mut(Vec::clear);
    let calls = side.sent().len();
    let manifest = first.then(|| compacting_manifest(false));
    let sent = side
        .send_request(text, untooled(text), Some(planned("plan-1", manifest)))
        .await;
    assert!(
        matches!(
            sent,
            SendOutcome::Active { .. } | SendOutcome::Pending { .. }
        ),
        "{sent:?}"
    );
    side.settled(text).await;
    side.assert_completed(text).await;
    let setup = SETUPS.with_borrow(|setups| setups.last().cloned());
    let sent = side.sent();
    assert_eq!(sent.len(), calls + 1);
    (
        setup.unwrap_or_default(),
        serde_json::to_string(&sent[calls].prompt).unwrap(),
    )
}

/// Hands over version `version` of the chat's view, which takes the messages with the numbers
/// `dropped` out of what the model is sent.
async fn hand_over(side: &Side, version: u64, dropped: &[u64]) -> Value {
    let mids = entry_mids(side).await;
    let edit = |ordinal: &u64| {
        let mid = mids[ordinal].clone();
        Edit::new(version, EditOp::Drop { mid, part: None })
    };
    let view = View::seal(version, dropped.iter().map(edit).collect());
    let answer = side
        .compaction(Some("ck-mc"), "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(answer, Ok(json!({"answer": "accepted"})));
    json!({"version": view.version, "checksum": view.checksum})
}

async fn applied(side: &Side) -> Value {
    side.compaction(Some("ck-mc"), "session.applied_view", json!({}))
        .await
        .unwrap()
}

/// Everything that a closed chat answers from what is kept of it between questions.
async fn answers(side: &Side) -> [Value; 3] {
    closed(side).await;
    let head = ServeHandler::head(&side.registry, &side.key).await;
    let mut head = serde_json::to_value(head.unwrap()).unwrap();
    // How long ago the chat was active goes on while it is asked.
    head.as_object_mut().unwrap().remove("now");
    let read = SessionReadRequest::new(side.key.clone(), Some(1), Some(100));
    let read = side.registry.read(read).await.unwrap();
    [
        head,
        serde_json::to_value(read).unwrap(),
        applied(side).await,
    ]
}

fn holds(prompt: &str, said: &[&str], dropped: &[&str]) {
    for text in said {
        assert!(prompt.contains(text), "{text} in {prompt}");
    }
    for text in dropped {
        assert!(!prompt.contains(text), "{text} in {prompt}");
    }
}

/// A chat goes to another computer with its applied view, gets a newer one there, and comes back
/// to a computer that ran all the while. On each arrival the provider is told the view that is in
/// force, and the first request is built under it.
#[tokio::test]
async fn a_chat_that_moves_keeps_its_applied_view_there_and_back() {
    let home = side_of(None, &["reply-one", "reply-two", "reply-five"]).await;
    let away = side_of(Some(&home), &["reply-three", "reply-four"]).await;
    turn(&home, "ask-one", true).await;
    let first = hand_over(&home, 1, &[1]).await;
    let (_, sent) = turn(&home, "ask-two", false).await;
    holds(&sent, &["reply-one", "ask-two"], &["ask-one"]);
    // Asked twice, so that whatever is kept between questions is kept.
    let at_home = answers(&home).await;
    assert_eq!(answers(&home).await, at_home);
    assert_eq!(at_home[2]["view"]["checksum"], first["checksum"]);

    move_chat(&home, &away, 1).await;
    assert_eq!(answers(&away).await, at_home);
    let (setup, sent) = turn(&away, "ask-three", false).await;
    assert_eq!(setup["applied_view"], first, "{setup}");
    holds(&sent, &["reply-one", "ask-two", "ask-three"], &["ask-one"]);
    let second = hand_over(&away, 2, &[1, 2, 3]).await;
    let (_, sent) = turn(&away, "ask-four", false).await;
    let dropped = ["ask-one", "reply-one", "ask-two"];
    holds(&sent, &["reply-two", "ask-four"], &dropped);
    let there = answers(&away).await;
    assert_eq!(there[2]["view"]["checksum"], second["checksum"]);

    // Home was never restarted, and answers nothing from before the chat went away.
    move_chat(&away, &home, 2).await;
    assert_eq!(answers(&home).await, there);
    let (setup, sent) = turn(&home, "ask-five", false).await;
    assert_eq!(setup["applied_view"], second, "{setup}");
    holds(&sent, &["reply-two", "reply-four", "ask-five"], &dropped);
    assert_eq!(applied(&home).await["view"]["checksum"], second["checksum"]);
}

/// A view that was handed over and not used yet is used by the first request after the move, as
/// it would have been without one.
#[tokio::test]
async fn a_view_that_waits_when_the_chat_moves_is_used_by_the_first_request_after() {
    let stays = side_of(None, &["reply-one", "reply-two"]).await;
    let leaves = side_of(None, &["reply-one"]).await;
    let arrives = side_of(Some(&leaves), &["reply-two"]).await;
    for side in [&stays, &leaves] {
        turn(side, "ask-one", true).await;
        hand_over(side, 1, &[1]).await;
    }
    move_chat(&leaves, &arrives, 3).await;
    let (mut told, mut used) = (Vec::new(), Vec::new());
    for side in [&stays, &arrives] {
        let (setup, sent) = turn(side, "ask-two", false).await;
        holds(&sent, &["reply-one", "ask-two"], &["ask-one"]);
        told.push(
            setup
                .get("applied_view")
                .map(|view| view["version"].clone()),
        );
        used.push(applied(side).await["view"]["version"].clone());
    }
    assert_eq!(told[0], told[1]);
    assert_eq!(used, [json!(1), json!(1)]);
}
