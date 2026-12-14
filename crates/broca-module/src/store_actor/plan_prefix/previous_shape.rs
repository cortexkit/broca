use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Instant;

use broca_core::request_shape::RequestShape;
use broca_session_store::{backend::SessionBackend, record::Attempt};
use serde_json::Value;
use tokio::sync::watch;

use super::{HistoryPreview, LastSend};
use crate::store_actor::{
    restart_shapes::{snapshot, Cut as SavedCut, Identity},
    send_preview::HistoryPhases,
};

#[derive(Clone, Debug)]
pub(in crate::store_actor) enum PreviousError {
    Replay(String),
    Render(String),
    Shape(String),
    DigestMismatch { exact_cut: bool },
}

impl PreviousError {
    pub(in crate::store_actor) fn reason(&self) -> &'static str {
        match self {
            Self::Replay(_) => "recorded_request_unavailable",
            Self::Render(_) => "historical_body_unavailable",
            Self::Shape(_) => "historical_shape_unavailable",
            Self::DigestMismatch { .. } => "recorded_body_digest_mismatch",
        }
    }
}

impl From<PreviousError> for String {
    fn from(error: PreviousError) -> Self {
        match error {
            PreviousError::Replay(detail)
            | PreviousError::Render(detail)
            | PreviousError::Shape(detail) => detail,
            PreviousError::DigestMismatch { .. } => {
                "the rebuilt request does not match the recorded body digest".into()
            }
        }
    }
}

pub(in crate::store_actor) fn report_failure(
    incarnation: [u8; 16],
    key: &broca_protocol::BindIdentity,
    reason: &'static str,
) {
    static REPORTED: LazyLock<Mutex<HashSet<[u8; 16]>>> = LazyLock::new(Mutex::default);
    if REPORTED.lock().unwrap().insert(incarnation) {
        tracing::info!(session = %key.session, reason, "the previous request could not be compared");
    }
}

#[derive(Clone)]
pub(in crate::store_actor) struct PreviousShape {
    pub shape: Arc<RequestShape>,
    pub config: Arc<Value>,
}

// Only exact recorded cuts share work. Identical body digests alone do not prove that two
// replays select the same attempt or use the same frozen settings.
#[derive(Clone, Copy, Hash, Eq, PartialEq)]
struct Cut {
    incarnation: [u8; 16],
    attempt_seq: u64,
    digest: [u8; 32],
}

type BuildResult = Result<PreviousShape, PreviousError>;
type BuildReceiver = watch::Receiver<Option<BuildResult>>;
static BUILDS: LazyLock<Mutex<HashMap<Cut, BuildReceiver>>> = LazyLock::new(Mutex::default);

struct Builder {
    cut: Cut,
    result: watch::Sender<Option<BuildResult>>,
}

impl Drop for Builder {
    fn drop(&mut self) {
        BUILDS.lock().unwrap().remove(&self.cut);
    }
}

enum Flight {
    Build(Builder),
    Join(BuildReceiver),
}

impl Cut {
    fn flight(self) -> Flight {
        use std::collections::hash_map::Entry;
        match BUILDS.lock().unwrap().entry(self) {
            Entry::Occupied(entry) => Flight::Join(entry.get().clone()),
            Entry::Vacant(entry) => {
                let (result, waiting) = watch::channel(None);
                entry.insert(waiting);
                Flight::Build(Builder { cut: self, result })
            }
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> HistoryPreview<'_, B> {
    /// Share a cold baseline with startup warming or a foreground preview of this same attempt.
    /// Failures go to current waiters, not the shape cache, so unrelated sends can retry them.
    pub(in crate::store_actor) async fn cold_previous(
        &self,
        attempt: &Attempt,
        replay_seq: Option<u64>,
        digest: &str,
        phases: &mut HistoryPhases,
    ) -> BuildResult {
        match reserve_previous(self.session.head().incarnation.0, attempt, replay_seq).await {
            PreviousFlight::Joined(result) => {
                phases.previous_warm += 1;
                result
            }
            PreviousFlight::Build(pending) => pending.publish(
                self.load_previous(attempt, replay_seq, digest, phases)
                    .await,
            ),
        }
    }

    async fn load_previous(
        &self,
        attempt: &Attempt,
        replay_seq: Option<u64>,
        digest: &str,
        phases: &mut HistoryPhases,
    ) -> BuildResult {
        // A builder may have finished (or live rendering may have supplied the shape) between a
        // caller's cache miss and reserving the cut. Check again before doing the replay.
        let held = self.request_shapes.get_with_history(digest, replay_seq);
        let saved = self.restart_shapes.zip(replay_seq).map(|(cache, seq)| {
            (
                cache,
                Identity::of(self.session),
                snapshot(self.session.attempt_position()),
                SavedCut::of(attempt, seq),
            )
        });
        if let Some(held) = &held {
            if let Some(config) = &held.history {
                let config = serde_json::from_str(config.render_config.get())
                    .map_err(|error| PreviousError::Replay(error.to_string()))?;
                phases.previous_warm += 1;
                return Ok(PreviousShape {
                    shape: held.shape.clone(),
                    config: Arc::new(config),
                });
            }
        }
        if let Some((cache, id, pos, cut)) = &saved {
            if let Some(previous) =
                cache.take(self.session.address(), id, *pos, cut, self.request_shapes)
            {
                phases.previous_warm += 1;
                return Ok(previous);
            }
        }
        if held.is_some() {
            phases.previous_warm += 1;
        } else {
            phases.previous_cold += 1;
        }
        let started = Instant::now();
        let replay = self
            .replay_shape_request_measured(attempt, digest, phases)
            .await;
        phases.replay += started.elapsed();
        let replay = replay.map_err(PreviousError::Replay)?;
        let shape = if let Some(held) = held {
            self.remember_replay_history(&replay);
            held.shape
        } else {
            let started = Instant::now();
            let shape = self.rebuild_shape(&replay, replay_seq, phases).await;
            phases.render += started.elapsed();
            shape?
        };
        if let Some((cache, id, pos, cut)) =
            saved.filter(|_| replay_seq == Some(replay.attempt_seq))
        {
            cache.remember(self.session.address(), &id, pos, &cut);
        }
        Ok(PreviousShape {
            shape,
            config: Arc::new(replay.request.config.frozen_render_config),
        })
    }
}

pub(in crate::store_actor) enum PreviousFlight {
    Joined(BuildResult),
    Build(PendingBuild),
}

pub(in crate::store_actor) struct PendingBuild(Option<Builder>);

impl PendingBuild {
    pub(in crate::store_actor) fn publish(self, result: BuildResult) -> BuildResult {
        if let Some(builder) = self.0 {
            builder.result.send_replace(Some(result.clone()));
        }
        result
    }
}

/// Share a build regardless of how its caller owns the session. A cancelled builder wakes all
/// waiters so one can retry. A completed failure is returned to waiters, not cached.
pub(in crate::store_actor) async fn reserve_previous(
    incarnation: [u8; 16],
    attempt: &Attempt,
    replay_seq: Option<u64>,
) -> PreviousFlight {
    let Some(attempt_seq) = replay_seq else {
        return PreviousFlight::Build(PendingBuild(None));
    };
    let cut = Cut {
        incarnation,
        attempt_seq,
        digest: attempt.request_body_sha256.0,
    };
    loop {
        match cut.flight() {
            Flight::Join(mut waiting) => {
                if let Ok(result) = waiting.wait_for(Option::is_some).await {
                    return PreviousFlight::Joined(
                        result.as_ref().expect("completed shape build").clone(),
                    );
                }
            }
            Flight::Build(builder) => {
                return PreviousFlight::Build(PendingBuild(Some(builder)));
            }
        }
    }
}

impl LastSend {
    pub(in crate::store_actor) fn digest(&self) -> String {
        self.attempt
            .request_body_sha256
            .0
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}
