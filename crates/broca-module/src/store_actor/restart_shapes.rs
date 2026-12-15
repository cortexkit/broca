//! Saved baselines are only useful for the exact cut that preview would replay.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

use broca_core::{
    provider::CacheEvidencePosition,
    request_shape::{RequestShape, RequestShapeCache, RequestShapes},
};
use broca_provider::transport::cache_evidence_files::{self as files, Header, Kind};
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr, SessionBackend},
    codec::hex,
    head::Head,
    record::{Attempt, Record},
    session::{Appended, AttemptPosition, Session},
};
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use tokio::time::Instant;

use super::plan_prefix::previous_shape::PreviousShape;

pub(crate) struct RestartShapes {
    root: PathBuf,
    cache: RequestShapeCache,
    heads: Mutex<Heads>,
    saving: AtomicBool,
}

#[derive(Default)]
struct Heads {
    tracked: HashMap<SessionAddr, Tracked>,
    prune_at: usize,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Identity {
    lineage: String,
    pub(super) incarnation: [u8; 16],
}

impl Identity {
    pub(super) fn of<B: SessionBackend>(session: &Session<B>) -> Self {
        Self::from_head(session.head())
    }

    pub(super) fn from_head(head: &Head) -> Self {
        Self {
            lineage: hex(&head.session_id.0),
            incarnation: head.incarnation.0,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Cut {
    run: String,
    step: u64,
    seq: u64,
    sha256: [u8; 32],
}

impl Cut {
    pub(super) fn of(attempt: &Attempt, seq: u64) -> Self {
        Self {
            run: attempt.run_id.clone(),
            step: attempt.step_id,
            seq,
            sha256: attempt.request_body_sha256.0,
        }
    }
}

#[derive(Clone)]
struct Tracked {
    id: Identity,
    position: CacheEvidencePosition,
    cut: Cut,
}

#[derive(Serialize, Deserialize)]
struct ShapeFile<S, C> {
    run: String,
    step: u64,
    shape: S,
    config: C,
}

pub(super) fn snapshot(pos: AttemptPosition) -> CacheEvidencePosition {
    CacheEvidencePosition {
        tail_start: pos.tail_start,
        next_seq: pos.next_seq,
        history_version: pos.history_version,
        last_cut: pos.last_cut,
        synced: pos.synced,
    }
}

impl RestartShapes {
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            root: root.into(),
            cache: RequestShapeCache::default(),
            heads: Mutex::default(),
            saving: AtomicBool::new(false),
        }
    }

    pub(crate) fn for_session(&self, incarnation: [u8; 16]) -> RequestShapes {
        self.cache.for_session(incarnation)
    }

    fn insert(&self, heads: &mut Heads, addr: &SessionAddr, tracked: Tracked) {
        let cached = |entry: &Tracked| {
            self.for_session(entry.id.incarnation)
                .get(&hex(&entry.cut.sha256))
                .is_some()
        };
        if cached(&tracked) {
            heads.tracked.insert(addr.clone(), tracked);
        }
        if heads.tracked.len() >= heads.prune_at {
            // Metadata for an evicted shape is of no use. Prune in batches so an append doesn't
            // scan the cache merely to advance one head's position.
            heads.tracked.retain(|_, entry| cached(entry));
            heads.prune_at = 64.max(heads.tracked.len().saturating_mul(2));
        }
    }

    pub(super) fn observe(
        &self,
        addr: &SessionAddr,
        id: &Identity,
        at: CacheEvidencePosition,
        appended: Appended<'_>,
    ) {
        let mut heads = self.heads.lock().unwrap();
        if matches!(appended, Appended::Replaced)
            || heads.tracked.get(addr).is_some_and(|prior| {
                prior.id != *id
                    || prior.position.history_version != at.history_version
                    || matches!(appended, Appended::Synced)
                        && at
                            .last_cut
                            .is_some_and(|(seq, _)| seq >= prior.position.next_seq)
            })
        {
            heads.tracked.remove(addr);
        }
        let (first, records) = match appended {
            Appended::Records { first, records, .. } => (first, records),
            _ => (0, &[][..]),
        };
        let mut attempts = records
            .iter()
            .enumerate()
            .filter_map(|(offset, record)| match record {
                Record::Attempt(attempt) if attempt.is_cut() => {
                    Some((first + offset as u64, attempt))
                }
                _ => None,
            })
            .peekable();
        if attempts.peek().is_none() {
            if let Some(tracked) = heads.tracked.get_mut(addr) {
                tracked.position = at;
            }
            return;
        }

        let mut cut = heads.tracked.remove(addr).map(|prior| prior.cut);
        for (seq, attempt) in attempts {
            if attempt.sent_at_ms.is_some() {
                cut = Some(Cut::of(attempt, seq));
            } else if cut
                .as_ref()
                .is_some_and(|cut| cut.run == attempt.run_id && cut.step == attempt.step_id)
            {
                // Replay of this step selects the later (unsent) attempt instead.
                cut = None;
            }
        }
        if let Some(cut) = cut {
            self.insert(
                &mut heads,
                addr,
                Tracked {
                    id: id.clone(),
                    position: at,
                    cut,
                },
            );
        }
    }

    pub(super) fn remember(
        &self,
        addr: &SessionAddr,
        id: &Identity,
        at: CacheEvidencePosition,
        cut: &Cut,
    ) {
        let mut heads = self.heads.lock().unwrap();
        if heads.tracked.get(addr).is_some_and(|prior| {
            prior.id != *id
                || (prior.position.history_version, prior.position.next_seq)
                    > (at.history_version, at.next_seq)
        }) {
            return;
        }
        self.insert(
            &mut heads,
            addr,
            Tracked {
                id: id.clone(),
                position: at,
                cut: cut.clone(),
            },
        );
    }

    pub(super) fn take(
        &self,
        addr: &SessionAddr,
        id: &Identity,
        position: CacheEvidencePosition,
        cut: &Cut,
        shapes: &RequestShapes,
    ) -> Option<PreviousShape> {
        let path = Kind::Shapes.path(&self.root, &addr.0);
        let (header, saved): (_, ShapeFile<RequestShape, Box<RawValue>>) = files::take_file(&path)?;
        if !header.matches_stop(&id.lineage, &hex(&id.incarnation), position)
            || header.seq != cut.seq
            || header.request_body_sha256 != cut.sha256
            || saved.run != cut.run
            || saved.step != cut.step
        {
            return None;
        }
        let digest = hex(&cut.sha256);
        let config: Value = serde_json::from_str(saved.config.get()).ok()?;
        let shape = Arc::new(saved.shape);
        shapes.remember(digest.clone(), Arc::clone(&shape));
        shapes.remember_history(&digest, cut.seq, &config);
        self.remember(addr, id, position, cut);
        Some(PreviousShape {
            shape,
            config: Arc::new(config),
        })
    }

    pub(crate) async fn save(self: Arc<Self>, deadline: Instant) {
        if Instant::now() >= deadline || self.saving.swap(true, Ordering::Relaxed) {
            return;
        }
        let work = tokio::task::spawn_blocking(move || self.save_all(deadline));
        let _ = tokio::time::timeout_at(deadline, work).await;
    }

    fn save_all(&self, deadline: Instant) {
        let heads = self.heads.lock().unwrap().tracked.clone();
        for (addr, tracked) in heads {
            if Instant::now() >= deadline {
                break;
            }
            let Tracked { id, position, cut } = tracked;
            // Read-only previews can establish the exact cut but cannot attest to a writer's
            // sync state. The file is disposable; a missing cut or a shorter tail rejects it.
            if cut.seq >= position.next_seq {
                continue;
            }
            let shapes = self.for_session(id.incarnation);
            let Some(held) = shapes.get_with_history(&hex(&cut.sha256), Some(cut.seq)) else {
                continue;
            };
            let Some(history) = held.history else {
                continue;
            };
            let path = Kind::Shapes.path(&self.root, &addr.0);
            let header = Header {
                locator: format!("{}:{}", id.lineage, cut.seq),
                lineage: id.lineage.clone(),
                incarnation: hex(&id.incarnation),
                history_version: position.history_version,
                stop_next_seq: position.next_seq,
                seq: cut.seq,
                request_body_sha256: cut.sha256,
            };
            let payload = ShapeFile {
                run: cut.run.clone(),
                step: cut.step,
                shape: held.shape.as_ref(),
                config: history.render_config.as_ref(),
            };
            if let Err(error) = files::save(&path, &header, &payload, deadline, |temporary| {
                let heads = self.heads.lock().unwrap();
                if heads.tracked.get(&addr).is_some_and(|active| {
                    active.id == id && active.cut == cut && active.position == position
                }) && self.session_exists(&addr)
                    && Instant::now() < deadline
                {
                    std::fs::rename(temporary, &path)?;
                    if !self.session_exists(&addr) {
                        Kind::Shapes.remove(&self.root, &addr.0);
                    }
                }
                Ok(())
            }) {
                tracing::debug!(target: "lifecycle", %error, "could not save request shape");
            }
        }
    }

    fn session_exists(&self, addr: &SessionAddr) -> bool {
        StorageClass::ALL.into_iter().any(|class| {
            LocalBackend::new(class.store_root(&self.root))
                .head_stamp(addr)
                .is_ok_and(|head| head.is_some())
        })
    }
}
