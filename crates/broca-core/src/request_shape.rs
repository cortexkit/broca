//! In-memory facts about the canonical provider request, without retaining its body.

use std::sync::{Arc, Mutex};

pub type Digest = [u8; 32];

#[derive(Debug, PartialEq, Eq)]
pub struct RequestShape {
    pub leading: Digest,
    pub messages: Box<[Digest]>,
    pub first_history: usize,
    pub markers: Box<[usize]>,
    pub endings: Box<[usize]>,
    pub marker_route: bool,
}

/// A candidate's shape and the actual fallback route used to draw it, if any.
pub struct DraftedShape {
    pub shape: Arc<RequestShape>,
    pub routed_model: Option<broca_protocol::ModelHandle>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Difference {
    pub at: usize,
    pub at_or_before_history: bool,
    pub endings_after: usize,
    pub history_marker_before: bool,
}

impl RequestShape {
    pub fn difference(&self, candidate: &Self) -> Option<Difference> {
        let at = if self.leading != candidate.leading {
            return Some(Difference {
                at: 0,
                at_or_before_history: true,
                endings_after: candidate.endings.len(),
                history_marker_before: false,
            });
        } else if let Some(at) = self
            .messages
            .iter()
            .zip(candidate.messages.iter())
            .position(|(old, new)| old != new)
        {
            at
        } else if self.messages.len() != candidate.messages.len() {
            self.messages.len().min(candidate.messages.len())
        } else {
            return None;
        };
        Some(Difference {
            at,
            at_or_before_history: at <= self.first_history.min(candidate.first_history),
            endings_after: candidate.endings.len()
                - candidate.endings.partition_point(|ending| *ending <= at),
            history_marker_before: self.markers.first().is_some_and(|marker| *marker < at),
        })
    }

    /// At run start, user messages and groups of tool results in the new input count toward the
    /// lookback limit even though they have not been appended to the session's transcript yet.
    pub fn rides(&self, candidate: &Self, input_endings: usize) -> bool {
        self.marker_route == candidate.marker_route
            && self.difference(candidate).is_some_and(|change| {
                change.at_or_before_history
                    || if self.marker_route {
                        !change.history_marker_before
                    } else {
                        change.endings_after.saturating_add(input_endings) >= 20
                    }
            })
    }

    /// Bytes owned by this shape, excluding the allocator's and shared pointer's bookkeeping.
    pub fn owned_bytes(&self) -> usize {
        size_of::<Self>()
            + size_of_val(self.messages.as_ref())
            + size_of_val(self.markers.as_ref())
            + size_of_val(self.endings.as_ref())
    }
}

/// A session only keeps the last render. A caller must name the durable attempt's body digest,
/// since an error can prevent a new render from reaching the provider or being recorded.
#[derive(Clone, Default)]
pub struct RequestShapes(Arc<Mutex<Option<CachedShape>>>);

struct CachedShape {
    digest: String,
    shape: Arc<RequestShape>,
}

impl RequestShapes {
    pub fn clear(&self) {
        *self.0.lock().unwrap() = None;
    }

    pub fn remember(&self, digest: String, shape: Arc<RequestShape>) {
        *self.0.lock().unwrap() = Some(CachedShape { digest, shape });
    }

    pub fn get(&self, digest: &str) -> Option<Arc<RequestShape>> {
        let entry = self.0.lock().unwrap();
        let cached = entry.as_ref()?;
        (cached.digest == digest).then(|| Arc::clone(&cached.shape))
    }
}
