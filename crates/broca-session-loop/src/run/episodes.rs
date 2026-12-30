//! The list of the conversation's runs that a run's requests carry: each run's place in the
//! prompt and the render config it froze. Runs that froze the same config share one decoded
//! value, so a long chat whose settings never changed holds them once.

use std::collections::HashMap;

use super::*;
use broca_session_store::fold::conversation::Episode;

/// Every window run's place in the prompt (its first message's index, and its first user
/// message's) and the render config it ran under, as requests carry them.
pub(super) fn render_episodes<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
) -> Result<Vec<EpisodeRenderInput>, LoopError> {
    listed(writer, |_, part| {
        crate::parts::shared_value(parts, part).map_err(LoopError::Parts)
    })
}

/// The runs of `writer`'s conversation with their render configs, each distinct config read with
/// `read` once, for the first run that froze it. The runs past the window whose settings still
/// shape a request come first, in run order, then the window's own.
pub(super) fn listed<W: Writer>(
    writer: &W,
    mut read: impl FnMut(&Episode, &PartRef) -> Result<Arc<Value>, LoopError>,
) -> Result<Vec<EpisodeRenderInput>, LoopError> {
    // Positions count from the session's first message: once history is sealed at a cut, the
    // window's first message keeps its place.
    let index = |ordinal: u64| (ordinal - 1) as usize;
    let mut configs: HashMap<Digest, Arc<Value>> = HashMap::new();
    let none: Arc<Value> = Arc::default();
    signed_floor::starts(writer.conversation())
        .map(|episode| {
            let frozen_config = match &episode.render_config {
                None => Arc::clone(&none),
                Some(part) => match configs.get(&part.digest) {
                    Some(config) => Arc::clone(config),
                    None => {
                        let config = read(episode, part)?;
                        configs.insert(part.digest, Arc::clone(&config));
                        config
                    }
                },
            };
            Ok(EpisodeRenderInput {
                prompt_start: index(episode.start),
                first_user: episode.first_user.map(index),
                frozen_config,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests;
