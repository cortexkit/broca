//! A step that waits for a network has no request out, so a restart needn't wait for it: the run
//! takes the step back and pauses, and sends it again after the restart.

use super::*;

/// Resolves once broca is to restart and the run's step waits for a network, having taken that
/// step back. Never resolves for a step with a request out, which finishes first as always.
pub(super) async fn taken_back<P, T>(seams: &Seams<'_, P, T>) {
    let Some(seal) = &seams.shutdown_seal else {
        return std::future::pending().await;
    };
    let draining = async {
        match &seams.accepting_drain {
            Some(drain) => drain.cancelled().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        () = seams.stop.cancelled() => {}
        () = draining => {}
    }
    seal.take_back_unsent().await
}

#[cfg(test)]
mod tests;
