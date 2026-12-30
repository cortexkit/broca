use super::*;
use std::future::Future;

pub(super) enum FloorEvidence {
    Damage,
    Transient(String),
}
impl FloorEvidence {
    pub(super) fn part(error: PartReadError) -> Self {
        match error {
            PartReadError::Damaged(_) => Self::Damage,
            PartReadError::Transient(detail) => Self::Transient(detail),
        }
    }
    pub(super) fn session(error: SessionError) -> Self {
        Self::part(PartReadError::session(&error))
    }
}

pub(super) async fn retry<T, F: Future<Output = Result<T, FloorEvidence>>>(
    mut read: impl FnMut() -> F,
) -> Result<Option<T>, LoopError> {
    let result = match read().await {
        Err(FloorEvidence::Transient(_)) => read().await,
        result => result,
    };
    match result {
        Ok(value) => Ok(Some(value)),
        Err(FloorEvidence::Damage) => Ok(None),
        Err(FloorEvidence::Transient(detail)) => Err(LoopError::FloorRead(detail)),
    }
}
