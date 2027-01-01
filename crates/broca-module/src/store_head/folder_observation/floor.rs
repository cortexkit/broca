use std::path::{Path, PathBuf};

use broca_records::floor::{raise_floor, FEATURE_FLOOR_FILENAME, MODEL_CHANGE_FEATURE};

use super::WriteError;

#[derive(Clone)]
pub(super) struct WriteFloor(PathBuf);

impl WriteFloor {
    pub(super) fn new(index_path: &Path) -> Self {
        Self(index_path.with_file_name(FEATURE_FLOOR_FILENAME))
    }

    pub(super) fn ensure(&self) -> Result<(), WriteError> {
        // The session format introduced for model changes is also the first whose readers
        // retire these observations on move, deletion, restore and on older index copies.
        raise_floor(&self.0, &[MODEL_CHANGE_FEATURE]).map_err(|_| WriteError::Storage)
    }
}
