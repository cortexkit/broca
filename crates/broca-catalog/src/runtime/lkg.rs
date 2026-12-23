//! The last-known-good catalog on disk: read at boot, written after each accepted refresh.

use std::borrow::Cow;
use std::fs;
use std::io::{Read, Write};
use std::path::Path;

use broca_owner_only::OpenOptions;
use serde::{Deserialize, Serialize};

use super::{
    AuthMethodContextLimits, CatalogRefreshError, FusiformCatalogResponse, RowExclusion,
    ServingCatalog,
};

#[derive(Serialize, Deserialize)]
pub(super) struct LkgDocument<'a> {
    #[serde(flatten)]
    pub(super) catalog: Cow<'a, FusiformCatalogResponse>,
    #[serde(
        default,
        skip_serializing_if = "super::AuthMethodContextLimits::is_empty"
    )]
    pub(super) auth_method_context_limits: Cow<'a, AuthMethodContextLimits>,
}

pub(super) fn load_lkg(path: &Path) -> Result<Option<LkgDocument<'static>>, String> {
    let mut file = match OpenOptions::new().read(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| format!("read {}: {error}", path.display()))?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|error| format!("decode {}: {error}", path.display()))
}

/// Persists `response` as the LKG, as a restart would load it: each row `excluded` says is still
/// served from the replaced catalog keeps the LKG's earlier row, so a restart serves it too, and
/// a document a restart couldn't load at all (one that `open` would refuse) is refused here and
/// the earlier LKG stays.
///
/// A response with a trust id is written only after `feature_floor` durably lists the format
/// that covers the id, so no build that would ignore the id can be placed on this copy.
///
/// `may_replace` is asked once the new document is safely on disk beside the old one. If it says
/// no, the old document stays.
pub(super) fn persist_bootable_lkg(
    path: &Path,
    response: &FusiformCatalogResponse,
    auth_method_context_limits: &AuthMethodContextLimits,
    excluded: &[RowExclusion],
    feature_floor: Option<&Path>,
    may_replace: impl FnOnce() -> bool,
) -> Result<(), CatalogRefreshError> {
    let mut persisted = Cow::Borrowed(response);
    let kept: Vec<&str> = excluded
        .iter()
        .filter(|row| row.kept_previous)
        .map(|row| row.model.as_str())
        .collect();
    if !kept.is_empty() {
        // The file can be newer than memory when a write reached the disk and then failed, so
        // check that its rows are of the same trust period.
        if let Some(previous) = load_lkg(path)
            .ok()
            .flatten()
            .filter(|previous| previous.catalog.trust_id == response.trust_id)
        {
            let persisted = persisted.to_mut();
            for identity in kept {
                if let Some(row) = previous.catalog.models.get(identity) {
                    persisted.models.insert(identity.to_owned(), row.clone());
                }
            }
        }
    }
    ServingCatalog::from_fusiform(&persisted.models, None)?;
    if persisted.trust_id.is_some() {
        let floor = feature_floor.ok_or_else(|| {
            CatalogRefreshError::FeatureFloor("no feature floor is configured".into())
        })?;
        broca_records::raise_floor(floor, &[broca_records::floor::CATALOG_TRUST_FEATURE]).map_err(
            |error| CatalogRefreshError::FeatureFloor(format!("{}: {error}", floor.display())),
        )?;
    }
    persist_lkg(
        path,
        &LkgDocument {
            catalog: persisted,
            auth_method_context_limits: Cow::Borrowed(auth_method_context_limits),
        },
        may_replace,
    )
}

pub(super) fn persist_lkg(
    path: &Path,
    response: &impl Serialize,
    may_replace: impl FnOnce() -> bool,
) -> Result<(), CatalogRefreshError> {
    let bytes = serde_json::to_vec(response)
        .map_err(|error| CatalogRefreshError::Serialize(error.to_string()))?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let create_parent = broca_owner_only::create_dir_all(parent);
    create_parent.map_err(|error| CatalogRefreshError::Persist {
        path: path.to_path_buf(),
        message: error.to_string(),
    })?;
    let temp = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("catalog-lkg"),
        std::process::id()
    ));
    let write_result: std::io::Result<bool> = (|| {
        let mut options = OpenOptions::new();
        options.create(true).truncate(true).write(true);
        let mut file = options.open(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        if !may_replace() {
            return Ok(false);
        }
        fs::rename(&temp, path)?;
        broca_records::fs_ops::sync_dir(parent)?;
        Ok(true)
    })();
    match write_result {
        Ok(true) => Ok(()),
        Ok(false) => {
            let _ = fs::remove_file(&temp);
            Err(CatalogRefreshError::Discarded)
        }
        Err(error) => {
            let _ = fs::remove_file(&temp);
            Err(CatalogRefreshError::Persist {
                path: path.to_path_buf(),
                message: error.to_string(),
            })
        }
    }
}
