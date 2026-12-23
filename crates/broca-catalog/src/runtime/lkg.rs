//! The last-known-good catalog on disk: read at boot, written after each accepted refresh.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufWriter, Read};
use std::path::Path;

use broca_owner_only::OpenOptions;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    existence, AuthMethodContextLimits, CatalogRefreshError, PackedCatalogResponse, PackedFacts,
    RowExclusion,
};

/// The saved copy as it is written: the response's own fields, then the overlay.
#[derive(Serialize)]
struct LkgDocument<'a> {
    #[serde(flatten)]
    catalog: &'a PackedCatalogResponse,
    #[serde(skip_serializing_if = "AuthMethodContextLimits::is_empty")]
    auth_method_context_limits: &'a AuthMethodContextLimits,
}

/// The saved copy as it is read. Its catalog fields are listed here, not flattened from
/// [`PackedCatalogResponse`], because serde reads a flattened struct by first building a tree of
/// the whole document.
#[derive(Deserialize)]
struct SavedDocument {
    source: String,
    #[serde(default)]
    trust_id: Option<String>,
    resolved_at_ms: i64,
    catalog_version: i64,
    models: BTreeMap<String, PackedFacts>,
    #[serde(default)]
    withheld: Vec<Value>,
    #[serde(default)]
    uncertain: Vec<Value>,
    #[serde(default)]
    wire_corrections: Vec<Value>,
    #[serde(default)]
    auth_method_context_limits: AuthMethodContextLimits,
}

pub(super) struct SavedCatalog {
    pub(super) catalog: PackedCatalogResponse,
    pub(super) auth_method_context_limits: AuthMethodContextLimits,
}

pub(super) fn load_lkg(path: &Path) -> Result<Option<SavedCatalog>, String> {
    let mut file = match OpenOptions::new().read(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| format!("read {}: {error}", path.display()))?;
    let document: SavedDocument = serde_json::from_slice(&bytes)
        .map_err(|error| format!("decode {}: {error}", path.display()))?;
    Ok(Some(SavedCatalog {
        catalog: PackedCatalogResponse {
            source: document.source,
            trust_id: document.trust_id,
            resolved_at_ms: document.resolved_at_ms,
            catalog_version: document.catalog_version,
            models: document.models,
            withheld: document.withheld,
            uncertain: document.uncertain,
            wire_corrections: document.wire_corrections,
        },
        auth_method_context_limits: document.auth_method_context_limits,
    }))
}

/// Persists `response` as the LKG, as a restart would load it: each row `excluded` says is still
/// served from the replaced catalog keeps the LKG's earlier row, so a restart serves it too, and
/// a document a restart couldn't load at all (one that `open` would refuse) is refused here and
/// the earlier LKG stays.
///
/// The caller has assembled a serving catalog from `response`, or holds one assembled from the
/// same rows, so a restart can load those. Only the rows taken from the earlier LKG are checked
/// here. Each replaces a present row of the same identity, so it adds no provider, and an
/// `existence` state this build does not know is all that could refuse the document.
///
/// A response with a trust id is written only after `feature_floor` durably lists the format
/// that covers the id, so no build that would ignore the id can be placed on this copy.
///
/// `may_replace` is asked once the new document is safely on disk beside the old one. If it says
/// no, the old document stays.
pub(super) fn persist_bootable_lkg(
    path: &Path,
    mut response: PackedCatalogResponse,
    auth_method_context_limits: &AuthMethodContextLimits,
    excluded: &[RowExclusion],
    feature_floor: Option<&Path>,
    may_replace: impl FnOnce() -> bool,
) -> Result<(), CatalogRefreshError> {
    let kept: Vec<&str> = excluded
        .iter()
        .filter(|row| row.kept_previous)
        .map(|row| row.model.as_str())
        .collect();
    if !kept.is_empty() {
        // The file can be newer than memory when a write reached the disk and then failed, so
        // check that its rows are of the same trust period.
        if let Some(mut previous) = load_lkg(path)
            .ok()
            .flatten()
            .filter(|previous| previous.catalog.trust_id == response.trust_id)
        {
            for identity in kept {
                if let Some(row) = previous.catalog.models.remove(identity) {
                    existence(identity, &row.read())?;
                    response.models.insert(identity.to_owned(), row);
                }
            }
        }
    }
    if response.trust_id.is_some() {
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
            catalog: &response,
            auth_method_context_limits,
        },
        may_replace,
    )
}

pub(super) fn persist_lkg(
    path: &Path,
    response: &impl Serialize,
    may_replace: impl FnOnce() -> bool,
) -> Result<(), CatalogRefreshError> {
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
        // Written as it is serialized, so the whole text is never held beside the rows.
        let mut file = BufWriter::with_capacity(64 * 1024, options.open(&temp)?);
        serde_json::to_writer(&mut file, response)?;
        let file = file
            .into_inner()
            .map_err(std::io::IntoInnerError::into_error)?;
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
