//! Writing a sample: its archives and the manifest beside them.

use std::path::Path;

use broca_session_store::backend::LocalBackend;
use broca_session_store::session::Session;
use futures::executor::block_on;
use serde_json::{json, Value};

use super::manifest::{self, Outcome};
use super::source::{self, Archive};

/// Writes the sample, or only its archive `only`, into `folder`, which is made if it isn't there and
/// must hold no sample yet.
pub fn write(folder: &Path, only: Option<&str>) -> Outcome<String> {
    let manifest = folder.join(manifest::FILE);
    if manifest.exists() {
        return Err(format!("{} exists already", manifest.display()));
    }
    std::fs::create_dir_all(folder).map_err(|error| format!("{}: {error}", folder.display()))?;
    let mut archives = Vec::new();
    let asked = |archive: &Archive| only.is_none_or(|only| only == archive.store);
    for archive in source::archives()?.into_iter().filter(asked) {
        archives.push(block_on(write_archive(folder, &archive))?);
    }
    let count = archives.len();
    let text = serde_json::to_string_pretty(&json!({
        "format": manifest::FORMAT,
        "archives": archives,
    }))
    .map_err(|error| error.to_string())?;
    std::fs::write(&manifest, text + "\n")
        .map_err(|error| format!("{}: {error}", manifest.display()))?;
    Ok(format!("wrote {count} archives to {}", folder.display()))
}

/// Imports and seals `archive`, and returns its entry of the manifest.
async fn write_archive(folder: &Path, archive: &Archive) -> Outcome<Value> {
    let failed = |what: &str, error: &dyn std::fmt::Debug| {
        format!("{} archive: {what} failed: {error:?}", archive.store)
    };
    let mut session = Session::create_at_ordinal(
        LocalBackend::new(folder.join(archive.store)),
        archive.address.clone(),
        archive.triple.clone(),
        &archive.deployment_key(),
        false,
        source::FIRST,
        source::TAG_BEFORE,
    )
    .await
    .map_err(|error| failed("creating it", &error))?;

    let mut rows = Vec::new();
    let mut ids = Vec::new();
    for (at, import) in archive.imports.iter().enumerate() {
        for row in &import.rows {
            // Each import names the ids of all messages so far.
            ids.push((row.facts.mid.clone(), row.facts.ordinal));
            rows.push(expected(row)?);
        }
        let (records, media) = import.records();
        session
            .append_import(&records, media, ids.clone(), &import.receipt())
            .await
            .map_err(|error| failed("an import", &error))?;
        // Sealed after every import, so the second one continues sealed history.
        session
            .seal_import_end(source::SEALED_AT_MS + at as u64)
            .await
            .map_err(|error| failed("a seal", &error))?;
    }
    let part = session
        .sealed_part()
        .await
        .map_err(|error| failed("naming it", &error))?
        .ok_or("the archive has no sealed message to name")?;
    session
        .close()
        .await
        .map_err(|error| failed("closing it", &error))?;

    Ok(json!({
        "store": archive.store,
        "encrypted": archive.encrypted(),
        "address": archive.address.0,
        "triple": {
            "project_root": archive.triple.project_root,
            "harness": archive.triple.harness,
            "session": archive.triple.session,
        },
        "deployment_key": {
            "id": archive.key_id,
            "secret": manifest::to_hex(&archive.secret),
        },
        "part": manifest::part_to_json(&part),
        "rows": rows,
    }))
}

/// What the manifest says of `row`, from the source alone.
fn expected(row: &source::Row) -> Outcome<Value> {
    let facts = &row.facts;
    let mut expected = manifest::row(facts.ordinal, &row.message, facts, row.turn.as_ref())?;
    let media: Vec<Value> = row
        .media
        .iter()
        .map(|medium| {
            json!({
                "block": medium.block,
                "part": medium.part,
                "bytes": manifest::to_hex(&medium.bytes),
            })
        })
        .collect();
    expected["media"] = media.into();
    Ok(expected)
}
