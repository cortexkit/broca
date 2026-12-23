//! Checking a sample: opening each archive as the program that didn't write it would, through
//! the reference in the manifest, and comparing every message.

use std::path::Path;

use broca_session_store::backend::LocalBackend;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::{PageDirection, SealedPart, StoredEntry};
use futures::executor::block_on;
use serde_json::Value;

use super::manifest::{self, list, number, text, Outcome};

/// How many messages one read asks for: fewer than an archive holds, so that a page has to
/// continue where the last one ended.
const PAGE: usize = 3;

/// Compares every archive in `folder` with the manifest there. An error is the first difference,
/// or why an archive can't be read. Writes nothing.
pub fn check(folder: &Path) -> Outcome<String> {
    let path = folder.join(manifest::FILE);
    let said =
        std::fs::read_to_string(&path).map_err(|error| format!("{}: {error}", path.display()))?;
    let said: Value =
        serde_json::from_str(&said).map_err(|error| format!("{}: {error}", path.display()))?;
    let format = text(&said, "format")?;
    if format != manifest::FORMAT {
        return Err(format!(
            "the manifest's format is {format}, not {}",
            manifest::FORMAT
        ));
    }
    let archives = list(&said, "archives")?;
    if archives.is_empty() {
        return Err("the manifest names no archive".into());
    }
    let mut rows = 0;
    for archive in archives {
        let store = text(archive, "store")?;
        rows += block_on(check_archive(&folder.join(&store), archive))
            .map_err(|difference| format!("{store}: {difference}"))?;
    }
    Ok(format!(
        "{} archives with {rows} messages are as the manifest says",
        archives.len()
    ))
}

/// Compares one archive and returns how many messages it holds.
async fn check_archive(root: &Path, archive: &Value) -> Outcome<usize> {
    if !root.is_dir() {
        return Err("the archive's folder isn't there".into());
    }
    let key = &archive["deployment_key"];
    let secret: [u8; 32] = manifest::from_hex(&text(key, "secret")?)?
        .try_into()
        .map_err(|_| "the deployment key isn't 32 bytes long")?;
    let id =
        u16::try_from(number(key, "id")?).map_err(|_| "the deployment key's id is too high")?;
    let deployment = DeploymentKey::new(id, &secret);
    let reference = manifest::part_from_json(&archive["part"])?;
    let rows = list(archive, "rows")?;
    let named = |row: Option<&Value>| {
        let row = row?;
        Some((row["ordinal"].as_u64()?, row["mid"].as_str()?.to_owned()))
    };
    let through = (reference.through.ordinal, reference.through.mid.clone());
    if named(rows.last()) != Some(through)
        || named(rows.first()).map(|first| first.0) != Some(reference.first)
    {
        return Err("the manifest's reference and its rows don't start and end alike".into());
    }

    let part = SealedPart::open(LocalBackend::new(root), &deployment, &reference)
        .await
        .map_err(|error| format!("the part doesn't open: {error}"))?;
    let failed = |ordinal: u64, error| format!("message {ordinal} can't be read: {error}");
    let mut next = reference.first;
    let mut expected = rows.iter();
    loop {
        let page = part
            .entries(next, PageDirection::Forward, PAGE)
            .await
            .map_err(|error| failed(next, error))?;
        let Some(last) = page.last() else { break };
        next = last.ordinal + 1;
        for entry in &page {
            let row = expected
                .next()
                .ok_or_else(|| format!("message {} isn't in the manifest", entry.ordinal))?;
            compare(row, entry)?;
            let mid = text(row, "mid")?;
            let found = part
                .entry_by_mid(&mid)
                .await
                .map_err(|error| failed(entry.ordinal, error))?;
            if found.map(|found| found.ordinal) != Some(entry.ordinal) {
                return Err(format!("message {} isn't found by its id", entry.ordinal));
            }
            for medium in list(row, "media")? {
                let at = |name: &str| medium[name].as_u64().map(|at| at as usize);
                let block = number(medium, "block")? as usize;
                let stored = part
                    .media(entry.ordinal, block, at("part"))
                    .await
                    .map_err(|error| failed(entry.ordinal, error))?;
                let bytes = manifest::from_hex(&text(medium, "bytes")?)?;
                if stored.and_then(|stored| stored.bytes) != Some(bytes) {
                    let (ordinal, said) = (entry.ordinal, &medium["part"]);
                    return Err(format!(
                        "message {ordinal}: the medium at block {block}, part {said}, differs"
                    ));
                }
            }
        }
    }
    match expected.next() {
        Some(row) => Err(format!("message {} isn't in the archive", row["ordinal"])),
        None => Ok(rows.len()),
    }
}

fn compare(row: &Value, entry: &StoredEntry) -> Outcome {
    let ordinal = entry.ordinal;
    let facts = entry
        .state
        .facts
        .as_ref()
        .ok_or_else(|| format!("message {ordinal} has no facts"))?;
    let stored = manifest::row(ordinal, &entry.message, facts, entry.state.turn.as_deref())?;
    // The number and the id first: when a message is missing, everything else differs too.
    for name in [
        "ordinal",
        "mid",
        "role",
        "origin",
        "blocks",
        "entry_facts",
        "turn_facts",
    ] {
        let facts = name.ends_with("_facts");
        if let Some(difference) = first_difference(&row[name], &stored[name], facts, name) {
            return Err(format!("message {ordinal}: {difference}"));
        }
    }
    Ok(())
}

/// Where the manifest's `expected` and the archive's `stored` first differ. With `sparse`, a null
/// member of an object is the same as an absent one.
fn first_difference(expected: &Value, stored: &Value, sparse: bool, at: &str) -> Option<String> {
    match (expected, stored) {
        (Value::Object(left), Value::Object(right)) => {
            let mut names: Vec<&String> = left.keys().chain(right.keys()).collect();
            names.sort_unstable();
            names.dedup();
            names.into_iter().find_map(|name| {
                let at = format!("{at}.{name}");
                match (left.get(name), right.get(name)) {
                    (Some(left), Some(right)) => first_difference(left, right, sparse, &at),
                    (Some(Value::Null), None) | (None, Some(Value::Null)) if sparse => None,
                    (left, right) => Some(differs(&at, left, right)),
                }
            })
        }
        (Value::Array(left), Value::Array(right)) => {
            let shared = left.iter().zip(right).enumerate();
            shared
                .into_iter()
                .find_map(|(n, (left, right))| {
                    first_difference(left, right, sparse, &format!("{at}[{n}]"))
                })
                .or_else(|| {
                    let n = left.len().min(right.len());
                    (left.len() != right.len())
                        .then(|| differs(&format!("{at}[{n}]"), left.get(n), right.get(n)))
                })
        }
        (left, right) => (left != right).then(|| differs(at, Some(left), Some(right))),
    }
}

fn differs(at: &str, expected: Option<&Value>, stored: Option<&Value>) -> String {
    let said = |value: Option<&Value>| value.map_or("nothing".into(), Value::to_string);
    format!(
        "{at} is {} in the archive and {} in the manifest",
        said(stored),
        said(expected)
    )
}
