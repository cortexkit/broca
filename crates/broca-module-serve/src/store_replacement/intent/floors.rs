use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::num::NonZeroU64;
use std::path::Path;

use broca_records::floor::{
    raise_floor, read_floor, FEATURE_FLOOR_FILENAME, FORMAT_FEATURES, FORMAT_FLOOR_FILENAME,
    RESTORE_SENDS_FEATURE, SESSIONS_FORMAT_NAME,
};
use serde::Deserialize;

use super::super::evidence::{Evidence, RecordedFloors};
use super::super::paths::{metadata, UNSAFE_PATH};
use super::{CheckError, CheckResult, DAMAGED, STOPPED};

/// A resume (even after the last rename) raises the recorded names and verifies
/// the actual files. After acknowledgment there is no floor check, only cleanup.
pub fn restore_floors(evidence: &Evidence<'_>, recorded: &RecordedFloors) -> CheckResult<()> {
    evidence.check_private_folder()?;
    raise_and_read(evidence.root(), &BTreeSet::new(), Some(recorded)).map(drop)
}

/// Immediately before a rename, check both on-disk floors without raising them.
pub fn verify_floors(evidence: &Evidence<'_>, recorded: &RecordedFloors) -> CheckResult<()> {
    evidence.check_private_folder()?;
    let current = read(evidence.root())?;
    check(&current, &recorded.features, Some(recorded))
}

pub(super) fn raise_and_read(
    root: &Path,
    required: &BTreeSet<String>,
    recorded: Option<&RecordedFloors>,
) -> CheckResult<RecordedFloors> {
    let mut names = required.clone();
    if let Some(recorded) = recorded {
        names.extend(recorded.features.iter().cloned());
    }
    // Validate both files even when the raise will do nothing, and don't publish
    // a lower replacement for a missing number this build cannot reproduce.
    let before = read(root)?;
    check_repairable_formats(&before, sessions_number(&names), recorded)?;
    if !names.is_empty() {
        regular_or_missing(&root.join("feature-floor.lock"))?;
        let names = names.iter().map(String::as_str).collect::<Vec<_>>();
        raise_floor(&root.join(FEATURE_FLOOR_FILENAME), &names).map_err(floor_error)?;
    }
    let after = read(root)?;
    check(&after, &names, recorded)?;
    Ok(after)
}

pub(in crate::store_replacement) fn raise_for_return(
    root: &Path,
    forward: &RecordedFloors,
    settled: Option<(&Path, &BTreeSet<String>)>,
) -> CheckResult<RecordedFloors> {
    let mut recorded = forward.clone();
    let mut required = BTreeSet::from([RESTORE_SENDS_FEATURE.to_owned()]);
    if let Some((workspace, settled_features)) = settled {
        let floors = read(workspace)?;
        recorded.features.extend(floors.features);
        for (name, number) in floors.formats {
            let minimum = recorded.formats.entry(name).or_insert(number);
            *minimum = (*minimum).max(number);
        }
        required.extend(settled_features.iter().cloned());
    }
    raise_and_read(root, &required, Some(&recorded))
}

fn read(root: &Path) -> CheckResult<RecordedFloors> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FormatFloor {
        floors: BTreeMap<String, NonZeroU64>,
    }

    let feature_path = root.join(FEATURE_FLOOR_FILENAME);
    let format_path = root.join(FORMAT_FLOOR_FILENAME);
    regular_or_missing(&feature_path)?;
    regular_or_missing(&format_path)?;
    let features = read_floor(&feature_path).map_err(floor_error)?;
    let formats = match fs::read_to_string(format_path) {
        Ok(text) => {
            serde_json::from_str::<FormatFloor>(&text)
                .map_err(|_| DAMAGED)?
                .floors
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
        Err(error) => return Err(floor_error(error)),
    };
    Ok(RecordedFloors { features, formats })
}

fn regular_or_missing(path: &Path) -> CheckResult<()> {
    if metadata(path)?.is_some_and(|meta| !meta.is_file() || broca_owner_only::is_reparse(&meta)) {
        return Err(UNSAFE_PATH);
    }
    Ok(())
}

fn floor_error(error: io::Error) -> CheckError {
    if error.kind() == io::ErrorKind::InvalidData {
        DAMAGED
    } else {
        STOPPED
    }
}

fn sessions_number(names: &BTreeSet<String>) -> Option<NonZeroU64> {
    FORMAT_FEATURES
        .iter()
        .rposition(|name| names.contains(*name))
        .and_then(|index| NonZeroU64::new(index as u64 + 1))
}

fn check_repairable_formats(
    current: &RecordedFloors,
    sessions: Option<NonZeroU64>,
    recorded: Option<&RecordedFloors>,
) -> CheckResult<()> {
    if let Some(recorded) = recorded {
        for (name, &number) in &recorded.formats {
            let repairable = name == SESSIONS_FORMAT_NAME && sessions >= Some(number);
            if !covers(current, name, number) && !repairable {
                return Err(DAMAGED);
            }
        }
    }
    Ok(())
}

fn check(
    current: &RecordedFloors,
    required: &BTreeSet<String>,
    recorded: Option<&RecordedFloors>,
) -> CheckResult<()> {
    let sessions = sessions_number(required);
    check_repairable_formats(current, sessions, recorded)?;
    if !required.is_subset(&current.features)
        || sessions.is_some_and(|number| !covers(current, SESSIONS_FORMAT_NAME, number))
        || recorded.is_some_and(|recorded| {
            recorded
                .formats
                .iter()
                .any(|(name, &number)| !covers(current, name, number))
        })
    {
        // A fresh process can repeat the raise from disk. This process may have
        // skipped it because it already proved those names durable at this path.
        return Err(STOPPED);
    }
    Ok(())
}

fn covers(current: &RecordedFloors, name: &str, number: NonZeroU64) -> bool {
    current
        .formats
        .get(name)
        .is_some_and(|found| *found >= number)
}
