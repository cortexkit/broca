use super::*;

/// A terminal move mark of an installed history, rather than a legacy address-wide mark.
#[derive(Clone, Copy)]
pub struct MovedHistory<'a> {
    pub incarnation: &'a str,
    pub identity: &'a str,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Scoped {
    version: u8,
    incarnation: String,
    history: String,
    tombstone: Tombstone,
}

pub fn moved_path(state_root: &Path, address: &str, history: Option<&str>) -> PathBuf {
    history_path(&fence_folder(state_root), address, history, "moved")
}

pub(super) fn beside(sidecar: &Path, history: Option<&str>) -> PathBuf {
    match history {
        Some(history) => sidecar.with_extension(format!("{history}.moved")),
        None => sidecar.with_extension("moved"),
    }
}

fn decode(mark: Value, history: Option<&str>) -> io::Result<(Tombstone, Option<String>)> {
    let Some(history) = history else {
        return serde_json::from_value(mark)
            .map(|mark| (mark, None))
            .map_err(invalid);
    };
    let mark: Scoped = serde_json::from_value(mark).map_err(invalid)?;
    if mark.version != 2
        || mark.history != history
        || !is_history(history)
        || !is_history(&mark.incarnation)
    {
        return Err(invalid("the move fence does not name its history"));
    }
    Ok((mark.tombstone, Some(mark.incarnation)))
}

fn scoped(history: MovedHistory<'_>, tombstone: Tombstone) -> io::Result<Scoped> {
    if !is_history(history.identity) || !is_history(history.incarnation) {
        return Err(invalid(
            "the move fence needs lowercase hex history and incarnation IDs",
        ));
    }
    Ok(Scoped {
        version: 2,
        incarnation: history.incarnation.into(),
        history: history.identity.into(),
        tombstone,
    })
}

pub(super) fn read_at(
    path: &Path,
    history: Option<&str>,
    incarnation: Option<&str>,
) -> io::Result<Option<Tombstone>> {
    if history.is_none() {
        return read_json(path);
    }
    let Some(mark) = read_json::<Value>(path)? else {
        return Ok(None);
    };
    let (mark, stored) = decode(mark, history)?;
    Ok(
        (stored.is_none() || incarnation.is_none() || stored.as_deref() == incarnation)
            .then_some(mark),
    )
}

pub fn read_moved(
    state_root: &Path,
    address: &str,
    history: Option<&str>,
) -> io::Result<Option<Tombstone>> {
    read_at(&moved_path(state_root, address, history), history, None)
}

pub fn matching_moved(
    state_root: &Path,
    address: &str,
    incarnation: &str,
    history: Option<&str>,
) -> io::Result<Option<Tombstone>> {
    read_at(
        &moved_path(state_root, address, history),
        history,
        Some(incarnation),
    )
}

pub(super) fn write_at(
    state_root: &Path,
    path: &Path,
    history: Option<MovedHistory<'_>>,
    mark: &Tombstone,
) -> io::Result<()> {
    match history {
        None => atomic_json(state_root, path, mark),
        Some(history) => atomic_json(state_root, path, &scoped(history, mark.clone())?),
    }
}

pub fn moved_names(state_root: &Path) -> io::Result<Vec<(String, Option<String>)>> {
    fence_names(state_root, "moved")
}

/// Parse a terminal move mark's exact filename without opening it.
pub fn moved_name(name: &str) -> Option<(&str, Option<&str>)> {
    fence_name(name, "moved")
}

/// A headless address stays reserved even if none of its tombstones can be read.
pub fn has_moved(state_root: &Path, address: &str) -> io::Result<bool> {
    Ok(moved_names(state_root)?
        .iter()
        .any(|(name, _)| name == address))
}

pub fn remove_moved(state_root: &Path, address: &str, history: Option<&str>) -> io::Result<()> {
    unlink(&moved_path(state_root, address, history))
}

/// Carry only the old history's tombstone to the new history during Undo.
pub fn carry_moved(
    state_root: &Path,
    address: &str,
    incarnation: &str,
    old: Option<&str>,
    new: &str,
) -> io::Result<()> {
    let Some(mut bytes) = read_to_carry(&moved_path(state_root, address, old))? else {
        return Ok(());
    };
    if let Ok((mark, stored)) = serde_json::from_slice(&bytes)
        .map_err(invalid)
        .and_then(|mark| decode(mark, old))
    {
        if stored
            .as_deref()
            .is_some_and(|stored| stored != incarnation)
        {
            return Ok(());
        }
        bytes = serde_json::to_vec(&scoped(
            MovedHistory {
                incarnation,
                identity: new,
            },
            mark,
        )?)
        .map_err(invalid)?;
    }
    let parent = fence_folder(state_root);
    durable_dir(state_root, &parent)?;
    publish_bytes_from(
        state_root,
        &moved_path(state_root, address, Some(new)),
        &parent,
        &parent.join("restore-moved.tmp"),
        &bytes,
    )
}
