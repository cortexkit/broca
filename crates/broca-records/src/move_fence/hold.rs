//! The hold that a move takes on a part of a chat.
//!
//! A part is a session that its chat has left, so nothing writes it and a move needs no freeze. It
//! only has to keep the part's files from being deleted until it is over. That is what the hold
//! says: a file for the part's session, which names the move by its cut id. It also says where the
//! move's copy of the part goes in the session-door stream, so that the copy is still sent after a
//! restart as it was announced.
//!
//! At the end of a move the hold goes before the cut's own file says that the move is over. A hold
//! whose cut is over is one that a build without holds left behind, and it holds nothing.
use super::*;

/// The state of a SHA-256 after the first bytes of a stream, as the session door writes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Midstate {
    /// The eight words after the last full block of 64 bytes, big-endian, in lowercase hex.
    pub chaining: String,
    /// The bytes after that block, in lowercase hex.
    pub tail: String,
}

/// The copy of a part that a move sends.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hold {
    #[serde(rename = "cutId")]
    pub cut_id: String,
    /// Where the copy begins in the part's session-door stream.
    #[serde(rename = "fromOffset")]
    pub from_offset: u64,
    /// The digest state of the stream up to there.
    pub midstate: Midstate,
    #[serde(rename = "endOffset")]
    pub end_offset: u64,
    /// The digest of the stream up to `end_offset`.
    pub digest: String,
}

fn path(state_root: &Path, address: &str) -> PathBuf {
    state_root
        .join("session-store-moves/part-holds")
        .join(format!("{address}.json"))
}

/// Whether the cut `cut_id` was called off or released, with nothing left to finish.
fn is_over(state_root: &Path, cut_id: &str) -> io::Result<bool> {
    let cut = state_root
        .join("agent-data/cuts")
        .join(format!("{cut_id}.json"));
    let Some(state) = read_json::<Value>(&cut)? else {
        return Ok(false);
    };
    let step = state.get("step").and_then(Value::as_str);
    let pending = state.get("intent").is_some_and(|intent| !intent.is_null());
    Ok(!pending && matches!(step, Some("aborted" | "released")))
}

/// The hold on the part in the session at `address`, or `None` when no move holds it.
pub fn read_hold(state_root: &Path, address: &str) -> io::Result<Option<Hold>> {
    match stored_hold(state_root, address)? {
        Some(hold) if is_over(state_root, &hold.cut_id)? => Ok(None),
        hold => Ok(hold),
    }
}

/// Includes a leftover hold that still needs its finished cut to tell readers it is over.
pub fn stored_hold(state_root: &Path, address: &str) -> io::Result<Option<Hold>> {
    read_json(&path(state_root, address))
}

/// Takes `hold` on the part in the session at `address`, durably, or answers the other cut that
/// holds it. The same cut may take it again. The caller holds the session's lease, so no two
/// writers meet.
pub fn take_hold(state_root: &Path, address: &str, hold: &Hold) -> io::Result<Result<(), String>> {
    match read_hold(state_root, address)? {
        Some(owner) if owner.cut_id != hold.cut_id => Ok(Err(owner.cut_id)),
        _ => atomic_json(state_root, &path(state_root, address), hold).map(Ok),
    }
}

/// Ends the hold of the cut `cut_id` on the part in the session at `address`, if it has one.
pub fn end_hold(state_root: &Path, address: &str, cut_id: &str) -> io::Result<()> {
    let path = path(state_root, address);
    match read_json::<Hold>(&path)? {
        Some(hold) if hold.cut_id != cut_id => Ok(()),
        // Also when there is none: an earlier removal may not have reached the disk.
        _ => unlink(&path),
    }
}

/// Where the copy of the part in the session at `address` that the cut `cut_id` sends is kept.
pub fn part_copy_path(state_root: &Path, address: &str, cut_id: &str) -> PathBuf {
    state_root
        .join("session-store-moves/part-copies")
        .join(format!("{address}.{cut_id}"))
}

fn used_streams(state_root: &Path) -> PathBuf {
    state_root.join("session-store-moves/part-streams-used")
}

/// Records that a move filled the session-door stream of the part `locator` and doesn't need it
/// any more, so that its content can be discarded once the door allows it.
pub fn note_used_stream(state_root: &Path, locator: &str) -> io::Result<()> {
    atomic_json(state_root, &used_streams(state_root).join(locator), &true)
}

/// The parts whose session-door stream waits to be discarded.
pub fn used_part_streams(state_root: &Path) -> io::Result<Vec<String>> {
    let entries = match fs::read_dir(used_streams(state_root)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut locators = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        // Besides the notes there can be the temporary file of one that a crash cut short.
        if let Some(locator) = name.to_str().filter(|name| !name.ends_with(".tmp")) {
            locators.push(locator.to_owned());
        }
    }
    Ok(locators)
}

/// Removes the note about the part `locator`, whose stream was discarded.
pub fn forget_used_stream(state_root: &Path, locator: &str) -> io::Result<()> {
    unlink(&used_streams(state_root).join(locator))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CUT: &str = "0123456789abcdef0123456789abcdef";
    const OTHER: &str = "fedcba9876543210fedcba9876543210";
    const ADDRESS: &str = "0123456789abcdef";

    fn root(tag: &str) -> PathBuf {
        let root =
            broca_test_support::scratch_root().join(format!("holds-{}-{tag}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        root
    }

    fn hold(cut_id: &str) -> Hold {
        Hold {
            cut_id: cut_id.into(),
            from_offset: 3,
            midstate: Midstate {
                chaining: "0".repeat(64),
                tail: "616263".into(),
            },
            end_offset: 9,
            digest: "d".repeat(64),
        }
    }

    #[test]
    fn one_cut_at_a_time_holds_a_part_until_it_ends_the_hold() {
        let root = root("one-cut");
        assert_eq!(read_hold(&root, ADDRESS).unwrap(), None);
        end_hold(&root, ADDRESS, CUT).unwrap();
        take_hold(&root, ADDRESS, &hold(CUT)).unwrap().unwrap();
        take_hold(&root, ADDRESS, &hold(CUT)).unwrap().unwrap();
        let taken = take_hold(&root, ADDRESS, &hold(OTHER)).unwrap();
        assert_eq!(taken, Err(CUT.to_owned()));
        end_hold(&root, ADDRESS, OTHER).unwrap();
        assert_eq!(read_hold(&root, ADDRESS).unwrap(), Some(hold(CUT)));
        end_hold(&root, ADDRESS, CUT).unwrap();
        end_hold(&root, ADDRESS, CUT).unwrap();
        take_hold(&root, ADDRESS, &hold(OTHER)).unwrap().unwrap();
        assert_eq!(read_hold(&root, ADDRESS).unwrap(), Some(hold(OTHER)));
    }

    #[test]
    fn the_hold_of_a_cut_that_is_over_holds_nothing() {
        let root = root("over");
        take_hold(&root, ADDRESS, &hold(CUT)).unwrap().unwrap();
        let cut = root.join("agent-data/cuts").join(format!("{CUT}.json"));
        let intent = serde_json::json!({"op": "release"});
        for (step, intent, held) in [
            ("prepared", Value::Null, true),
            ("exported", intent.clone(), true),
            ("aborted", intent, true),
            ("aborted", Value::Null, false),
            ("released", Value::Null, false),
        ] {
            let state = serde_json::json!({"step": step, "intent": intent, "refs": []});
            atomic_json(&root, &cut, &state).unwrap();
            assert_eq!(read_hold(&root, ADDRESS).unwrap().is_some(), held, "{step}");
        }
        take_hold(&root, ADDRESS, &hold(OTHER)).unwrap().unwrap();
    }

    #[test]
    fn a_used_stream_is_noted_until_it_is_forgotten() {
        let root = root("used");
        assert!(used_part_streams(&root).unwrap().is_empty());
        let locator = format!("p1.{ADDRESS}.{}", "a".repeat(64));
        note_used_stream(&root, &locator).unwrap();
        note_used_stream(&root, &locator).unwrap();
        assert_eq!(used_part_streams(&root).unwrap(), [&*locator]);
        forget_used_stream(&root, &locator).unwrap();
        forget_used_stream(&root, &locator).unwrap();
        assert!(used_part_streams(&root).unwrap().is_empty());
    }
}
