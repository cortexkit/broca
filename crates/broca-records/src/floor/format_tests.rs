use super::tests::scratch;
use super::*;

/// The number each released name has, written out: a list compared with itself would let a name
/// move unnoticed.
#[test]
fn format_numbers_never_change() {
    assert_eq!(
        FORMAT_FEATURES,
        [
            "record-fields/v1",
            "record-fields/v2",
            "record-fields/v3",
            "record-fields/v4",
            "record-fields/v5",
            "record-fields/v6",
            "record-fields/v7",
            "record-fields/v8",
            "record-fields/v9",
            "record-fields/v10",
            "record-fields/v11",
            "record-fields/v12",
            "record-fields/v13",
            "record-fields/v14",
            "record-fields/v15",
            "session-storage/v1",
            "tool-routes/v1",
            "usage-facts/v1",
            "record-fields/v16",
            "sealed-import/v1",
            "record-fields/v17",
            "record-fields/v18",
            "sealed-import/v2",
            "record-fields/v19",
            "record-fields/v20",
            "record-fields/v21",
            "record-fields/v22",
            "record-fields/v23",
            "record-fields/v38",
        ],
        "A name's place in FORMAT_FEATURES is its format number, and floors on people's \
         computers already hold these numbers. Never insert, move or remove a name. Add a new one \
         at the end of FORMAT_FEATURES and of this list, and raise `formats.sessions` in \
         release-manifest.json to the new length."
    );
}

#[test]
fn every_placement_feature_has_one_format_number() {
    let mut numbered = FORMAT_FEATURES.to_vec();
    numbered.sort_unstable();
    let mut placement: Vec<_> = placement_features().collect();
    placement.sort_unstable();
    assert_eq!(
        numbered, placement,
        "FORMAT_FEATURES must hold exactly the names of placement_features(), each once: add a \
         new name at its end"
    );
}

fn format_text(floor: &Path) -> String {
    std::fs::read_to_string(floor.with_file_name(FORMAT_FLOOR_FILENAME)).unwrap()
}

#[test]
fn a_raise_writes_the_highest_number_and_never_lowers_it() {
    let floor = scratch("format-raise").join(FEATURE_FLOOR_FILENAME);
    raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V3]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":3}}\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let format = std::fs::metadata(floor.with_file_name(FORMAT_FLOOR_FILENAME)).unwrap();
        assert_eq!(format.permissions().mode() & 0o777, 0o600);
    }
    raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V2, SESSION_STORAGE_FEATURE]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":16}}\n");
    raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V1]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":16}}\n");
    let names: BTreeSet<_> = std::fs::read_dir(floor.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(
        names,
        ["feature-floor", "feature-floor.lock", "format-floor.json"]
            .map(str::to_owned)
            .into(),
        "no temporary file stays behind"
    );
}

/// A state root last served by a build without `format-floor.json`: raising names it already
/// has writes the file, and counts every name in it, not only the raised ones.
#[test]
fn a_raise_that_adds_no_name_still_brings_the_format_floor_up() {
    for (tag, before) in [
        ("missing", None),
        ("lower", Some("{\"floors\":{\"sessions\":1}}")),
    ] {
        let floor = scratch(&format!("format-{tag}")).join(FEATURE_FLOOR_FILENAME);
        let names = "record-fields/v1\ntool-routes/v1\n";
        std::fs::write(&floor, names).unwrap();
        if let Some(before) = before {
            std::fs::write(floor.with_file_name(FORMAT_FLOOR_FILENAME), before).unwrap();
        }
        raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V1]).unwrap();
        assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":17}}\n");
        assert_eq!(std::fs::read_to_string(&floor).unwrap(), names);
    }
}

#[test]
fn a_newer_builds_floors_stay() {
    let floor = scratch("format-newer").join(FEATURE_FLOOR_FILENAME);
    std::fs::write(&floor, "future/v1\n").unwrap();
    let newer = "{\"floors\":{\"other\":2,\"sessions\":99}}";
    std::fs::write(floor.with_file_name(FORMAT_FLOOR_FILENAME), newer).unwrap();
    raise_floor(&floor, &[USAGE_FACTS_FEATURE]).unwrap();
    assert_eq!(format_text(&floor), newer);

    let floor = scratch("format-newer-key").join(FEATURE_FLOOR_FILENAME);
    let format = floor.with_file_name(FORMAT_FLOOR_FILENAME);
    std::fs::write(&format, "{\"floors\":{\"other\":2}}").unwrap();
    raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V1]).unwrap();
    assert_eq!(
        format_text(&floor),
        "{\"floors\":{\"other\":2,\"sessions\":1}}\n"
    );
}

/// A format floor that can't be read may hold a higher number, so the raise fails and changes
/// neither file.
#[test]
fn an_unreadable_format_floor_is_an_error() {
    let floor = scratch("format-unreadable").join(FEATURE_FLOOR_FILENAME);
    let format = floor.with_file_name(FORMAT_FLOOR_FILENAME);
    for damaged in ["", "{}", "{\"floors\":{\"sessions\":0}}", "[1]"] {
        std::fs::write(&format, damaged).unwrap();
        let error = raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V1]).unwrap_err();
        assert!(error.to_string().contains(FORMAT_FLOOR_FILENAME), "{error}");
        assert_eq!(std::fs::read_to_string(&format).unwrap(), damaged);
        assert!(!floor.exists());
    }
}

/// The two files are replaced in the order that a crash between them can't make `ck` too
/// lenient, and a raise this process already made does no I/O at all.
#[test]
fn the_format_floor_is_replaced_first_and_a_repeated_raise_does_no_io() {
    use io_trace::{traced, Io};
    let floor = scratch("format-order").join(FEATURE_FLOOR_FILENAME);
    std::fs::write(&floor, "record-fields/v1\n").unwrap();
    let (raised, events) = traced(Some(Io::DirSync), || {
        raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V2])
    });
    assert!(
        raised.is_err(),
        "the raise isn't done until both are synced"
    );
    let writes: Vec<_> = events
        .into_iter()
        .filter(|event| matches!(event, Io::FileSync | Io::Rename | Io::DirSync))
        .collect();
    assert_eq!(
        writes,
        [
            Io::FileSync,
            Io::Rename,
            Io::FileSync,
            Io::Rename,
            Io::DirSync
        ]
    );

    let floor = scratch("format-cut").join(FEATURE_FLOOR_FILENAME);
    std::fs::write(&floor, "record-fields/v1\n").unwrap();
    std::fs::create_dir(floor.with_file_name(FORMAT_FLOOR_FILENAME)).unwrap();
    assert!(raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V2]).is_err());
    assert_eq!(
        std::fs::read_to_string(&floor).unwrap(),
        "record-fields/v1\n",
        "the name must not be there before its number"
    );
    std::fs::remove_dir(floor.with_file_name(FORMAT_FLOOR_FILENAME)).unwrap();
    raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V2]).unwrap();
    let (raised, events) = traced(None, || raise_floor(&floor, &[RECORD_FIELDS_FEATURE_V2]));
    raised.unwrap();
    assert_eq!(events, []);
}
