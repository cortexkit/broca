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
            "record-fields/v24",
            "record-fields/v25",
            "record-fields/v26",
            "record-fields/v27",
            "record-fields/v28",
            "record-fields/v29",
            "record-fields/v30",
            "record-fields/v32",
            "record-fields/v31",
            "record-fields/v37",
            "record-fields/v35",
            "record-fields/v36",
            "record-fields/v33",
            "record-fields/v34",
            "restore-sends/v1",
            "record-fields/v39",
            "record-fields/v40",
            "record-fields/v41",
        ],
        "A name's place in FORMAT_FEATURES is its format number, and floors on people's \
         computers already hold these numbers. Never insert, move or remove a name. Add a new one \
         at the end of FORMAT_FEATURES and of this list, and raise `formats.sessions` in \
         release-manifest.json to the new length."
    );
    assert_eq!(SESSIONS_FORMAT, 47);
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
fn model_choice_is_readable_without_raising_the_write_floor() {
    assert_eq!(MODEL_CHOICE_FEATURE, "record-fields/v29");
    assert!(session_formats_read().contains(&MODEL_CHOICE_FEATURE));

    let floor = scratch("format-model-choice").join(FEATURE_FLOOR_FILENAME);
    raise_floor(&floor, WRITTEN_RECORD_FIELDS_FEATURES).unwrap();
    assert!(!read_floor(&floor).unwrap().contains(MODEL_CHOICE_FEATURE));
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":8}}\n");

    raise_floor(&floor, &[SPEND_RETRY_FEATURE]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":34}}\n");
    raise_floor(&floor, &[MODEL_CHOICE_FEATURE]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":35}}\n");
}

#[test]
fn selected_turn_is_readable_without_raising_the_write_floor() {
    assert_eq!(SELECTED_TURN_FEATURE, "record-fields/v32");
    assert!(session_formats_read().contains(&SELECTED_TURN_FEATURE));

    let floor = scratch("format-selected-turn").join(FEATURE_FLOOR_FILENAME);
    raise_floor(&floor, WRITTEN_RECORD_FIELDS_FEATURES).unwrap();
    assert!(!read_floor(&floor).unwrap().contains(SELECTED_TURN_FEATURE));
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":8}}\n");

    raise_floor(&floor, &[SELECTED_TURN_FEATURE]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":37}}\n");
}

#[test]
fn a_v28_reader_cannot_cover_a_floor_that_names_v30() {
    let floor = scratch("format-prepaid-refusal").join(FEATURE_FLOOR_FILENAME);
    // Placement refuses a candidate if even one required name is missing from its table.
    let missing = |known: &[&str]| -> Vec<String> {
        read_floor(&floor)
            .unwrap()
            .into_iter()
            .filter(|name| !known.contains(&name.as_str()))
            .collect()
    };
    let v28_reader = &FORMAT_FEATURES[..34];
    raise_floor(&floor, WRITTEN_RECORD_FIELDS_FEATURES).unwrap();
    assert!(missing(v28_reader).is_empty());
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":8}}\n");

    raise_floor(&floor, &[PREPAID_REFUSAL_FEATURE]).unwrap();
    assert_eq!(missing(v28_reader), ["record-fields/v30"]);
    assert!(missing(&placement_features().collect::<Vec<_>>()).is_empty());
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":36}}\n");
}

#[test]
fn step_spend_question_is_readable_without_raising_the_write_floor() {
    assert_eq!(STEP_SPEND_QUESTION_FEATURE, "record-fields/v36");
    assert!(session_formats_read().contains(&STEP_SPEND_QUESTION_FEATURE));

    let floor = scratch("format-step-spend-question").join(FEATURE_FLOOR_FILENAME);
    raise_floor(&floor, WRITTEN_RECORD_FIELDS_FEATURES).unwrap();
    assert!(!read_floor(&floor)
        .unwrap()
        .contains(STEP_SPEND_QUESTION_FEATURE));
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":8}}\n");

    raise_floor(&floor, &[STEP_SPEND_QUESTION_FEATURE]).unwrap();
    let number = FORMAT_FEATURES
        .iter()
        .position(|name| *name == STEP_SPEND_QUESTION_FEATURE)
        .unwrap()
        + 1;
    assert_eq!(
        format_text(&floor),
        format!("{{\"floors\":{{\"sessions\":{number}}}}}\n")
    );
}

#[test]
fn replaced_history_is_readable_without_raising_the_default_floor() {
    assert_eq!(SESSIONS_FORMAT, 47);
    assert!(KNOWN_FEATURES.ends_with(&[
        "record-fields/v33",
        "record-fields/v34",
        "record-fields/v39",
        "record-fields/v40",
        "record-fields/v41",
    ]));
    assert!(session_formats_read().contains(&"record-fields/v33"));
    assert!(session_formats_read().contains(&"record-fields/v34"));
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&REPLACED_HISTORY_FEATURE));
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&OPENING_AGENT_ID_FEATURE));

    let floor = scratch("format-replaced-history").join(FEATURE_FLOOR_FILENAME);
    raise_floor(&floor, WRITTEN_RECORD_FIELDS_FEATURES).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":8}}\n");
    assert!(!read_floor(&floor).unwrap().contains("record-fields/v33"));

    raise_floor(&floor, &[REPLACED_HISTORY_FEATURE]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":42}}\n");
    assert!(read_floor(&floor).unwrap().contains("record-fields/v33"));
    assert!(!read_floor(&floor).unwrap().contains("record-fields/v34"));
    raise_floor(&floor, &[OPENING_AGENT_ID_FEATURE]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":43}}\n");
    assert!(read_floor(&floor).unwrap().contains("record-fields/v34"));
}

#[test]
fn key_search_is_readable_without_raising_the_default_floor() {
    assert!(session_formats_read().contains(&KEY_SEARCH_FEATURE));
    let floor = scratch("format-key-search").join(FEATURE_FLOOR_FILENAME);
    raise_floor(&floor, WRITTEN_RECORD_FIELDS_FEATURES).unwrap();
    assert!(!read_floor(&floor).unwrap().contains(KEY_SEARCH_FEATURE));
    let previous: Vec<_> = placement_features()
        .filter(|name| *name != KEY_SEARCH_FEATURE)
        .collect();
    raise_floor(&floor, &[KEY_SEARCH_FEATURE]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":46}}\n");
    let missing: Vec<_> = read_floor(&floor)
        .unwrap()
        .into_iter()
        .filter(|name| !previous.contains(&name.as_str()))
        .collect();
    assert_eq!(missing, [KEY_SEARCH_FEATURE]);
}

#[test]
fn restore_sends_raises_the_store_floor_but_is_not_a_session_format() {
    assert!(!session_formats_read().contains(&RESTORE_SENDS_FEATURE));
    assert!(!KNOWN_FEATURES.contains(&RESTORE_SENDS_FEATURE));
    let floor = scratch("format-restore-sends").join(FEATURE_FLOOR_FILENAME);
    raise_floor(&floor, &[RESTORE_SENDS_FEATURE]).unwrap();
    assert_eq!(format_text(&floor), "{\"floors\":{\"sessions\":44}}\n");
    assert_eq!(
        read_floor(&floor).unwrap(),
        ["restore-sends/v1".to_owned()].into()
    );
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
