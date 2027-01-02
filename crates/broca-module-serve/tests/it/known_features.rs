//! `ck-broca --known-features` is read by placement tooling to decide whether a staged
//! build can read every storage format already written on the machine (the feature floor,
//! `broca_records::floor`). Its output is that contract: the known-name table, sorted, one name
//! per line, nothing else, exit 0.

#[test]
fn known_features_prints_the_sorted_table_and_nothing_else() {
    let data_home = broca_test_support::scratch_root()
        .join(format!("broca-known-features-{}", std::process::id()));
    let output = broca_test_support::retry_executable_file_busy(|| {
        broca_test_support::ckdev_command(
            env!("CARGO_BIN_EXE_ck-broca"),
            broca_test_support::scratch_root(),
        )
        .arg("--known-features")
        // Point the data home at a scratch directory so that, if the probe ever reached logger
        // setup, it would write there and not into the operator's real log directory.
        .env("XDG_DATA_HOME", &data_home)
        // And keep an exported BROCA_STATE_ROOT from pointing it at the operator's real state.
        .env_remove("BROCA_STATE_ROOT")
        .output()
    })
    .unwrap();
    assert!(output.status.success(), "{output:?}");

    let mut expected: Vec<_> = broca_records::floor::placement_features().collect();
    expected.sort_unstable();
    let expected: String = expected.iter().map(|name| format!("{name}\n")).collect();
    assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
    // Also compare with a literal list: deriving both the probe output and the expectation
    // from the helper alone would let an unintended table change pass unnoticed.
    assert_eq!(
        expected,
        "record-fields/v1\nrecord-fields/v10\nrecord-fields/v11\nrecord-fields/v12\nrecord-fields/v13\nrecord-fields/v14\nrecord-fields/v15\nrecord-fields/v16\nrecord-fields/v17\nrecord-fields/v18\nrecord-fields/v19\nrecord-fields/v2\nrecord-fields/v20\nrecord-fields/v21\nrecord-fields/v22\nrecord-fields/v23\nrecord-fields/v24\nrecord-fields/v25\nrecord-fields/v26\nrecord-fields/v27\nrecord-fields/v28\nrecord-fields/v29\nrecord-fields/v3\nrecord-fields/v30\nrecord-fields/v31\nrecord-fields/v32\nrecord-fields/v33\nrecord-fields/v34\nrecord-fields/v35\nrecord-fields/v36\nrecord-fields/v37\nrecord-fields/v38\nrecord-fields/v39\nrecord-fields/v4\nrecord-fields/v40\nrecord-fields/v41\nrecord-fields/v5\nrecord-fields/v6\nrecord-fields/v7\nrecord-fields/v8\nrecord-fields/v9\nrestore-sends/v1\nsealed-import/v1\nsealed-import/v2\nsession-storage/v1\ntool-routes/v1\nusage-facts/v1\n"
    );
    assert!(!broca_records::floor::KNOWN_FEATURES.contains(&"usage-facts/v1"));
    assert!(output.stderr.is_empty(), "{:?}", output.stderr);
    assert!(
        !data_home.exists(),
        "the probe must exit before booting anything"
    );
}
