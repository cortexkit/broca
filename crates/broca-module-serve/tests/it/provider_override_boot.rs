//! Malformed runtime policy in broca's settings file refuses startup by name. broca reads the file
//! once it has registered with a daemon that doesn't manage its settings, so each boot here runs
//! against a stand-in daemon that answers only broca's HELLO.

/// Boots the real binary against a fresh stand-in daemon, with `configure` adding its settings
/// file and homes, and returns its output once it exits.
fn boot(tag: &str, configure: impl FnOnce(&mut std::process::Command)) -> std::process::Output {
    let connection = broca_test_support::scratch_root()
        .join(format!("broca-boot-{tag}-{}", std::process::id()))
        .join("subc-connection.json");
    std::fs::create_dir_all(connection.parent().unwrap()).unwrap();
    let mut command = broca_test_support::ckdev_command(
        env!("CARGO_BIN_EXE_ck-broca"),
        broca_test_support::scratch_root(),
    );
    command.arg("--subc").arg(&connection);
    configure(&mut command);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let output = runtime.block_on(async {
        let daemon = super::ungated_daemon::spawn(&connection).await;
        let output = tokio::task::spawn_blocking(move || {
            broca_test_support::retry_executable_file_busy(|| command.output())
        })
        .await
        .unwrap()
        .unwrap();
        daemon.abort();
        output
    });
    let _ = std::fs::remove_dir_all(connection.parent().unwrap());
    output
}

#[test]
fn retired_settings_refuse_boot_by_name_before_opening_a_store() {
    let root = broca_test_support::scratch_root()
        .join(format!("retired-settings-boot-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("broca.jsonc");
    for (key, file) in [
        (
            "bus_run_events_enabled",
            r#"{"bus_run_events_enabled":false}"#,
        ),
        (
            "service_tier.enabled",
            r#"{"service_tier":{"enabled":true}}"#,
        ),
        (
            "llm_tools.advertise_tags",
            r#"{"llm_tools":{"advertise_tags":true}}"#,
        ),
        (
            "llm_tools.image_references",
            r#"{"llm_tools":{"image_references":true}}"#,
        ),
        (
            "tool_name_aliases",
            r#"{"tool_name_aliases":{"apikey:deepseek":{"prefix_all":"client_"}}}"#,
        ),
        (
            "deployment_key_id",
            r#"{"session_storage":{"deployment_key_id":1}}"#,
        ),
    ] {
        std::fs::write(&path, file).unwrap();
        let output = boot("retired-setting", |command| {
            command
                .env("BROCA_CONFIG_PATH", &path)
                .env("XDG_DATA_HOME", root.join("data"))
                .env("XDG_CONFIG_HOME", root.join("config"))
                .env("BROCA_STATE_ROOT", root.join("state"));
        });
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(key), "{file}: {error}");
        // broca locks its state root before it connects, but opens no session store until its
        // settings are good.
        for store in [
            "session-store",
            "session-store-durable",
            "session-store-ephemeral",
        ] {
            assert!(
                !root.join("state").join(store).exists(),
                "refuse {key} before opening {store}"
            );
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn malformed_provider_url_refuses_boot_with_provider_and_value() {
    let path = broca_test_support::scratch_root()
        .join(format!("broca-provider-boot-{}.jsonc", std::process::id()));
    // The logger runs first and may prune log segments, so isolate the data home to
    // avoid touching the operator's logs. Do not pin a module id to make logging work:
    // unsupervised startup must still support the binary's fallback identity, allowing
    // the provider configuration error to be reported instead of a missing-id error.
    let data_home =
        broca_test_support::scratch_root().join(format!("broca-boot-data-{}", std::process::id()));
    for value in ["", "not-a-url", "ftp://example.com", "http://[bad"] {
        std::fs::write(
            &path,
            serde_json::json!({
                "providers": {"deepseek": {"base_url": value}}
            })
            .to_string(),
        )
        .unwrap();
        let output = boot("provider-url", |command| {
            command
                .env("BROCA_CONFIG_PATH", &path)
                .env("XDG_DATA_HOME", &data_home)
                .env("XDG_CONFIG_HOME", data_home.join("config"))
                // broca's state root defaults to that data home unless BROCA_STATE_ROOT is
                // inherited, which would point this spawn at the operator's real state.
                .env_remove("BROCA_STATE_ROOT");
        });
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("providers.deepseek.base_url"), "{error}");
        assert!(error.contains(value), "{error}");
        assert!(error.contains("absolute HTTP(S) URL"), "{error}");
    }
    std::fs::remove_file(path).unwrap();
    let _ = std::fs::remove_dir_all(&data_home);
}

/// The isolation above is load-bearing, so it is asserted rather than trusted: a spawn with the
/// data home pinned must leave its logs UNDER THAT ROOT.
///
/// Without this, someone tidying the env lines would see three `.env` calls, judge one redundant
/// with the config path, and silently restore a test that writes to production.
#[test]
fn the_spawned_binary_writes_its_logs_under_the_pinned_data_home() {
    let data_home =
        broca_test_support::scratch_root().join(format!("broca-boot-iso-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_home);
    let path = broca_test_support::scratch_root()
        .join(format!("broca-boot-iso-{}.jsonc", std::process::id()));
    std::fs::write(
        &path,
        serde_json::json!({ "providers": {"deepseek": {"base_url": "not-a-url"}} }).to_string(),
    )
    .unwrap();

    let output = boot("logs", |command| {
        command
            .env("BROCA_CONFIG_PATH", &path)
            .env("XDG_DATA_HOME", &data_home)
            .env("XDG_CONFIG_HOME", data_home.join("config"))
            .env_remove("BROCA_STATE_ROOT");
    });
    assert!(!output.status.success(), "the boot must still refuse");

    // NON-VACUITY: the binary has to have reached the logger at all, or this test passes by
    // proving nothing. The refusal message is emitted after init, so its presence establishes
    // that the logger ran and therefore that a log directory was resolved SOMEWHERE.
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("providers.deepseek.base_url"),
        "the binary must have got past logger init to the override refusal: {error}"
    );

    let logs = data_home.join("cortexkit").join("broca").join("logs");
    assert!(
        logs.is_dir(),
        "the spawned binary initialised its logger but wrote no directory under the pinned \
         data home ({}); it resolved some OTHER root, which on an unpinned run is the \
         operator's real one",
        logs.display()
    );
    // The log is where a person and a problem report look, so it must hold the reason too.
    let logged: String = std::fs::read_dir(&logs)
        .unwrap()
        .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap_or_default())
        .collect();
    assert!(
        logged.contains("providers.deepseek.base_url"),
        "the log doesn't say why the start was refused: {logged}"
    );
    let _ = std::fs::remove_dir_all(&data_home);
    let _ = std::fs::remove_file(&path);
}

/// A `BROCA_CONFIG_PATH` naming no file refuses startup, naming the variable and the path.
/// Every broca.jsonc loader reads a missing file as "no overrides", so without this refusal a
/// typo boots green with every override silently gone.
#[test]
fn a_missing_named_config_file_refuses_boot() {
    let data_home = broca_test_support::scratch_root()
        .join(format!("broca-missing-config-data-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_home);
    let missing = broca_test_support::scratch_root()
        .join(format!("broca-missing-config-{}.jsonc", std::process::id()));
    let _ = std::fs::remove_file(&missing);
    let output = broca_test_support::retry_executable_file_busy(|| {
        broca_test_support::ckdev_command(
            env!("CARGO_BIN_EXE_ck-broca"),
            broca_test_support::scratch_root(),
        )
        .args(["--subc", "unused-connection.json"])
        .env("BROCA_CONFIG_PATH", &missing)
        .env("XDG_DATA_HOME", &data_home)
        .env_remove("BROCA_STATE_ROOT")
        .output()
    })
    .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    // The boot error reaches stderr Debug-formatted, which doubles every backslash in a
    // Windows path, so match the file name rather than the full path.
    let file_name = missing.file_name().unwrap().to_string_lossy();
    assert!(
        error.contains("BROCA_CONFIG_PATH") && error.contains(file_name.as_ref()),
        "a missing named config file must refuse boot by name: {error}"
    );
    let _ = std::fs::remove_dir_all(&data_home);
}
