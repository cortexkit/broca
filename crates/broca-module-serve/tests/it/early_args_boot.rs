//! Usage errors and fast probes must not create daemon state or production log segments.
use std::path::PathBuf;
use std::process::{Output, Stdio};

struct Scratch {
    root: PathBuf,
}

impl Scratch {
    fn new(name: &str) -> Self {
        let root = broca_test_support::scratch_root()
            .join(format!("broca-early-args-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let config_dir = root.join("config/cortexkit");
        std::fs::create_dir_all(&config_dir).unwrap();
        // An obsolete settings file at the service's path: reading or rewriting settings during
        // a probe would expose itself in the file or in logger startup.
        std::fs::write(
            config_dir.join("broca.jsonc"),
            r#"{"wal_archive_idle_retention_days": 7}"#,
        )
        .unwrap();
        Self { root }
    }

    fn spawn(&self, args: &[&str]) -> Output {
        self.with_output(args, || Ok((Stdio::piped(), Stdio::piped())))
    }

    fn with_output(
        &self,
        args: &[&str],
        streams: impl Fn() -> std::io::Result<(Stdio, Stdio)>,
    ) -> Output {
        broca_test_support::retry_executable_file_busy(|| {
            let (stdout, stderr) = streams()?;
            broca_test_support::ckdev_command(
                env!("CARGO_BIN_EXE_ck-broca"),
                broca_test_support::scratch_root(),
            )
            .args(args)
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("BROCA_STATE_ROOT", self.root.join("state"))
            .env_remove("BROCA_CONFIG_PATH")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .env_remove("SUBC_MODULE_ID")
            .stdout(stdout)
            .stderr(stderr)
            .output()
        })
        .unwrap()
    }

    fn assert_untouched(&self) {
        assert!(
            !self.root.join("data/cortexkit/broca/logs").exists(),
            "usage errors and probes must not initialise the logger"
        );
        assert!(!self.root.join("state").exists(), "state root created");
        assert_eq!(
            std::fs::read(self.root.join("config/cortexkit/broca.jsonc")).unwrap(),
            r#"{"wal_archive_idle_retention_days": 7}"#.as_bytes(),
            "a probe must not touch the settings file"
        );
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[test]
fn unknown_flags_refuse_before_logger_or_state_creation() {
    let scratch = Scratch::new("unknown");
    for flag in ["--ck-domain", "--no-such-flag"] {
        let output = scratch.spawn(&[flag]);
        assert_eq!(output.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(flag), "{stderr}");
        assert!(
            stderr.contains("Run 'ck-broca --help' for usage."),
            "{stderr}"
        );
        assert!(output.stdout.is_empty(), "{output:?}");
        scratch.assert_untouched();
    }
}

#[test]
fn missing_subc_refuses_before_logger_or_state_creation() {
    let scratch = Scratch::new("missing");
    for args in [vec![], vec!["--subc"], vec!["--subc", "--no-such-flag"]] {
        let output = scratch.spawn(&args);
        assert_eq!(output.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("--subc"), "{stderr}");
        assert!(
            stderr.contains("Run 'ck-broca --help' for usage."),
            "{stderr}"
        );
        scratch.assert_untouched();
    }
}

#[test]
fn a_closed_reader_is_harmless_only_for_text_for_people() {
    let scratch = Scratch::new("closed-output");
    // Drop the reader before the child starts: even the one-line version must see the error.
    let closed = || std::io::pipe().map(|(_, writer)| Stdio::from(writer));
    for arg in ["--help", "-h", "--version", "-V"] {
        let output = scratch.with_output(&[arg], || Ok((closed()?, Stdio::piped())));
        assert_eq!(output.status.code(), Some(0), "{arg}: {output:?}");
        assert!(output.stderr.is_empty(), "{arg}: {output:?}");
    }
    for arg in ["--manifest", "--known-features"] {
        let output = scratch.with_output(&[arg], || Ok((closed()?, Stdio::piped())));
        assert_eq!(output.status.code(), Some(1), "{arg}: {output:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("could not write"), "{arg}: {error}");
        assert!(!error.contains("panicked"), "{arg}: {error}");
    }
    let output = scratch.with_output(&["--invalid"], || Ok((closed()?, closed()?)));
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    scratch.assert_untouched();
}

#[cfg(target_os = "linux")]
#[test]
fn a_full_output_device_fails_even_for_help() {
    let scratch = Scratch::new("full-output");
    for arg in ["--help", "--version", "--manifest", "--known-features"] {
        let output = scratch.with_output(&[arg], || {
            let full = std::fs::OpenOptions::new().write(true).open("/dev/full")?;
            Ok((full.into(), Stdio::piped()))
        });
        assert_eq!(output.status.code(), Some(1), "{arg}: {output:?}");
        assert!(!output.stderr.is_empty(), "{arg}: {output:?}");
        assert!(!String::from_utf8_lossy(&output.stderr).contains("panicked"));
    }
    scratch.assert_untouched();
}

#[test]
fn fast_probes_remain_side_effect_free() {
    let scratch = Scratch::new("probes");
    for flag in ["--version", "-V", "--known-features"] {
        let output = scratch.spawn(&[flag]);
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        if flag == "--known-features" {
            let mut names: Vec<_> = broca_records::floor::placement_features().collect();
            names.sort_unstable();
            let expected: String = names.iter().map(|name| format!("{name}\n")).collect();
            assert_eq!(stdout, expected);
        } else {
            assert_eq!(stdout, format!("ck-broca {}\n", env!("CARGO_PKG_VERSION")));
        }
        scratch.assert_untouched();
    }
}

/// The service can start the module through an open file. Linux takes the last component
/// of that path as the process name, even though argv[0] is the executable's real name.
#[cfg(target_os = "linux")]
#[test]
fn a_descriptor_launch_shows_the_program_name_in_the_process_list() {
    use std::io::Read;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::process::{Command, Stdio};

    let scratch = Scratch::new("descriptor");
    let binary = broca_test_support::ckdev_binary(env!("CARGO_BIN_EXE_ck-broca"), &scratch.root);
    // Install both descriptors only in the child. An ordinary shell invocation without a
    // registration socket is not a service launch and must not rename itself.
    let (_service, module) = UnixStream::pair().unwrap();
    let mut child = broca_test_support::retry_executable_file_busy(|| {
        Command::new("/bin/bash")
            .args([
                "-c",
                r#"exec 8<"$1" 9<&0; exec -a "$1" /proc/self/fd/8 --version"#,
                "launch",
            ])
            .arg(&binary)
            .stdin(OwnedFd::from(module.try_clone()?))
            .env_clear()
            .env("SUBC_REGISTRATION_FD", "9")
            .env("XDG_DATA_HOME", scratch.root.join("data"))
            .env("XDG_CONFIG_HOME", scratch.root.join("config"))
            .env("BROCA_STATE_ROOT", scratch.root.join("state"))
            .stdout(Stdio::piped())
            .spawn()
    })
    .unwrap();
    // The program prints its version after taking the service connection, which restores
    // its name. Read that name after stdout closes but before wait removes the process entry.
    let mut version = String::new();
    let output = child.stdout.take().unwrap().read_to_string(&mut version);
    let name = std::fs::read_to_string(format!("/proc/{}/comm", child.id()));
    assert!(child.wait().unwrap().success());
    output.unwrap();
    assert_eq!(version, format!("ck-broca {}\n", env!("CARGO_PKG_VERSION")));
    assert_eq!(name.unwrap().trim_end(), "ckdev-broca");
    scratch.assert_untouched();
}

/// A probe on a machine whose state root already exists leaves its feature floor as it was: only
/// a daemon start raises the usage facts name, never `--known-features` or another probe.
#[test]
fn probes_never_raise_the_feature_floor() {
    let scratch = Scratch::new("probe-floor");
    let state = scratch.root.join("state");
    std::fs::create_dir_all(&state).unwrap();
    let floor = state.join(broca_records::floor::FEATURE_FLOOR_FILENAME);
    std::fs::write(&floor, "record-fields/v1\n").unwrap();
    for flag in ["--version", "--known-features", "--manifest", "--help"] {
        let output = scratch.spawn(&[flag]);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(std::fs::read(&floor).unwrap(), b"record-fields/v1\n");
        let mut entries: Vec<_> = std::fs::read_dir(&state)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        entries.sort();
        assert_eq!(
            entries,
            [std::ffi::OsString::from(
                broca_records::floor::FEATURE_FLOOR_FILENAME
            )]
        );
    }
}

/// `ck daemon lint` runs `<program> --manifest` with no daemon and reads the manifest the module
/// registers with from stdout.
#[test]
fn manifest_prints_the_registration_manifest_without_side_effects() {
    let scratch = Scratch::new("manifest");
    let output = scratch.spawn(&["--manifest"]);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(stdout.lines().count(), 1, "one JSON line: {stdout}");
    let manifest: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(manifest["module_id"], "broca");
    assert_eq!(manifest["display_name"], "Model Runner");
    assert_eq!(manifest["module_name"], "Broca");
    assert!(manifest["capabilities"]["provides"]
        .as_array()
        .is_some_and(|provides| provides.iter().any(|capability| capability == "doctor/v1")));
    assert_eq!(manifest["module_version"], env!("CARGO_PKG_VERSION"));
    assert!(manifest["protocol_ver"].is_u64(), "{manifest}");
    assert!(manifest.get("ready").is_none(), "{manifest}");
    let roles = manifest["provides"].as_array().expect("provides is a list");
    assert!(!roles.is_empty(), "{manifest}");
    scratch.assert_untouched();
}

#[test]
fn help_prints_usage_and_exits_zero_without_side_effects() {
    let scratch = Scratch::new("help");
    for args in [
        vec!["--help"],
        vec!["-h"],
        vec!["--subc", "unused-connection-file", "--help"],
    ] {
        let output = scratch.spawn(&args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.starts_with("ck-broca: Model Runner"), "{stdout}");
        for option in [
            "--subc <connection-file>",
            "--version, -V",
            "--known-features",
            "--manifest",
            "--help, -h",
        ] {
            assert!(stdout.contains(option), "{option} missing from:\n{stdout}");
        }
        assert!(output.stderr.is_empty(), "{output:?}");
        scratch.assert_untouched();
    }
}
