//! Boot-time settings paths and settings-folder safety against a stand-in daemon without the
//! settings gate. Spawns only `ck-broca` and `broca-session`; no external daemon binary is needed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A folder's complete contents: every relative entry path mapped to `None` for a directory or
/// `Some(bytes)` for a file. Comparing two snapshots catches any file or folder created, deleted
/// or renamed, and any byte changed in place.
fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        entries.sort();
        for path in entries {
            let relative = path.strip_prefix(base).unwrap().to_path_buf();
            if std::fs::symlink_metadata(&path).unwrap().is_dir() {
                out.insert(relative, None);
                walk(base, &path, out);
            } else {
                out.insert(relative, Some(std::fs::read(&path).unwrap()));
            }
        }
    }

    let mut snapshot = BTreeMap::new();
    if root.exists() {
        walk(root, root, &mut snapshot);
    }
    snapshot
}

struct Rig {
    root: PathBuf,
    config_home: PathBuf,
    home: PathBuf,
    data_home: PathBuf,
    state_root: PathBuf,
}

impl Rig {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "broca-settings-boot-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        broca_test_support::remove_rig_dir(&root);
        let rig = Self {
            config_home: root.join("config"),
            home: root.join("home"),
            data_home: root.join("data"),
            state_root: root.join("state"),
            root,
        };
        std::fs::create_dir_all(rig.config_home.join("cortexkit/broca")).unwrap();
        std::fs::create_dir_all(&rig.home).unwrap();
        rig
    }

    fn service_file(&self) -> PathBuf {
        self.config_home.join("cortexkit/broca.jsonc")
    }

    fn former_file(&self) -> PathBuf {
        self.config_home.join("cortexkit/broca/broca.jsonc")
    }

    /// Runs `ck-broca` against an ungated stand-in daemon until it exits, returning its output.
    /// Callers give settings that refuse boot so the process exits on its own.
    fn boot_ck_broca(
        &self,
        tag: &str,
        configure: impl FnOnce(&mut std::process::Command),
    ) -> std::process::Output {
        let connection = self
            .root
            .join(format!("connection-{tag}/subc-connection.json"));
        std::fs::create_dir_all(connection.parent().unwrap()).unwrap();
        let mut command = broca_test_support::ckdev_command(
            env!("CARGO_BIN_EXE_ck-broca"),
            broca_test_support::scratch_root(),
        );
        command
            .arg("--subc")
            .arg(&connection)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_DATA_HOME", &self.data_home)
            .env("HOME", &self.home)
            .env("BROCA_STATE_ROOT", &self.state_root)
            .env_remove("BROCA_CONFIG_PATH")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .env_remove("SUBC_LAUNCH_NONCE")
            .env_remove("SUBC_MODULE_ID");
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
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// With an old-shape `broca.jsonc` at the service's settings path and another in the former
/// folder, running start's settings step changes no byte of either folder and creates, renames
/// or deletes nothing in them. And `broca-session` leaves them just as untouched.
#[test]
fn settings_step_and_broca_session_leave_both_settings_folders_byte_for_byte() {
    let rig = Rig::new("untouched");
    let service_text = r#"{
  // An old tagged wait at the service's path, with a comment and a trailing comma.
  "max_same_account_wait": {"kind": "minutes", "minutes": 30},
  "chatgpt_force_https": true,
}
"#;
    let former_text = r#"{"former_folder_only_key": true}
"#;
    let auth_text = "{\"defaults\":{}}\n";
    std::fs::write(rig.service_file(), service_text).unwrap();
    std::fs::write(rig.former_file(), former_text).unwrap();
    std::fs::write(
        rig.config_home.join("cortexkit/broca/auth-methods.json"),
        auth_text,
    )
    .unwrap();
    std::fs::write(rig.config_home.join("cortexkit/subc.jsonc"), "{}\n").unwrap();

    let before = snapshot_tree(&rig.config_home);
    let output = rig.boot_ck_broca("ungated", |_| {});
    assert!(
        !output.status.success(),
        "old-shape settings must refuse start"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    // The error proves the service file was read and refused by name: it names the old value
    // and its expected shape, and never mentions the marker key in the former folder's file.
    assert!(
        stderr.contains("max_same_account_wait")
            && stderr.contains("integer from 0 through 60")
            && !stderr.contains("former_folder_only_key"),
        "start must read and refuse the service file's old value by name: {stderr}"
    );
    assert_eq!(
        snapshot_tree(&rig.config_home),
        before,
        "settings step changed the settings folders"
    );

    for args in [["--version"].as_slice(), ["--help"].as_slice()] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_broca-session"))
            .args(args)
            .env("XDG_CONFIG_HOME", &rig.config_home)
            .env("XDG_DATA_HOME", &rig.data_home)
            .env("HOME", &rig.home)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
    }
    assert_eq!(
        snapshot_tree(&rig.config_home),
        before,
        "broca-session changed the settings folders"
    );
}

/// A file named by `BROCA_CONFIG_PATH` is read where it is, never copied into the config home,
/// and leaves its own folder unchanged even when it refuses start.
#[test]
fn a_broca_config_path_file_is_read_where_it_is_and_never_copied() {
    let rig = Rig::new("explicit");
    std::fs::write(rig.service_file(), r#"{"tool_results":{"cut":true}}"#).unwrap();
    std::fs::write(rig.former_file(), r#"{"media":{"enabled":true}}"#).unwrap();

    let named_dir = rig.root.join("named-settings");
    std::fs::create_dir_all(&named_dir).unwrap();
    let named_file = named_dir.join("my-broca.jsonc");
    std::fs::write(&named_file, r#"{"max_same_account_wait": "max"}"#).unwrap();

    let config_before = snapshot_tree(&rig.config_home);
    let named_before = snapshot_tree(&named_dir);
    let named_file_arg = named_file.clone();
    let output = rig.boot_ck_broca("explicit", move |command| {
        command.env("BROCA_CONFIG_PATH", named_file_arg);
    });
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("max_same_account_wait")
            && stderr.contains("integer from 0 through 60")
            && !stderr.contains("tool_results")
            && !stderr.contains("media"),
        "start must read the BROCA_CONFIG_PATH file and refuse its old value: {stderr}"
    );
    assert_eq!(snapshot_tree(&rig.config_home), config_before);
    assert_eq!(snapshot_tree(&named_dir), named_before);
}

#[test]
fn ungated_start_accepts_only_boolean_values_of_the_old_transfer_switch() {
    for (value, expected) in [
        ("true", "max_same_account_wait"),
        ("false", "max_same_account_wait"),
        ("null", "harness_switch"),
        ("1", "harness_switch"),
        (r#""on""#, "harness_switch"),
        ("{}", "harness_switch"),
        ("[]", "harness_switch"),
    ] {
        let rig = Rig::new("transfer-value");
        // A later refusal lets a valid old setting pass without starting a long-lived service.
        let text = format!(r#"{{"harness_switch": {value}, "max_same_account_wait": 61}}"#);
        std::fs::write(rig.service_file(), &text).unwrap();
        let output = rig.boot_ck_broca("transfer-value", |_| {});
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && stderr.contains(expected),
            "{value}: expected {expected}, got {stderr}"
        );
        assert_eq!(std::fs::read_to_string(rig.service_file()).unwrap(), text);
    }
}

/// Without the gate, a start with no `BROCA_CONFIG_PATH` reads the current settings file at
/// `<config home>/cortexkit/broca.jsonc` — the path the service reads — and ignores whatever
/// sits in the former `cortexkit/broca/` folder.
#[test]
fn an_ungated_start_reads_the_service_settings_file_and_ignores_the_former_folder() {
    let rig = Rig::new("service-path");
    std::fs::write(
        rig.service_file(),
        r#"{ "providers": { "typesafe": { "base_url": "ftp://service-file" } } }"#,
    )
    .unwrap();
    std::fs::write(
        rig.former_file(),
        r#"{ "providers": { "typesafe": { "base_url": "ftp://former-file" } } }"#,
    )
    .unwrap();
    let before = snapshot_tree(&rig.config_home);

    let output = rig.boot_ck_broca("ungated-current", |_| {});
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("providers.typesafe.base_url") && stderr.contains("ftp://service-file"),
        "ungated start must read and apply the service path's settings: {stderr}"
    );
    assert!(
        !stderr.contains("former-file"),
        "ungated start must not read the former folder's settings: {stderr}"
    );
    assert_eq!(snapshot_tree(&rig.config_home), before);
}
