use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

use cortexkit_doctor::runner::{self, Options};
use cortexkit_doctor::{CheckOutput, FindingId, Mode};
use cortexkit_doctor_conformance::{Adapter, Outcome};

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let root = broca_test_support::scratch_root().join(format!(
            "broca-doctor-integration-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("data")).unwrap();
        std::fs::create_dir_all(root.join("config")).unwrap();
        Self { root }
    }

    fn data(&self) -> PathBuf {
        self.root.join("data")
    }

    fn config(&self) -> PathBuf {
        self.root.join("config")
    }

    fn state(&self) -> PathBuf {
        self.data().join("cortexkit/broca")
    }

    fn options(&self) -> Options {
        Options::new()
            .with_data_home(self.data())
            .with_config_home(self.config())
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[test]
fn doctor_dispatches_before_startup_and_ignores_explicit_store_overrides() {
    let fixture = Fixture::new("dispatch");
    let outside = fixture.root.join("outside-state");
    let output = Command::new(env!("CARGO_BIN_EXE_ck-broca"))
        .args(["doctor", "check", "--json"])
        .env_clear()
        .env("XDG_DATA_HOME", fixture.data())
        .env("XDG_CONFIG_HOME", fixture.config())
        .env("BROCA_STATE_ROOT", &outside)
        .env("BROCA_CONFIG_PATH", fixture.root.join("missing-settings"))
        // A launch-nonce read here would fail before doctor; dispatch must precede that handoff.
        .env("SUBC_LAUNCH_NONCE_FD", "3")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let decoded = CheckOutput::decode(&output.stdout).unwrap();
    assert!(decoded
        .findings()
        .iter()
        .any(|finding| finding.id().as_str() == "state.not_initialized"));
    assert!(!fixture.state().exists());
    assert!(!outside.exists());
}

#[test]
fn full_check_leaves_both_homes_byte_for_byte_unchanged_with_live_wal_stores() {
    let fixture = Fixture::new("wal-read-only");
    let state = fixture.state();
    std::fs::create_dir_all(&state).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let database = state.join("run-index.db");
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE fixture (id INTEGER PRIMARY KEY, body TEXT);
             INSERT INTO fixture (body) VALUES ('committed in WAL');",
        )
        .unwrap();
    assert!(state.join("run-index.db-wal").exists());
    assert!(state.join("run-index.db-shm").exists());
    let before = snapshot_pair(fixture.data(), fixture.config()).unwrap();
    let output = runner::check(
        env!("CARGO_BIN_EXE_ck-broca"),
        Mode::Full,
        &fixture.options(),
    )
    .unwrap();
    assert!(output
        .findings()
        .iter()
        .any(|finding| finding.id().as_str() == "store.in_use"));
    let after = snapshot_pair(fixture.data(), fixture.config()).unwrap();
    assert_eq!(before, after);
    drop(connection);
}

#[derive(Debug, PartialEq, Eq)]
enum SnapshotEntry {
    Directory,
    File(Vec<u8>),
    #[cfg(unix)]
    Symlink(std::ffi::OsString),
}

fn snapshot_pair(data: PathBuf, config: PathBuf) -> io::Result<BTreeMap<String, SnapshotEntry>> {
    let mut entries = BTreeMap::new();
    for (label, root) in [("data", data), ("config", config)] {
        snapshot(&root, &root, label, &mut entries)?;
    }
    Ok(entries)
}

fn snapshot(
    root: &Path,
    path: &Path,
    prefix: &str,
    entries: &mut BTreeMap<String, SnapshotEntry>,
) -> io::Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    let relative = path.strip_prefix(root).unwrap();
    let name = format!("{prefix}/{}", relative.to_string_lossy());
    if metadata.file_type().is_symlink() {
        #[cfg(unix)]
        entries.insert(
            name,
            SnapshotEntry::Symlink(std::fs::read_link(path)?.into_os_string()),
        );
        return Ok(());
    }
    if metadata.is_dir() {
        entries.insert(name, SnapshotEntry::Directory);
        for entry in std::fs::read_dir(path)? {
            snapshot(root, &entry?.path(), prefix, entries)?;
        }
    } else if metadata.is_file() {
        entries.insert(name, SnapshotEntry::File(std::fs::read(path)?));
    }
    Ok(())
}

struct BrocaAdapter {
    program: PathBuf,
    quick: FindingId,
    full: FindingId,
}

impl BrocaAdapter {
    fn new() -> Self {
        Self {
            program: env!("CARGO_BIN_EXE_ck-broca").into(),
            quick: FindingId::new("permissions.not_owner_only").unwrap(),
            full: FindingId::new("permissions.files_not_owner_only").unwrap(),
        }
    }
}

impl Adapter for BrocaAdapter {
    fn program(&self) -> &Path {
        &self.program
    }

    fn seed(&mut self, data: &Path, config: &Path) -> io::Result<()> {
        let state = data.join("cortexkit/broca");
        let deep = state.join("sessions/example/deep-private-data");
        std::fs::create_dir_all(deep.parent().unwrap())?;
        std::fs::write(&deep, b"representative session bytes")?;
        let settings = config.join("cortexkit/broca.jsonc");
        std::fs::create_dir_all(settings.parent().unwrap())?;
        std::fs::write(&settings, b"{}")?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for directory in [state.join("sessions"), state.join("sessions/example")] {
                std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))?;
            }
            std::fs::set_permissions(&deep, std::fs::Permissions::from_mode(0o644))?;
            std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o755))?;
            std::fs::set_permissions(&settings, std::fs::Permissions::from_mode(0o600))?;
        }
        #[cfg(windows)]
        {
            broca_owner_only::test_support::broaden(&deep);
            broca_owner_only::test_support::broaden(&state);
        }
        Ok(())
    }

    fn fixable_id(&self) -> Option<&FindingId> {
        Some(&self.quick)
    }

    fn full_fixable_id(&self) -> Option<&FindingId> {
        Some(&self.full)
    }

    fn non_prompting(&self) -> bool {
        true
    }
}

/// The workspace crates in `broca-module-serve`'s non-optional normal-dependency closure.
/// Both shipped programs (`ck-broca` and `broca-session`) are binaries of `broca-module-serve`,
/// so these are the crates whose log lines they can emit. Deriving the set from Cargo's own
/// metadata means a workspace crate added as a normal dependency is scanned without anyone
/// remembering to edit a list here.
fn manifest_crate_dirs(metadata: &serde_json::Value) -> Vec<(String, PathBuf)> {
    use std::collections::{BTreeMap, BTreeSet};

    let packages: BTreeMap<String, &serde_json::Value> = metadata["packages"]
        .as_array()
        .expect("cargo metadata packages")
        .iter()
        .map(|pkg| (pkg["id"].as_str().unwrap().to_owned(), pkg))
        .collect();
    let workspace_ids: BTreeSet<String> = metadata["workspace_members"]
        .as_array()
        .expect("cargo metadata workspace_members")
        .iter()
        .map(|id| id.as_str().unwrap().to_owned())
        .collect();
    let resolve: BTreeMap<String, &serde_json::Value> = metadata["resolve"]["nodes"]
        .as_array()
        .expect("cargo metadata resolve.nodes")
        .iter()
        .map(|node| (node["id"].as_str().unwrap().to_owned(), node))
        .collect();

    let root_id = packages
        .values()
        .find(|pkg| {
            pkg["name"] == "broca-module-serve"
                && workspace_ids.contains(pkg["id"].as_str().unwrap())
        })
        .expect("broca-module-serve is a workspace package")["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let mut visited = BTreeSet::new();
    let mut stack = vec![root_id];
    while let Some(current) = stack.pop() {
        if !visited.insert(current.clone()) {
            continue;
        }
        let pkg = packages[&current];
        let node = resolve
            .get(&current)
            .expect("workspace package in resolve graph");
        for dep in node["deps"].as_array().expect("resolve deps") {
            let dep_id = dep["pkg"].as_str().unwrap();
            if !workspace_ids.contains(dep_id) {
                continue;
            }
            let extern_name = dep["name"].as_str().unwrap_or_default();
            let normal_decl = pkg["dependencies"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|decl| {
                    let lib_name = decl["rename"]
                        .as_str()
                        .or_else(|| decl["name"].as_str())
                        .unwrap_or_default();
                    lib_name.replace('-', "_") == extern_name
                        && matches!(decl["kind"].as_str(), None | Some("normal"))
                        && !decl["optional"].as_bool().unwrap_or(false)
                });
            let normal_kind = dep["dep_kinds"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|kind| kind["kind"].is_null() || kind["kind"] == "normal");
            if normal_decl && normal_kind {
                stack.push(dep_id.to_owned());
            }
        }
    }

    let mut crates: Vec<(String, PathBuf)> = visited
        .iter()
        .map(|id| {
            let pkg = &packages[id];
            let manifest = PathBuf::from(pkg["manifest_path"].as_str().unwrap());
            (
                pkg["name"].as_str().unwrap().to_owned(),
                manifest.parent().unwrap().to_path_buf(),
            )
        })
        .collect();
    crates.sort_by(|a, b| a.0.cmp(&b.0));
    crates
}

/// Pinned sorted names of the normal-dependency closure of `broca-module-serve`.
const EXPECTED_MANIFEST_CRATES: &[&str] = &[
    "broca-catalog",
    "broca-ck",
    "broca-core",
    "broca-diagnostics",
    "broca-fetch-plan",
    "broca-memory-relief",
    "broca-module",
    "broca-module-serve",
    "broca-neutral",
    "broca-owner-only",
    "broca-protocol",
    "broca-provider",
    "broca-records",
    "broca-session-loop",
    "broca-session-store",
    "broca-store",
    "broca-subc",
    "broca-wire",
    "ck-session-import",
];

/// The same comparison as `scripts/doctor-manifest.py --check`, run in this process.
/// Launching that command from a test rebuilt the crate under another feature set, which took
/// longer than the test timeout on a Windows CI runner. The generator itself only asks
/// `cargo metadata` for the targets and scans their source.
#[test]
fn doctor_log_manifest_passes_the_pinned_generators_check() {
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let stored_bytes = std::fs::read(crate_dir.join("doctor-manifest.json")).unwrap();
    let stored = cortexkit_doctor::Manifest::decode(&stored_bytes).unwrap();
    let metadata = cortexkit_log_manifest::ManifestMetadata::new(
        cortexkit_doctor::ModuleId::new("broca").unwrap(),
        "https://github.com/cortexkit/broca",
        vec![cortexkit_doctor::LogSource::new("logs/broca.*.log").unwrap()],
    );
    let stored_metadata = cortexkit_log_manifest::ManifestMetadata::new(
        stored.module_id().clone(),
        stored.repository(),
        stored.logs().to_vec(),
    );
    assert_eq!(
        stored_metadata, metadata,
        "doctor-manifest.json names another module, repository or log glob"
    );
    let cargo_metadata = Command::new(env!("CARGO"))
        .current_dir(crate_dir)
        .args(["metadata", "--format-version", "1", "--locked", "--offline"])
        .output()
        .expect("run cargo metadata");
    assert!(cargo_metadata.status.success(), "{cargo_metadata:?}");
    let cargo_metadata: serde_json::Value = serde_json::from_slice(&cargo_metadata.stdout).unwrap();
    let crate_list = manifest_crate_dirs(&cargo_metadata);
    let crate_names: Vec<&str> = crate_list.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        crate_names,
        EXPECTED_MANIFEST_CRATES,
        "the workspace normal-dependency closure of broca-module-serve changed; update \
         EXPECTED_MANIFEST_CRATES if intended and regenerate with `python3 scripts/doctor-manifest.py`"
    );
    let crate_dirs: Vec<PathBuf> = crate_list.into_iter().map(|(_, dir)| dir).collect();
    let (generated, diagnostics) = cortexkit_log_manifest::generate_many(&crate_dirs, &metadata)
        .unwrap_or_else(|err| panic!("{err}: {:?}", err.diagnostics()));
    for diagnostic in &diagnostics {
        eprintln!("{diagnostic}");
    }
    let generated_bytes = generated.to_canonical_bytes().unwrap();
    assert!(
        generated_bytes.len() < cortexkit_doctor::MAX_OUTPUT_BYTES,
        "doctor-manifest.json exceeds the {}-byte output limit",
        cortexkit_doctor::MAX_OUTPUT_BYTES
    );
    assert!(
        generated_bytes == stored_bytes,
        "doctor-manifest.json is stale, not canonical, or skipped call sites differ; from the \
         repository root regenerate it with `python3 scripts/doctor-manifest.py`"
    );
}

#[test]
fn cortexkit_doctor_conformance() {
    let results = cortexkit_doctor_conformance::run(&mut BrocaAdapter::new());
    for result in &results {
        println!("{}: {:?}", result.name, result.outcome);
    }
    // Pin the rule names, not only their count: a renamed rule (fix.no_terminal became
    // fix.no_presence_prompt when the helper stopped accepting a typed confirmation) must show up
    // here as a deliberate change rather than pass silently under the same total.
    let mut names: Vec<&str> = results.iter().map(|result| result.name).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "check.full",
            "check.read_only",
            "cli.help",
            "fix.full_recheck",
            "fix.module_running",
            "fix.no_change_on_refusal",
            "fix.no_presence_prompt",
            "fix.stale_digest",
            "manifest.digest",
            "manifest.valid",
            "output.valid",
        ]
    );
    for result in results {
        match result.name {
            // This module deliberately has no finding whose approved plan requires a stop.
            "fix.module_running" => assert_eq!(
                result.outcome,
                Outcome::Skipped {
                    reason: "missing_adapter_input"
                }
            ),
            _ => assert_eq!(
                result.outcome,
                Outcome::Passed,
                "{} did not pass",
                result.name
            ),
        }
    }
}
