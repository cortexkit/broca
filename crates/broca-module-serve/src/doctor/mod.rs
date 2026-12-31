//! On-disk diagnostics for `doctor/v1`.
//!
//! The callbacks in this module run before normal startup. They resolve the same two homes as
//! startup, but deliberately do not honor the file-override variables: the doctor runner supplies
//! only XDG homes, and a check must never wander into an older or unrelated store.

#[cfg(debug_assertions)]
use std::ffi::OsStr;
use std::ffi::OsString;
use std::process::ExitCode;
#[cfg(debug_assertions)]
use std::sync::Arc;

use broca_module_serve::store_replacement::{doctor_restore, DoctorMarker};
use cortexkit_doctor::module::{CheckError, FixOutcome, PreflightError};
use cortexkit_doctor::{Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, Severity};

mod catalog;
mod disk;
mod kept_returns;
mod permissions;
mod replaced;
mod settings_check;
mod state;
mod stores;
mod writable;

const MANIFEST: &str = include_str!("../../doctor-manifest.json");

pub fn run(args: &[OsString]) -> ExitCode {
    // `cortexkit-doctor-conformance` sets these variables only for fix invocations in a debug test
    // build. Keeping the entire branch behind debug_assertions leaves neither the marker nor the
    // injected presence function in a release artifact; production uses the operating system's
    // real prompt.
    #[cfg(debug_assertions)]
    if std::env::var_os("CORTEXKIT_DOCTOR_CONFORMANCE").as_deref() == Some(OsStr::new("1"))
        && std::env::var_os("CORTEXKIT_DOCTOR_TEST_PRESENCE").as_deref()
            == Some(OsStr::new("no_presence"))
    {
        let hooks = cortexkit_doctor::module::Hooks {
            presence: Arc::new(|_, _| cortexkit_doctor::module::Outcome::NoPresence),
            ..Default::default()
        };
        return cortexkit_doctor::module::run_with(args, check, preflight, apply, MANIFEST, hooks);
    }
    cortexkit_doctor::module::run(args, check, preflight, apply, MANIFEST)
}

fn check(mode: Mode) -> Result<Vec<Finding>, CheckError> {
    check_with_env(mode, |key| match key {
        "XDG_DATA_HOME" | "XDG_CONFIG_HOME" | "HOME" | "LOCALAPPDATA" | "APPDATA"
        | "USERPROFILE" => std::env::var_os(key),
        // Explicit paths are startup-only inputs. In particular BROCA_STATE_ROOT and
        // BROCA_CONFIG_PATH must not redirect a doctor process outside the supplied homes.
        _ => None,
    })
}

fn check_with_env(
    mode: Mode,
    env: impl Fn(&str) -> Option<OsString>,
) -> Result<Vec<Finding>, CheckError> {
    let state_root = broca_module_serve::state_root::resolve_state_root_with(&env)
        .map(broca_module_serve::state_root::follow_link)
        .map_err(|_| CheckError)?;
    let settings_file = managed_settings_file(&env)?;
    let root_exists = match std::fs::symlink_metadata(&state_root) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => return Err(CheckError),
    };
    let marker = if root_exists {
        doctor_restore(&state_root)
    } else {
        Ok(None)
    };
    // A chat restore and its Undo both keep a marker while the stores can be
    // between versions. An unreadable marker cannot rule out that state.
    let blocked = match marker {
        Ok(Some(DoctorMarker::Restore)) => Some(state::restore_unfinished()),
        Ok(Some(DoctorMarker::Unreadable)) => Some(state::marker_unreadable()),
        _ => None,
    };
    if let Some(blocked) = blocked {
        let mut findings = vec![blocked];
        findings.extend(kept_returns::checks(&state_root));
        return Ok(findings);
    }

    let not_writable = writable::checks(&state_root, root_exists)?;
    if !not_writable.is_empty() {
        // The other checks read what may be closed to this user, and one that can't read fails
        // the whole answer, which would hide the finding that explains it.
        return Ok(not_writable);
    }
    let mut findings = state::checks(
        &state_root,
        root_exists,
        marker.map_err(|_| CheckError)? == Some(DoctorMarker::UnsupportedFormat),
    )?;
    findings.extend(replaced::checks(&state_root, root_exists)?);
    if root_exists {
        findings.extend(kept_returns::checks(&state_root));
    }
    findings.extend(settings_check::checks(&settings_file)?);
    findings.extend(catalog::checks(&state_root));
    findings.extend(disk::checks(&state_root, root_exists)?);
    findings.extend(permissions::quick_checks(&state_root, &settings_file)?);
    if mode == Mode::Full {
        findings.extend(stores::checks(&state_root));
        findings.extend(permissions::full_checks(&state_root)?);
    } else {
        findings.extend(stores::decision_check(&state_root));
    }
    Ok(findings)
}

/// The managed settings file is a sibling of the module's config directory, not a file inside
/// it. Resolve through the same injected environment as every other doctor path; the startup
/// helper reads the process environment and therefore is not suitable here.
fn managed_settings_file(
    env: impl Fn(&str) -> Option<OsString>,
) -> Result<std::path::PathBuf, CheckError> {
    let module_dir = match broca_module_serve::config_home::config_home_with(env) {
        broca_module_serve::config_home::ConfigHome::Resolved { path, .. } => path,
        broca_module_serve::config_home::ConfigHome::Unresolvable => return Err(CheckError),
    };
    let cortexkit = module_dir
        .parent()
        .expect("config_home_with appends cortexkit/broca");
    Ok(cortexkit.join("broca.jsonc"))
}

fn preflight(_finding: &Finding) -> Result<(), PreflightError> {
    // Both plans only narrow discretionary access and are safe beside a running module. Each
    // target is opened again at apply time; no store lease or process stop is needed.
    Ok(())
}

fn apply(finding: Finding) -> FixOutcome {
    match permissions::apply(&finding) {
        Ok(changed) => FixOutcome::fixed(vec![count("n_changed", changed)])
            .expect("fixed permission evidence is valid"),
        Err(()) => FixOutcome::failed("permissions_failed", Vec::new())
            .expect("the fixed failure code is valid"),
    }
}

fn finding(id: &str, severity: Severity, summary: &str, evidence: Vec<Evidence>) -> Finding {
    Finding::new(
        FindingId::new(id).expect("doctor finding ids are fixed valid strings"),
        severity,
        summary,
        evidence,
        Fix::none(false),
    )
    .expect("fixed doctor findings are valid")
}

fn safe_finding(
    id: &str,
    summary: &str,
    evidence: Vec<Evidence>,
    step: &str,
    timeout_ms: u64,
) -> Finding {
    let id = FindingId::new(id).expect("doctor finding ids are fixed valid strings");
    let fix = Fix::safe(&id, false, vec![step.to_owned()], timeout_ms)
        .expect("the fixed permission plan is valid");
    Finding::new(id, Severity::Warning, summary, evidence, fix)
        .expect("fixed doctor findings are valid")
}

fn count(name: &str, value: u64) -> Evidence {
    Evidence::new(name, EvidenceValue::Count(value)).expect("count evidence is valid")
}

fn bytes(name: &str, value: u64) -> Evidence {
    Evidence::new(name, EvidenceValue::Bytes(value)).expect("byte evidence is valid")
}

fn code(name: &str, value: &str) -> Option<Evidence> {
    Evidence::new(name, EvidenceValue::Code(value.to_owned())).ok()
}

#[cfg(test)]
fn check_at(data: &std::path::Path, config: &std::path::Path, mode: Mode) -> Vec<Finding> {
    check_with_env(mode, |key| match key {
        "XDG_DATA_HOME" => Some(data.as_os_str().to_owned()),
        "XDG_CONFIG_HOME" => Some(config.as_os_str().to_owned()),
        _ => None,
    })
    .expect("test homes resolve")
}

#[cfg(test)]
pub(crate) fn has(findings: &[Finding], id: &str) -> bool {
    findings.iter().any(|finding| finding.id().as_str() == id)
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) struct Fixture {
        pub(crate) root: std::path::PathBuf,
    }

    impl Fixture {
        pub(crate) fn new(name: &str) -> Self {
            let root = broca_test_support::scratch_root().join(format!(
                "broca-doctor-{name}-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(root.join("data")).unwrap();
            std::fs::create_dir_all(root.join("config")).unwrap();
            Self { root }
        }

        pub(crate) fn data(&self) -> std::path::PathBuf {
            self.root.join("data")
        }

        pub(crate) fn config(&self) -> std::path::PathBuf {
            self.root.join("config")
        }

        pub(crate) fn state(&self) -> std::path::PathBuf {
            self.data().join("cortexkit/broca")
        }

        pub(crate) fn settings(&self) -> std::path::PathBuf {
            self.config().join("cortexkit/broca.jsonc")
        }

        pub(crate) fn check(&self, mode: Mode) -> Vec<Finding> {
            check_at(&self.data(), &self.config(), mode)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn embedded_manifest_is_canonical_and_has_brocas_log_source() {
        let decoded = cortexkit_doctor::Manifest::decode(MANIFEST.as_bytes()).unwrap();
        assert_eq!(decoded.module_id().as_str(), "broca");
        assert_eq!(decoded.repository(), "https://github.com/cortexkit/broca");
        assert_eq!(decoded.logs().len(), 1);
        assert_eq!(decoded.logs()[0].glob(), "logs/broca.*.log");
        assert_eq!(decoded.to_canonical_bytes().unwrap(), MANIFEST.as_bytes());
    }
}
