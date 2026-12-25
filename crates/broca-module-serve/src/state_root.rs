//! Where broca keeps its durable state -- the session store, the leases and `run-index.db` --
//! resolved ONCE, for every binary that needs it.
//!
//! THE RULE, in order:
//!
//! 1. `BROCA_STATE_ROOT`, when set and non-empty, used exactly as given.
//! 2. `<data home>/cortexkit/broca`, where the data home is `XDG_DATA_HOME`, else (on Windows)
//!    `LOCALAPPDATA` or `USERPROFILE\AppData\Local`, else `HOME/.local/share`. These rungs match
//!    `default_data_home` in the daemon, as checked against the golden in `cortexkit-store-types`.
//! 3. Nothing. If no data home is set or the winning data home is relative, broca refuses to
//!    start rather than store sessions under its working directory. Starting from another
//!    directory could then find an empty history and report success.
//!
//! THE LOCATION IS A CONTRACT WITH ANOTHER MODULE. Astrocyte reads broca's usage straight from
//! `<data home>/cortexkit/broca/run-index.db`, and it cannot tell a missing index from "broca is
//! not installed". A state root anywhere else makes broca's usage vanish from astrocyte without
//! an error on either side, so the default must be exactly this path.
//!
//! A person may move the folder to another drive and leave a link in its place. On macOS and Linux
//! every path through the link works. On Windows broca refuses a link among its private files, so
//! there it uses the folder the link leads to ([`follow_link`]), whose own access list then
//! decides whether it is private.

use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;

/// The variable that selects the state root explicitly.
pub const STATE_ROOT_ENV: &str = "BROCA_STATE_ROOT";

/// Why broca will not start with any state root.
#[derive(Debug)]
pub enum StateRootError {
    /// Neither `BROCA_STATE_ROOT` nor any data-home rung is set.
    Unresolvable,
    /// The data-home rung that won is a relative path.
    RelativeDataHome { var: &'static str, value: PathBuf },
}

impl fmt::Display for StateRootError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unresolvable => {
                let unset = if cfg!(windows) {
                    "XDG_DATA_HOME, LOCALAPPDATA, USERPROFILE and HOME are all unset"
                } else {
                    "XDG_DATA_HOME and HOME are both unset"
                };
                write!(
                    f,
                    "cannot resolve broca's state root: {STATE_ROOT_ENV} is not set and there is no \
                     data home ({unset}). Refusing to start rather than placing broca's state under \
                     a relative path. Set {STATE_ROOT_ENV} to the directory that holds broca's \
                     session store and run index."
                )
            }
            Self::RelativeDataHome { var, value } => write!(
                f,
                "cannot resolve broca's state root: {var} is the relative path {}, which would \
                 place broca's state under whatever directory this process started in. Set {var} to an \
                 absolute path, or set {STATE_ROOT_ENV}.",
                value.display()
            ),
        }
    }
}

impl std::error::Error for StateRootError {}

/// Read one environment variable, treating an EMPTY value as unset, the same way the subc daemon
/// does: an exported-but-empty variable is the shell's normal way to say "not set".
fn non_empty(value: Option<OsString>) -> Option<OsString> {
    value.filter(|v| !v.is_empty())
}

/// The platform data home and the variable that supplied it, or `None` when no rung is set.
///
/// The shared resolver's public API returns a lossy string without the source variable. Use
/// its selection order here to preserve native paths and name a relative path's source in the
/// error. Return `None` instead of guessing `.local/share` if no data-home variable is set.
pub(crate) fn data_home_with(
    env: &impl Fn(&str) -> Option<OsString>,
) -> Option<(PathBuf, &'static str)> {
    if let Some(xdg) = non_empty(env("XDG_DATA_HOME")) {
        return Some((PathBuf::from(xdg), "XDG_DATA_HOME"));
    }
    #[cfg(windows)]
    {
        if let Some(local_app_data) = non_empty(env("LOCALAPPDATA")) {
            return Some((PathBuf::from(local_app_data), "LOCALAPPDATA"));
        }
        if let Some(profile) = non_empty(env("USERPROFILE")) {
            return Some((
                PathBuf::from(profile).join("AppData").join("Local"),
                "USERPROFILE",
            ));
        }
    }
    non_empty(env("HOME")).map(|home| (PathBuf::from(home).join(".local").join("share"), "HOME"))
}

/// Resolve the state root from an environment lookup, without touching the filesystem.
///
/// The lookup is a parameter so every rung is testable with an injected map; mutating the real
/// process environment would race the other tests running in parallel.
pub fn resolve_state_root_with(
    env: impl Fn(&str) -> Option<OsString>,
) -> Result<PathBuf, StateRootError> {
    if let Some(explicit) = non_empty(env(STATE_ROOT_ENV)) {
        return Ok(PathBuf::from(explicit));
    }
    let (data_home, var) = data_home_with(&env).ok_or(StateRootError::Unresolvable)?;
    if !data_home.is_absolute() {
        return Err(StateRootError::RelativeDataHome {
            var,
            value: data_home,
        });
    }
    Ok(data_home.join("cortexkit").join("broca"))
}

/// [`resolve_state_root_with`] against the real process environment, with [`follow_link`].
pub fn resolve_state_root() -> Result<PathBuf, StateRootError> {
    resolve_state_root_with(|key| std::env::var_os(key)).map(follow_link)
}

/// The folder in which the whole text of cut tool results is saved. The tools that open the files
/// look in the data home as well, so `BROCA_STATE_ROOT` doesn't move it. `None` when no absolute data
/// home is set: then nothing is saved.
pub fn output_folder() -> Option<broca_core::saved_output::OutputFolder> {
    let (data_home, _) = data_home_with(&|key| std::env::var_os(key))?;
    broca_core::saved_output::OutputFolder::new(data_home.join("cortexkit"))
        .map_err(|error| {
            tracing::warn!(target: "saved_output", %error, "no whole tool output will be saved");
        })
        .ok()
}

/// The folder `root` leads to when it is a junction or a symbolic link on Windows, or when it
/// doesn't exist yet and the nearest folder above it is one. Otherwise `root` as it is. A link that
/// leads nowhere stays as it is, too, so that the start refuses it instead of making an empty
/// folder, as when the drive it leads to isn't connected.
pub fn follow_link(root: PathBuf) -> PathBuf {
    #[cfg(windows)]
    {
        windows_link::follow(&root).unwrap_or(root)
    }
    #[cfg(not(windows))]
    {
        root
    }
}

#[cfg(windows)]
mod windows_link {
    use std::path::{Path, PathBuf};

    pub(super) fn follow(root: &Path) -> Option<PathBuf> {
        for existing in root.ancestors() {
            let Ok(metadata) = std::fs::symlink_metadata(existing) else {
                continue;
            };
            if !broca_owner_only::is_reparse(&metadata) || !existing.is_dir() {
                return None;
            }
            let target = match std::fs::canonicalize(existing) {
                Ok(target) => without_prefix(target),
                // Some drives can't say where a path ends up. The link itself still can.
                Err(_) => existing.parent()?.join(std::fs::read_link(existing).ok()?),
            };
            return Some(target.join(root.strip_prefix(existing).ok()?));
        }
        None
    }

    /// `\\?\D:\data` as `D:\data`, the spelling people and other programs use, when both name
    /// the same folder.
    fn without_prefix(path: PathBuf) -> PathBuf {
        let Some(text) = path.to_str() else {
            return path;
        };
        let plain = match text.strip_prefix(r"\\?\UNC\") {
            Some(share) => PathBuf::from(format!(r"\\{share}")),
            None => PathBuf::from(text.strip_prefix(r"\\?\").unwrap_or(text)),
        };
        if std::fs::canonicalize(&plain).is_ok_and(|same| same == path) {
            plain
        } else {
            path
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::Path;

    fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<OsString> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |key: &str| map.get(key).map(OsString::from)
    }

    /// An absolute path on the platform running the test. The resolver refuses a relative data
    /// home, and `/xdg` is relative on Windows (no drive), so fixtures are built from this.
    fn abs(tail: &str) -> PathBuf {
        #[cfg(windows)]
        let root = PathBuf::from(r"C:\");
        #[cfg(not(windows))]
        let root = PathBuf::from("/");
        tail.split('/').fold(root, |path, part| path.join(part))
    }

    fn s(path: &std::path::Path) -> String {
        path.to_str().expect("fixture paths are UTF-8").to_owned()
    }

    #[test]
    fn the_variable_wins_over_every_data_home_rung() {
        let (srv, xdg, home) = (s(&abs("srv/broca")), s(&abs("xdg")), s(&abs("home/u")));
        let env = env_of(&[
            (STATE_ROOT_ENV, srv.as_str()),
            ("XDG_DATA_HOME", xdg.as_str()),
            ("HOME", home.as_str()),
        ]);
        assert_eq!(resolve_state_root_with(env).unwrap(), abs("srv/broca"));
    }

    #[test]
    fn xdg_data_home_wins_over_home_when_the_variable_is_unset() {
        let (xdg, home) = (s(&abs("xdg")), s(&abs("home/u")));
        let env = env_of(&[("XDG_DATA_HOME", xdg.as_str()), ("HOME", home.as_str())]);
        assert_eq!(
            resolve_state_root_with(env).unwrap(),
            abs("xdg/cortexkit/broca")
        );
    }

    /// With only HOME set -- the usual host -- the root is exactly where astrocyte reads
    /// `run-index.db`.
    #[test]
    fn home_is_the_last_rung() {
        let home = s(&abs("home/u"));
        let env = env_of(&[("HOME", home.as_str())]);
        assert_eq!(
            resolve_state_root_with(env).unwrap(),
            abs("home/u/.local/share/cortexkit/broca")
        );
    }

    /// An exported-but-empty variable means "not set" and falls through to the next rung,
    /// rather than resolving the state root to the filesystem root or the current directory.
    #[test]
    fn empty_values_fall_through_to_the_next_rung() {
        let home = s(&abs("home/u"));
        let env = env_of(&[
            (STATE_ROOT_ENV, ""),
            ("XDG_DATA_HOME", ""),
            ("HOME", home.as_str()),
        ]);
        assert_eq!(
            resolve_state_root_with(env).unwrap(),
            abs("home/u/.local/share/cortexkit/broca")
        );
    }

    #[test]
    fn no_variable_and_no_home_refuses_by_name() {
        let error = resolve_state_root_with(env_of(&[])).unwrap_err();
        assert!(matches!(error, StateRootError::Unresolvable), "{error:?}");
        let message = error.to_string();
        for name in [STATE_ROOT_ENV, "XDG_DATA_HOME", "HOME"] {
            assert!(message.contains(name), "{message}");
        }
        #[cfg(windows)]
        for name in ["LOCALAPPDATA", "USERPROFILE"] {
            assert!(message.contains(name), "{message}");
        }
    }

    /// A relative data home would put the state root wherever the process happened to start.
    #[test]
    fn a_relative_data_home_refuses_rather_than_resolving_against_the_cwd() {
        let error =
            resolve_state_root_with(env_of(&[("XDG_DATA_HOME", "relative/path")])).unwrap_err();
        assert!(
            matches!(
                &error,
                StateRootError::RelativeDataHome { var: "XDG_DATA_HOME", value }
                    if value == Path::new("relative/path")
            ),
            "{error:?}"
        );
    }

    /// The data-home resolution order matches the golden shipped by cortexkit-store-types 0.2.4 at
    /// `tests/golden/data_home_resolution.json`, vendored byte for byte into this crate.
    /// Refresh the fixture and its SHA-256 when that dependency is bumped, so broca's
    /// state directory stays aligned with the supervisor's resolver.
    #[test]
    fn data_home_rungs_match_the_shared_supervisor_golden() {
        use sha2::{Digest, Sha256};
        let bytes = include_bytes!(
            "../tests/fixtures/cortexkit-store-types-0.2.4/data_home_resolution.json"
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            "7375cf056990f12692dc0e4cdf41a11adcec0c0b1e1e5aa92eefaed6ab502d6c",
            "refresh the cortexkit-store-types fixture and its reviewed SHA-256 together"
        );
        let golden: serde_json::Value =
            serde_json::from_slice(bytes).expect("the shared data-home golden is valid JSON");
        let mut checked = 0;
        for case in golden["cases"].as_array().expect("golden has cases") {
            let platform = case["platform"].as_str().unwrap_or("any");
            let applies = match platform {
                "any" => true,
                "unix" => cfg!(unix),
                "windows" => cfg!(windows),
                _ => false,
            };
            if !applies {
                continue;
            }
            let expect = case["expect"]
                .as_str()
                .expect("every golden case has an expect");
            let pairs: Vec<(String, String)> = case["env"]
                .as_object()
                .expect("golden env is an object")
                .iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                .collect();
            let env = move |key: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| k == key)
                    .map(|(_, v)| OsString::from(v))
            };
            let name = case["name"].as_str().unwrap_or("?");
            match data_home_with(&env) {
                Some((path, _)) => assert_eq!(path, PathBuf::from(expect), "golden row {name}"),
                // When no data-home variable is set, broca refuses instead of using the
                // daemon's relative `.local/share` fallback.
                None => assert_eq!(
                    expect,
                    Path::new(".local").join("share").to_string_lossy(),
                    "golden row {name}: only the relative fallback may resolve to nothing"
                ),
            }
            checked += 1;
        }
        assert_eq!(checked, if cfg!(windows) { 9 } else { 6 });
    }
}
