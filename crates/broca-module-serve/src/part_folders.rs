//! Where other modules keep sealed parts of chats on this computer.
//!
//! A session's head names an earlier part of its chat by the store that holds it, never by a
//! path. This is the one place that turns such a name into a folder. Parts of this module's own
//! store need none: the runtime reads them where its sessions are.

use std::ffi::OsString;
use std::path::Path;

use broca_module::chat_parts::PartFolder;

/// Each store's name, and its folder under the CortexKit data folder.
const STORES: &[(&str, &[&str])] = &[("thalamus-harness", &["thalamus-harness", "closed-history"])];

/// The folders this process reads parts from. Whether they exist isn't checked: a part in a
/// folder that isn't there is missing, and that is an answer to the read that asks for it.
/// Without a data home there are none, as when it is a relative path, which would lie wherever
/// the process started.
pub fn part_folders() -> Vec<PartFolder> {
    part_folders_with(|key| std::env::var_os(key))
}

fn part_folders_with(env: impl Fn(&str) -> Option<OsString>) -> Vec<PartFolder> {
    let Some((data_home, _)) =
        crate::state_root::data_home_with(&env).filter(|(home, _)| home.is_absolute())
    else {
        return Vec::new();
    };
    let shared = data_home.join("cortexkit");
    let folder = |(store, path): &(&'static str, &[&str])| PartFolder {
        store,
        root: path
            .iter()
            .fold(shared.clone(), |at, name| at.join(Path::new(name))),
    };
    STORES.iter().map(folder).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root() -> std::path::PathBuf {
        #[cfg(windows)]
        let root = std::path::PathBuf::from(r"C:\\data");
        #[cfg(not(windows))]
        let root = std::path::PathBuf::from("/data");
        root
    }

    /// The folder is the data home's, wherever that is on this system, and a data home that says
    /// nothing certain gives none.
    #[test]
    fn a_stores_folder_lies_in_the_data_home() {
        let only = |name: &'static str, value: std::path::PathBuf| {
            part_folders_with(move |key| (key == name).then(|| value.clone().into_os_string()))
        };
        let expected = |shared: std::path::PathBuf| {
            vec![PartFolder {
                store: "thalamus-harness",
                root: shared
                    .join("cortexkit")
                    .join("thalamus-harness")
                    .join("closed-history"),
            }]
        };
        assert_eq!(only("XDG_DATA_HOME", root()), expected(root()));
        assert_eq!(
            only("HOME", root()),
            expected(root().join(".local").join("share"))
        );
        #[cfg(windows)]
        assert_eq!(only("LOCALAPPDATA", root()), expected(root()));
        assert_eq!(only("XDG_DATA_HOME", "data".into()), Vec::new());
        assert_eq!(only("NOTHING", root()), Vec::new());
    }
}
