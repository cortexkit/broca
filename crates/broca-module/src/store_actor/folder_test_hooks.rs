use std::path::{Path, PathBuf};
use std::time::Duration;

pub const CONTROL_ROOT: &str = "BROCA_TEST_HOOKS_FOLDER_CONTROLS_V1";
pub const SILENT: &str = "observe-unavailable";

#[derive(Clone, Copy)]
pub enum Hold {
    AfterCheck,
    BeforeDequeue,
}

impl Hold {
    pub fn file(self) -> &'static str {
        match self {
            Self::AfterCheck => "after-folder-check",
            Self::BeforeDequeue => "before-dequeued-folder-check",
        }
    }
}

fn control(session: &str, file: &str) -> Option<PathBuf> {
    let name = Path::new(session).file_name()?.to_str()?;
    if name != session {
        return None;
    }
    Some(
        PathBuf::from(std::env::var_os(CONTROL_ROOT)?)
            .join(name)
            .join(file),
    )
}

pub async fn observes_unavailable(session: &str) -> bool {
    match control(session, SILENT) {
        Some(path) => tokio::fs::try_exists(path).await.unwrap_or(false),
        None => false,
    }
}

pub(super) async fn hold(session: &str, at: Hold) {
    let Some(path) = control(session, at.file()) else {
        return;
    };
    if !tokio::fs::try_exists(&path).await.unwrap_or(false) {
        return;
    }
    // The trigger remains in place until the test releases this exact checkpoint.
    // Routing and head reads do not consult it.
    if tokio::fs::write(path.with_extension("arrived"), [])
        .await
        .is_err()
    {
        return;
    }
    while tokio::fs::try_exists(&path).await.unwrap_or(false) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
