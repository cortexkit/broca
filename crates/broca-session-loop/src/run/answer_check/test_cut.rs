use std::path::PathBuf;

pub(super) async fn hold(point: &str) {
    let Some(dir) = std::env::var_os("BROCA_TEST_ANSWER_CHECK_CUTS") else {
        return;
    };
    let path = PathBuf::from(dir).join(point);
    // Rename the trigger file both to report reaching the cut and to let a restart pass through.
    if std::fs::rename(&path, path.with_extension("reached")).is_ok() {
        std::future::pending::<()>().await;
    }
}
