pub(super) async fn after_refreeze() {
    park_at(
        "BROCA_TEST_HOOKS_KEY_SEARCH_REFROZEN_CUT_V1",
        b"replacement admission synced\n",
    )
    .await;
}

pub(super) async fn after_started() {
    park_at(
        "BROCA_TEST_HOOKS_KEY_SEARCH_STARTED_CUT_V1",
        b"replacement admission acknowledged\n",
    )
    .await;
}

pub(in crate::run) async fn after_dispatch_start() {
    park_at(
        "BROCA_TEST_HOOKS_KEY_SEARCH_DISPATCH_CUT_V1",
        b"replacement dispatch boundary synced\n",
    )
    .await;
}

async fn park_at(variable: &str, evidence: &[u8]) {
    if let Some(marker) = std::env::var_os(variable) {
        std::fs::write(marker, evidence).expect("write the key-search cut marker");
        std::future::pending::<()>().await;
    }
}
