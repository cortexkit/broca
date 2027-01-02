//! Change the payer by replacing the real service, not the live runner.

use super::{
    billing_fixture, billing_report, billing_scopes, held_late_results::DaemonUpgradeRig,
    routed_accounts, BrocaSubject, HarnessError, Live, PathBuf, OWNER_MODULE,
};
use cortexkit_role_llm_runner_conformance::BillingScope;

pub(super) fn for_session(session: &str) -> Option<DaemonUpgradeRig> {
    if !billing_report::needs_upgrade(session) {
        return None;
    }
    let binary = PathBuf::from(std::env::var_os(billing_report::UPGRADE_ENV)?);
    assert!(
        binary.is_file(),
        "{} must name an operator-enabled service test build: {binary:?}",
        billing_report::UPGRADE_ENV
    );
    Some(DaemonUpgradeRig::from_binary('b', &binary, false, false))
}

pub(super) struct Peers {
    tools: tokio::task::JoinHandle<()>,
    _routing: routed_accounts::Services,
    _billing: billing_fixture::Services,
}

impl Drop for Peers {
    fn drop(&mut self) {
        self.tools.abort();
    }
}

pub(super) async fn replace_service(
    subject: &BrocaSubject,
    live: &Live,
    fixture: &billing_fixture::Fixture,
    upgrade: &DaemonUpgradeRig,
    scope: BillingScope,
) -> Result<(), HarnessError> {
    let fail = |error: std::io::Error| {
        HarnessError::new(format!("preparing a new billing owner connection: {error}"))
    };
    let original = live.recorded_broca()?;
    let owner_nonce = std::fs::read_to_string(&live.owner_nonce).map_err(fail)?;
    let root = live.state_root.parent().unwrap();
    for (module, file) in [
        (OWNER_MODULE, "owner"),
        (billing_scopes::PARENT_MODULE, "parent"),
    ] {
        upgrade.owner_enabled(live, module, false).await?;
        billing_scopes::clear_owner_control(root, file)?;
        match std::fs::remove_file(root.join(format!("{file}-scope-events.jsonl"))) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(fail(error)),
        }
    }
    let receipt = upgrade.unfrozen_upgrade(live).await?;
    let resumed = live.recorded_broca()?;
    if (original.pid, original.start_time) != (resumed.pid, resumed.start_time) {
        return Err(HarnessError::new(
            "the daemon upgrade replaced the billing runner",
        ));
    }
    let routing = routed_accounts::register(
        &live.connection_file,
        subject.shared.clone(),
        &fixture.session,
        &subject.model_url,
    )
    .await?;
    for module in [OWNER_MODULE, billing_scopes::PARENT_MODULE] {
        upgrade.owner_enabled(live, module, true).await?;
    }
    // Neither owner has a polling table. The first sync is the explicit replacement below,
    // and attach verifies the new stamp over scope.describe before this call returns.
    let billing = fixture
        .attach(root, &live.connection_file, Some(scope))
        .await?;
    upgrade.rebind_owner(live, &owner_nonce, &receipt).await;
    let tools = subject.start_tool_provider(&live.connection_file).await?;
    *live.billing_after_upgrade.lock().await = Some(Peers {
        tools,
        _routing: routing,
        _billing: billing,
    });
    Ok(())
}
