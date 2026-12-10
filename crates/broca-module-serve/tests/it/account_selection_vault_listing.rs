use std::sync::atomic::Ordering;

use broca_module_serve::client::SendOutcome;
use broca_session_store::record::Record;
use serde_json::json;
use tokio::sync::{watch, Notify};

use super::{assert_golden_file, session_client, spec, Rig};

/// Park every startup listing reply until the fixture has seen a send refused while cold.
#[derive(Default)]
pub(super) struct HeldListing {
    requested: Notify,
    release: watch::Sender<bool>,
}

impl HeldListing {
    pub(super) async fn hold_reply(&self) {
        self.requested.notify_one();
        self.release
            .subscribe()
            .wait_for(|ready| *ready)
            .await
            .unwrap();
    }

    async fn assert_cold_send_then_release(&self, rig: &Rig) {
        let refusal = rig
            .raw_send_once(
                "before-vault-listing",
                "send-before-vault-listing",
                json!({"model": {"provider": "xai", "model": "grok-4.7"}}),
            )
            .await
            .expect_err("a send before the vault has replied must be refused");
        assert_eq!(refusal["code"], "transient", "{refusal}");
        assert_eq!(
            refusal["detail"]["cause"], "credentials_unavailable",
            "{refusal}"
        );
        // The cold send can kick off the refresh if broca's boot attempt didn't reach the vault.
        broca_test_support::wait_for(
            "broca to request its held vault listing",
            self.requested.notified(),
            || rig.log_diagnostics("startup"),
        )
        .await;
        self.release.send_replace(true);
    }
}

pub(super) async fn billing_exhausted_xai_status() {
    let rig = Rig::start_with_vault(|vault| vault.held_listing = Some(HeldListing::default()))
        .await
        .expect("the billing-exhausted golden requires the real daemon");
    rig.upstream
        .billing_exhausted_xai
        .store(true, Ordering::SeqCst);
    rig.vault
        .account_ids
        .lock()
        .unwrap()
        .insert("apikey:xai".into(), "acct-x".into());
    let client = rig.client("billing-exhausted-xai").await;
    let mut xai_spec = spec("send-billing-exhausted-xai", None);
    xai_spec.provider = "xai";
    xai_spec.model = "grok-4.7";
    let run_id = match session_client::send(&client, xai_spec).await.expect("send") {
        SendOutcome::Active { run_id } | SendOutcome::Finished { run_id, .. } => run_id,
        other => panic!("unexpected send outcome {other:?}"),
    };
    let frames = rig.finished("billing-exhausted-xai").await;
    assert_eq!(
        frames
            .iter()
            .filter(|frame| matches!(frame.record, Record::Attempt(_)))
            .count(),
        1
    );
    let status = broca_test_support::wait_until(
        "billing_exhausted_xai_status_matches_golden_through_real_serve: run status",
        || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Error { .. }) {
                Ok(status)
            } else {
                Err(format!("{status:?}"))
            }
        },
    )
    .await;
    let value = serde_json::to_value(&status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "permanent");
    assert_eq!(value["error"]["provider_code"], "billing_exhausted");
    assert_eq!(value["error"]["status"], 403);
    assert_eq!(value["error"]["account_ref"], "acct-x");
    assert_eq!(value["error"]["credential_id"], "apikey:xai");
    assert_eq!(value["retries_used"], 0);
    assert_golden_file(
        &serde_json::to_vec(&status).unwrap(),
        "run_status.billing_exhausted_xai.json",
    );
}

impl Rig {
    pub(super) async fn wait_for_account_listing(&self) {
        if let Some(hold) = &self.vault.held_listing {
            hold.assert_cold_send_then_release(self).await;
        }
        // The daemon can accept a route bind before broca has cached the listing needed for
        // admission. `role.describe {serves: true}` lists the `broca` harness under
        // `serves.harnesses` only once broca has that listing, so its presence is the signal.
        broca_test_support::wait_until("broca to cache the vault credential listing", || async {
            let params = json!({"serves": true});
            let reply = self
                .raw_request("vault-listing-readiness", "role.describe", params)
                .await;
            match reply {
                Ok(describe) if describe["serves"]["harnesses"]["broca"].is_array() => Ok(()),
                other => Err(format!("{other:?}\n{}", self.log_diagnostics("startup"))),
            }
        })
        .await;
    }
}
