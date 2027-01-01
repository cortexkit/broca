use super::{decode_release_reply, wire, Client, HoldRelease, ModelDispatch, ReleaseRequest};

impl Client {
    pub(super) async fn release_after_run(&self, hold: HoldRelease<'_>) -> bool {
        let release = async {
            let (module, names_end, releases_unused) = match hold.issuer {
                Some(issuer) => {
                    let owner = self
                        .exact_owner()
                        .await
                        .filter(|o| o.running && o.issuer == issuer);
                    let names_end = owner.as_ref().is_some_and(|o| o.approves_runs);
                    let releases_unused = owner.is_some_and(|o| o.releases_unused);
                    (issuer.to_owned(), names_end, releases_unused)
                }
                None => {
                    let Ok(owner) = self.owner().await else {
                        return false;
                    };
                    (owner.module, owner.approves_runs, owner.releases_unused)
                }
            };
            let request = release_request(hold, names_end, releases_unused);
            self.call(&module, wire::RELEASE, request, decode_release_reply)
                .await
                .is_ok()
        };
        tokio::time::timeout(self.bound, release)
            .await
            .unwrap_or(false)
    }
}

pub(super) fn release_request(
    hold: HoldRelease<'_>,
    names_end: bool,
    releases_unused: bool,
) -> ReleaseRequest {
    let mut request = ReleaseRequest::new(hold.hold_id);
    if names_end {
        request = request.with_ended_run_id(hold.run_id);
    }
    if releases_unused && hold.dispatch == ModelDispatch::NothingSent {
        request = request.with_nothing_sent();
    }
    request
}

#[test]
fn budget_final_release_names_the_run_only_for_a_declaring_tracker() {
    use super::ReleaseMode;
    let body = |names_end, releases_unused, dispatch| {
        let hold = HoldRelease {
            run_id: "run",
            hold_id: "hold",
            issuer: None,
            mode: ReleaseMode::EndedRun,
            dispatch,
        };
        serde_json::to_string(&release_request(hold, names_end, releases_unused)).unwrap()
    };
    assert_eq!(
        body(false, false, ModelDispatch::NothingSent),
        r#"{"hold_id":"hold"}"#
    );
    let named: serde_json::Value =
        serde_json::from_str(&body(true, false, ModelDispatch::NothingSent)).unwrap();
    assert_eq!(
        named,
        serde_json::json!({"hold_id":"hold","ended_run_id":"run"})
    );
    for dispatch in [ModelDispatch::Sent, ModelDispatch::Unknown] {
        assert_eq!(body(false, true, dispatch), r#"{"hold_id":"hold"}"#);
    }
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body(true, true, ModelDispatch::NothingSent))
            .unwrap(),
        serde_json::json!({"hold_id":"hold","ended_run_id":"run","nothing_sent":true})
    );
}

#[test]
fn budget_unused_release_uses_only_the_selected_owners_registration() {
    use super::{owner, CatalogEntry, ReleaseMode};
    use serde_json::json;
    use subc_protocol::manifest::CapabilityDeclarations;

    let registration = |module, provides: &[&str]| {
        let entry = CatalogEntry::new(module, vec![], vec![]).with_capabilities(Some(
            CapabilityDeclarations {
                provides: provides.iter().map(|name| (*name).into()).collect(),
                requires: vec![],
                must_never_reach: vec![],
            },
        ));
        let mut entry = serde_json::to_value(entry).unwrap();
        entry["state"] = json!("running");
        serde_json::from_value(entry).unwrap()
    };
    let hold = HoldRelease {
        mode: ReleaseMode::EndedRun,
        dispatch: ModelDispatch::NothingSent,
        ..HoldRelease::ordinary("run", "hold")
    };
    for modern in [false, true] {
        let mut capabilities = vec![wire::CONTRACT, wire::BUDGET_RUN_APPROVAL_CAPABILITY];
        if modern {
            capabilities.push(wire::BUDGET_RELEASE_UNUSED_CAPABILITY);
        }
        let selected = owner(&[
            registration("tracker", &capabilities),
            registration("decoy", &[wire::BUDGET_RELEASE_UNUSED_CAPABILITY]),
        ])
        .ok()
        .expect("one running Tracker");
        let bytes = serde_json::to_value(release_request(
            hold,
            selected.approves_runs,
            selected.releases_unused,
        ))
        .unwrap();
        assert_eq!(bytes["ended_run_id"], "run");
        assert_eq!(
            bytes.get("nothing_sent"),
            modern.then_some(json!(true)).as_ref()
        );
    }
}
