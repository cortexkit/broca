use super::{decode_release_reply, wire, Client, ReleaseRequest};

impl Client {
    pub(super) async fn release_after_run(
        &self,
        run_id: &str,
        hold_id: String,
        issuer: Option<&str>,
    ) -> bool {
        let release = async {
            let (module, names_end) = match issuer {
                Some(issuer) => {
                    let names_end = self.exact_owner().await.is_some_and(|owner| {
                        owner.running && owner.issuer == issuer && owner.approves_runs
                    });
                    (issuer.to_owned(), names_end)
                }
                None => {
                    let Ok(owner) = self.owner().await else {
                        return false;
                    };
                    (owner.module, owner.approves_runs)
                }
            };
            let request = release_request(run_id, hold_id, names_end);
            self.call(&module, wire::RELEASE, request, decode_release_reply)
                .await
                .is_ok()
        };
        tokio::time::timeout(self.bound, release)
            .await
            .unwrap_or(false)
    }
}

fn release_request(run_id: &str, hold_id: String, names_end: bool) -> ReleaseRequest {
    let request = ReleaseRequest::new(hold_id);
    if names_end {
        request.with_ended_run_id(run_id)
    } else {
        request
    }
}

#[test]
fn budget_final_release_names_the_run_only_for_a_declaring_tracker() {
    let body = |names_end| {
        serde_json::to_string(&release_request("run", "hold".into(), names_end)).unwrap()
    };
    assert_eq!(body(false), r#"{"hold_id":"hold"}"#);
    let named: serde_json::Value = serde_json::from_str(&body(true)).unwrap();
    assert_eq!(
        named,
        serde_json::json!({"hold_id":"hold","ended_run_id":"run"})
    );
}
