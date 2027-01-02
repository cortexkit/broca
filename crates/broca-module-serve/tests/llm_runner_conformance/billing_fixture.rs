use super::{
    billing_budget, billing_observe,
    billing_scopes::{ScopeReader, LATE_PARENT_MODULE, PARENT_MODULE},
    json, publish_scope_round, scope_fixture_records_in, Arc, BrocaRoute, BrocaSubject,
    HarnessError, HashMap, Live, Mutex, Path, PathBuf, RouteStamp, Shared, Value, OWNER_MODULE,
    SENDER_MODULE, STRANGER_MODULE, TOOL_MODULE,
};
use cortexkit_role_llm_runner::BillingOwner;
use cortexkit_role_llm_runner_conformance::{BillingOwnerActivity, BillingScope};

#[derive(Default)]
pub(super) struct Fixtures(Mutex<HashMap<String, Arc<Fixture>>>);

impl Fixtures {
    pub(super) fn get(&self, session: &str) -> Option<Arc<Fixture>> {
        self.0.lock().unwrap().get(session).cloned()
    }

    pub(super) fn check_http(
        &self,
        roots: &HashMap<String, super::PathBuf>,
    ) -> Result<(), HarnessError> {
        for (session, fixture) in &*self.0.lock().unwrap() {
            if let Some(root) = roots.get(session) {
                billing_observe::all_claims_reached_http(fixture, root)
                    .map_err(|error| HarnessError::new(format!("{session}: {error}")))?;
            }
        }
        Ok(())
    }
}

pub(super) struct Fixture {
    pub(super) session: String,
    pub(super) budget: Arc<billing_budget::Budget>,
    state: tokio::sync::Mutex<ScopeFixture>,
    pub(super) linked_from_open: bool,
    pub(super) http: Mutex<Vec<Option<String>>>,
    app: Mutex<Option<(Arc<super::SubcConnection>, super::RouteHandle)>>,
    #[cfg(unix)]
    pub(super) upgrade: Option<Arc<super::held_late_results::DaemonUpgradeRig>>,
}

struct ScopeFixture {
    current: BillingScope,
    workdir: PathBuf,
    child_round: u64,
    parent_round: u64,
    parents: Vec<Value>,
    reader: Option<subc_client_rs::ModuleHandle>,
    attested_payers: HashMap<u64, BillingOwner>,
    explicit_sync: bool,
}

pub(super) struct Services {
    _budget: billing_budget::Service,
    reader: tokio::task::JoinHandle<()>,
}

impl Drop for Services {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

fn principal(module: &str) -> subc_protocol::Principal {
    subc_protocol::Principal::Reserved {
        module_id: module.into(),
    }
}

pub(super) fn configure_runner(state_root: &Path, config: &mut Value) -> Result<(), HarnessError> {
    let env = &mut config["modules"]["broca"]["env"];
    env["BROCA_TEST_HOOKS_BILLING_OWNER_V1"] = json!("1");
    env["BROCA_TEST_HOOKS_SPEND_WAIT_V1"] = json!("1");
    env["BROCA_TEST_HOOKS_BILLING_EVIDENCE_V1"] = json!(state_root.join(billing_observe::FILE));
    if cfg!(feature = "test-clock") && !state_root.join("test-clock").exists() {
        let now = broca_core::clock::epoch_millis()
            .ok_or_else(|| HarnessError::new("fixture clock precedes the Unix epoch"))?;
        std::fs::write(
            state_root.join("test-clock"),
            json!({"now_ms": now}).to_string(),
        )
        .map_err(|error| {
            HarnessError::new(format!("initializing the billing fixture clock: {error}"))
        })?;
    }
    Ok(())
}

impl Fixture {
    pub(super) async fn start(
        &self,
        root: &Path,
        connection: &Path,
    ) -> Result<Services, HarnessError> {
        self.attach(root, connection, None).await
    }

    pub(super) async fn attach(
        &self,
        root: &Path,
        connection: &Path,
        replacement: Option<BillingScope>,
    ) -> Result<Services, HarnessError> {
        let service = self.budget.register(connection).await?;
        let (reader, serve) =
            subc_client_rs::serve_with_handle(connection, ScopeReader::manifest(), ScopeReader)
                .await
                .map_err(|error| {
                    HarnessError::new(format!("registering billing scope reader: {error}"))
                })?;
        let services = Services {
            _budget: service,
            reader: tokio::spawn(async move {
                let _ = serve.await;
            }),
        };
        let mut state = self.state.lock().await;
        state.reader = Some(reader);
        if replacement.is_none() {
            // A new rig has sent its base child table at generation one. An in-place
            // replacement keeps both owners' next generations monotonic instead.
            state.child_round = 1;
            state.parent_round = 0;
        }
        state.parents.clear();
        let current = replacement.unwrap_or_else(|| state.current.clone());
        state.publish(root, &self.session, current).await?;
        Ok(services)
    }
}

impl ScopeFixture {
    fn child(session: &str, epoch: u64) -> Value {
        json!({
            "ref": session, "scope_epoch": epoch, "kind": "ephemeral",
            "carriers": [{"principal": principal("broca"), "targets": [
                TOOL_MODULE, super::routed_accounts::ROUTER, super::routed_accounts::VAULT,
                billing_budget::MODULE,
            ]}],
        })
    }

    async fn publish(
        &mut self,
        root: &Path,
        session: &str,
        scope: BillingScope,
    ) -> Result<(), HarnessError> {
        // Republish the same base head folders as the initial sync. The daemon fixes each
        // workdir for its scope epoch, even if a different scope is the one changing.
        let mut child_scopes = scope_fixture_records_in(&self.workdir);
        match &scope {
            BillingScope::Live { epoch, owner } => {
                let mut child = Self::child(session, *epoch);
                if owner.billed_to_parent {
                    let parent_ref = format!("billing-head-{epoch}");
                    let mut record = json!({
                        "ref": parent_ref, "scope_epoch": epoch, "kind": "head",
                        "workdir": self.workdir,
                        "child_owners": [principal(OWNER_MODULE)],
                    });
                    apply_attribution(
                        &mut record,
                        owner.agent_id.as_deref(),
                        owner.project_id.as_deref(),
                    );
                    if !self.parents.contains(&record) {
                        self.parents.retain(|parent| parent["ref"] != parent_ref);
                        self.parents.push(record);
                        self.publish_parent(root, &json!(self.parents)).await?;
                    }
                    child["parent"] = json!(subc_protocol::scope::ScopeParent::new(
                        principal(PARENT_MODULE),
                        &parent_ref,
                        *epoch,
                    ));
                    child["billed_to_parent"] = json!(true);
                } else {
                    apply_attribution(
                        &mut child,
                        owner.agent_id.as_deref(),
                        owner.project_id.as_deref(),
                    );
                }
                child_scopes.as_array_mut().unwrap().push(child);
            }
            BillingScope::ParentEnded => {
                self.publish_parent(root, &json!([])).await?;
                let description = self.describe(session).await?;
                if !description.scope.is_some_and(|stamp| {
                    stamp.parent_state == Some(subc_protocol::scope::ParentState::Ended)
                        && stamp.attributes.agent_id.is_none()
                        && stamp.attributes.on_behalf_of_agent.is_none()
                        && stamp.project_id.is_none()
                }) {
                    return Err(HarnessError::new(
                        "the service did not attest an ended parent without payer fields",
                    ));
                }
                self.current = scope;
                return Ok(());
            }
            BillingScope::ParentPending | BillingScope::ParentPendingDescribe => {
                let BillingScope::Live { epoch, .. } = &self.current else {
                    return Err(HarnessError::new(
                        "a pending parent needs an already-linked billing scope",
                    ));
                };
                let mut child = Self::child(session, *epoch);
                // The new parent owner is registered but hasn't synced. Keep the child's
                // epoch unchanged and let the service mark its new parent link pending.
                child["parent"] = json!(subc_protocol::scope::ScopeParent::new(
                    principal(LATE_PARENT_MODULE),
                    "billing-head",
                    *epoch,
                ));
                child["billed_to_parent"] = json!(true);
                child_scopes.as_array_mut().unwrap().push(child);
            }
            _ => return Err(HarnessError::new("unknown billing scope arrangement")),
        }
        self.child_round += 1;
        let events = root.join("owner-scope-events.jsonl");
        let published = if self.explicit_sync {
            super::billing_scopes::sync_owner(root, "owner", &child_scopes, self.child_round).await
        } else {
            publish_scope_round(
                &root.join("owner-scopes.json"),
                &events,
                &child_scopes,
                self.child_round,
            )
            .await
        };
        published.map_err(|error| {
            HarnessError::new(format!(
                "syncing billing chat at round {}: {error}; scope events: {:?}",
                self.child_round,
                std::fs::read_to_string(events),
            ))
        })?;
        let description = self.describe(session).await?;
        if let BillingScope::Live { epoch, owner } = &scope {
            let stamp = description
                .scope
                .filter(|stamp| stamp.scope_epoch == *epoch)
                .ok_or_else(|| {
                    HarnessError::new(format!("no live service stamp at billing epoch {epoch}"))
                })?;
            let attested = BillingOwner::from_stamp(
                stamp.attributes.agent_id.as_deref(),
                stamp.attributes.on_behalf_of_agent.as_deref(),
                stamp.project_id.as_deref(),
                stamp.billed_to_parent,
            );
            if &attested != owner {
                return Err(HarnessError::new(format!(
                    "the service did not attest the requested billing scope: {stamp:?}"
                )));
            }
            self.attested_payers.insert(*epoch, attested);
        } else if !description.scope.is_some_and(|stamp| {
            stamp.parent_state == Some(subc_protocol::scope::ParentState::Pending)
                && stamp.attributes.agent_id.is_none()
                && stamp.attributes.on_behalf_of_agent.is_none()
                && stamp.project_id.is_none()
        }) {
            return Err(HarnessError::new(
                "the service did not attest a pending parent without payer fields",
            ));
        }
        self.current = scope;
        Ok(())
    }

    async fn describe(
        &self,
        session: &str,
    ) -> Result<subc_client_rs::ScopeDescribeReply, HarnessError> {
        self.reader
            .as_ref()
            .unwrap()
            .scope_describe(principal(OWNER_MODULE), session.to_owned())
            .await
            .map_err(|error| HarnessError::new(format!("describing billing scope: {error}")))
    }

    async fn publish_parent(&mut self, root: &Path, records: &Value) -> Result<(), HarnessError> {
        self.parent_round += 1;
        if self.explicit_sync {
            return super::billing_scopes::sync_owner(root, "parent", records, self.parent_round)
                .await;
        }
        let events = root.join("parent-scope-events.jsonl");
        publish_scope_round(
            &root.join("parent-scopes.json"),
            &events,
            records,
            self.parent_round,
        )
        .await
        .map_err(|error| HarnessError::new(format!(
            "syncing billing parent at round {}: {error}; parent registered: {}; scope events: {:?}",
            self.parent_round, root.join("parent.nonce").exists(),
            std::fs::read_to_string(events),
        )))
    }
}

fn apply_attribution(record: &mut Value, agent: Option<&str>, project: Option<&str>) {
    if let Some(agent) = agent {
        record["attributes"]["agent_id"] = json!(agent);
    }
    if let Some(project) = project {
        record["project_id"] = json!(project);
    }
}

pub(super) async fn route_stamp(
    shared: &Shared,
    session: &str,
    mut stamp: RouteStamp,
) -> RouteStamp {
    if stamp.principal == format!("reserved:{OWNER_MODULE}") {
        if let Some(fixture) = shared.billing.get(session) {
            if let BillingScope::Live { epoch, .. } = &fixture.state.lock().await.current {
                stamp.scope = Some(cortexkit_role_harness::ScopeStamp {
                    owner: stamp.principal.clone(),
                    scope_ref: session.into(),
                    scope_epoch: *epoch,
                });
            }
        }
    }
    stamp
}

pub(super) async fn await_recovery_before_scoped_open(
    subject: &BrocaSubject,
    live: &Live,
    connection: &Arc<super::SubcConnection>,
    identity: &broca_protocol::BindIdentity,
    stamp: &RouteStamp,
) -> Result<(), HarnessError> {
    use super::{Reply, RunnerRoute};

    if !identity
        .session
        .starts_with("cf-billing_owner_changed_while_down-")
        || !stamp
            .scope
            .as_ref()
            .is_some_and(|scope| scope.scope_epoch > 1)
    {
        return Ok(());
    }
    // Let the session recover without requesting another payer comparison from it.
    // Only the scoped route opened afterwards is handed to the kit for management operations.
    let observing = BrocaRoute {
        subject: subject.clone(),
        connection: connection.clone(),
        route: subject.open(connection, identity).await?,
        session: identity.clone(),
        describe_calls: Default::default(),
        logs_dir: live.logs_dir.clone(),
        _private_live: None,
        folder_route: None,
    };
    broca_test_support::wait_until("the restarted billing run has ended", || async {
        match observing.request("session.head", json!({})).await {
            Ok(Reply::Response(head))
                if matches!(
                    head["last_run_state"]["state"].as_str(),
                    Some("completed" | "cancelled" | "interrupted" | "error")
                ) =>
            {
                Ok(())
            }
            other => Err(format!("recovering run: {other:?}")),
        }
    })
    .await;
    connection
        .route_close(&observing.route)
        .await
        .map_err(|error| {
            HarnessError::new(format!("closing the recovery observation route: {error}"))
        })
}

pub(super) fn returned_owner_open(session: &str, epoch: u64) -> bool {
    session.starts_with("cf-billing_owner_returned-") && epoch == 3
}

pub(super) async fn open_returned_owner(
    connection: &super::SubcConnection,
    identity: &broca_protocol::BindIdentity,
    selector: subc_protocol::scope::ScopeSelector,
    root: &Path,
    retry: broca_subc::RouteOpenRetry,
) -> Result<super::RouteHandle, HarnessError> {
    let deadline = super::Instant::now() + retry.budget;
    let mut attempts = 0;
    loop {
        attempts += 1;
        let result = connection
            .route_open_management_scoped_within(
                "broca",
                identity,
                selector.clone(),
                broca_subc::RouteOpenRetry {
                    budget: deadline.saturating_duration_since(super::Instant::now()),
                    max_interval: retry.max_interval,
                },
            )
            .await;
        if matches!(&result, Err(error) if error.code() == Some("transient") && error.to_string().contains("session payer could not be confirmed"))
            && super::Instant::now() + retry.max_interval < deadline
        {
            if attempts == 1 {
                println!("returning payer owner route: payer confirmation was transient on the first attempt; bind evidence: {:?}", recent_owner_binds(root));
            }
            super::sleep(retry.max_interval).await;
            continue;
        }
        println!("returning payer owner route: {attempts} attempt(s); latest bind evidence (newest first): {:?}", recent_owner_binds(root));
        return result.map_err(|error| {
            HarnessError::new(format!(
                "opening the returning owner's scope after {attempts} attempt(s): {error}"
            ))
        });
    }
}

fn recent_owner_binds(root: &Path) -> Vec<Value> {
    std::fs::read_to_string(root.join(billing_observe::FILE))
        .unwrap_or_default()
        .lines()
        .rev()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|row| row["kind"] == "owner_bind")
        .take(8)
        .collect()
}

pub(super) fn parent_case(session: &str) -> bool {
    session.starts_with("cf-billing_owner_parent_")
}

pub(super) fn app_route(route: &BrocaRoute) -> Option<BrocaRoute> {
    let fixture = route.subject.shared.billing.get(&route.session.session)?;
    let (connection, handle) = fixture.app.lock().unwrap().clone()?;
    Some(BrocaRoute {
        subject: route.subject.clone(),
        connection,
        route: handle,
        session: route.session.clone(),
        describe_calls: Default::default(),
        logs_dir: route.logs_dir.clone(),
        _private_live: route._private_live.clone(),
        folder_route: None,
    })
}

impl BrocaSubject {
    pub(super) async fn arrange_billing_fixture(
        &self,
        session: &str,
        scope: BillingScope,
    ) -> Result<bool, HarnessError> {
        if self.shared.service_billing_scope.get() != Some(&true)
            || super::billing_report::lacks_physical_evidence(session)
            || (super::billing_report::needs_upgrade(session)
                && !super::billing_report::upgrade_configured())
        {
            return Ok(false);
        }
        let Some(fixture) = self.shared.billing.get(session) else {
            #[cfg(unix)]
            let upgrade = super::billing_upgrade::for_session(session).map(Arc::new);
            #[cfg(unix)]
            let explicit_sync = upgrade.is_some();
            #[cfg(not(unix))]
            let explicit_sync = false;
            self.shared.billing.0.lock().unwrap().insert(
                session.into(),
                Arc::new(Fixture {
                    session: session.into(),
                    budget: Default::default(),
                    linked_from_open: matches!(&scope, BillingScope::Live { owner, .. } if owner.billed_to_parent),
                    state: tokio::sync::Mutex::new(ScopeFixture {
                        current: scope,
                        workdir: self.project_root.clone(),
                        child_round: 0,
                        parent_round: 0,
                        parents: Vec::new(),
                        reader: None,
                        attested_payers: HashMap::new(),
                        explicit_sync,
                    }),
                    http: Default::default(),
                    app: Default::default(),
                    #[cfg(unix)]
                    upgrade,
                }),
            );
            return Ok(true);
        };
        let live = self
            .routed_instances
            .lock()
            .await
            .get(session)
            .and_then(std::sync::Weak::upgrade);
        let mut state = fixture.state.lock().await;
        if let Some(live) = live {
            let current_epoch = match &state.current {
                BillingScope::Live { epoch, .. } => Some(*epoch),
                _ => None,
            };
            let refusal = match &scope {
                BillingScope::ParentPending | BillingScope::ParentPendingDescribe => {
                    Some(subc_protocol::error_codes::SCOPE_PARENT_PENDING)
                }
                BillingScope::ParentEnded => Some(subc_protocol::error_codes::SCOPE_PARENT_ENDED),
                _ => None,
            };
            if parent_case(session) && refusal.is_some() {
                let stamp = RouteStamp {
                    principal: format!("reserved:{SENDER_MODULE}"),
                    scope: None,
                };
                let connection = self.connection(&live, &stamp).await?;
                let route = self
                    .open(&connection, &self.raw_bind_identity(session))
                    .await?;
                *fixture.app.lock().unwrap() = Some((connection, route));
            }
            let root = live.state_root.parent().unwrap();
            let changes_linked_identity = match (&state.current, &scope) {
                (BillingScope::Live { owner: old, .. }, BillingScope::Live { owner: next, .. }) => {
                    (old.billed_to_parent || next.billed_to_parent) && old != next
                }
                _ => false,
            };
            #[cfg(unix)]
            if let Some(upgrade) = fixture.upgrade.as_ref().filter(|_| changes_linked_identity) {
                drop(state);
                super::billing_upgrade::replace_service(self, &live, &fixture, upgrade, scope)
                    .await?;
                return Ok(true);
            }
            let published = state.publish(root, session, scope).await;
            if changes_linked_identity {
                // While the daemon is running it remembers the payer for this ref. It must
                // refuse scope_billing_identity_changed rather than replacing the child's payer.
                if published.is_err() && refused_billing_change(root, state.child_round, session) {
                    return Ok(false);
                }
                return Err(HarnessError::new(format!(
                    "the service should refuse scope_billing_identity_changed for {session}: {published:?}"
                )));
            }
            published?;
            if let Some(refusal) = refusal {
                let epoch = current_epoch.ok_or_else(|| {
                    HarnessError::new("no child epoch before the parent transition")
                })?;
                self.check_billing_scope_open_refusal(&live, session, epoch, refusal)
                    .await?;
            }
        } else {
            state.current = scope;
        }
        Ok(true)
    }

    async fn check_billing_scope_open_refusal(
        &self,
        live: &Live,
        session: &str,
        epoch: u64,
        code: &str,
    ) -> Result<(), HarnessError> {
        use super::{Duration, LlmRunnerSubject};
        let connection = self.connection(live, &self.owner_stamp()).await?;
        let result = connection
            .route_open_management_scoped_within(
                "broca",
                &self.raw_bind_identity(session),
                subc_protocol::scope::ScopeSelector::new(
                    principal(OWNER_MODULE),
                    session,
                    Some(epoch),
                ),
                broca_subc::RouteOpenRetry::within(Duration::ZERO, Duration::ZERO),
            )
            .await;
        match result {
            Err(error) if error.code() == Some(code) => Ok(()),
            Ok(route) => {
                let _ = connection.route_close(&route).await;
                Err(HarnessError::new(format!(
                    "the service opened a billing scope that should refuse {code}"
                )))
            }
            Err(error) => Err(HarnessError::new(format!(
                "the service should refuse {code}: {error}"
            ))),
        }
    }

    pub(super) async fn billing_activity(
        &self,
        session: &str,
    ) -> Result<Option<BillingOwnerActivity>, HarnessError> {
        let Some(fixture) = self.shared.billing.get(session) else {
            return Ok(None);
        };
        let mut activity = BillingOwnerActivity::default();
        let root = self
            .shared
            .session_roots
            .lock()
            .unwrap()
            .get(session)
            .cloned();
        if let Some(root) = root {
            let state = fixture.state.lock().await;
            billing_observe::read(&fixture, &root, &state.attested_payers, &mut activity)?;
        } else {
            activity = fixture.budget.activity();
        }
        Ok(Some(activity))
    }

    pub(super) async fn open_billing_unscoped_routes(
        &self,
        handle: &Live,
        session: &str,
    ) -> Result<Option<[BrocaRoute; 3]>, HarnessError> {
        use super::LlmRunnerSubject;
        let stamp = |module| RouteStamp {
            principal: format!("reserved:{module}"),
            scope: None,
        };
        let owner = self
            .session_route(handle, session, &stamp(OWNER_MODULE))
            .await?;
        let stranger = self
            .session_route(handle, session, &stamp(STRANGER_MODULE))
            .await?;
        let parent = self
            .session_route(handle, session, &stamp(PARENT_MODULE))
            .await?;
        Ok(Some([owner, stranger, parent]))
    }

    pub(super) async fn kill_billing_runner(&self, handle: &Live) -> Result<(), HarnessError> {
        let killed = {
            let mut instances = self.routed_instances.lock().await;
            let mut killed = Vec::new();
            instances.retain(|session, weak| {
                let matching = weak.upgrade().filter(|live| {
                    self.shared.billing.get(session).is_some()
                        && super::routed_accounts::started_under(
                            &live.state_root,
                            live.routed_parent.as_deref(),
                            handle.state_root.parent().unwrap(),
                        )
                });
                if let Some(live) = matching {
                    killed.push(live);
                    false
                } else {
                    true
                }
            });
            killed
        };
        for live in killed {
            if !live.stop(true) {
                return Err(HarnessError::new(
                    "no billing runner process was found to kill",
                ));
            }
            self.shared.release_killed(&live.state_root);
        }
        Ok(())
    }
}

fn refused_billing_change(root: &Path, round: u64, session: &str) -> bool {
    std::fs::read_to_string(root.join("owner-scope-events.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .any(|event| {
            event["kind"] == "scope_sync_response"
                && event["body_json"]["generation"] == round
                && event["body_json"]["results"]
                    .as_array()
                    .is_some_and(|results| {
                        results.iter().any(|row| {
                            row["ref"] == session
                                && row["outcome"] == "refused"
                                && row["code"] == "scope_billing_identity_changed"
                        })
                    })
        })
}
