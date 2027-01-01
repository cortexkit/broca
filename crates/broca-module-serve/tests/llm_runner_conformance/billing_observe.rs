use super::{billing_fixture::Fixture, HarnessError, HashMap, Path, Shared, Value, OWNER_MODULE};
use cortexkit_role_llm_runner::BillingOwner;
use cortexkit_role_llm_runner_conformance::{
    BillingBudgetQuestion, BillingOwnerActivity, BillingProviderRequest,
};
use std::collections::BTreeSet;

pub(super) const FILE: &str = "conformance-billing-evidence.jsonl";

pub(super) fn receive(shared: &Shared, session: &str, headers: &[u8]) {
    if let Some(fixture) = shared.billing.get(session) {
        let id = String::from_utf8_lossy(headers).lines().find_map(|line| {
            let (header, value) = line.split_once(':')?;
            header
                .eq_ignore_ascii_case("x-broca-test-billing-attempt")
                .then(|| value.trim().to_owned())
        });
        fixture.http.lock().unwrap().push(id);
        fixture.budget.record_attempt();
    }
}

pub(super) fn read(
    fixture: &Fixture,
    root: &Path,
    payers: &HashMap<u64, BillingOwner>,
    activity: &mut BillingOwnerActivity,
) -> Result<(), HarnessError> {
    let (handoffs, scopes) = match_provider(fixture, root, activity, false)?;
    // Sample the budget peer after the HTTP fixture so a new arrival cannot precede its grant
    // in the observation even when an attempt starts between the two snapshots.
    let budget = fixture.budget.activity();
    activity.questions = budget.questions;
    activity.releases = budget.releases;
    if !handoffs.is_empty() {
        read_usage(root, &handoffs, &scopes, payers, activity)?;
    }
    Ok(())
}

pub(super) fn all_claims_reached_http(fixture: &Fixture, root: &Path) -> Result<(), HarnessError> {
    let mut activity = fixture.budget.activity();
    match_provider(fixture, root, &mut activity, true)?;
    if fixture.linked_from_open {
        check_grants(&activity.provider_requests, &activity.questions)?;
    }
    Ok(())
}

fn check_grants(
    requests: &[BillingProviderRequest],
    questions: &[BillingBudgetQuestion],
) -> Result<(), HarnessError> {
    for request in requests {
        let grant = find_grant(request, questions)?;
        if grant.agent_id != request.agent_id || grant.project_id != request.project_id {
            return Err(fail(format!(
                "payer of HTTP request {} does not match the grant {}",
                request.request_id, grant.request_id
            )));
        }
    }
    Ok(())
}

fn find_grant<'a>(
    request: &BillingProviderRequest,
    questions: &'a [BillingBudgetQuestion],
) -> Result<&'a BillingBudgetQuestion, HarnessError> {
    questions
        .iter()
        .find(|question| {
            question.request_id == request.budget_request_id
                && question.run_id.as_deref() == Some(request.run_id.as_str())
                && question.granted_hold_id.is_some()
        })
        .ok_or_else(|| {
            fail(format!(
                "HTTP request {} names no grant for run {}",
                request.request_id, request.run_id
            ))
        })
}

fn check_usage_placement(
    admission: &str,
    payer: &BillingOwner,
    grant: &BillingBudgetQuestion,
    questions: &[BillingBudgetQuestion],
) -> Result<(), HarnessError> {
    // The export names the placement, not the step question. A placement lookup and its
    // step grant can have different request IDs; the Tracker returns the same hold to both.
    if grant.agent_id != payer.agent_id
        || grant.project_id != payer.project_id
        || !questions.iter().any(|question| {
            question.request_id == admission
                && question.granted_hold_id == grant.granted_hold_id
                && question.agent_id == payer.agent_id
                && question.project_id == payer.project_id
        })
    {
        return Err(fail(format!(
            "usage admission {admission} has no matching hold for the payer of grant {}",
            grant.request_id
        )));
    }
    Ok(())
}

type Handoffs = HashMap<String, BillingProviderRequest>;
type UsageEpochs = HashMap<String, u64>;

fn match_provider(
    fixture: &Fixture,
    root: &Path,
    activity: &mut BillingOwnerActivity,
    strict: bool,
) -> Result<(Handoffs, UsageEpochs), HarnessError> {
    // Receiving an HTTP request happens after its claim was written. Take this snapshot before
    // reading the file so a later arrival cannot appear to have no claim.
    let http = fixture.http.lock().unwrap().clone();
    let rows = match std::fs::read_to_string(root.join(FILE)) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(fail(error)),
    };
    let mut handoffs = HashMap::new();
    let mut ordinary = BTreeSet::new();
    let mut scopes = HashMap::new();
    // The writer uses complete JSON lines. A concurrent read may end before the final newline.
    for line in rows
        .split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
    {
        let row: Value = serde_json::from_str(line).map_err(fail)?;
        match row["kind"].as_str() {
            Some("handoff" | "ordinary_handoff") => {
                let id = required(&row, "id")?;
                if row["kind"] == "ordinary_handoff" {
                    ordinary.insert(id.clone());
                }
                let run = required(&row, "run_id")?;
                let budget = member(&row, "budget_request_id").unwrap_or_default();
                let mut request = BillingProviderRequest::new(&id, run, budget);
                request.agent_id = member(&row, "agent_id");
                request.project_id = member(&row, "project_id");
                if handoffs.insert(id, request).is_some() {
                    return Err(fail("physical billing attempt key was reused"));
                }
            }
            Some("usage_scope") if row["scope_ref"] == fixture.session => {
                if row["owner"]["kind"] != "reserved" || row["owner"]["module_id"] != OWNER_MODULE {
                    return Err(fail(
                        "the usage export named a scope owned by another module",
                    ));
                }
                let run = required(&row, "run_id")?;
                let epoch = row["epoch"]
                    .as_u64()
                    .ok_or_else(|| fail("usage scope has no epoch"))?;
                if scopes
                    .insert(run, epoch)
                    .is_some_and(|prior| prior != epoch)
                {
                    return Err(fail("export used two different scope epochs for one run"));
                }
            }
            Some("parent_wait") if row["scope_ref"] == fixture.session => {
                activity.parent_wait_checks += 1
            }
            _ => {}
        }
    }
    let mut seen = BTreeSet::new();
    for id in &http {
        match id {
            Some(id) if seen.insert(id.clone()) => {
                activity
                    .provider_requests
                    .push(handoffs.get(id).cloned().ok_or_else(|| {
                        fail(format!("HTTP request {id} has no matching payer claim"))
                    })?);
            }
            None if !fixture.linked_from_open => activity
                .provider_requests
                .push(BillingProviderRequest::default()),
            _ => {
                return Err(fail(format!(
                    "missing or repeated billing attempt key on HTTP: {id:?}"
                )))
            }
        }
    }
    // During a poll a claimed send may still be on its way. Once the suite finishes, require
    // that every claim has a matching HTTP request.
    if strict && handoffs.len() != seen.len() {
        return Err(fail(
            "a claimed model request did not reach the HTTP fixture",
        ));
    }
    // The new-link case needs the ordinary opening HTTP grant; linked usage additionally
    // verifies independently attested billing attribution, which an ordinary run has none of.
    handoffs.retain(|id, _| seen.contains(id) && !ordinary.contains(id));
    Ok((handoffs, scopes))
}

fn read_usage(
    root: &Path,
    handoffs: &HashMap<String, BillingProviderRequest>,
    scopes: &HashMap<String, u64>,
    payers: &HashMap<u64, BillingOwner>,
    activity: &mut BillingOwnerActivity,
) -> Result<(), HarnessError> {
    // This is the documented metering boundary that consumers open in read-only mode.
    let db = rusqlite::Connection::open_with_flags(
        root.join("run-index.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(fail)?;
    let mut query = db
        .prepare("SELECT segment_json FROM export_facts ORDER BY export_seq")
        .map_err(fail)?;
    let rows = query
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(fail)?;
    for row in rows {
        let fact: Value = serde_json::from_str(&row.map_err(fail)?).map_err(fail)?;
        if fact["kind"] != "model_attempt" || fact["usage_by_model"].is_null() {
            continue;
        }
        let run = required(&fact, "run_id")?;
        let step = fact["step_id"]
            .as_u64()
            .ok_or_else(|| fail("usage fact has no step"))?;
        let attempt = fact["attempt"]
            .as_u64()
            .ok_or_else(|| fail("usage fact has no attempt"))?;
        let id = format!("{run}:{step}:{attempt}");
        let handoff = handoffs.get(&id).ok_or_else(|| {
            fail(format!(
                "exported attempt {id} has no matching HTTP request"
            ))
        })?;
        // The export has no budget question ID. Only the exact attempt key, not list order
        // or time, associates the exported attempt with the handoff's grant.
        let mut usage = BillingProviderRequest::new(id, &run, &handoff.budget_request_id);
        // A linked chat's attempt exports neither billing identity: agent_id is reserved for
        // agent/flow runs, and the Tracker attributes the bill through the reservation. Resolve
        // both from the independently attested scope and epoch used by the usage builder.
        let payer = scopes
            .get(&run)
            .and_then(|epoch| payers.get(epoch))
            .ok_or_else(|| {
                fail(format!(
                    "the usage export's scope epoch for {run} has no service attestation"
                ))
            })?;
        let grant = find_grant(handoff, &activity.questions)?;
        let admission = fact["admission_id"].as_str().unwrap_or(&run);
        check_usage_placement(admission, payer, grant, &activity.questions)?;
        usage.agent_id.clone_from(&payer.agent_id);
        usage.project_id.clone_from(&payer.project_id);
        activity.usage_reports.push(usage);
    }
    Ok(())
}

fn member(row: &Value, name: &str) -> Option<String> {
    row[name].as_str().map(str::to_owned)
}

fn required(row: &Value, name: &str) -> Result<String, HarnessError> {
    member(row, name).ok_or_else(|| fail(format!("missing {name} in billing observation: {row}")))
}

fn fail(error: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(format!("billing boundary evidence: {error}"))
}

#[test]
fn wrong_handoff_payer_fails_the_boundary_check() {
    let mut grant = BillingBudgetQuestion::new("grant-1");
    grant.run_id = Some("run-1".into());
    grant.granted_hold_id = Some("hold-1".into());
    grant.agent_id = Some("expected-agent".into());
    grant.project_id = Some("expected-project".into());
    let mut request = BillingProviderRequest::new("run-1:1:0", "run-1", "grant-1");
    request.agent_id = grant.agent_id.clone();
    request.project_id = grant.project_id.clone();
    check_grants(std::slice::from_ref(&request), std::slice::from_ref(&grant)).unwrap();
    request.agent_id = Some("wrong-payer".into());
    let error = check_grants(&[request], &[grant]).unwrap_err();
    assert!(error
        .to_string()
        .contains("does not match the grant grant-1"));
}

#[test]
fn usage_admission_must_name_the_placement_for_the_grant() {
    let payer = BillingOwner::from_stamp(Some("payer"), None, Some("project"), true);
    let mut placement = BillingBudgetQuestion::new("admit-1");
    placement.granted_hold_id = Some("hold-1".into());
    placement.agent_id.clone_from(&payer.agent_id);
    placement.project_id.clone_from(&payer.project_id);
    let mut grant = placement.clone();
    grant.request_id = "grant-1".into();
    let questions = [placement, grant.clone()];
    check_usage_placement("admit-1", &payer, &grant, &questions).unwrap();
    let wrong = check_usage_placement("wrong-admission", &payer, &grant, &questions).unwrap_err();
    assert!(wrong
        .to_string()
        .contains("wrong-admission has no matching hold"));
}
