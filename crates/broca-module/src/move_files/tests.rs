use super::*;
use broca_wire::agent_data::refs::Ref;
use serde_json::json;

mod folder_retirement;

const CUT: &str = "0123456789abcdef0123456789abcdef";

struct NoActors(Arc<crate::store_open::StoreSlot>);

#[async_trait::async_trait]
impl crate::registry::LineageOpener for NoActors {
    fn store_slot(&self) -> &Arc<crate::store_open::StoreSlot> {
        &self.0
    }
    async fn open(
        &self,
        _: &BindIdentity,
        _: u64,
        _: crate::registry::RegistryHandle,
    ) -> Result<crate::registry::ActorHandle, crate::registry::OpenError> {
        Err(crate::registry::OpenError::Open("not opened here".into()))
    }
}

struct NoIndex;

impl broca_core::SessionRefIndex for NoIndex {
    fn record_session(&self, _: &str, _: &BindIdentity) -> Result<(), String> {
        Ok(())
    }
}

/// The ref of each plan and where the export it carries is in memory.
type Payloads = Vec<(String, usize)>;

fn payloads(plans: &[PlannedSession]) -> Payloads {
    plans
        .iter()
        .map(|plan| (plan.reference.clone(), plan.bytes.as_ptr() as usize))
        .collect()
}

/// Plans the sessions of a cut in the opposite order of its refs, and notes the payloads that it
/// planned and those that each reply was made from.
struct Reversed {
    sessions: Vec<BindIdentity>,
    planned: Mutex<Payloads>,
    replied: Mutex<Vec<Payloads>>,
}

#[async_trait::async_trait]
impl MoveDriver for Reversed {
    async fn plan(
        &self,
        _: &str,
        _: &Refs,
        _: Option<&Refs>,
        _: Op,
    ) -> Result<MovePlans, ErrorBody> {
        let plans: Vec<_> = self.sessions.iter().rev().map(session_plan).collect();
        *self.planned.lock().unwrap() = payloads(&plans);
        Ok(plans.into())
    }
    async fn export(&self, _: &str, _: &[u8]) -> Result<(), ErrorBody> {
        Err(unavailable("nothing is exported here"))
    }
    fn reply(
        &self,
        _: Op,
        plans: &[PlannedSession],
        _: &[MoveObservation],
    ) -> Result<Value, ErrorBody> {
        self.replied.lock().unwrap().push(payloads(plans));
        let refs = plans.iter().map(|_| json!({"state": "at_cut"}));
        Ok(json!({"refs": refs.collect::<Vec<_>>()}))
    }
}

fn session(name: &str) -> BindIdentity {
    BindIdentity::new("/project", "test", name)
}

fn plan(kind: RefKind, reference: String, session: &BindIdentity) -> PlannedSession {
    let bytes = vec![7; 4096];
    PlannedSession {
        kind,
        store_prefix: None,
        reference,
        session: session.clone(),
        end_offset: bytes.len() as u64,
        digest: move_fence::digest(&bytes),
        bytes,
        sealed_digest: None,
        lineage_id: "chat".into(),
        local_archive: None,
        divergence: None,
        divergence_reason: None,
        hold: None,
        busy_run_id: None,
    }
}

fn session_ref(session: &BindIdentity) -> Ref {
    broca_wire::agent_data::session_reference(
        &session.harness,
        &session.project_root.to_string_lossy(),
        &session.session,
    )
}

fn session_plan(session: &BindIdentity) -> PlannedSession {
    plan(RefKind::Session, session_ref(session).r#ref, session)
}

fn part_plan(session: &BindIdentity) -> PlannedSession {
    plan(RefKind::SealedPart, parts::locator_of(session), session)
}

fn part_ref(session: &BindIdentity) -> Ref {
    Ref::new(RefKind::SealedPart.name(), parts::locator_of(session))
}

/// An export can take a gigabyte, so a cut holds one copy of each: what the driver planned is what
/// is held in the order of the request, and what every later step reads.
#[tokio::test]
async fn a_cut_holds_one_copy_of_each_export() {
    let root = broca_test_support::scratch_root()
        .join(format!("move-files-one-copy-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let slot = crate::store_open::StoreSlot::awaiting_key(&root, 1);
    let registry = LineageRegistry::new(Arc::new(NoActors(Arc::new(slot))));
    let sessions = vec![session("a"), session("b"), session("c")];
    let refs: Vec<Ref> = sessions.iter().map(session_ref).collect();
    let driver = Arc::new(Reversed {
        sessions,
        planned: Mutex::default(),
        replied: Mutex::default(),
    });
    let artifacts =
        FileCutArtifacts::new(root.clone(), registry, Arc::new(NoIndex), driver.clone());
    let request =
        Request::decode("agent_data.diverged", &json!({"cutId": CUT, "refs": refs})).unwrap();

    let guard = artifacts
        .lock_refs(CUT, request.refs().unwrap(), None, Op::Diverged)
        .await
        .unwrap();
    // Compared while the cut holds its plans, so that a copy can't have the address of what it
    // was copied from.
    let mut planned = driver.planned.lock().unwrap().clone();
    planned.reverse();
    let named: Vec<&String> = planned.iter().map(|(reference, _)| reference).collect();
    assert_eq!(named, refs.iter().map(|r| &r.r#ref).collect::<Vec<_>>());
    let held = || payloads(&artifacts.plans.lock().unwrap()[CUT].plans);
    assert_eq!(held(), planned);
    for _ in 0..2 {
        artifacts
            .apply(&request, &CutState::default())
            .await
            .unwrap();
    }
    assert_eq!(held(), planned);
    assert_eq!(
        *driver.replied.lock().unwrap(),
        [planned.clone(), planned.clone()]
    );

    drop(guard);
    assert!(artifacts.plans.lock().unwrap().is_empty());
    drop(artifacts);
    let _ = std::fs::remove_dir_all(&root);
}

/// Which plans a request takes: all of its refs for an operation that moves something, those that
/// are here for one that only asks or ends a move, and never one that it didn't name.
#[test]
fn plans_are_matched_to_refs_by_kind_and_reference() {
    let (a, b) = (session("a"), session("b"));
    let refs = Refs::new(vec![session_ref(&a), part_ref(&a), session_ref(&b)]).unwrap();
    let kinds_and_sessions = |plans: Vec<PlannedSession>| {
        let pair = |plan: PlannedSession| (plan.kind, plan.session.session);
        plans.into_iter().map(pair).collect::<Vec<_>>()
    };
    let all = || vec![session_plan(&b), part_plan(&a), session_plan(&a)];
    let ordered = [
        (RefKind::Session, "a".to_string()),
        (RefKind::SealedPart, "a".to_string()),
        (RefKind::Session, "b".to_string()),
    ];
    let moves = [
        Op::Prepare,
        Op::Export,
        Op::Release,
        Op::Import,
        Op::Activate,
    ];
    let partial = [Op::Abort, Op::Busy, Op::Diverged];
    for op in moves.into_iter().chain(partial) {
        let plans = in_ref_order(all(), &refs, op).unwrap();
        assert_eq!(kinds_and_sessions(plans), ordered, "{op:?}");

        let mut unasked = all();
        unasked[1] = part_plan(&b);
        let refused = in_ref_order(unasked, &refs, op).err().unwrap();
        assert_eq!(refused.code.as_str(), "unavailable", "{op:?}");

        // The plan names a ref of the request, but resolved to another session.
        let mut wrong = all();
        wrong[0].session = session("c");
        let refused = in_ref_order(wrong, &refs, op).err().unwrap();
        assert_eq!(refused.code.as_str(), "invalid_request", "{op:?}");
    }
    let missing = || vec![session_plan(&b), session_plan(&a)];
    // Three plans for three refs, of which one ref has two.
    let repeated = || vec![session_plan(&b), session_plan(&a), session_plan(&b)];
    for op in moves {
        for plans in [missing(), repeated()] {
            let refused = in_ref_order(plans, &refs, op).err().unwrap();
            assert_eq!(refused.code.as_str(), "unavailable", "{op:?}");
        }
    }
    for op in partial {
        for plans in [missing(), repeated()] {
            let plans = in_ref_order(plans, &refs, op).unwrap();
            assert_eq!(
                kinds_and_sessions(plans),
                [ordered[0].clone(), ordered[2].clone()],
                "{op:?}"
            );
        }
    }
}
