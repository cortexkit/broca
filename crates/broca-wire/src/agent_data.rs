//! `agent-data/v1` wire types for moving broca's session WALs between machines.
//!
//! Entorhinal, the project registry and move driver, calls the participant's
//! internal `agent-data` service. Re-export the shared contract's ten operations,
//! strict decoding, refusal bodies, and step, idempotency and ref-set checks so
//! the participant and driver use identical rules. This module defines wire
//! shapes only; it does not register a service or handle requests.

pub use cortexkit_role_agent_data::{
    abort, activate, busy, caller_admitted, describe, diverged, errors, export, idempotency,
    import, ops, prepare, refs, release, request, status, step, EmptyReply, Op, ADMITTED_CALLER,
    MAX_REFS, PROVIDES, REQUIRED_OPS, ROLE, SERVICE_ID, VERSION,
};
pub fn session_ref(harness: &str, _project_root: &str, session: &str) -> String {
    cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner: "broca",
        harness,
        session,
    })
}

/// Accept old folder-based handles as well as the current external identity.
pub fn matches_session_ref(
    reference: &str,
    harness: &str,
    project_root: &str,
    session: &str,
) -> bool {
    reference == session_ref(harness, project_root, session)
        || reference == broca_core::session_refs::legacy_session_ref(harness, project_root, session)
}

/// The kind entorhinal uses to route a registered broca session to this participant.
pub const BROCA_SESSION_REF_KIND: &str = "broca-session";

/// The kind of a part of a chat: the closed messages of a session that the chat has left. Its ref
/// is the part's locator (`sealed::PartRef::locator`).
pub use cortexkit_role_llm_runner::sealed::part_ref_kinds::BROCA as SEALED_PART_REF_KIND;

/// The harness in the identity that names a part's session-door stream. No session has it.
pub use cortexkit_role_llm_runner::sealed::PART_STREAM_HARNESS;

/// The session-door stream that carries the data `reference` of `ref_kind`. A session's ref names
/// its stream already. A part gets a stream of its own, apart from the one of the session it was,
/// because it is filled for one move and thrown away afterwards.
pub fn stream_ref(ref_kind: &str, reference: &str) -> String {
    if ref_kind == SEALED_PART_REF_KIND {
        session_ref(PART_STREAM_HARNESS, "", reference)
    } else {
        reference.to_owned()
    }
}

/// A session's external reference, independent of its folder spelling.
pub fn session_reference(harness: &str, project_root: &str, session: &str) -> refs::Ref {
    refs::Ref::new(
        BROCA_SESSION_REF_KIND,
        session_ref(harness, project_root, session),
    )
}

/// Describe the session-WAL store as data belonging to one agent. broca transfers
/// these bytes through the session door, rather than asking the operator to copy
/// files owned by a different program, so `external` is false.
///
/// `prepare` takes the rest of the cut in `others`: a chat whose older messages are in parts moves
/// only with all of them.
pub fn describe_reply() -> describe::DescribeReply {
    let kinds = [BROCA_SESSION_REF_KIND, SEALED_PART_REF_KIND];
    describe::DescribeReply::new(
        kinds.map(str::to_owned).to_vec(),
        vec![describe::Store::new(
            "broca/session-wals",
            describe::sync_class::AGENT,
        )],
        false,
    )
    .with_archive(true)
    .with_formats(formats(&kinds))
    .with_features(vec![describe::PREPARE_OTHERS.to_owned()])
    .expect("the contract's own feature name is valid")
}

/// What this build declares that it writes data as, of every kind: the newest record-fields floor
/// it raises for every session. A single session can need a newer reader than that, which its head
/// says and `import` checks. `describe` declares it, and `prepare` names it for each item. A mover
/// compares the two as text before it archives anything, so both take it from here.
pub fn written_format() -> String {
    floor_format(broca_records::floor::newest_record_fields_feature())
}

/// The format string of a floor name (`broca_records::floor`). The name's `/` becomes `-`, so
/// `record-fields/v2` is declared as `broca/record-fields-v2`.
fn floor_format(floor: &str) -> String {
    format!("broca/{}", floor.replace('/', "-"))
}

/// The formats `describe` declares: each kind of `written` in the one this build writes, and those
/// it reads in a session (`broca_records::floor::session_formats_read`).
fn formats(written: &[&str]) -> describe::Formats {
    let writes = written_format();
    describe::Formats::new(
        written
            .iter()
            .map(|kind| ((*kind).to_owned(), writes.clone()))
            .collect(),
        broca_records::floor::session_formats_read()
            .into_iter()
            .map(floor_format)
            .collect(),
    )
}
