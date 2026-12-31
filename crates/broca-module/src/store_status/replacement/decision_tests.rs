use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::idindex;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{
    Delivery, DeliveryOrdered, QueueEnd, QueuedSend, SendEnded, Steer,
};
use serde_json::json;

use super::*;
use crate::store_send_states::tests::run_start;

const OLD: &str = "old-message";
const NEW: &str = "new-message";
const SUBMISSION: &str = "sub-queued-run";
const RUN: &str = "queued-run";
const OTHER_SUBMISSION: &str = "sub-another-run";
const SENDER: &str = "sender";
const OTHER: &str = "other-sender";

fn sender(id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: id.into(),
    }
}

fn receipt(id: &str) -> Option<Json> {
    Some(owner_receipt(sender(id)).into())
}

fn owner_receipt(principal: BindPrincipal) -> Value {
    serde_json::to_value(broca_session_loop::queue::Receipt {
        principal: Some(principal),
        ..Default::default()
    })
    .unwrap()
}

fn queued(submission_id: &str, receipt: Option<Json>) -> Record {
    Record::QueuedSend(QueuedSend {
        submission_id: submission_id.into(),
        send_id: Some(OLD.into()),
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt,
        delivery: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
    })
}

fn order(sent_by: Value) -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: SUBMISSION.into(),
        order: json!({}),
        sent_by: Some(sent_by),
    })
}

fn failure(run_id: &str) -> Value {
    json!({"run_id": run_id, "error": {"class": "permanent", "message": "test refusal"}})
}

fn retraction(submission_id: &str, failure: Option<Value>, reason: Option<Value>) -> Record {
    Record::Retraction(Retraction {
        submission_id: submission_id.into(),
        failure,
        ended: reason.map(|reason| QueueEnd { reason, at_ms: 2 }),
    })
}

fn ended(reason: Value) -> Record {
    Record::SendEnded(SendEnded {
        submission_id: SUBMISSION.into(),
        reason: Some(reason),
    })
}

fn refused() -> Record {
    retraction(SUBMISSION, Some(failure(RUN)), None)
}

fn control() -> [Record; 2] {
    [queued(SUBMISSION, receipt(SENDER)), refused()]
}

fn evidence(records: &[Record], caller: &str, bound: bool) -> Result<bool, StatusError> {
    let numbered: Vec<_> = records
        .iter()
        .enumerate()
        .map(|(index, record)| (index as u64 + 1, record))
        .collect();
    evidence_at(&numbered, &sender(caller), bound)
}

/// Group synthetic records by their real index keys so the session writer's validation stays intact.
fn evidence_at(
    records: &[(u64, &Record)],
    caller: &BindPrincipal,
    bound: bool,
) -> Result<bool, StatusError> {
    let indexed = |kind, id: &str| {
        records
            .iter()
            .filter(|(_, record)| idindex::names(record, kind, id))
            .map(|(seq, record)| (*seq, (*record).clone()))
            .collect::<Vec<_>>()
    };
    let send_records = indexed(IdKind::SendId, OLD);
    let mut submissions = Vec::new();
    for id in queued_ids(&send_records, OLD) {
        let mut submission =
            Submission::new::<MemoryBackend>(id, indexed(IdKind::SubmissionId, id))?;
        submission.run_records = indexed(IdKind::RunId, &submission.run.0);
        submission.bound = bound;
        submissions.push(submission);
    }
    decide(caller, OLD, &send_records, &submissions)
}

fn check(name: &str, records: &[Record], expected: bool) {
    let result = evidence(records, SENDER, false);
    assert!(
        matches!(result, Ok(actual) if actual == expected),
        "{name}: {result:?}"
    );
}

#[test]
fn replacement_accepts_the_recorded_refusal_forms() {
    let [queued, legacy] = control();
    for (name, terminal) in [
        ("older retraction for this run", legacy),
        (
            "catalog withdrawn with matching failure",
            retraction(
                SUBMISSION,
                Some(failure(RUN)),
                Some(json!({"kind": "catalog_withdrawn"})),
            ),
        ),
        ("routing refused", ended(json!({"kind": "routing_refused"}))),
        (
            "selection changed with matching failure",
            retraction(
                SUBMISSION,
                Some(failure(RUN)),
                Some(json!({"kind": "selection_changed"})),
            ),
        ),
        (
            "credential vault unavailable without failure",
            retraction(
                SUBMISSION,
                None,
                Some(json!({"kind": "credential_vault_unavailable"})),
            ),
        ),
    ] {
        check(name, &[queued.clone(), terminal], true);
    }
    for kind in ["start_refused", "spend_limit_reached"] {
        let terminal = ended(json!({"kind": kind}));
        check(kind, &[queued.clone(), terminal.clone()], true);
        check(
            kind,
            &[
                queued.clone(),
                run_start(RUN, Some(SUBMISSION), None),
                terminal,
            ],
            false,
        );
    }
}

#[test]
fn replacement_requires_a_strictly_later_terminal() {
    let [queued, legacy] = control();
    let modern = ended(json!({"kind": "routing_refused"}));
    for (form, terminal) in [("retraction", &legacy), ("send ended", &modern)] {
        for (case, records, expected) in [
            ("terminal after queue", [(2, &queued), (3, terminal)], true),
            (
                "later seq, earlier in slice",
                [(3, terminal), (2, &queued)],
                true,
            ),
            (
                "terminal before queue",
                [(1, terminal), (2, &queued)],
                false,
            ),
            (
                "earlier seq, later in slice",
                [(2, &queued), (1, terminal)],
                false,
            ),
            (
                "terminal at queue seq",
                [(2, &queued), (2, terminal)],
                false,
            ),
        ] {
            let result = evidence_at(&records, &sender(SENDER), false);
            assert!(
                matches!(result, Ok(actual) if actual == expected),
                "{form}: {case}: {result:?}"
            );
        }
    }
}

#[test]
fn replacement_rejects_starts_and_deliveries_on_either_side_of_refusal() {
    let control = control();
    check("refusal alone", &control, true);
    let delivery = Record::Delivery(Delivery {
        submission_id: SUBMISSION.into(),
        run_id: "a-different-turn".into(),
        mode: "steer".into(),
        input: Vec::new(),
        tool_call_id: None,
        appended_text: None,
        written_at_ms: None,
        tags_v1: None,
        input_listed: None,
        message: None,
    });
    for (name, contradiction) in [
        ("start linked only by run id", run_start(RUN, None, None)),
        (
            "start linked only by submission id",
            run_start("a-different-turn", Some(SUBMISSION), None),
        ),
        ("delivery to another turn", delivery),
    ] {
        for (position, insert_at) in [("before refusal", 1), ("after refusal", 2)] {
            let mut records = control.to_vec();
            records.insert(insert_at, contradiction.clone());
            check(&format!("{name} {position}"), &records, false);
        }
    }
}

#[test]
fn replacement_requires_one_unbound_queued_send_and_one_terminal() {
    let [queued_send, refusal] = control();
    check(
        "one queued send and one refusal",
        &[queued_send.clone(), refusal.clone()],
        true,
    );
    assert!(
        matches!(
            evidence(&[queued_send.clone(), refusal.clone()], SENDER, true),
            Ok(false)
        ),
        "active binding"
    );
    for (name, records) in [
        (
            "repeated queued send",
            vec![queued_send.clone(), refusal.clone(), queued_send.clone()],
        ),
        (
            "second terminal",
            vec![queued_send.clone(), refusal.clone(), refused()],
        ),
        ("terminal without queue record", vec![refusal.clone()]),
        (
            "same sender has a second submission still waiting",
            vec![
                queued_send.clone(),
                refusal,
                queued(OTHER_SUBMISSION, receipt(SENDER)),
            ],
        ),
        ("message still waiting", vec![queued_send]),
    ] {
        check(name, &records, false);
    }
}

#[test]
fn replacement_excludes_steers_and_starts_that_might_name_the_old_send() {
    let steer = |receipt: Value| {
        Record::Steer(Steer {
            input: Vec::new(),
            written_at_ms: None,
            tags_v1: None,
            receipt: Some(receipt.into()),
            media: Vec::new(),
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        })
    };
    let start = run_start("a-different-turn", None, Some((OLD, SENDER)));
    let Record::RunStart(mut seeded) = start.clone() else {
        unreachable!("fixture is a RunStart")
    };
    seeded.seeded = Some(true);
    let Record::RunStart(mut unattributed) = start.clone() else {
        unreachable!("fixture is a RunStart")
    };
    unattributed.run_choices = None;
    let mut null_sender = unattributed.clone();
    null_sender.principal = Some(json!(sender(OTHER)));
    null_sender.run_choices = Some(json!({"record": {"sent_by": null}}));
    let mut unverified = unattributed.clone();
    unverified.principal = Some(json!(BindPrincipal::Unverified));
    let seeded = Record::RunStart(seeded);
    check(
        "seeded start alone is not proof",
        std::slice::from_ref(&seeded),
        false,
    );
    let control = control();
    check("refusal alone", &control, true);
    for (name, record, expected) in [
        (
            "steer explicitly sent by this sender",
            steer(json!({"send_id": OLD, "sent_by": sender(SENDER)})),
            false,
        ),
        (
            "steer without recorded sender",
            steer(json!({"send_id": OLD})),
            false,
        ),
        (
            "steer with principal but no sent_by",
            steer(json!({"send_id": OLD, "principal": sender(OTHER)})),
            false,
        ),
        (
            "steer explicitly sent by another sender",
            steer(json!({"send_id": OLD, "sent_by": sender(OTHER)})),
            true,
        ),
        (
            "steer sent by an unverified caller",
            steer(json!({"send_id": OLD, "sent_by": BindPrincipal::Unverified})),
            false,
        ),
        (
            "non-seeded same-sender start under the send id",
            start,
            false,
        ),
        (
            "unattributed start under the send id",
            Record::RunStart(unattributed),
            false,
        ),
        (
            "explicitly null start sender does not fall back to another principal",
            Record::RunStart(null_sender),
            false,
        ),
        (
            "unverified start under the send id",
            Record::RunStart(unverified),
            false,
        ),
        (
            "different sender started another run",
            run_start("a-different-turn", None, Some((OLD, OTHER))),
            true,
        ),
        ("seeded send id belongs to an import", seeded, true),
    ] {
        let mut records = control.to_vec();
        records.push(record);
        check(name, &records, expected);
    }
}

#[test]
fn replacement_rejects_nonrefusing_and_inconsistent_terminals() {
    let [queued, refusal] = control();
    check("refusal for this run", &[queued.clone(), refusal], true);
    let undecodable_reason = json!({"kind": "unrecognized"});
    assert!(matches!(
        end_reason(&undecodable_reason),
        Err(StatusError::Damaged(_))
    ));
    for (name, terminal) in [
        ("simple retraction", retraction(SUBMISSION, None, None)),
        ("expired", ended(json!({"kind": "expired"}))),
        (
            "superseded",
            ended(json!({"kind": "superseded", "by": OTHER_SUBMISSION})),
        ),
        (
            "delivery unknown",
            ended(json!({"code": "delivery_unknown", "cause": "storage_damage"})),
        ),
        (
            "legacy failure names another run",
            retraction(SUBMISSION, Some(failure("another-run")), None),
        ),
        (
            "modern reason with failure for another run",
            retraction(
                SUBMISSION,
                Some(failure("another-run")),
                Some(json!({"kind": "routing_refused"})),
            ),
        ),
        (
            "modern reason with malformed failure",
            retraction(
                SUBMISSION,
                Some(json!({"run_id": RUN})),
                Some(json!({"kind": "routing_refused"})),
            ),
        ),
        (
            "an undecodable end reason is not a read error",
            ended(undecodable_reason),
        ),
        (
            "refusal names another submission",
            retraction(OTHER_SUBMISSION, Some(failure(RUN)), None),
        ),
    ] {
        check(name, &[queued.clone(), terminal], false);
    }
}

#[test]
fn replacement_requires_exact_sender_and_agreeing_receipt() {
    for (name, receipt, ordered, expected) in [
        ("owner's receipt", receipt(SENDER), None, true),
        ("missing receipt", None, None, false),
        (
            "order names sender but has no receipt",
            None,
            Some(order(json!(sender(SENDER)))),
            false,
        ),
        ("wrong sender", receipt(OTHER), None, false),
        (
            "sender absent from receipt",
            Some(json!({}).into()),
            None,
            false,
        ),
        (
            "undecodable receipt sender",
            Some(json!({"sent_by": "undecodable"}).into()),
            None,
            false,
        ),
        (
            "undecodable order sender",
            receipt(SENDER),
            Some(order(json!({"kind": "reserved"}))),
            false,
        ),
        (
            "order and receipt disagree about sent_by",
            Some(json!({"sent_by": sender(OTHER)}).into()),
            Some(order(json!(sender(SENDER)))),
            false,
        ),
        (
            "delegated receipt names a different running principal",
            Some(json!({"principal": sender(OTHER), "sent_by": sender(SENDER)}).into()),
            Some(order(json!(sender(SENDER)))),
            true,
        ),
    ] {
        let mut records = Vec::from_iter(ordered);
        records.extend([queued(SUBMISSION, receipt), refused()]);
        check(name, &records, expected);
    }
    let mut delegated = [
        order(json!(sender(SENDER))),
        queued(SUBMISSION, receipt(OTHER)),
        refused(),
    ];
    check("delegated order before queue record", &delegated, true);
    delegated.swap(0, 1);
    check(
        "order written after queue record is inconsistent",
        &delegated,
        false,
    );

    let former_name = [queued(SUBMISSION, receipt("prefrontal-core")), refused()];
    assert!(matches!(
        evidence(&former_name, "prefrontal-core", false),
        Ok(true)
    ));
    assert!(matches!(
        evidence(&former_name, "prefrontal", false),
        Ok(false)
    ));
}

#[test]
fn replacement_distinguishes_senders_sharing_a_send_id() {
    let [queued_send, refusal] = control();
    let mut records = [
        queued_send,
        refusal,
        queued(OTHER_SUBMISSION, receipt(OTHER)),
    ];
    check(
        "different resolved sender's submission is ignored",
        &records,
        true,
    );
    assert!(
        matches!(evidence(&records, OTHER, false), Ok(false)),
        "other sender is still waiting"
    );
    records[2] = queued(OTHER_SUBMISSION, Some(json!({}).into()));
    check(
        "an unresolved competing submission cannot be ignored",
        &records,
        false,
    );
}

#[test]
fn replacement_rejects_unverified_and_competing_unattributed_senders() {
    let unverified = owner_receipt(BindPrincipal::Unverified);
    let queued_unverified = queued(SUBMISSION, Some(unverified.clone().into()));
    let terminal = refused();
    let result = evidence_at(
        &[(1, &queued_unverified), (2, &terminal)],
        &BindPrincipal::Unverified,
        false,
    );
    assert!(
        matches!(result, Ok(false)),
        "unverified on both sides: {result:?}"
    );

    let direct = queued(
        SUBMISSION,
        Some(owner_receipt(BindPrincipal::Direct).into()),
    );
    let result = evidence_at(
        &[(1, &direct), (2, &terminal)],
        &BindPrincipal::Direct,
        false,
    );
    assert!(
        matches!(result, Ok(true)),
        "direct owner with no sent_by: {result:?}"
    );

    let [queued_send, refusal] = control();
    check(
        "refusal alone",
        &[queued_send.clone(), refusal.clone()],
        true,
    );
    for (name, competing) in [
        ("unverified competing owner", unverified),
        (
            "unverified sent_by with a known competing principal",
            json!({"sent_by": BindPrincipal::Unverified, "principal": sender(OTHER)}),
        ),
        (
            "null sent_by with a known competing principal",
            json!({"sent_by": null, "principal": sender(OTHER)}),
        ),
        (
            "invalid sent_by with a known competing principal",
            json!({"sent_by": "undecodable", "principal": sender(OTHER)}),
        ),
    ] {
        check(
            name,
            &[
                queued_send.clone(),
                refusal.clone(),
                queued(OTHER_SUBMISSION, Some(competing.into())),
            ],
            false,
        );
    }
}

#[test]
fn replacement_distinguishes_an_omitted_sender_from_an_explicit_invalid_sender() {
    let owner = owner_receipt(sender(SENDER));
    assert!(owner.get("sent_by").is_none());
    let owner_send = queued(SUBMISSION, Some(owner.clone().into()));
    check(
        "the writer omits sent_by for an owner receipt",
        &[owner_send.clone(), refused()],
        true,
    );

    for (name, invalid) in [
        ("null", Value::Null),
        ("undecodable", json!({"kind": "reserved"})),
        ("unverified", json!(BindPrincipal::Unverified)),
    ] {
        let mut malformed = owner.clone();
        malformed["sent_by"] = invalid.clone();
        let malformed = queued(SUBMISSION, Some(malformed.into()));
        check(
            &format!("{name} in receipt cannot fall back to principal"),
            &[malformed.clone(), refused()],
            false,
        );
        check(
            &format!("{name} in receipt cannot fall back to order"),
            &[order(json!(sender(SENDER))), malformed, refused()],
            false,
        );
        check(
            &format!("{name} in order cannot fall back to receipt"),
            &[order(invalid), owner_send.clone(), refused()],
            false,
        );
    }
}

#[tokio::test]
async fn replacement_reader_returns_no_proof_for_invalid_or_unknown_ids() {
    let mut session = Session::create(
        MemoryBackend::default(),
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "test".into(),
            session: "replacement-ids".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    session.append(&control(), true).await.unwrap();
    for (name, old_id, new_id, expected) in [
        ("known refused id", OLD, NEW, true),
        ("empty old id", "", NEW, false),
        ("empty new id", OLD, "", false),
        ("equal ids", OLD, OLD, false),
        ("old id unknown to the session", "unknown", NEW, false),
    ] {
        let result = replacement_proven(&session, &sender(SENDER), old_id, new_id).await;
        assert!(
            matches!(result, Ok(actual) if actual == expected),
            "{name}: {result:?}"
        );
    }
}
