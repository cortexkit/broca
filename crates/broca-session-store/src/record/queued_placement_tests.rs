use super::{Record, RunStart};
use crate::checkpoint::Checkpoint;
use crate::codec::{DecodeError, Message as _};
use crate::fold::{conversation::Conversation, operations::Operations};
use broca_records::admission_id::second_admission_id;
use serde_json::{json, Value};

const RUN: &str = "fixture-run";
pub(crate) const SECOND: &str = "fixture-run:0123456789abcdef";
const PRIVATE: &str = "synthetic-private-value";

fn start(marker: Option<Value>) -> Box<RunStart> {
    let Record::RunStart(mut start) = crate::fold::media::tests::start(RUN, Vec::new(), false)
    else {
        unreachable!()
    };
    start.submission_id = Some(format!("sub-{RUN}"));
    start.send_id = Some("fixture-send".into());
    start.run_choices = marker.map(|id| json!({"record": {"queued_placement_id": id}}));
    start
}

fn decode(start: Box<RunStart>) -> Result<Record, DecodeError> {
    let record = Record::RunStart(start);
    Record::decode(record.kind(), &record.encode_body())
}

fn assert_marker_error(error: DecodeError) {
    assert_eq!(error.at, "RunStart.run_choices.record.queued_placement_id");
    assert!(!format!("{error:?} {error}").contains(PRIVATE));
}

#[test]
fn queued_placement_id_round_trips_as_a_run_choice() {
    let mut start = start(Some(json!(SECOND)));
    start.route_decision_id = Some("fixture-decision".into());
    start.seeded = Some(false);
    start.run_choices.as_mut().unwrap()["config"] = json!({"other": true});
    let record = Record::RunStart(start);
    let bytes = record.encode_body();
    let decoded = Record::decode(record.kind(), &bytes).unwrap();
    assert_eq!(decoded, record);
    assert_eq!(decoded.encode_body(), bytes);
    let Record::RunStart(start) = decoded else {
        unreachable!()
    };
    assert_eq!(start.queued_placement_id().unwrap(), Some(SECOND));
}

#[test]
fn queued_placement_id_refuses_malformed_or_conflicting_claims() {
    for marker in [
        Value::Null,
        json!(2),
        json!({"id": PRIVATE}),
        json!(PRIVATE),
        json!("fixture-run:0123456789ABCDEf"),
        json!("other-run:0123456789abcdef"),
        json!(RUN),
    ] {
        let start = start(Some(marker));
        assert_marker_error(start.queued_placement_id().unwrap_err());
        assert_marker_error(decode(start).unwrap_err());
    }

    let mut grant = start(Some(json!(SECOND)));
    grant.auth_selection = Some(json!({"credential_id": PRIVATE}));
    let mut null_grant = start(Some(json!(SECOND)));
    null_grant.auth_selection = Some(Value::Null);
    let mut seeded = start(Some(json!(SECOND)));
    seeded.seeded = Some(true);
    let mut foreign_submission = start(Some(json!(SECOND)));
    foreign_submission.submission_id = Some(PRIVATE.into());
    let mut absent_submission = start(Some(json!(SECOND)));
    absent_submission.submission_id = None;
    let mut absent_send = start(Some(json!(SECOND)));
    absent_send.send_id = None;
    let mut empty_send = start(Some(json!(SECOND)));
    empty_send.send_id = Some(String::new());
    for start in [
        grant,
        null_grant,
        seeded,
        foreign_submission,
        absent_submission,
        absent_send,
        empty_send,
    ] {
        assert_marker_error(decode(start).unwrap_err());
    }
}

#[test]
fn queued_placement_id_forbids_config_overrides_only_on_marked_starts() {
    for member in ["auth_selection", "route_decision_id"] {
        for value in [Value::Null, json!(PRIVATE), json!({"id": PRIVATE})] {
            let mut start = start(Some(json!(SECOND)));
            start.run_choices.as_mut().unwrap()["config"] = json!({(member): value});
            assert_marker_error(decode(start.clone()).unwrap_err());
            start.run_choices.as_mut().unwrap()["record"] = json!({"sent_by": "fixture-sender"});
            let record = Record::RunStart(start);
            let bytes = record.encode_body();
            let decoded = Record::decode(record.kind(), &bytes).unwrap();
            assert_eq!(decoded, record);
            assert_eq!(decoded.encode_body(), bytes);
            let Record::RunStart(start) = decoded else {
                unreachable!()
            };
            assert_eq!(start.queued_placement_id().unwrap(), None);
        }
    }
}

#[test]
fn queued_placement_id_keeps_the_truncating_routing_grammar() {
    let prefix = "r".repeat(111);
    let own_run = format!("{prefix}-one");
    let other_run = format!("{prefix}-two");
    let id = second_admission_id(&other_run, 1);
    let mut start = start(Some(json!(id)));
    start.run_id = own_run.clone();
    start.submission_id = Some(format!("sub-{other_run}"));
    assert_marker_error(decode(start.clone()).unwrap_err());

    start.submission_id = Some(format!("sub-{own_run}"));
    let Record::RunStart(decoded) = decode(start).unwrap() else {
        unreachable!()
    };
    assert_eq!(decoded.queued_placement_id().unwrap(), Some(id.as_str()));
}

pub(crate) fn checkpoint_operations(
    run_marker: Option<Value>,
    first_marker: Option<Value>,
) -> Operations {
    let mut operational = Operations::default();
    operational.apply(&Record::RunStart(start(None))).unwrap();
    operational.run.as_mut().unwrap().start = Some(*start(run_marker));
    operational.owner.first_start = Some(*start(first_marker));
    operational
}

#[test]
fn queued_placement_id_refuses_malformed_claims_in_either_start_in_a_checkpoint() {
    let read = |operational| {
        Checkpoint::decode(
            &Checkpoint {
                covers_through: 1,
                next_seq: 2,
                conversation: Conversation::new(false),
                operational,
                transcript_base: None,
                ledger_base: Some(1),
                activity_ms: None,
                media: None,
            }
            .encode(),
        )
    };
    for bad in [Value::Null, json!(PRIVATE)] {
        assert_marker_error(read(checkpoint_operations(Some(bad.clone()), None)).unwrap_err());
        assert_marker_error(read(checkpoint_operations(None, Some(bad))).unwrap_err());
    }
    let valid = checkpoint_operations(Some(json!(SECOND)), Some(json!(SECOND)));
    let expected = valid.encode();
    assert_eq!(read(valid).unwrap().operational.encode(), expected);
}
