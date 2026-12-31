use super::*;
use crate::codec::put_req;
use crate::record::{kind_stream, Record, Stream};

const SENTINEL: &str = "fixture-private-sentinel";
const TAG_ONLY: &[u8] = br#"{"kind":"StepSpendQuestion"}"#;

#[derive(Clone, Copy)]
struct Fixture<'a> {
    run: &'a str,
    step: u64,
    placement: &'a str,
    issuer: &'a str,
    started: u64,
    credential: &'a str,
    phase: StepSpendPhase,
    terms: &'a str,
}

const PLACEMENT: Fixture<'static> = Fixture {
    run: "r",
    step: 1,
    placement: "p",
    issuer: "i",
    started: 5,
    credential: "c",
    phase: StepSpendPhase::Placement,
    terms: r#"{"kind":"model"}"#,
};

const EXTENSION: Fixture<'static> = Fixture {
    phase: StepSpendPhase::Extension,
    terms: r#"{"hold_id":"h","kind":"model","request_id":"x"}"#,
    ..PLACEMENT
};

impl Fixture<'_> {
    fn record(self) -> Result<Record, DecodeError> {
        StepSpendQuestion::new(
            StepSpendQuestionInput {
                run_id: self.run.into(),
                step_id: self.step,
                placement_id: self.placement.into(),
                issuer: self.issuer.into(),
                started_at_ms: self.started,
                credential_id: self.credential.into(),
                phase: self.phase,
            },
            self.terms,
        )
        .map(|question| Record::StepSpendQuestion(Box::new(question)))
    }

    // Use individual field writers to supply malformed bodies without creating an invalid question.
    fn untrusted_body(self, phase: u64) -> Vec<u8> {
        let mut bytes = Vec::new();
        put_req(&mut bytes, 1, false, &self.run.to_owned());
        put_req(&mut bytes, 2, false, &self.step);
        put_req(&mut bytes, 3, false, &self.placement.to_owned());
        put_req(&mut bytes, 4, false, &self.issuer.to_owned());
        put_req(&mut bytes, 5, false, &self.started);
        put_req(&mut bytes, 6, false, &self.credential.to_owned());
        put_req(&mut bytes, 7, false, &phase);
        put_req(&mut bytes, 8, false, &self.terms.to_owned());
        bytes
    }

    fn assert_refused(self) -> DecodeError {
        let construction = self.record().unwrap_err();
        let decode = Record::decode(123, &self.untrusted_body(self.phase as u64)).unwrap_err();
        assert_eq!(construction, decode);
        assert_private_error(&decode);
        decode
    }
}

fn assert_private_error(error: &DecodeError) {
    assert!(!format!("{error:?}").contains(SENTINEL));
    assert!(!error.to_string().contains(SENTINEL));
}

fn question(record: &Record) -> &StepSpendQuestion {
    let Record::StepSpendQuestion(question) = record else {
        panic!("a step spend question was expected");
    };
    question
}

#[test]
fn fixed_ledger_bodies_round_trip() {
    // Field keys and payload sizes are literal. The ledger frame supplies kind 123 separately.
    const PREFIX: &[u8] = b"\x12\x01r\x20\x01\x32\x01p\x42\x01i\x50\x05\x62\x01c\x70";
    let cases: [(StepSpendPhase, Option<u64>, &str, &[u8]); 6] = [
        (
            StepSpendPhase::Lookup,
            Some(42),
            r#"{"est_cost_nanos":42,"kind":"model"}"#,
            b"\x01\x82\x01\x24{\"est_cost_nanos\":42,\"kind\":\"model\"}",
        ),
        (
            StepSpendPhase::Extension,
            Some(7),
            r#"{"est_cost_nanos":7,"hold_id":"h","kind":"model","request_id":"x"}"#,
            b"\x02\x82\x01\x42{\"est_cost_nanos\":7,\"hold_id\":\"h\",\"kind\":\"model\",\"request_id\":\"x\"}",
        ),
        (
            StepSpendPhase::Extension,
            None,
            EXTENSION.terms,
            b"\x02\x82\x01\x2f{\"hold_id\":\"h\",\"kind\":\"model\",\"request_id\":\"x\"}",
        ),
        (
            StepSpendPhase::Placement,
            Some(0),
            r#"{"est_cost_nanos":0,"kind":"model"}"#,
            b"\x03\x82\x01\x23{\"est_cost_nanos\":0,\"kind\":\"model\"}",
        ),
        (
            StepSpendPhase::Placement,
            Some(8),
            r#"{"est_cost_nanos":8,"kind":"model"}"#,
            b"\x03\x82\x01\x23{\"est_cost_nanos\":8,\"kind\":\"model\"}",
        ),
        (
            StepSpendPhase::Placement,
            None,
            PLACEMENT.terms,
            b"\x03\x82\x01\x10{\"kind\":\"model\"}",
        ),
    ];
    for (phase, price, terms, suffix) in cases {
        let expected = [PREFIX, suffix].concat();
        let record = Fixture {
            phase,
            terms,
            ..PLACEMENT
        }
        .record()
        .unwrap();
        assert_eq!(record.encode_body(), expected);
        let decoded = Record::decode(123, &expected).unwrap();
        assert_eq!(decoded, record);
        let question = question(&decoded);
        assert_eq!(question.phase(), phase);
        assert_eq!(question.terms().est_cost_nanos(), price);
        assert_eq!(
            question.wire_request_id(),
            if phase == StepSpendPhase::Extension {
                "x"
            } else {
                "p"
            }
        );
    }
}

#[test]
fn ledger_question_has_no_activity_setup_parts_or_index_ids() {
    let record = EXTENSION.record().unwrap();
    assert_eq!(record.kind(), 123);
    assert_eq!(kind_stream(122), Some(Stream::Ledger));
    assert_eq!(kind_stream(123), Some(Stream::Ledger));
    assert_eq!(record.stream(), Stream::Ledger);
    assert_eq!(record.name(), "StepSpendQuestion");
    assert_eq!(record.activity_ms(), None);
    assert!(record.setup_parts().refs().is_empty());
    assert!(crate::idindex::record_ids(&record).is_empty());
}

fn assert_only_durable_channel_changes(before: Fixture<'_>, after: Fixture<'_>) {
    let before = before.record().unwrap();
    let after = after.record().unwrap();
    let old_body = before.encode_body();
    let new_body = after.encode_body();
    assert_ne!(old_body, new_body);
    let old = Record::decode(123, &old_body).unwrap();
    let new = Record::decode(123, &new_body).unwrap();
    assert_ne!(old, new);
    assert_eq!(old, before);
    assert_eq!(new, after);
    for record in [before, after, old, new] {
        assert_eq!(serde_json::to_vec(&record).unwrap(), TAG_ONLY);
        assert_eq!(serde_json::to_vec(question(&record)).unwrap(), b"{}");
        assert_eq!(
            format!("{record:?}"),
            "StepSpendQuestion(StepSpendQuestion([redacted]))"
        );
        assert_eq!(
            format!("{:?}", question(&record).terms()),
            "StepSpendTerms([redacted])"
        );
    }
}

#[test]
fn every_message_field_is_durable_and_stays_private() {
    for changed in [
        Fixture {
            run: SENTINEL,
            ..PLACEMENT
        },
        Fixture {
            step: 2,
            ..PLACEMENT
        },
        Fixture {
            placement: SENTINEL,
            ..PLACEMENT
        },
        Fixture {
            issuer: SENTINEL,
            ..PLACEMENT
        },
        Fixture {
            started: 0,
            ..PLACEMENT
        },
        Fixture {
            credential: SENTINEL,
            ..PLACEMENT
        },
        Fixture {
            phase: StepSpendPhase::Lookup,
            ..PLACEMENT
        },
        Fixture {
            terms: r#"{"est_cost_nanos":0,"kind":"model"}"#,
            ..PLACEMENT
        },
    ] {
        assert_only_durable_channel_changes(PLACEMENT, changed);
    }
}

#[test]
fn every_variable_terms_member_is_durable_and_stays_private() {
    for terms in [
        r#"{"agent_id":"fixture-private-sentinel","hold_id":"h","kind":"model","request_id":"x"}"#,
        r#"{"card":"never","hold_id":"h","kind":"model","request_id":"x"}"#,
        r#"{"est_cost_nanos":0,"hold_id":"h","kind":"model","request_id":"x"}"#,
        r#"{"hold_id":"fixture-private-sentinel","kind":"model","request_id":"x"}"#,
        r#"{"hold_id":"h","kind":"model","project_id":"fixture-private-sentinel","request_id":"x"}"#,
        r#"{"hold_id":"h","kind":"model","request_id":"fixture-private-sentinel"}"#,
        r#"{"hold_id":"h","kind":"model","request_id":"x","run_id":"r"}"#,
    ] {
        assert_only_durable_channel_changes(EXTENSION, Fixture { terms, ..EXTENSION });
    }
}

#[test]
fn terms_are_closed_canonical_and_exact_and_errors_are_private() {
    for terms in [
        r#"{"kind":"model", "project_id":"fixture-private-sentinel"}"#,
        r#"{"kind":"model","agent_id":"fixture-private-sentinel"}"#,
        r#"{"agent_id":"\u0066ixture-private-sentinel","kind":"model"}"#,
        r#"{"fixture-private-sentinel":"hidden","kind":"model"}"#,
        r#"{"fixture-private-sentinel":"first","fixture-private-sentinel":"second","kind":"model"}"#,
        r#"{"agent_id":"fixture-private-sentinel","agent_id":"other","kind":"model"}"#,
        r#"{"kind":"fixture-private-sentinel"}"#,
        r#"{"card":"fixture-private-sentinel","kind":"model"}"#,
        r#"{"card":null,"kind":"model"}"#,
        r#"{"agent_id":null,"kind":"model"}"#,
        r#"{"project_id":null,"kind":"model"}"#,
        r#"{"kind":"model","run_id":null}"#,
        r#"{"hold_id":null,"kind":"model"}"#,
        r#"{"kind":"model","request_id":null}"#,
        r#"{"est_cost_nanos":null,"kind":"model"}"#,
        r#"{"est_cost_nanos":-1,"kind":"model"}"#,
        r#"{"est_cost_nanos":1.0,"kind":"model"}"#,
        r#"{"est_cost_nanos":"1","kind":"model"}"#,
        r#"{"agent_id":"fixture-private-sentinel"}"#,
        r#"{"kind":"fixture-private-sentinel""#,
        r#"{"kind":"search"}"#,
        r#"{"kind":null}"#,
        "null",
    ] {
        Fixture { terms, ..PLACEMENT }.assert_refused();
    }
}

#[test]
fn phase_controls_request_shape() {
    for phase in [StepSpendPhase::Lookup, StepSpendPhase::Placement] {
        for terms in [
            EXTENSION.terms,
            r#"{"hold_id":"h","kind":"model"}"#,
            r#"{"kind":"model","request_id":"x"}"#,
        ] {
            Fixture {
                phase,
                terms,
                ..PLACEMENT
            }
            .assert_refused();
        }
    }
    for terms in [
        PLACEMENT.terms,
        r#"{"hold_id":"h","kind":"model"}"#,
        r#"{"kind":"model","request_id":"x"}"#,
        r#"{"hold_id":"h","kind":"model","request_id":"p"}"#,
    ] {
        Fixture { terms, ..EXTENSION }.assert_refused();
    }
    assert_private_error(&Record::decode(123, &EXTENSION.untrusted_body(4)).unwrap_err());
    assert!(Record::decode(123, &EXTENSION.untrusted_body(0)).is_err());
    Fixture {
        step: 0,
        ..PLACEMENT
    }
    .assert_refused();
    Fixture {
        terms: r#"{"kind":"model","run_id":"fixture-private-sentinel"}"#,
        ..PLACEMENT
    }
    .assert_refused();
}

const INVALID_IDS: [&str; 3] = ["", "   ", "fixture-private-sentinel\n"];

macro_rules! invalid_message_id {
    ($test:ident, $field:ident) => {
        #[test]
        fn $test() {
            for id in INVALID_IDS {
                Fixture {
                    $field: id,
                    ..PLACEMENT
                }
                .assert_refused();
            }
        }
    };
}

invalid_message_id!(run_id_must_not_be_empty_blank_or_controlled, run);
invalid_message_id!(
    placement_id_must_not_be_empty_blank_or_controlled,
    placement
);
invalid_message_id!(
    credential_id_must_not_be_empty_blank_or_controlled,
    credential
);

#[test]
fn only_a_question_without_a_hold_can_lack_an_issuer() {
    for issuer in &INVALID_IDS[1..] {
        Fixture {
            issuer,
            ..PLACEMENT
        }
        .assert_refused();
    }
    for phase in [StepSpendPhase::Lookup, StepSpendPhase::Placement] {
        let unheard = Fixture {
            issuer: "",
            phase,
            ..PLACEMENT
        };
        let read = Record::decode(123, &unheard.untrusted_body(phase as u64)).unwrap();
        assert_eq!(read, unheard.record().unwrap());
        assert_eq!(question(&read).issuer(), "");
    }
    Fixture {
        issuer: "",
        ..EXTENSION
    }
    .assert_refused();
}

macro_rules! invalid_terms_id {
    ($test:ident, $fixture:ident, $field:literal) => {
        #[test]
        fn $test() {
            for id in INVALID_IDS {
                let mut terms: serde_json::Value = serde_json::from_str($fixture.terms).unwrap();
                terms[$field] = id.into();
                Fixture {
                    terms: &terms.to_string(),
                    ..$fixture
                }
                .assert_refused();
            }
        }
    };
}

invalid_terms_id!(
    agent_id_must_not_be_empty_blank_or_controlled,
    PLACEMENT,
    "agent_id"
);
invalid_terms_id!(
    project_id_must_not_be_empty_blank_or_controlled,
    PLACEMENT,
    "project_id"
);
invalid_terms_id!(
    hold_id_must_not_be_empty_blank_or_controlled,
    EXTENSION,
    "hold_id"
);
invalid_terms_id!(
    request_id_must_not_be_empty_blank_or_controlled,
    EXTENSION,
    "request_id"
);

#[test]
fn budget_validates_the_placement_id_even_when_it_is_not_the_wire_request_id() {
    let long = SENTINEL.repeat(100);
    for template in [
        PLACEMENT,
        Fixture {
            phase: StepSpendPhase::Lookup,
            ..PLACEMENT
        },
        EXTENSION,
    ] {
        assert_eq!(
            Fixture {
                placement: &long,
                ..template
            }
            .assert_refused()
            .kind,
            DecodeErrorKind::BadValue("invalid placement request identifier")
        );
    }
}

#[test]
fn budget_validates_the_priced_and_unpriced_proposals() {
    let long = SENTINEL.repeat(100);
    for terms in [
        format!(r#"{{"hold_id":"h","kind":"model","request_id":"{long}"}}"#),
        format!(r#"{{"est_cost_nanos":42,"hold_id":"h","kind":"model","request_id":"{long}"}}"#),
        r#"{"est_cost_nanos":18446744073709551615,"hold_id":"h","kind":"model","request_id":"x"}"#
            .to_owned(),
    ] {
        assert_eq!(
            Fixture {
                terms: &terms,
                ..EXTENSION
            }
            .assert_refused()
            .kind,
            DecodeErrorKind::BadValue("invalid step spend proposal")
        );
    }
}

#[test]
fn encoded_terms_limit_is_checked_before_json_parsing() {
    let make_terms = |agent: &str| format!(r#"{{"agent_id":"{agent}","kind":"model"}}"#);
    let agent_len = 16_384 - make_terms("").len();
    let at_limit = make_terms(&"a".repeat(agent_len));
    let valid = Fixture {
        terms: &at_limit,
        ..PLACEMENT
    }
    .record()
    .unwrap();
    assert_eq!(Record::decode(123, &valid.encode_body()).unwrap(), valid);

    let over_limit = make_terms(&"a".repeat(agent_len + 1));
    let malformed = format!("{SENTINEL}{}", " ".repeat(16_384));
    for terms in [&over_limit, &malformed] {
        assert_eq!(
            Fixture { terms, ..PLACEMENT }.assert_refused().kind,
            DecodeErrorKind::BadValue("step spend terms exceed the encoded size limit")
        );
    }
}
