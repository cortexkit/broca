use super::{EarlierPart, EarlierParts};
use crate::codec::{DecodeErrorKind, Message as _};
use crate::head::SessionStart;
use crate::session::{PartRef, PartThrough};

fn part(first: u64, tag_before: u64, through: u64, tag_checkpoint: u64) -> EarlierPart {
    EarlierPart {
        store: "broca".into(),
        part: PartRef {
            locator: format!("p1.0123456789abcdef.{}", "a".repeat(64)),
            incarnation: "b".repeat(32),
            position: "s1.77".into(),
            first,
            tag_before,
            through: PartThrough {
                ordinal: through,
                mid: format!("m{}", through - 1),
                tag_checkpoint,
            },
        },
    }
}

/// Three parts, the last without a numbered message.
fn parts() -> EarlierParts {
    EarlierParts {
        parts: vec![
            part(1, 0, 600, 4_000),
            part(601, 4_000, 1_399, 9_311),
            part(1_400, 9_311, 1_400, 9_311),
        ],
    }
}

const START: SessionStart = SessionStart {
    first_ordinal: 1_401,
    tag_before: 9_311,
};

#[test]
fn a_list_that_ends_where_the_session_starts_is_accepted() {
    assert_eq!(parts().check(&START), Ok(()));
    let bytes = parts().encode();
    assert_eq!(EarlierParts::decode(&bytes).unwrap(), parts());
}

#[test]
fn a_list_with_a_gap_or_another_end_is_refused() {
    const MESSAGES: &str = "the earlier parts' messages don't follow each other";
    const NUMBERS: &str = "the earlier parts' part numbers don't follow each other";
    const END: &str = "the earlier parts don't end where the session starts";
    type Change = fn(&mut Vec<EarlierPart>);
    let cases: [(&str, Change); 12] = [
        ("the list of earlier parts is empty", |parts| parts.clear()),
        (MESSAGES, |parts| {
            parts.remove(0);
        }),
        (MESSAGES, |parts| parts[1].part.first = 602),
        (MESSAGES, |parts| parts[1].part.first = 600),
        (MESSAGES, |parts| parts[0].part.first = 0),
        (MESSAGES, |parts| parts[2].part.through.ordinal = 1_399),
        (NUMBERS, |parts| parts[0].part.tag_before = 1),
        (NUMBERS, |parts| parts[1].part.tag_before = 4_001),
        (NUMBERS, |parts| {
            parts[1].part.through.tag_checkpoint = 3_999
        }),
        (END, |parts| {
            parts.pop();
        }),
        (END, |parts| parts[2].part.through.ordinal = 1_401),
        (END, |parts| parts[2].part.through.tag_checkpoint = 9_312),
    ];
    for (at, (reason, change)) in cases.into_iter().enumerate() {
        let mut changed = parts();
        change(&mut changed.parts);
        assert_eq!(changed.check(&START), Err(reason), "case {at}");
    }
    let mut endless = parts();
    endless.parts[2].part.through.ordinal = u64::MAX;
    assert_eq!(
        endless.check(&START),
        Err("an earlier part ends at a number no message can follow")
    );
}

/// 256 parts are the most, and one more is refused before anything else about them is looked at.
#[test]
fn a_list_is_no_longer_than_its_limit() {
    let many = |count: u64| EarlierParts {
        parts: (1..=count).map(|n| part(n, 0, n, 0)).collect(),
    };
    let start = |first_ordinal| SessionStart {
        first_ordinal,
        tag_before: 0,
    };
    assert_eq!(many(256).check(&start(257)), Ok(()));
    assert_eq!(many(257).check(&start(258)), Err("too many earlier parts"));
}

#[test]
fn a_parts_texts_have_the_lengths_the_runners_agreed_on() {
    const NAME: &str = "an earlier part's store name is malformed";
    const TEXT: &str = "an earlier part's reference has a text that is empty or too long";
    let check = |change: &dyn Fn(&mut EarlierPart)| {
        let mut changed = parts();
        change(&mut changed.parts[1]);
        changed.check(&START)
    };
    for good in ["a", "thalamus-harness", "b2-", &"z".repeat(32)] {
        assert_eq!(check(&|part| part.store = good.into()), Ok(()), "{good}");
    }
    for bad in [
        "",
        "2b",
        "-b",
        "Broca",
        "bröca",
        "a_b",
        "a b",
        &"z".repeat(33),
    ] {
        assert_eq!(check(&|part| part.store = bad.into()), Err(NAME), "{bad}");
    }
    type Member = fn(&mut PartRef) -> &mut String;
    let members: [(usize, Member); 3] = [
        (1_024, |part| &mut part.locator),
        (128, |part| &mut part.incarnation),
        (256, |part| &mut part.position),
    ];
    for (longest, member) in members {
        for (len, expected) in [
            (0, Err(TEXT)),
            (1, Ok(())),
            (longest, Ok(())),
            (longest + 1, Err(TEXT)),
        ] {
            let checked = check(&|part| *member(&mut part.part) = "x".repeat(len));
            assert_eq!(checked, expected, "{len} of {longest}");
        }
    }
}

/// A build that knows where a session starts but not its earlier parts refuses the head, rather
/// than serving the session as if its older messages had never been.
#[test]
fn a_decoder_without_the_field_refuses_it() {
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct HeadBeforeEarlierParts {
            20 opt [must] start: SessionStart,
        }
    }
    crate::message! {
        @fixture
        #[derive(Debug)]
        struct HeadWithEarlierParts {
            20 opt [must] start: SessionStart,
            21 opt [must] earlier: EarlierParts,
        }
    }
    let bytes = HeadWithEarlierParts {
        start: Some(START),
        earlier: Some(parts()),
    }
    .encode();
    assert_eq!(
        HeadBeforeEarlierParts::decode(&bytes).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 21 }
    );
}
