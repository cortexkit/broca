use super::*;
use crate::record::{Input, Placement, Record};

fn row(
    ordinal: u64,
    tag_base: u64,
    runner_tag_base: Option<u64>,
    numbers: RowNumbers<'_>,
) -> NumberedRow<'_> {
    NumberedRow {
        ordinal,
        tag_base,
        runner_tag_base,
        numbers,
    }
}

use RowNumbers::{Explicit, Implicit, Unknown};

/// Places `rows` after `tag_before`, each once with the marks kept and once with the marks read
/// from the rows placed so far, as a later import starts. Both must give the same answer.
fn place_all(tag_before: u64, rows: &[NumberedRow<'_>]) -> Result<(), NumberError> {
    let mut kept = HighMarks::before_the_first_row(tag_before);
    for (at, next) in rows.iter().enumerate() {
        if let Some(last) = at.checked_sub(1).map(|last| &rows[last]) {
            let checkpointed = rows[..at].iter().rev().find(|row| {
                row.runner_tag_base.is_some()
                    || matches!(row.numbers, Explicit(numbers) if numbers.iter().any(Option::is_some))
            });
            let read = HighMarks::after(tag_before, last, checkpointed);
            assert_eq!(read, kept, "before row {}", next.ordinal);
        }
        let before = kept;
        if let Err(error) = kept.place(next) {
            assert_eq!(kept, before, "a refusal keeps the marks");
            return Err(error);
        }
    }
    Ok(())
}

#[test]
fn the_first_row_starts_at_or_above_the_numbers_before_the_archive() {
    assert_eq!(
        place_all(40, &[row(901, 39, None, Implicit(1))]),
        Err(NumberError::BaseBelowEarlierNumber {
            ordinal: 901,
            tag_base: 39,
            highest: 40,
        })
    );
    for base in [40, 45] {
        assert_eq!(place_all(40, &[row(901, base, None, Implicit(1))]), Ok(()));
    }
    // The runner's numbering has nothing before the archive to stay above.
    assert_eq!(place_all(40, &[row(901, 40, Some(0), Implicit(1))]), Ok(()));
}

#[test]
fn a_row_starts_at_or_above_the_implicit_numbers_before_it() {
    for (base, fits) in [(6, false), (7, true), (8, true), (1_000, true)] {
        let placed = place_all(
            0,
            &[
                row(1, 5, None, Implicit(2)),
                row(2, base, None, Implicit(0)),
            ],
        );
        let refused = NumberError::BaseBelowEarlierNumber {
            ordinal: 2,
            tag_base: base,
            highest: 7,
        };
        assert_eq!(placed, if fits { Ok(()) } else { Err(refused) }, "{base}");
    }
}

#[test]
fn a_row_starts_at_or_above_the_listed_numbers_before_it() {
    let (ten, twenty) = ([Some(10), None], [Some(20)]);
    assert_eq!(
        place_all(
            0,
            &[
                row(1, 0, None, Explicit(&ten)),
                row(2, 1, None, Explicit(&twenty))
            ]
        ),
        Err(NumberError::BaseBelowEarlierNumber {
            ordinal: 2,
            tag_base: 1,
            highest: 10,
        })
    );
    assert_eq!(
        place_all(
            0,
            &[
                row(1, 0, None, Explicit(&ten)),
                row(2, 10, None, Explicit(&twenty))
            ]
        ),
        Ok(())
    );
}

/// A row without any number ends where it starts, however many blocks it has.
#[test]
fn a_row_without_numbers_ends_at_its_base() {
    for numbers in [Explicit(&[None, None]), Unknown] {
        for (base, fits) in [(4, false), (5, true)] {
            let rows = [row(1, 5, None, numbers), row(2, base, None, Implicit(1))];
            assert_eq!(place_all(0, &rows).is_ok(), fits, "{numbers:?} {base}");
        }
    }
}

#[test]
fn a_listed_number_is_above_both_bases_of_its_row() {
    for (runner, number, base) in [
        (None, 9, 10),
        (None, 10, 10),
        (Some(3), 10, 10),
        (Some(15), 12, 15),
        (Some(15), 15, 15),
    ] {
        assert_eq!(
            place_all(
                0,
                &[row(
                    7,
                    10,
                    runner,
                    Explicit(&[None, Some(number), Some(40)])
                )]
            ),
            Err(NumberError::NumberNotAboveBase {
                ordinal: 7,
                block: 1,
                number,
                base,
            })
        );
    }
    for (runner, number) in [(None, 11), (Some(3), 11), (Some(15), 16)] {
        let numbers = [None, Some(number)];
        assert_eq!(
            place_all(0, &[row(7, 10, runner, Explicit(&numbers))]),
            Ok(())
        );
    }
}

/// The runner's numbering only grows: past an earlier row's base, past an earlier listed number,
/// and over rows between them that it doesn't place.
#[test]
fn a_runner_checkpoint_is_not_below_an_earlier_one_or_a_listed_number() {
    let below = |checkpoint, highest| {
        Err(NumberError::RunnerCheckpointBelowEarlier {
            ordinal: 3,
            checkpoint,
            highest,
        })
    };
    let three = |first: NumberedRow<'_>, last: NumberedRow<'_>| {
        place_all(0, &[first, row(2, 40, None, Implicit(3)), last])
    };
    let based = row(1, 10, Some(30), Implicit(2));
    assert_eq!(
        three(based, row(3, 50, Some(29), Implicit(1))),
        below(29, 30)
    );
    assert_eq!(three(based, row(3, 50, Some(30), Implicit(1))), Ok(()));
    // No checkpoint, nothing to hold it to.
    assert_eq!(three(based, row(3, 50, None, Implicit(1))), Ok(()));
    assert_eq!(three(based, row(3, 50, None, Unknown)), Ok(()));
    assert_eq!(three(based, row(3, 50, None, Explicit(&[None]))), Ok(()));

    let listed = row(1, 10, Some(4), Explicit(&[Some(12), Some(35)]));
    assert_eq!(
        three(listed, row(3, 50, Some(34), Implicit(1))),
        below(34, 35)
    );
    assert_eq!(three(listed, row(3, 50, Some(35), Implicit(1))), Ok(()));

    // A row that lists a number without a base of the runner's has its tag base as checkpoint.
    let far = row(1, 10, Some(60), Implicit(2));
    assert_eq!(
        three(far, row(3, 50, None, Explicit(&[Some(70)]))),
        below(50, 60)
    );
    let unbased = row(1, 10, None, Explicit(&[Some(12)]));
    assert_eq!(
        three(unbased, row(3, 50, Some(11), Implicit(1))),
        below(11, 12)
    );
}

#[test]
fn a_count_past_the_highest_number_is_refused() {
    assert_eq!(
        place_all(0, &[row(1, u64::MAX, None, Implicit(1))]),
        Err(NumberError::Overflow {
            ordinal: 1,
            tag_base: u64::MAX,
            count: 1,
        })
    );
    assert_eq!(
        place_all(0, &[row(1, u64::MAX - 1, None, Implicit(1))]),
        Ok(())
    );
    let last = [Some(u64::MAX)];
    assert_eq!(place_all(0, &[row(1, 0, None, Explicit(&last))]), Ok(()));
}

#[test]
fn an_error_names_the_message_and_the_block() {
    let error = place_all(0, &[row(905, 10, None, Explicit(&[None, Some(9)]))]).unwrap_err();
    assert_eq!(
        error.to_string(),
        "message 905, block 1: part number 9 is not above the message's base 10"
    );
}

fn facts(tag_base: u64, runner_tag_base: Option<u64>, display: Option<&str>) -> EntryFacts {
    let message = broca_protocol::content::Message::new(
        broca_protocol::content::Role::User,
        vec![broca_protocol::content::ContentBlock::Text { text: "a".into() }],
    );
    let input = Record::Input(Input {
        media: Vec::new(),
        run_id: "r".into(),
        placement: Placement::Imported,
        message: std::sync::Arc::new(message),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
    });
    let mut facts = crate::placement::entry_facts(&input, 7, "a".into(), None, tag_base, false);
    facts.runner_tag_base = runner_tag_base;
    facts.imported_display =
        display.map(|text| Box::new(broca_protocol::json::Json::from_text(text).unwrap()));
    facts
}

/// What a row stores, the runner checkpoint it gets from it, and what a lookup of 12, 13 and 17
/// answers when it selects the row.
#[test]
fn a_rows_display_gives_its_numbers_its_checkpoint_and_a_lookups_answer() {
    use NumberedPart::{Block, Nothing, Row};
    let listed = PartNumbers::Explicit(vec![Some(12), None, Some(17)]);
    let cases = [
        (None, PartNumbers::Implicit, None, [Row; 3]),
        (
            Some(r#"{"omitted":[0],"completed_at":5}"#),
            PartNumbers::Implicit,
            None,
            [Row; 3],
        ),
        (
            Some(r#"{"omitted":[1],"part_numbers":[12,null,17]}"#),
            listed,
            Some(10),
            [Block(0), Nothing, Block(2)],
        ),
        (
            Some(r#"{"part_numbers":[null,null]}"#),
            PartNumbers::Explicit(vec![None, None]),
            None,
            [Nothing; 3],
        ),
        (
            Some(r#"{"numbers_unknown":true}"#),
            PartNumbers::Unknown,
            None,
            [Nothing; 3],
        ),
        (
            Some(r#"{"numbers_unknown":true,"part_numbers":[null]}"#),
            PartNumbers::Unknown,
            None,
            [Nothing; 3],
        ),
        (
            Some(r#"{"part_numbers":[-12]}"#),
            PartNumbers::Unknown,
            None,
            [Nothing; 3],
        ),
    ];
    for (display, numbers, checkpoint, answers) in cases {
        let stored = facts(10, None, display);
        assert_eq!(part_numbers(&stored), numbers, "{display:?}");
        assert_eq!(runner_checkpoint(&stored), checkpoint, "{display:?}");
        assert_eq!(
            [12, 13, 17].map(|number| numbered_part(&stored, number)),
            answers,
            "{display:?}"
        );
        // A base of the runner's own is the checkpoint whatever the row lists.
        assert_eq!(runner_checkpoint(&facts(10, Some(3), display)), Some(3));

        let taken = NumberedRow::new(&stored, &numbers, || 4);
        let expected = match &numbers {
            PartNumbers::Implicit => Implicit(4),
            PartNumbers::Explicit(numbers) => Explicit(numbers),
            PartNumbers::Unknown => Unknown,
        };
        assert_eq!(taken, row(7, 10, None, expected));
    }
}
