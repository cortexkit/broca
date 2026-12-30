use super::*;
use broca_protocol::ids::MessageId;
use broca_protocol::ToolCallId;

const RULES: [ReplyCleaning; 2] = [ReplyCleaning::LEGACY, ReplyCleaning::SECTION_SIGNS];

/// Feeds `pieces` to one part and checks what it gave out after each: always a prefix of the
/// whole text as a read serves it, and all of it at the end, by both rules a run can name.
fn check(pieces: &[&str]) {
    for rule in RULES {
        let whole = rule.clean(&pieces.concat()).text;
        let mut part = SettledText::new(rule);
        let mut shown = String::new();
        for piece in pieces {
            shown.push_str(&part.push(piece));
            assert!(whole.starts_with(&shown), "{rule:?} {pieces:?}: {shown:?}");
        }
        shown.push_str(&part.finish());
        assert_eq!(shown, whole, "{rule:?} {pieces:?}");
    }
}

/// Checks every text of up to `longest` of `chars`, given one character at a time.
fn check_every_text(chars: &[&str], longest: u32) {
    for length in 1..=longest {
        for text in 0..chars.len().pow(length) {
            let mut rest = text;
            let mut pieces = Vec::new();
            for _ in 0..length {
                pieces.push(chars[rest % chars.len()]);
                rest /= chars.len();
            }
            check(&pieces);
        }
    }
}

/// Every short text of the characters notation, whitespace and ordinary words are made of:
/// whatever follows a text, what was given out of it stays the start of what a read serves.
#[test]
fn whatever_follows_the_words_given_out_stay_the_start_of_the_served_text() {
    let chars = ["§", "1", "2", ".", "\"", ">", "$", "a", " ", "\n", ")"];
    check_every_text(&chars, 5);
}

/// Taking a broken number out can put another one together (`§§1$1§`), which takes longer texts.
#[test]
fn a_number_put_together_by_a_removal_never_shows() {
    check_every_text(&["§", "1", "$", " ", "a"], 7);
}

/// Longer replies with numbers at the start, in the middle, repeated, broken and between
/// whitespace, each cut into pieces at random places, numbers included.
#[test]
fn replies_cut_anywhere_give_out_a_prefix_of_the_served_text() {
    const TOKENS: [&str; 24] = [
        "§57481§ ",
        "§12§",
        " §3§ ",
        "§12",
        "§",
        "§§",
        "§12§§13§",
        "§40827\">",
        "§5\">§6§",
        "§103012$",
        "§5.1",
        "§ 433 BGB",
        "(§5)",
        "§5-7",
        "§5#",
        "12",
        ".",
        " ",
        "\n\n",
        "\u{a0}",
        "The entry",
        " doesn't exist",
        ", see",
        "é",
    ];
    // A fixed sequence of pseudorandom numbers, so a failure repeats.
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below as u64) as usize
    };
    for _ in 0..20_000 {
        let text: String = (0..=next(9)).map(|_| TOKENS[next(TOKENS.len())]).collect();
        let mut pieces = Vec::new();
        let mut rest = text.as_str();
        while !rest.is_empty() {
            let take = 1 + next(6);
            let at = rest
                .char_indices()
                .nth(take)
                .map_or(rest.len(), |(at, _)| at);
            let (piece, after) = rest.split_at(at);
            pieces.push(piece);
            rest = after;
        }
        check(&pieces);
    }
}

/// Only what is undecided waits: ordinary words go out as they come, the whitespace after them
/// with the next word, and a number's words as soon as it is over.
#[test]
fn settled_words_never_wait() {
    let mut part = SettledText::default();
    for (piece, given) in [
        ("§574", ""),
        ("81§", ""),
        (" The", "The"),
        (" entry ", " entry"),
        ("is", " is"),
        (" in §4", " in"),
        (".2", ""),
        (" of", " 4.2 of"),
        (" it.", " it."),
    ] {
        assert_eq!(part.push(piece), given, "{piece:?}");
    }
    assert_eq!(part.finish(), "");
}

fn text(part: Option<u64>, delta: &str) -> DisplayEvent {
    DisplayEvent::TextDelta {
        mid: None,
        part,
        message_id: MessageId("m".into()),
        tool_call_id: None,
        delta: delta.into(),
    }
}

fn input(part: Option<u64>) -> DisplayEvent {
    DisplayEvent::ToolInputDelta {
        mid: None,
        part,
        tool_call_id: ToolCallId("c1".into()),
        tool_name: None,
        delta: "{}".into(),
    }
}

/// The events `reply` lets out on a lane for `events`, and at the message's end.
fn shown(reply: &mut LiveReply, events: Vec<DisplayEvent>) -> Vec<DisplayEvent> {
    let mut out: Vec<_> = events
        .into_iter()
        .flat_map(|event| reply.take(event))
        .collect();
    out.extend(reply.finish());
    out.retain(|event| reply.shows(event));
    out
}

/// The newer rule keeps a section sign that belongs to the text, also while it streams.
#[test]
fn a_section_reference_stays_under_the_newer_rule() {
    for (rule, shown) in [
        (ReplyCleaning::LEGACY, ["", "See", "  433", " BGB"]),
        (ReplyCleaning::SECTION_SIGNS, ["", "See", " § 433", " BGB"]),
    ] {
        let mut part = SettledText::new(rule);
        let given = ["§12§ ", "See ", "§ 433", " BGB"].map(|piece| part.push(piece));
        assert_eq!(given, shown, "{rule:?}");
        assert_eq!(part.finish(), "");
    }
}

/// A run that doesn't clean its replies streams every event as it came, empty ones included.
#[test]
fn a_reply_that_isnt_cleaned_passes_unchanged() {
    let events = vec![
        text(Some(0), "§57481§ The entry "),
        text(Some(0), ""),
        text(Some(0), "§"),
        input(Some(1)),
    ];
    assert_eq!(shown(&mut LiveReply::new(None), events.clone()), events);
}

/// Each numbered part is cleaned on its own, and one the provider returns to after another part
/// goes on where it was: its undecided words wait for the end of the message.
#[test]
fn a_part_returned_to_goes_on_where_it_was() {
    let events = vec![
        text(Some(0), "§1§ as §12"),
        input(Some(1)),
        text(Some(2), "§13"),
        text(Some(0), "§ says"),
        text(Some(2), ".5"),
    ];
    assert_eq!(
        shown(&mut LiveReply::new(Some(ReplyCleaning::LEGACY)), events),
        vec![
            text(Some(0), "as"),
            input(Some(1)),
            text(Some(0), "  says"),
            text(Some(2), "13.5"),
        ]
    );
}

/// Text without a part number ends when something else streams: the next such text is another
/// one, so what was held back goes out before it.
#[test]
fn an_unnumbered_text_ends_at_the_next_other_delta() {
    let events = vec![text(None, "see §4.2"), input(None), text(None, "§3§ next")];
    assert_eq!(
        shown(&mut LiveReply::new(Some(ReplyCleaning::LEGACY)), events),
        vec![
            text(None, "see"),
            text(None, " 4.2"),
            input(None),
            text(None, "next"),
        ]
    );
}

/// A reset withdraws the words held back with the ones shown.
#[test]
fn a_reset_drops_the_words_held_back() {
    let events = vec![
        text(Some(0), "first §12.5"),
        DisplayEvent::DisplayReset,
        text(Some(0), "§2§ second"),
    ];
    assert_eq!(
        shown(&mut LiveReply::new(Some(ReplyCleaning::LEGACY)), events),
        vec![
            text(Some(0), "first"),
            DisplayEvent::DisplayReset,
            text(Some(0), "second"),
        ]
    );
}
