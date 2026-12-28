//! What a reply's plan said about its end-of-turn word. Display metadata, never sent to a provider.

use serde::{Deserialize, Deserializer};

/// `PlanReply` is what one plan says about replies: how they reach the person and how they end.
/// Each reply is stamped with both values of the plan it was written under.
pub use cortexkit_role_llm_runner::turn_end_stamp::{PlanReply, TurnEndStamp};

/// How records keep a stamp: the word, or the empty string for a plan that had none. A word is
/// never empty, so the two can't be confused. A reply whose plan isn't known has no stored value.
pub fn stored(stamp: &TurnEndStamp) -> &str {
    stamp.word().unwrap_or_default()
}

/// The stamp that [`stored`] wrote. A string that can't be a word reads as not known.
pub fn from_stored(stored: &str) -> Option<TurnEndStamp> {
    if stored.is_empty() {
        return Some(TurnEndStamp::NoWord);
    }
    from_word(stored.into())
}

fn from_word(word: String) -> Option<TurnEndStamp> {
    // `TurnEndStamp` itself refuses to decode a string that no plan may carry as its word.
    serde_json::from_value(word.into()).ok()
}

/// For a JSON member that may be absent: `null` says that the plan had no word, and absent that
/// nobody knows. A malformed word also reads as not known, but a value of the wrong type is refused.
pub fn deserialize_optional<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<TurnEndStamp>, D::Error> {
    Ok(match Option::<String>::deserialize(deserializer)? {
        None => Some(TurnEndStamp::NoWord),
        Some(word) => from_word(word),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_word_no_word_and_not_known_stay_three_answers() {
        let word = TurnEndStamp::Word("sent".into());
        for stamp in [word, TurnEndStamp::NoWord] {
            assert_eq!(from_stored(stored(&stamp)), Some(stamp));
        }
        assert_ne!(stored(&TurnEndStamp::Word("sent".into())), "");
        for malformed in [" sent".to_owned(), "a\nb".into(), "s".repeat(33)] {
            assert_eq!(from_stored(&malformed), None, "{malformed:?}");
        }
    }
}
