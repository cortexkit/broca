//! Waiting while routing has a saved reset used, so that an account opens again.
//!
//! When every account a request may use has reached the provider's limit, routing can have one of
//! the person's saved resets used, which takes up to a minute. Meanwhile it answers "ask again
//! at this time". That answer is written as a refusal or a hold with one extra detail member,
//! `waiting_for: "saved_reset"`, so a caller that doesn't know the member treats it as any
//! other. This module says how long a caller that knows it waits, for a queued send and for a
//! step inside a run alike.

use serde_json::Value;

/// The detail member that tells a wait for a saved reset from every other refusal or hold.
const WAITING_FOR: &str = "waiting_for";
const SAVED_RESET: &str = "saved_reset";

/// The soonest routing is asked again, so an answer naming a time already past can't make the
/// caller ask in a tight loop.
pub const SOONEST_MS: u64 = 1_000;
/// The latest it is asked again, so a time far ahead can't keep a person waiting after the
/// account has opened.
pub const LATEST_MS: u64 = 15_000;
/// How long after the first such answer the caller still waits. Routing gives up after 60
/// seconds; this only bounds a routing module that never does.
pub const GIVE_UP_AFTER_MS: u64 = 90_000;

/// Whether routing's `detail` says that it waits for a saved reset.
pub fn is_waiting(detail: &Value) -> bool {
    detail[WAITING_FOR] == SAVED_RESET
}

/// When a refusal with `code` and `detail` asks to be asked again because a saved reset is being
/// used: the time it names. `None` for every other refusal, and for one that names no time.
pub fn refusal_asks_again_at(code: &str, detail: &Value) -> Option<u64> {
    (code == "no_route" && detail["reason"] == "concurrency_full" && is_waiting(detail))
        .then(|| detail["reset_at_ms"].as_u64())
        .flatten()
}

/// When to ask again, for an answer received at `now_ms` that names `named_ms`, where the first
/// such answer came at `first_ms`. `None` once the wait has lasted too long: the answer is then
/// the refusal or the hold that it also is.
pub fn ask_again_at(first_ms: u64, now_ms: u64, named_ms: u64) -> Option<u64> {
    (now_ms.saturating_sub(first_ms) < GIVE_UP_AFTER_MS).then(|| {
        named_ms.clamp(
            now_ms.saturating_add(SOONEST_MS),
            now_ms.saturating_add(LATEST_MS),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOW: u64 = 1_000_000;

    #[test]
    fn the_time_routing_names_is_kept_between_one_and_fifteen_seconds() {
        for (named, expected) in [
            (NOW + 5_000, NOW + 5_000),
            (NOW + 1_000, NOW + 1_000),
            (NOW + 15_000, NOW + 15_000),
            // Already past, or now: a second from now.
            (0, NOW + 1_000),
            (NOW, NOW + 1_000),
            // Far ahead: fifteen seconds from now.
            (NOW + 15_001, NOW + 15_000),
            (u64::MAX, NOW + 15_000),
        ] {
            assert_eq!(ask_again_at(NOW, NOW, named), Some(expected), "{named}");
        }
    }

    #[test]
    fn the_wait_ends_ninety_seconds_after_the_first_answer() {
        assert_eq!(
            ask_again_at(NOW, NOW + 89_999, NOW + 95_000),
            Some(NOW + 95_000)
        );
        assert_eq!(ask_again_at(NOW, NOW + 90_000, NOW + 95_000), None);
        assert_eq!(ask_again_at(NOW, NOW + 500_000, NOW + 505_000), None);
    }

    #[test]
    fn only_a_full_place_that_waits_for_a_saved_reset_asks_again() {
        let detail = json!({
            "reason": "concurrency_full", "reset_at_ms": NOW, "waiting_for": "saved_reset",
        });
        assert_eq!(refusal_asks_again_at("no_route", &detail), Some(NOW));
        assert_eq!(refusal_asks_again_at("account_hold", &detail), None);
        for (member, value) in [
            ("reason", json!("no_capacity")),
            ("waiting_for", json!("something_else")),
            ("waiting_for", json!(true)),
            ("waiting_for", Value::Null),
            ("reset_at_ms", Value::Null),
            ("reset_at_ms", json!("soon")),
        ] {
            let mut other = detail.clone();
            other[member] = value.clone();
            assert_eq!(
                refusal_asks_again_at("no_route", &other),
                None,
                "{member}: {value}"
            );
        }
        assert_eq!(refusal_asks_again_at("no_route", &Value::Null), None);
    }
}
