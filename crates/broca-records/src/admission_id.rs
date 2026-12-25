//! The ids that the routing service knows a run's admission by.
//!
//! A run asks for its account under its run id. When a run that hasn't started must ask again, its
//! next ask gets another id, made of the run id and a random suffix. The spending hold that
//! routing places for the run is named after the admission. Whoever has to find that hold, or
//! compare what the run cost with it, needs that id and not the run id.

use crate::record::AuthSelection;

/// Routing takes at most 128 characters.
const LONGEST_RUN_ID: usize = 128 - 1 - SUFFIX;
const SUFFIX: usize = 16;

/// The admission id of run `run_id` that ends in `unique`, for an ask after its first one.
pub fn second_admission_id(run_id: &str, unique: u64) -> String {
    let run: String = run_id.chars().take(LONGEST_RUN_ID).collect();
    format!("{run}:{unique:016x}")
}

/// Whether `admission_id` was given to run `run_id` itself, not to another run whose account it
/// goes on using.
pub fn is_of_run(admission_id: &str, run_id: &str) -> bool {
    admission_id == run_id
        || admission_id.rsplit_once(':').is_some_and(|(run, suffix)| {
            suffix.len() == SUFFIX
                && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
                && run.chars().eq(run_id.chars().take(LONGEST_RUN_ID))
        })
}

/// The id that the spending hold of run `run_id` was placed under, when it isn't the run id.
/// `at_start` is the selection that the run's start recorded. A later selection doesn't count: a
/// run that moves to another account keeps its hold, and the hold keeps its first id.
pub fn hold_id_besides_run_id<'a>(
    at_start: Option<&'a AuthSelection>,
    run_id: &str,
) -> Option<&'a str> {
    let decision = at_start?.account_decision.as_ref()?;
    decision
        .admission_id
        .as_deref()
        .filter(|id| *id != run_id && is_of_run(id, run_id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn started_under(admission_id: Option<&str>) -> AuthSelection {
        let mut decision = json!({"path": "routed"});
        if let Some(id) = admission_id {
            decision["admission_id"] = json!(id);
        }
        serde_json::from_value(json!({"credential_id": "example", "account_decision": decision}))
            .unwrap()
    }

    #[test]
    fn a_second_id_names_its_run_and_fits_routings_limit() {
        let long = "ä".repeat(300);
        for run_id in ["run", "run:0123456789abcdef", long.as_str()] {
            let id = second_admission_id(run_id, 7);
            assert!(id.chars().count() <= 128, "{id}");
            assert!(is_of_run(&id, run_id));
            assert!(!is_of_run(&id, "other"));
        }
        assert!(is_of_run("run", "run"));
        assert!(!is_of_run("run:step-1", "run"));
    }

    #[test]
    fn only_a_second_admission_of_the_run_itself_names_its_hold() {
        let second = second_admission_id("run", 7);
        let of = |admission_id| {
            let selection = started_under(admission_id);
            hold_id_besides_run_id(Some(&selection), "run").map(str::to_owned)
        };
        assert_eq!(of(Some(&second)), Some(second.clone()));
        assert_eq!(of(Some("run")), None);
        assert_eq!(of(None), None);
        // A fork is billed with a copy of its head's config.
        assert_eq!(of(Some(&second_admission_id("head", 7))), None);
        assert_eq!(hold_id_besides_run_id(None, "run"), None);
    }
}
