//! Durable state of a turn looking for a key that can pay for its next step.

use broca_protocol::json::Json;
use broca_session_store::record::{
    KeySearch, KeySearchGrant, KeySearchLimit, KeySearchOutcome, KeySearchStage, RoutingAdmission,
    StepSpendTerms,
};
use sha2::{Digest, Sha256};

mod exchange;
#[cfg(test)]
mod tests;
pub use exchange::{resume, start, Checked, Routed, SearchEnd, Services};

pub const SEARCHES_ANOTHER_KEY_AT_A_LIMIT: bool = false;

pub fn searches_another_key_at_a_limit() -> bool {
    feature_available(enabled(), crate::spend_refuse::waits_for_spending_checks())
}

fn feature_available(search: bool, spend_check: bool) -> bool {
    search && spend_check
}

pub(crate) fn may_use_another_key(paid: bool, search: bool) -> bool {
    paid || search
}

fn enabled() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if std::env::var_os("BROCA_TEST_HOOKS_KEY_SEARCH_V1").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        return true;
    }
    SEARCHES_ANOTHER_KEY_AT_A_LIMIT
}

pub(crate) const MAX_LIMITED_KEYS: usize = 64;

/// A round gets separate identities for Routing's admission and its hold's step extension.
pub struct Round<'a> {
    pub run_id: &'a str,
    pub step_id: u64,
    pub number: u64,
}

impl Round<'_> {
    fn digest(&self, domain: &[u8]) -> [u8; 32] {
        let mut digest = Sha256::new();
        for field in [
            domain,
            self.run_id.as_bytes(),
            &self.step_id.to_be_bytes(),
            &self.number.to_be_bytes(),
        ] {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field);
        }
        digest.finalize().into()
    }

    pub fn admission_id(&self) -> String {
        let digest = self.digest(b"key-search-admission");
        let suffix = u64::from_be_bytes(digest[..8].try_into().expect("eight-byte prefix"));
        broca_records::admission_id::second_admission_id(self.run_id, suffix)
    }

    pub fn request_id(&self, hold_id: Option<&str>) -> String {
        if hold_id.is_none() {
            return self.admission_id();
        }
        let digest = self.digest(b"key-search-step");
        format!(
            "key-search-{:x}",
            sha2::digest::Output::<Sha256>::from(digest)
        )
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LimitKind {
    OwnKey,
    Wider,
    Declined,
    Unanswered,
}

pub(crate) fn classify_limit(limit: &Json, credential_id: &str) -> LimitKind {
    let limit = limit.parse();
    let reason = match limit.get("reason") {
        None => None,
        Some(serde_json::Value::String(reason)) => Some(reason.as_str()),
        Some(_) => return LimitKind::Unanswered,
    };
    match reason {
        Some("declined") => LimitKind::Declined,
        Some("totals_unsynced") => LimitKind::Unanswered,
        None | Some("limit_reached")
            if limit["scope"] == "sign_in" && limit["id"] == credential_id =>
        {
            LimitKind::OwnKey
        }
        _ => LimitKind::Wider,
    }
}

/// A routed run on a key may search only when its admitted request is known to be unpinned.
/// A routed choice alone cannot show whether the caller fixed the account.
pub fn can_start(
    auth: Option<Option<&broca_protocol::AuthRequest>>,
    selection: Option<&broca_records::record::AuthSelection>,
    run_id: &str,
) -> bool {
    auth.is_some_and(|auth| {
        auth.is_none_or(|auth| auth.credential_id.is_none() && auth.account.is_none())
    }) && selection.is_some_and(|selection| {
        selection.auth_method.as_deref() == Some("apikey")
            && selection.resolved_credential_id.as_deref() == Some(selection.credential_id.as_str())
            && selection.account_decision.as_ref().is_some_and(|decision| {
                decision.path == broca_records::record::ACCOUNT_DECISION_ROUTED
                    && decision
                        .conversation_key
                        .as_deref()
                        .is_some_and(|key| !key.is_empty())
                    && decision
                        .admission_id
                        .as_deref()
                        .is_some_and(|id| broca_records::admission_id::is_of_run(id, run_id))
            })
    })
}

/// The service action announced by the newest record. Opening recovery and normal dispatch use
/// the same interpreter; a previous action's in-memory answer cannot skip a durable boundary.
pub(crate) enum Action<'a> {
    Ask(&'a RoutingAdmission),
    Check(&'a KeySearchGrant, &'a StepSpendTerms),
    Return(&'a KeySearchGrant),
    Finish,
}

pub(crate) fn next(search: &KeySearch) -> Option<Action<'_>> {
    Some(match search.stage {
        KeySearchStage::Asking => Action::Ask(search.question.as_deref()?),
        KeySearchStage::Placing => {
            Action::Check(search.grant.as_deref()?, search.grant_terms.as_ref()?)
        }
        KeySearchStage::Returning => Action::Return(search.grant.as_deref()?),
        KeySearchStage::Over => {
            search.outcome.as_ref()?;
            Action::Finish
        }
    })
}

pub(crate) enum StartAt {
    Ask(Box<RoutingAdmission>),
    Over(Box<KeySearchOutcome>),
}

impl Round<'_> {
    pub(crate) fn start(
        self,
        terms: StepSpendTerms,
        limited: Vec<KeySearchLimit>,
        next: StartAt,
    ) -> KeySearch {
        let (stage, question, outcome) = match next {
            StartAt::Ask(question) => (KeySearchStage::Asking, Some(question), None),
            StartAt::Over(outcome) => (KeySearchStage::Over, None, Some(outcome)),
        };
        KeySearch {
            run_id: self.run_id.to_owned(),
            step_id: self.step_id,
            round: self.number,
            terms,
            limited,
            stage,
            question,
            grant: None,
            grant_terms: None,
            outcome,
        }
    }
}

pub(crate) fn placing(
    search: KeySearch,
    grant: KeySearchGrant,
    grant_terms: StepSpendTerms,
) -> KeySearch {
    KeySearch {
        stage: KeySearchStage::Placing,
        question: None,
        grant: Some(Box::new(grant)),
        grant_terms: Some(grant_terms),
        ..search
    }
}

pub(crate) fn returning(
    mut search: KeySearch,
    new_limit: Option<KeySearchLimit>,
    outcome: Option<KeySearchOutcome>,
) -> KeySearch {
    if let Some(new_limit) = new_limit {
        search.limited.push(new_limit);
    }
    KeySearch {
        stage: KeySearchStage::Returning,
        grant_terms: None,
        outcome: outcome.map(Box::new),
        ..search
    }
}

pub(crate) fn over(search: KeySearch, outcome: KeySearchOutcome) -> KeySearch {
    KeySearch {
        stage: KeySearchStage::Over,
        question: None,
        grant: None,
        grant_terms: None,
        outcome: Some(Box::new(outcome)),
        ..search
    }
}

pub(crate) enum AfterReturn<'a> {
    Ask(Round<'a>),
    Over(Option<&'a KeySearchOutcome>),
}

pub(crate) fn after_return(search: &KeySearch) -> Option<AfterReturn<'_>> {
    if let Some(outcome) = &search.outcome {
        return Some(AfterReturn::Over(Some(outcome)));
    }
    if search.limited.len() >= MAX_LIMITED_KEYS {
        // The local bound is not a statement from Routing that every key is exhausted.
        return Some(AfterReturn::Over(None));
    }
    Some(AfterReturn::Ask(Round {
        run_id: &search.run_id,
        step_id: search.step_id,
        number: search.round.checked_add(1)?,
    }))
}
