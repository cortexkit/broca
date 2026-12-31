//! The spending limit check for a batch whose account broca chose itself. Routing asks the
//! spending service about every batch it routes; nothing else asks about these.
//!
//! One question covers everything a call is about to send. It gets an id of its own, so its hold
//! is never the hold of the caller's run. A repeated check uses the original question as long
//! as this call owns the batch claim.

use std::sync::Arc;

use broca_core::AuthSelection;
use broca_protocol::spend_budget::{
    CardPolicy, Kind, RefuseReason, SpendLimit, UnpricedVerdictRequest, Verdict, VerdictRequest,
    MAX_NANOS, SPEND_LIMIT_REACHED,
};
use broca_protocol::BindIdentity;
pub(super) use broca_session_loop::spend_limit::Reservation as SpendHold;
use broca_session_loop::spend_limit::{
    check_call, BudgetOwner, BudgetReply, CallQuestion, CallSpendContext, SpendUnavailable,
};
use broca_store::system_one::BatchScope;
use cortexkit_role_classifier::errors::{ErrorClass, Refusal, RefusalDetail};
use tokio::time::Instant;

use super::{
    credential::{CredentialError, CredentialSource, ProviderSecret},
    internal_refusal, SystemOne,
};

/// What a call is about to send.
pub(super) struct Spending<'a> {
    pub(super) scope: &'a BatchScope,
    /// The project the daemon stamped on the caller's route, never one from the request body.
    pub(super) project_id: Option<&'a str>,
    /// The credential the provider requests are sent with.
    pub(super) credential: Option<Arc<dyn CredentialSource>>,
    /// See [`estimate`].
    pub(super) estimate_nanos: Option<u64>,
}

/// What items costing `costs` at the input rate `rate` are expected to cost together. `room` is
/// what the batch's own ceiling still allows, which the items can't exceed. `None` when no
/// price is known, since an estimate of zero would tell the spending service that they are free.
pub(super) fn estimate(
    rate: Option<i64>,
    costs: impl IntoIterator<Item = u64>,
    room: Option<u64>,
) -> Option<u64> {
    rate.filter(|rate| *rate > 0)?;
    let total = costs.into_iter().fold(0, u64::saturating_add);
    Some(total.min(room.unwrap_or(u64::MAX)).clamp(1, MAX_NANOS))
}

enum Question {
    Priced(VerdictRequest),
    Unpriced(UnpricedVerdictRequest),
}

tokio::task_local! {
    // The batch refusal type cannot carry causes. Keep them with this reply's task
    // until it has applied the tool's spend mark and encoded the refusal.
    static CAUSES: std::cell::RefCell<Option<serde_json::Value>>;
}

pub(crate) async fn with_spending_causes<T>(work: impl std::future::Future<Output = T>) -> T {
    CAUSES.scope(std::cell::RefCell::default(), work).await
}

pub(crate) fn spending_causes() -> Option<serde_json::Value> {
    CAUSES
        .try_with(|causes| causes.borrow().clone())
        .ok()
        .flatten()
}

fn unavailable(error: SpendUnavailable) -> Refusal {
    let _ = CAUSES.try_with(|causes| causes.replace(error.causes));
    Refusal::new(SpendUnavailable::CODE, error.message)
        .with_detail(RefusalDetail::new(ErrorClass::Permanent))
}

impl Question {
    fn new(spending: &Spending<'_>, credential_id: Option<String>) -> Result<Self, Refusal> {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes)
            .map_err(|_| internal_refusal("cannot mint a spending request id"))?;
        let id: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        let id = format!("broca-system-one:{id}");
        // A flow is an identity of its own: its spend is not its owner agent's.
        let agent_id = match spending.scope {
            BatchScope::Run { agent_id, .. } => Some(agent_id.clone()),
            BatchScope::Flow { .. } => None,
        };
        let project_id = spending.project_id.map(str::to_owned);
        Ok(match spending.estimate_nanos {
            Some(nanos) => {
                let mut request =
                    VerdictRequest::new(id, Kind::Model, nanos).with_card(CardPolicy::Never);
                request.agent_id = agent_id;
                request.project_id = project_id;
                request.credential_id = credential_id;
                Self::Priced(request)
            }
            None => {
                let mut request =
                    UnpricedVerdictRequest::new(id, Kind::Model).with_card(CardPolicy::Never);
                request.agent_id = agent_id;
                request.project_id = project_id;
                request.credential_id = credential_id;
                Self::Unpriced(request)
            }
        })
    }

    fn id(&self) -> &str {
        match self {
            Self::Priced(request) => &request.request_id,
            Self::Unpriced(request) => &request.request_id,
        }
    }

    fn exact(&self) -> CallQuestion {
        match self {
            Self::Priced(request) => CallQuestion::Priced(request.clone()),
            Self::Unpriced(request) => CallQuestion::Unpriced(request.clone()),
        }
    }

    /// `None` when the spending service takes no question without an estimate; then nothing was
    /// asked.
    async fn ask(&self, owner: &dyn BudgetOwner) -> Option<BudgetReply> {
        let deadline = Instant::now() + owner.bound();
        let answer = async {
            match self {
                Self::Priced(request) => Some(owner.batch_verdict(request.clone(), deadline).await),
                Self::Unpriced(request) => {
                    owner
                        .batch_unpriced_verdict(request.clone(), deadline)
                        .await
                }
            }
        };
        match tokio::time::timeout_at(deadline, answer).await {
            Ok(reply) => reply,
            Err(_) => {
                owner.verdict_timed_out();
                Some(BudgetReply::Unavailable)
            }
        }
    }
}

/// A batch asks about the id from the current listing. Each attempt still reads its credential
/// just before sending. Compare with the id returned by that read, not with a later listing:
/// a change while the spending service answers must not charge a different key.
struct CheckedCredential {
    inner: Arc<dyn CredentialSource>,
    /// The id the check read. If that read failed, no limit was checked, so every attempt gets
    /// its error instead of a secret.
    checked: Result<Option<String>, CredentialError>,
}

impl CheckedCredential {
    fn read(inner: Arc<dyn CredentialSource>) -> Self {
        let checked = inner.vault_id();
        Self { inner, checked }
    }
}

#[async_trait::async_trait]
impl CredentialSource for CheckedCredential {
    fn credential_id(&self) -> Option<String> {
        self.inner.credential_id()
    }

    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        Ok(self.secret().await?.map(|secret| secret.token))
    }

    async fn secret(&self) -> Result<Option<ProviderSecret>, CredentialError> {
        let checked = self.checked.clone()?;
        let secret = self.inner.secret().await?;
        if secret.as_ref().and_then(|row| row.auth_selection.as_ref()) != checked.as_ref() {
            return Err(CredentialError::Unavailable(
                "the sign-in changed after its spending limits were checked; send the request again"
                    .into(),
            ));
        }
        Ok(secret)
    }

    fn vault_id(&self) -> Result<Option<String>, CredentialError> {
        self.inner.vault_id()
    }
}

/// Permission to send one call's items.
#[derive(Default)]
pub(super) struct Authorized {
    pub(super) hold: Option<SpendHold>,
    /// What the items must be sent with. `None` leaves the provider's own credential, when no
    /// limits are checked or the provider names no credential source.
    pub(super) credential: Option<Arc<dyn CredentialSource>>,
}

impl SystemOne {
    /// Ask `owner` before paid work that routing doesn't ask about. The extractor and the forks
    /// for the tools inherit it.
    pub fn with_spend_budget(mut self, owner: Arc<dyn BudgetOwner>) -> Self {
        self.spend_budget = Some(owner);
        self.rebind_extractor();
        self
    }

    /// Asks whether a spending limit leaves room for `spending`. Call it only while holding the
    /// batch, once every local check has passed and before anything is sent. A limit without
    /// room refuses. A repeat within the call still owns the same batch and reservation id.
    pub(super) async fn authorize_spending(
        &self,
        spending: Spending<'_>,
    ) -> Result<Authorized, Refusal> {
        let mut authorized = Authorized::default();
        let Some(owner) = &self.spend_budget else {
            return Ok(authorized);
        };
        let mut credential_id = None;
        if let Some(source) = &spending.credential {
            let source = CheckedCredential::read(source.clone());
            let checked = source.checked.clone();
            authorized.credential = Some(Arc::new(source));
            match checked {
                Ok(id) => credential_id = id,
                // Nothing can be sent with it, so there is no spend to ask about.
                Err(_) => return Ok(authorized),
            }
        }
        if credential_id
            .as_ref()
            .is_some_and(|id| !owner.needs_check(&selection(id)))
        {
            return Ok(authorized);
        }
        let question = Question::new(&spending, credential_id)?;
        let answer = if owner.writes_spend_checks() {
            let context = CallSpendContext::current();
            check_call(owner.as_ref(), None, question.exact(), &context, false)
                .await
                .map_err(unavailable)?
                .map(|(verdict, issuer)| (verdict, Some(issuer)))
        } else {
            match question.ask(owner.as_ref()).await {
                Some(BudgetReply::Answer(verdict)) => Some((verdict, None)),
                _ => None,
            }
        };
        if let Some((verdict, issuer)) = answer {
            match *verdict {
                Verdict::Allow {
                    hold_id: Some(hold_id),
                    ..
                } => {
                    authorized.hold = Some(SpendHold::at(
                        owner.clone(),
                        BindIdentity::new("", "broca", "system-one"),
                        question.id().to_owned(),
                        Some(hold_id),
                        issuer.as_deref(),
                    ));
                }
                Verdict::Refuse { limit } | Verdict::Pending { limit, .. } => {
                    return Err(limit_refusal(&limit));
                }
                Verdict::Allow { .. } => {}
                _ if issuer.is_some() => {
                    return Err(unavailable(SpendUnavailable::unconfirmed_placement()));
                }
                _ => {}
            }
        }
        Ok(authorized)
    }
}

fn selection(vault_id: &str) -> AuthSelection {
    AuthSelection {
        credential_id: vault_id.to_owned(),
        account_ref: None,
        resolved_credential_id: Some(vault_id.to_owned()),
        vault_request: None,
        account_decision: None,
        auth_method: None,
        billing_vault_facts: None,
    }
}

/// The batch roles' `detail.limit` is a number, so the limit itself can't go there as it does in
/// the spending service's own refusals.
fn limit_refusal(limit: &SpendLimit) -> Refusal {
    let message = match limit.effective_reason() {
        RefuseReason::LimitReached => {
            "a spending limit the person set leaves no room for this request; nothing was sent"
        }
        RefuseReason::TotalsUnsynced => {
            "the spending totals of the person's other computers could not be checked, and limited \
             spending stops until they can; nothing was sent"
        }
        _ => "the person's spending limits do not allow this request now; nothing was sent",
    };
    Refusal::new(SPEND_LIMIT_REACHED, message)
        .with_detail(RefusalDetail::new(ErrorClass::Permanent))
}
