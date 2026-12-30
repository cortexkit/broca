//! Durable consent filing and scoped answer intake. The network request and its persisted
//! reply share a per-card lock: a delayed filing reply cannot overwrite a replacement.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use broca_protocol::{BindIdentity, SessionScope};
use broca_store::grants::{
    Card, CardAnswer, CardState, Decision, Grant, GrantKind, GrantsError, GrantsStore, HeldCall,
    HeldState, HoldAdmission, HoldRequest, ScopeIdentity,
};
use broca_subc::{
    AnswersPage, ConsentClient, ConsentError, ConsentRecord, ConsentState, RouteOpenRetry,
    ScopeDescriber, SubcConnection, WithdrawalReply,
};
use serde_json::{json, Value};

use super::held::{not_started, WITHDRAWN};
use crate::grant_revokes::InitialDrain;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunLiveness {
    Live,
    Ended,
    Unknown,
}

#[async_trait::async_trait]
pub trait ConsentIo: Send + Sync {
    async fn request(&self, scope: &SessionScope, body: &Value) -> Result<String, ConsentError>;
    /// The answer feed. Without a `scope`, here and below, the question goes over a route that
    /// names none, which still reaches this module's own cards once their scope has ended.
    async fn answers(
        &self,
        scope: Option<&SessionScope>,
        since: u64,
    ) -> Result<AnswersPage, ConsentError>;
    async fn wait(
        &self,
        scope: Option<&SessionScope>,
        id: &str,
    ) -> Result<ConsentRecord, ConsentError>;
    /// Take the card `id` back. True once nobody can answer it any more, false when it was
    /// answered first.
    async fn withdraw(&self, scope: Option<&SessionScope>, id: &str) -> Result<bool, ConsentError>;
    async fn run_live(&self, scope: &SessionScope) -> RunLiveness;
}

pub struct SubcConsentIo {
    conn: Arc<SubcConnection>,
    identity: BindIdentity,
    describer: Arc<dyn ScopeDescriber>,
}

impl SubcConsentIo {
    pub fn new(
        conn: Arc<SubcConnection>,
        identity: BindIdentity,
        describer: Arc<dyn ScopeDescriber>,
    ) -> Self {
        Self {
            conn,
            identity,
            describer,
        }
    }

    async fn open(&self, scope: &SessionScope) -> Result<ConsentClient, ConsentError> {
        ConsentClient::open(
            self.conn.clone(),
            &self.identity,
            scope,
            RouteOpenRetry::default_patience(),
            Some(&*self.describer),
        )
        .await
    }

    async fn open_to_read(
        &self,
        scope: Option<&SessionScope>,
    ) -> Result<ConsentClient, ConsentError> {
        match scope {
            Some(scope) => self.open(scope).await,
            None => {
                ConsentClient::open_unscoped(
                    self.conn.clone(),
                    &self.identity,
                    RouteOpenRetry::default_patience(),
                )
                .await
            }
        }
    }
}

#[async_trait::async_trait]
impl ConsentIo for SubcConsentIo {
    async fn request(&self, scope: &SessionScope, body: &Value) -> Result<String, ConsentError> {
        let catalog = self.conn.catalog_list().await?;
        let no_expiry = catalog
            .iter()
            .any(|entry| supports_no_expiry(&entry.module_id, entry.capabilities.as_ref()));
        if !no_expiry {
            return Err(ConsentError::Refused {
                code: "consent_unavailable".into(),
                message: "Cingulate must advertise consent-no-expiry/v1 for a private-content consent card".into(),
                detail: None,
            });
        }
        let client = self.open(scope).await?;
        let filed = client.request_private_content(body, &catalog).await?;
        Ok(filed.elicitation_id)
    }

    async fn answers(
        &self,
        scope: Option<&SessionScope>,
        since: u64,
    ) -> Result<AnswersPage, ConsentError> {
        self.open_to_read(scope).await?.answers(since).await
    }

    async fn wait(
        &self,
        scope: Option<&SessionScope>,
        id: &str,
    ) -> Result<ConsentRecord, ConsentError> {
        self.open_to_read(scope).await?.r#await(id, 120_000).await
    }

    async fn withdraw(&self, scope: Option<&SessionScope>, id: &str) -> Result<bool, ConsentError> {
        match self.open_to_read(scope).await?.withdraw(id).await {
            WithdrawalReply::Acknowledged(_) => Ok(true),
            WithdrawalReply::NoLongerOpen { code } => Ok(code != "answered"),
            WithdrawalReply::Retryable(error) | WithdrawalReply::Refused(error) => Err(error),
        }
    }

    async fn run_live(&self, scope: &SessionScope) -> RunLiveness {
        let answer = self
            .describer
            .describe(
                &super::private_content::owner_principal(&scope.owner.as_owner_string()),
                &scope.scope_ref,
            )
            .await;
        use subc_protocol::scope::ScopeStatus;
        match answer {
            Ok(answer) => match answer.status {
                ScopeStatus::Ended => RunLiveness::Ended,
                ScopeStatus::NotLive if answer.owner_synced => RunLiveness::Ended,
                ScopeStatus::Live => match answer.scope_epoch {
                    Some(epoch) if epoch == scope.scope_epoch => RunLiveness::Live,
                    Some(_) => RunLiveness::Ended,
                    None => RunLiveness::Unknown,
                },
                ScopeStatus::NotLive => RunLiveness::Unknown,
            },
            Err(_) => RunLiveness::Unknown,
        }
    }
}

pub struct Consent {
    pub(super) store: Arc<GrantsStore>,
    pub(super) io: Arc<dyn ConsentIo>,
    locks: Locks,
    feeds: Locks,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    revoke_drain: Option<Arc<InitialDrain>>,
    /// Cards whose answer was read but not taken, until [`Self::take_undecided`] asks.
    undecided: Mutex<HashSet<String>>,
    /// For each card key, the id of the card that got the first answer, while that answer can't be
    /// taken yet. No answer to another card of the key, and no end of one, may come before it.
    first_answers: Mutex<HashMap<String, String>>,
}

/// What a consent record says about its card.
enum Answered {
    /// It is no answer to this card.
    No,
    /// The person allowed the card's run, and nobody could say whether that run still goes on.
    /// The card stays as it is, and its answer is read again later.
    Undecided,
    Taken(CardAnswer),
}

impl Consent {
    pub(super) async fn image_run_live(&self, scope: &SessionScope) -> RunLiveness {
        self.io.run_live(scope).await
    }
    pub fn new(store: Arc<GrantsStore>, io: Arc<dyn ConsentIo>) -> Self {
        Self {
            store,
            io,
            locks: Mutex::new(HashMap::new()),
            feeds: Mutex::new(HashMap::new()),
            clock: Arc::new(super::held::epoch_ms),
            revoke_drain: None,
            undecided: Mutex::default(),
            first_answers: Mutex::default(),
        }
    }

    /// Note that `card_id` got the first answer to `key`, which can't be taken yet.
    fn keep_first_answer(&self, key: &str, card_id: &str) {
        let mut first = self.first_answers.lock().unwrap_or_else(|p| p.into_inner());
        first.insert(key.to_owned(), card_id.to_owned());
    }

    fn forget_first_answer(&self, key: &str) {
        let mut first = self.first_answers.lock().unwrap_or_else(|p| p.into_inner());
        first.remove(key);
    }

    /// Whether a card of `key` other than `card_id` got the first answer, and it waits to be taken.
    fn answered_elsewhere(&self, key: &str, card_id: &str) -> bool {
        let first = self.first_answers.lock().unwrap_or_else(|p| p.into_inner());
        first.get(key).is_some_and(|first| first != card_id)
    }

    fn note_undecided(&self, key: &str) {
        let mut undecided = self.undecided.lock().unwrap_or_else(|p| p.into_inner());
        undecided.insert(key.to_owned());
    }

    /// Whether the card's answer was read since the last time this was asked and couldn't be
    /// taken yet. An answered card answers every wait at once, so its watcher slows down for this.
    pub(super) fn take_undecided(&self, key: &str) -> bool {
        let mut undecided = self.undecided.lock().unwrap_or_else(|p| p.into_inner());
        undecided.remove(key)
    }

    /// Whether the person's answer to the card granted something that calls on the card still wait
    /// for, as when nobody could say whether their run goes on.
    pub(super) fn allowed_calls_wait(&self, key: &str, now: i64) -> Result<bool, GrantsError> {
        let Some(card) = self.store.card(key)? else {
            return Ok(false);
        };
        if card.state != CardState::Allowed {
            return Ok(false);
        }
        let granted = match card.card_id.as_deref() {
            Some(card_id) => self.store.grant_from_card(card_id)?.is_some(),
            None => false,
        };
        let mut calls = self.store.card_calls(key, now)?.into_iter();
        Ok(granted && calls.any(|row| matches!(row.state, HeldState::Filing | HeldState::Held)))
    }

    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_revoke_drain(mut self, drain: Arc<InitialDrain>) -> Self {
        self.revoke_drain = Some(drain);
        self
    }

    fn pending_revoke_drain(&self) -> Option<&InitialDrain> {
        self.revoke_drain
            .as_deref()
            .filter(|drain| !drain.is_complete())
    }

    fn key_lock(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        shared_lock(&self.locks, key)
    }

    fn reading_open(&self, key: &str, now: i64) -> Result<bool, GrantsError> {
        Ok(self
            .store
            .card_calls(key, now)?
            .last()
            .is_some_and(|row| now < row.deadline_at_ms.saturating_add(86_400_000)))
    }

    /// The consent card key for `agent` calling `provider` from `scope`. When the card under the
    /// current key was answered with a 24-hour grant that has since expired, the next call must
    /// ask the person again rather than join that answered card, so the generation moves on and
    /// the key names a new card. Revocation moves it the same way.
    pub fn dedup_key(
        &self,
        agent: &str,
        provider: &str,
        scope: &ScopeIdentity,
        now: i64,
    ) -> Result<String, GrantsError> {
        let generation = self.store.generation(agent, provider)?;
        let key = card_key(agent, provider, scope, generation);
        let card = self.store.card(&key)?;
        let answered_grant = match card {
            Some(card) if card.state == CardState::Allowed => match card.card_id.as_deref() {
                Some(card_id) => self.store.grant_from_card(card_id)?,
                None => None,
            },
            _ => None,
        };
        let expired = answered_grant.is_some_and(|grant| {
            grant.kind == GrantKind::Hours24
                && grant.expires_at_ms.is_some_and(|expiry| now >= expiry)
        });
        if !expired {
            return Ok(key);
        }
        let generation = self.store.advance_generation(agent, provider, generation)?;
        Ok(card_key(agent, provider, scope, generation))
    }

    /// Lock the card a new call waits on. Returns its key, the lock, and the time the key was
    /// chosen at. `clock` is read again under the lock: a 24-hour grant can end, or be revoked,
    /// during the wait for the lock, and the call then needs a new card.
    pub(super) async fn lock_admission_card(
        &self,
        agent: &str,
        provider: &str,
        scope: &ScopeIdentity,
        clock: impl Fn() -> i64 + Send + Sync,
        bypass_settled_allow: bool,
    ) -> Result<(String, tokio::sync::OwnedMutexGuard<()>, i64), GrantsError> {
        let mut named = self.dedup_key(agent, provider, scope, clock())?;
        let mut key = named.clone();
        loop {
            let guard = self.key_lock(&key).lock_owned().await;
            let now = clock();
            let current = self.dedup_key(agent, provider, scope, now)?;
            if current != named {
                key = current.clone();
                named = current;
                continue;
            }
            // Restart fallback needs a new card, not a grant generation change: a fresh
            // answer to another card may be authorizing its waiting calls concurrently.
            // The card lock keeps a pending card from settling between this check and admission.
            if bypass_settled_allow
                && self
                    .store
                    .card(&key)?
                    .is_some_and(|card| card.state == CardState::Allowed)
            {
                key = super::admission::hash(&json!({"after_settled_consent_card": key}));
                continue;
            }
            return Ok((key, guard, now));
        }
    }

    pub async fn granted(
        &self,
        scope: &SessionScope,
        provider: &str,
        now: i64,
    ) -> Result<bool, GrantsError> {
        Ok(self
            .releasing_grant(scope, None, provider, now)
            .await?
            .is_some())
    }

    /// The live grant that lets this scope call `provider` now, naming the grant so the route
    /// can report which one released a call. `project_id` must come from the scope's daemon
    /// stamp; without it only run and 24-hour grants can match.
    pub async fn releasing_grant(
        &self,
        scope: &SessionScope,
        project_id: Option<&str>,
        provider: &str,
        now: i64,
    ) -> Result<Option<Grant>, GrantsError> {
        if self.pending_revoke_drain().is_some() {
            return Ok(None);
        }
        self.matching_grant(scope, project_id, provider, now).await
    }

    /// Wait only if a standing grant would release the call. Re-read all authority after the
    /// wait: the drain may have revoked the grant we found, or it may no longer cover the call.
    pub(super) async fn admission_grant(
        &self,
        scope: &SessionScope,
        project_id: Option<&str>,
        provider: &str,
        now: i64,
    ) -> Result<(Option<Grant>, bool), GrantsError> {
        let Some(drain) = self.pending_revoke_drain() else {
            return Ok((
                self.matching_grant(scope, project_id, provider, now)
                    .await?,
                false,
            ));
        };
        let covered = self
            .matching_grant(scope, project_id, provider, now)
            .await?
            .is_some();
        if (covered && drain.wait().await) || (!covered && drain.is_complete()) {
            return Ok((
                self.matching_grant(scope, project_id, provider, (self.clock)())
                    .await?,
                false,
            ));
        }
        Ok((None, true))
    }

    /// The present time for a decision that began at `now` and may have waited since.
    fn no_earlier_than(&self, now: i64) -> i64 {
        now.max((self.clock)())
    }

    async fn matching_grant(
        &self,
        scope: &SessionScope,
        project_id: Option<&str>,
        provider: &str,
        now: i64,
    ) -> Result<Option<Grant>, GrantsError> {
        let Some(agent) = scope.agent_id.as_deref() else {
            return Ok(None);
        };
        let identity = identity(scope);
        if self.store.denied(agent, &identity, provider)? {
            return Ok(None);
        }
        for grant in self.store.grants_for(agent, provider)? {
            match grant.kind {
                GrantKind::Always
                    if project_id.is_some() && grant.project.as_deref() == project_id =>
                {
                    return Ok(Some(grant))
                }
                // The question about the run below can take long, all the more when the computer
                // sleeps meanwhile, so the time is read anew for each grant.
                GrantKind::Hours24
                    if grant
                        .expires_at_ms
                        .is_some_and(|expiry| self.no_earlier_than(now) < expiry) =>
                {
                    return Ok(Some(grant))
                }
                GrantKind::Run
                    if grant.scope.as_ref() == Some(&identity)
                        && self.io.run_live(scope).await == RunLiveness::Live =>
                {
                    return Ok(Some(grant))
                }
                _ => (),
            }
        }
        Ok(None)
    }

    /// A grant can settle while another card's waiter is asleep, or just before a process
    /// exits. Reconcile waiting rows from the durable authority before resuming their waits.
    pub async fn resume_granted(&self, now: i64) -> Result<usize, GrantsError> {
        let mut authorized = 0;
        for row in self.store.calls_in_state(HeldState::Held, now)? {
            let observed = (self.clock)();
            if observed >= row.deadline_at_ms {
                self.store
                    .expire_held(&row.batch_id, &not_started("pending"), observed)?;
            } else if self
                .store
                .denied(&row.agent_id, &row.scope, &row.provider)?
            {
                self.store
                    .finish_unstarted(&row.batch_id, &not_started("denied"), observed)?;
            } else {
                // Read before the grant: a revoke after this point changes the generation, and
                // authorization then refuses the grant this pass found.
                let generation = self.store.generation(&row.agent_id, &row.provider)?;
                let Some(grant) = self
                    .releasing_grant(
                        &session(&row),
                        row.project_id.as_deref(),
                        &row.provider,
                        observed,
                    )
                    .await?
                else {
                    continue;
                };
                authorized += usize::from(self.store.authorize(
                    &row.batch_id,
                    &grant.id,
                    generation,
                    (self.clock)(),
                )?);
            }
        }
        Ok(authorized)
    }

    /// Admission writes both the validated request and the initial card body before filing.
    pub async fn file(
        &self,
        request: HoldRequest,
        body: Value,
        now: i64,
    ) -> Result<HeldCall, GrantsError> {
        let guard = self.key_lock(&request.dedup_key).lock_owned().await;
        self.file_locked(request, body, now, guard, |_| {}).await
    }

    pub(super) async fn file_locked(
        &self,
        request: HoldRequest,
        body: Value,
        now: i64,
        filing_guard: tokio::sync::OwnedMutexGuard<()>,
        admitted: impl FnOnce(&HeldCall) + Send,
    ) -> Result<HeldCall, GrantsError> {
        let recovering = self
            .store
            .card(&request.dedup_key)?
            .is_some_and(|card| card.state == CardState::Filing);
        let card = Card {
            project_id: request.project_id.clone(),
            dedup_key: request.dedup_key.clone(),
            scope: request.scope.clone(),
            agent_id: request.agent_id.clone(),
            provider: request.provider.clone(),
            content: body.to_string(),
            card_id: None,
            state: CardState::Filing,
        };
        let row = match self.store.hold_with_card(request, Some(&card))? {
            HoldAdmission::Inserted(row) => row,
            HoldAdmission::Replay(row) => return Ok(row),
            HoldAdmission::ScopeMismatch => {
                return Err(GrantsError("held call scope mismatch".into()))
            }
            HoldAdmission::ArgsMismatch => {
                return Err(GrantsError("held call argument reuse".into()))
            }
        };
        // Install process-local resources only for the first persisted admission, before
        // filing yields to the consent transport. Replays never replace the first snapshot.
        admitted(&row);
        let current = self
            .store
            .card(&card.dedup_key)?
            .expect("hold persisted card");
        if current.state == CardState::Pending && current.content == card.content {
            self.store.put_card(&current)?;
        } else if matches!(current.state, CardState::Allowed | CardState::Denied) {
            self.settle_calls(&current, now, false).await?;
        } else {
            self.store.put_card(&card)?;
            if recovering {
                // Recovery takes the scope feed lock before any card lock. Save the desired
                // replacement body, then release this key before entering that lock order.
                drop(filing_guard);
                self.recover(&card.dedup_key, now).await?;
            } else {
                self.send(&card, &session(&row), now, false).await?;
            }
        }
        self.store
            .lookup(&row.batch_id, now)?
            .ok_or_else(|| GrantsError("new held call disappeared".into()))
    }

    async fn send(
        &self,
        card: &Card,
        scope: &SessionScope,
        _now: i64,
        recovering: bool,
    ) -> Result<(), GrantsError> {
        let body = serde_json::from_str(&card.content).map_err(|e| GrantsError(e.to_string()))?;
        match self.io.request(scope, &body).await {
            Ok(id) => {
                let mut filed = card.clone();
                filed.card_id = Some(id.clone());
                filed.state = if recovering {
                    CardState::Filing
                } else {
                    CardState::Pending
                };
                if !self.store.put_card(&filed)? {
                    self.drop_duplicate(scope, &id).await;
                }
            }
            // The scope ended while the first filing's reply was lost. Nothing was filed now, but
            // the first card may be open, and the feed can still bring its answer.
            Err(error) if recovering && error.is_for_the_scope() => (),
            Err(ConsentError::Refused {
                code,
                message,
                detail,
            }) => {
                // The caller only sees `consent_unavailable`, so Cingulate's own reason is
                // logged here; without it an operator cannot tell a card shape the consent
                // module rejects from one it was never asked about.
                tracing::warn!(
                    target: "llm_tools.consent",
                    %code,
                    error_message = %message,
                    detail = %detail.map(|d| d.to_string()).unwrap_or_default(),
                    dedup_key = %card.dedup_key,
                    "consent module refused the approval card; the held call ends consent_unavailable",
                );
                // A refusal is proof that no card was filed. Transport and unreadable replies
                // are different: they retain filing authority until the recovery feed is read.
                self.store.refuse_card(
                    &card.dedup_key,
                    &not_started("consent_unavailable"),
                    (self.clock)(),
                )?;
            }
            Err(_) => (),
        }
        Ok(())
    }

    /// Read the recovery feed before refiling, then persist the reply before reading the feed
    /// again. The second read can find an older card answered while the refile was in flight.
    pub async fn recover(&self, key: &str, now: i64) -> Result<(), GrantsError> {
        let rows = self.store.card_calls(key, now)?;
        let Some(row) = rows.last() else {
            return Ok(());
        };
        let scope = session(row);
        let feed_key =
            serde_json::to_string(&identity(&scope)).map_err(|e| GrantsError(e.to_string()))?;
        let feed = shared_lock(&self.feeds, &feed_key);
        // A feed page can settle several keys. Taking the scope lock first prevents two
        // recoveries from each owning one key while waiting for the other's key.
        let _feed_guard = feed.lock().await;
        let lock = self.key_lock(key);
        let _guard = lock.lock().await;
        if self.store.card(key)?.is_none() {
            return Ok(());
        }
        if !self.reading_open(key, (self.clock)())? {
            return Ok(());
        }
        if !self.scan(&scope, key, now).await? {
            return Ok(());
        }
        let Some(card) = self.store.card(key)? else {
            return Ok(());
        };
        if card.state == CardState::Filing {
            self.send(&card, &scope, now, true).await?;
            // The returned id is durable, but the second lookup is still owed across a crash
            // or transport failure. Only a complete lookup can promote this card to pending.
            let lookup_complete = self.scan(&scope, key, now).await?;
            if !lookup_complete {
                return Ok(());
            }
            if let Some(mut current) = self.store.card(key)? {
                if current.state == CardState::Filing && current.card_id.is_some() {
                    current.state = CardState::Pending;
                    self.store.put_card(&current)?;
                }
            }
        }
        if let Some(card) = self.store.card(key)? {
            self.settle_calls(&card, (self.clock)(), false).await?;
        }
        Ok(())
    }

    /// Read the scope's answer feed and take its answers. True when the whole feed was read and
    /// nothing in it is still undecided for `active_key`. The saved cursor stays before the first
    /// answer that couldn't be taken yet, so the next scan reads it again. A key's first answer
    /// decides, so whatever follows it in the feed for the same key waits with it.
    async fn scan(
        &self,
        scope: &SessionScope,
        active_key: &str,
        _now: i64,
    ) -> Result<bool, GrantsError> {
        let identity = identity(scope);
        let mut since = self
            .store
            .answer_cursor(&identity)?
            .and_then(|cursor| cursor.parse().ok())
            .unwrap_or(0);
        let mut undecided = HashSet::new();
        loop {
            let page = match self.io.answers(Some(scope), since).await {
                Err(error) if error.is_for_the_scope() => {
                    // A card without its scope waits for a person only, so it is read less often.
                    self.note_undecided(active_key);
                    self.end_calls_of_ended_run(scope).await?;
                    self.io.answers(None, since).await
                }
                page => page,
            };
            let Ok(page) = page else {
                return Ok(false);
            };
            if page.cursor < since
                || page
                    .continuation
                    .is_some_and(|next| next <= since || next != page.cursor)
            {
                return Ok(false);
            }
            let mut records = Vec::new();
            let mut keys = std::collections::BTreeSet::new();
            for value in page.records {
                let Ok(record) = serde_json::from_value::<ConsentRecord>(value) else {
                    return Ok(false);
                };
                let Some(key) = record.fields.get("requester_ref").and_then(Value::as_str) else {
                    continue;
                };
                if self
                    .store
                    .card(key)?
                    .is_some_and(|card| card.scope == identity)
                {
                    keys.insert(key.to_owned());
                    records.push(record);
                }
            }
            let mut key_guards = Vec::new();
            for key in keys {
                if key != active_key {
                    key_guards.push(self.key_lock(&key).lock_owned().await);
                }
            }
            let mut answers: Vec<CardAnswer> = Vec::new();
            let mut newly_answered = std::collections::HashSet::new();
            let mut duplicates = Vec::new();
            let mut terminal = Vec::new();
            for record in records {
                let key = record.fields["requester_ref"]
                    .as_str()
                    .expect("correlated record");
                if undecided.contains(key) {
                    continue;
                }
                let Some(card) = self.store.card(key)? else {
                    continue;
                };
                if card.scope != identity {
                    continue;
                }
                let answer_in_window = self.reading_open(key, (self.clock)())?;
                if !answer_in_window {
                    continue;
                }
                if matches!(
                    record.state,
                    ConsentState::Withdrawn | ConsentState::Expired
                ) {
                    terminal.push((key.to_owned(), record));
                    continue;
                }
                match self.answer(&card, scope, &record).await {
                    Answered::No => {}
                    // An earlier answer on this page decides already.
                    Answered::Undecided if answers.iter().any(|answer| answer.dedup_key == key) => {
                        duplicates.push(record.elicitation_id.clone());
                    }
                    Answered::Undecided => {
                        self.keep_first_answer(key, &record.elicitation_id);
                        undecided.insert(key.to_owned());
                    }
                    Answered::Taken(answer) => {
                        if matches!(card.state, CardState::Filing | CardState::Pending) {
                            newly_answered.insert(key.to_owned());
                        }
                        if let Some(id) = &card.card_id {
                            if id != &record.elicitation_id {
                                duplicates.push(id.clone());
                            }
                        }
                        answers.push(answer);
                    }
                }
            }
            let decided_at = (self.clock)();
            self.store
                .apply_answer_batch(&identity, &answers, decided_at)?;
            for answer in &answers {
                self.forget_first_answer(&answer.dedup_key);
                if let Some(card) = self.store.card(&answer.dedup_key)? {
                    if card.card_id.as_deref() != Some(&answer.card_id) {
                        duplicates.push(answer.card_id.clone());
                    }
                    self.settle_calls(&card, decided_at, newly_answered.remove(&card.dedup_key))
                        .await?;
                }
            }
            // An explicit decision, including one for an older id adopted during recovery,
            // takes precedence over a replacement card's expiry on the same feed page. So does one
            // that couldn't be taken yet: it is read again together with that expiry.
            for (key, record) in terminal {
                if undecided.contains(&key) {
                    continue;
                }
                if let Some(card) = self.store.card(&key)? {
                    self.finish_terminal_card(&card, &record, decided_at)?;
                }
            }
            if undecided.is_empty() {
                self.store.apply_answer_page(
                    &identity,
                    &page.cursor.to_string(),
                    &[],
                    decided_at,
                )?;
            }
            for id in duplicates {
                self.drop_duplicate(scope, &id).await;
            }
            match page.continuation {
                Some(next) => since = next,
                None => {
                    if undecided.contains(active_key) {
                        self.note_undecided(active_key);
                        return Ok(false);
                    }
                    // The whole feed holds no answer to this key that still waits.
                    self.forget_first_answer(active_key);
                    return Ok(true);
                }
            }
        }
    }

    async fn answer(&self, card: &Card, scope: &SessionScope, record: &ConsentRecord) -> Answered {
        if record.state != ConsentState::Answered
            || record.fields.get("requester_ref").and_then(Value::as_str)
                != Some(card.dedup_key.as_str())
        {
            return Answered::No;
        }
        let choice = record.fields.get("answered_choice_id");
        let decision = match choice.and_then(Value::as_str) {
            Some("allow_run") => Decision::AllowRun,
            Some("allow_24h") => Decision::Allow24h,
            Some("allow_always") if card.project_id.is_some() => Decision::AllowAlways,
            Some("deny") => Decision::Deny,
            _ => return Answered::No,
        };
        let run_live = if matches!(decision, Decision::AllowRun) {
            match self.io.run_live(scope).await {
                RunLiveness::Live => true,
                RunLiveness::Ended => false,
                // Taking the answer without knowing would settle the card for good, and the
                // person's permission would be lost. A settled card takes no other answer.
                RunLiveness::Unknown
                    if matches!(card.state, CardState::Filing | CardState::Pending) =>
                {
                    return Answered::Undecided
                }
                RunLiveness::Unknown => false,
            }
        } else {
            true
        };
        Answered::Taken(CardAnswer {
            dedup_key: card.dedup_key.clone(),
            card_id: record.elicitation_id.clone(),
            decision,
            run_live,
            answered_at_ms: record.fields.get("answered_at_ms").and_then(Value::as_i64),
        })
    }

    fn finish_terminal_card(
        &self,
        card: &Card,
        record: &ConsentRecord,
        now: i64,
    ) -> Result<bool, GrantsError> {
        let reason = match record.state {
            ConsentState::Withdrawn => WITHDRAWN,
            ConsentState::Expired => "expired",
            _ => return Ok(false),
        };
        // A terminal record for a replaced card must not settle calls waiting on its
        // replacement. Answered cards keep their committed decision as well.
        if card.card_id.as_deref() != Some(&record.elicitation_id)
            || matches!(card.state, CardState::Allowed | CardState::Denied)
        {
            return Ok(false);
        }
        self.store
            .refuse_card(&card.dedup_key, &not_started(reason), now)?;
        Ok(true)
    }

    /// Take back a card that another one replaced, or that asks what is decided already. One that
    /// stays open does no harm: a card's first answer decides, and this one's isn't read.
    async fn drop_duplicate(&self, scope: &SessionScope, id: &str) {
        let _ = self.withdraw_card(scope, id).await;
    }

    async fn withdraw_card(&self, scope: &SessionScope, id: &str) -> Result<bool, ConsentError> {
        match self.io.withdraw(Some(scope), id).await {
            Err(error) if error.is_for_the_scope() => self.io.withdraw(None, id).await,
            done => done,
        }
    }

    /// End the calls that still wait under `scope` when its run is known to have ended. Nobody
    /// would take their answers, so an "Allow" that comes now must not send them. A run that can't
    /// be told keeps its calls: its owner may only be starting again.
    async fn end_calls_of_ended_run(&self, scope: &SessionScope) -> Result<(), GrantsError> {
        if self.io.run_live(scope).await != RunLiveness::Ended {
            return Ok(());
        }
        let identity = identity(scope);
        let now = (self.clock)();
        for state in [HeldState::Filing, HeldState::Held] {
            for call in self.store.calls_in_state(state, now)? {
                if call.scope == identity {
                    self.store.finish_unstarted(
                        &call.batch_id,
                        &not_started("scope_ended"),
                        now,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// Take the card of `key` back when its callers took back the last call that waited on it, so
    /// that the person isn't asked about a call nobody wants. True once the card is gone. When the
    /// person answered it first, that answer is read and counts as any other. A card whose last
    /// call only ran out of time stays: a late answer still gives a permission.
    ///
    /// Whether to do so is read from the stored calls, so a card that couldn't be taken back is
    /// found again by its watcher, also after a restart.
    pub(super) async fn take_back_unwanted(&self, key: &str) -> Result<bool, GrantsError> {
        // A new call joins the card or files another one under this lock, so the card can't gain
        // a call while it is being taken back.
        let lock = self.key_lock(key);
        let _guard = lock.lock().await;
        let Some(card) = self.store.card(key)? else {
            return Ok(false);
        };
        // While a filing is unsettled, the open card may be one whose id isn't known yet.
        let Some(id) = card
            .card_id
            .as_deref()
            .filter(|_| card.state == CardState::Pending)
        else {
            return Ok(false);
        };
        if self.answered_elsewhere(key, id) {
            return Ok(false);
        }
        let calls = self.store.card_calls(key, (self.clock)())?;
        let Some(call) = last_if_withdrawn(&calls) else {
            return Ok(false);
        };
        match self.withdraw_card(&session(call), id).await {
            Ok(true) => {
                self.store
                    .refuse_card(key, &not_started(WITHDRAWN), (self.clock)())?;
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(error) => {
                tracing::warn!(
                    target: "llm_tools.consent",
                    %error,
                    dedup_key = %key,
                    "an unwanted approval card could not be taken back; it will be tried again",
                );
                Ok(false)
            }
        }
    }

    /// Ordinary answer intake uses await, never the recovery feed. A replaced id cannot
    /// authorize the surviving card even if an old waiter wakes after the replacement. True while
    /// the card still waits for an answer, or for its answer to be read again.
    ///
    /// The person may answer long after the program that asked has ended. Its scope opens no route
    /// then, and the card is read without one: a permission or a denial that outlives the run
    /// counts, and one for the run settles the card and grants nothing.
    ///
    /// Approvals may not know the card any more, after its database was put back or when the
    /// answer lay unread for longer than it keeps one. Nobody can answer the card then, so it
    /// ends, and the next call files a new one.
    pub async fn wait_once(&self, key: &str, now: i64) -> Result<bool, GrantsError> {
        let Some(card) = self.store.card(key)? else {
            return Ok(false);
        };
        let rows = self.store.card_calls(key, now)?;
        let Some(row) = rows.last() else {
            return Ok(false);
        };
        if now >= row.deadline_at_ms.saturating_add(86_400_000) {
            return Ok(false);
        }
        let Some(id) = card.card_id.as_deref() else {
            return Ok(true);
        };
        if self.answered_elsewhere(key, id) {
            return self.read_first_answer(key).await;
        }
        let scope = session(row);
        let answer = match self.io.wait(Some(&scope), id).await {
            Err(error) if error.is_for_the_scope() => {
                self.end_calls_of_ended_run(&scope).await?;
                match self.io.wait(None, id).await {
                    Err(error @ ConsentError::Refused { .. }) if !error.is_retryable() => {
                        tracing::warn!(
                            target: "llm_tools.consent",
                            code = error.code().unwrap_or_default(),
                            %error,
                            dedup_key = %key,
                            "the approval card of an ended program can't be read; its answer won't count",
                        );
                        return Ok(false);
                    }
                    answer => answer,
                }
            }
            answer => answer,
        };
        let record = match answer {
            Ok(record) => record,
            Err(error @ ConsentError::Refused { .. })
                if !error.is_retryable() && !error.is_for_the_scope() =>
            {
                return self.end_refused_card(key, id, &error).await;
            }
            Err(_) => return Ok(true),
        };
        if record.elicitation_id != id {
            return Ok(true);
        }
        // Await may have consumed the full two-minute bound. Authorization must compare
        // the decision against the clock after the reply, not the time the wait began.
        let lock = self.key_lock(key);
        let guard = lock.lock().await;
        let Some(current) = self.store.card(key)? else {
            return Ok(false);
        };
        // A wait can cross the late-answer cutoff. Re-read the last deadline because another
        // call may have joined this card while the waiter was asleep.
        let reading_closed = !self.reading_open(key, (self.clock)())?;
        if reading_closed {
            return Ok(false);
        }
        if current.card_id != card.card_id {
            self.drop_duplicate(&scope, id).await;
            return Ok(true);
        }
        if self.answered_elsewhere(key, id) {
            // Reading the feed takes the scope's feed lock before any card lock.
            drop(guard);
            return self.read_first_answer(key).await;
        }
        if self.finish_terminal_card(&current, &record, (self.clock)())? {
            return Ok(false);
        }
        let mut newly_answered = false;
        match self.answer(&current, &scope, &record).await {
            Answered::No => {}
            Answered::Undecided => {
                self.keep_first_answer(key, id);
                self.note_undecided(key);
                return Ok(true);
            }
            Answered::Taken(answer) => {
                self.forget_first_answer(key);
                newly_answered = matches!(current.state, CardState::Filing | CardState::Pending);
                self.store
                    .apply_answer(&current.scope, answer, (self.clock)())?;
            }
        }
        let current = self.store.card(key)?.unwrap_or(current);
        self.settle_calls(&current, (self.clock)(), newly_answered)
            .await?;
        Ok(matches!(
            current.state,
            CardState::Pending | CardState::Filing
        ))
    }

    /// End the card `id` of `key`, which Approvals refused to read with `error` and will refuse
    /// again: its waiting calls end as never started. True while the key has a card that still
    /// waits, because another one took this one's place, or got an answer that is still to be
    /// taken.
    async fn end_refused_card(
        &self,
        key: &str,
        id: &str,
        error: &ConsentError,
    ) -> Result<bool, GrantsError> {
        let lock = self.key_lock(key);
        let guard = lock.lock().await;
        let Some(card) = self.store.card(key)? else {
            return Ok(false);
        };
        if card.card_id.as_deref() != Some(id) {
            return Ok(true);
        }
        if self.answered_elsewhere(key, id) {
            drop(guard);
            return self.read_first_answer(key).await;
        }
        tracing::warn!(
            target: "llm_tools.consent",
            code = error.code().unwrap_or_default(),
            %error,
            dedup_key = %key,
            "Approvals can't read an open approval card any more; the calls that waited for it end, and the next call files a new card",
        );
        self.forget_first_answer(key);
        self.store
            .refuse_card(key, &not_started("consent_unavailable"), (self.clock)())?;
        Ok(false)
    }

    /// Read the answer feed again for the first answer to `key`, which another card of the key got.
    /// Waiting on the card filed last can't bring that answer. True while the card still waits.
    async fn read_first_answer(&self, key: &str) -> Result<bool, GrantsError> {
        self.recover(key, (self.clock)()).await?;
        let waits = self
            .store
            .card(key)?
            .is_some_and(|card| matches!(card.state, CardState::Filing | CardState::Pending));
        if waits {
            // Also when the feed couldn't be read, so that the watcher asks less and less often.
            self.note_undecided(key);
        }
        Ok(waits)
    }

    async fn settle_calls(
        &self,
        card: &Card,
        now: i64,
        newly_answered: bool,
    ) -> Result<(), GrantsError> {
        let rows = self.store.card_calls(&card.dedup_key, now)?;
        match card.state {
            CardState::Denied => {
                for row in rows {
                    let outcome = if now >= row.deadline_at_ms {
                        "pending"
                    } else {
                        "denied"
                    };
                    self.store
                        .finish_unstarted(&row.batch_id, &not_started(outcome), now)?;
                }
            }
            CardState::Allowed => {
                // A fresh answer approves calls already waiting on this card, not later calls
                // reusing its standing grant before the initial revoke drain.
                if !newly_answered && self.pending_revoke_drain().is_some() {
                    return Ok(());
                }
                // Read before the grant, as in `resume_granted`: authorization refuses the
                // grant if a revoke committed after this point.
                let generation = self.store.generation(&card.agent_id, &card.provider)?;
                let Some(grant) = (match card.card_id.as_deref() {
                    Some(card_id) => self.store.grant_from_card(card_id)?,
                    None => None,
                }) else {
                    return Ok(());
                };
                // A run grant releases calls only while its run is known to be live, exactly as
                // in `releasing_grant`. A call can join this answered card after the run's
                // liveness became unknown, and must then keep waiting. Every call on one card
                // shares its scope, so the run is asked about at most once.
                let mut run_live = None;
                for row in rows.iter().filter(|row| row.state == HeldState::Held) {
                    let covers = match grant.kind {
                        GrantKind::Hours24 => {
                            grant.expires_at_ms.is_some_and(|expiry| now < expiry)
                        }
                        GrantKind::Always => {
                            row.project_id.is_some() && grant.project == row.project_id
                        }
                        GrantKind::Run => {
                            grant.scope.as_ref() == Some(&row.scope)
                                && match run_live {
                                    Some(live) => live,
                                    None => {
                                        let live = self.io.run_live(&session(row)).await
                                            == RunLiveness::Live;
                                        run_live = Some(live);
                                        live
                                    }
                                }
                        }
                    };
                    if covers {
                        // The call's deadline may have passed during the question about the run.
                        let now = self.no_earlier_than(now);
                        self.store
                            .authorize(&row.batch_id, &grant.id, generation, now)?;
                    }
                }
            }
            CardState::Filing | CardState::Pending => (),
        }
        Ok(())
    }
}

/// The call among `calls` that ended last, when none waits any more and its caller took it back.
fn last_if_withdrawn(calls: &[HeldCall]) -> Option<&HeldCall> {
    let withdrawn = not_started(WITHDRAWN);
    let waits = |call: &HeldCall| matches!(call.state, HeldState::Filing | HeldState::Held);
    if calls.iter().any(waits) {
        return None;
    }
    let ended = calls.iter().filter_map(|call| {
        let result = call.final_result.as_ref()?;
        Some((result.settled_at_ms, result.body == withdrawn, call))
    });
    ended
        .max_by_key(|(settled_at, by_caller, _)| (*settled_at, *by_caller))
        .filter(|(_, by_caller, _)| *by_caller)
        .map(|(_, _, call)| call)
}

fn card_key(agent: &str, provider: &str, scope: &ScopeIdentity, generation: u64) -> String {
    super::admission::hash(
        &json!({"agent_id":agent,"provider":provider,"owner":scope.owner,
        "scope_ref":scope.scope_ref,"scope_epoch":scope.scope_epoch,"generation":generation}),
    )
}

type Locks = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;

/// The lock for `key`. Locks nobody holds or waits for are dropped first: a new lock behaves
/// exactly like an unheld one, so the map keeps only the cards and scopes in use instead of one
/// entry for every card and scope the process has seen.
fn shared_lock(locks: &Locks, key: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut locks = locks.lock().unwrap_or_else(|p| p.into_inner());
    locks.retain(|_, lock| Arc::strong_count(lock) > 1);
    locks.entry(key.into()).or_default().clone()
}

pub(super) fn identity(scope: &SessionScope) -> ScopeIdentity {
    ScopeIdentity {
        owner: scope.owner.as_owner_string(),
        scope_ref: scope.scope_ref.clone(),
        scope_epoch: scope.scope_epoch,
    }
}

fn session(row: &HeldCall) -> SessionScope {
    let run_id = match &row.batch_scope {
        broca_store::system_one::BatchScope::Run { run_id, .. } => Some(run_id.clone()),
        _ => None,
    };
    let owner = if row.scope.owner == "direct" {
        broca_protocol::BindPrincipal::Direct
    } else if let Some(module_id) = row.scope.owner.strip_prefix("reserved:") {
        broca_protocol::BindPrincipal::Reserved {
            module_id: module_id.into(),
        }
    } else {
        broca_protocol::BindPrincipal::Unverified
    };
    SessionScope {
        owner,
        agent_id_frozen: false,
        scope_ref: row.scope.scope_ref.clone(),
        scope_epoch: row.scope.scope_epoch,
        agent_id: Some(row.agent_id.clone()),
        run_id,
        flow_id: None,
        sender: None,
    }
}

fn supports_no_expiry(
    module: &str,
    capabilities: Option<&subc_protocol::manifest::CapabilityDeclarations>,
) -> bool {
    module == broca_subc::consent::CONSENT_MODULE
        && capabilities.is_some_and(|caps| {
            caps.provides
                .iter()
                .any(|cap| cap == "consent-no-expiry/v1")
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering};

    /// A consent module that no test here may ask.
    struct NoIo;

    #[async_trait::async_trait]
    impl ConsentIo for NoIo {
        async fn request(&self, _: &SessionScope, _: &Value) -> Result<String, ConsentError> {
            unreachable!()
        }
        async fn answers(
            &self,
            _: Option<&SessionScope>,
            _: u64,
        ) -> Result<AnswersPage, ConsentError> {
            unreachable!()
        }
        async fn wait(
            &self,
            _: Option<&SessionScope>,
            _: &str,
        ) -> Result<ConsentRecord, ConsentError> {
            unreachable!()
        }
        async fn withdraw(&self, _: Option<&SessionScope>, _: &str) -> Result<bool, ConsentError> {
            unreachable!()
        }
        async fn run_live(&self, _: &SessionScope) -> RunLiveness {
            unreachable!()
        }
    }

    /// A call waits for the lock of an answered card, and the card's 24-hour grant ends meanwhile.
    /// The call gets a new card, and its hold begins after the wait.
    #[tokio::test]
    async fn a_grant_that_ends_during_the_wait_for_the_card_lock_names_a_new_card() {
        const DAY_MS: i64 = 86_400_000;
        let store = Arc::new(GrantsStore::open_in_memory().unwrap());
        let consent = Consent::new(store.clone(), Arc::new(NoIo));
        let scope = ScopeIdentity {
            owner: "reserved:owner".into(),
            scope_ref: "run".into(),
            scope_epoch: 1,
        };
        let answered = consent
            .dedup_key("agent", "typesafe", &scope, 1000)
            .unwrap();
        let card = Card {
            project_id: None,
            dedup_key: answered.clone(),
            scope: scope.clone(),
            agent_id: "agent".into(),
            provider: "typesafe".into(),
            content: "card".into(),
            card_id: Some("card-1".into()),
            state: CardState::Pending,
        };
        store.put_card(&card).unwrap();
        let answer = CardAnswer {
            dedup_key: answered.clone(),
            card_id: "card-1".into(),
            decision: Decision::Allow24h,
            run_live: true,
            answered_at_ms: None,
        };
        store.apply_answer(&scope, answer, 1000).unwrap();

        let clock = AtomicI64::new(1000 + DAY_MS - 1);
        let read_clock = || clock.load(Ordering::SeqCst);
        let holder = consent.key_lock(&answered).lock_owned().await;
        let mut locking = std::pin::pin!(
            consent.lock_admission_card("agent", "typesafe", &scope, read_clock, false)
        );
        tokio::select! {
            biased;
            _ = &mut locking => panic!("the card's lock is held"),
            () = std::future::ready(()) => {}
        }
        clock.store(1000 + DAY_MS, Ordering::SeqCst);
        drop(holder);
        let (key, _guard, now) = locking.await.unwrap();
        assert_ne!(key, answered, "the answered card can't release the call");
        assert_eq!(now, 1000 + DAY_MS);
    }

    #[test]
    fn unheld_locks_are_dropped_and_held_ones_kept() {
        let locks = super::Locks::default();
        let held = super::shared_lock(&locks, "held");
        drop(super::shared_lock(&locks, "finished"));
        let _next = super::shared_lock(&locks, "next");
        let keys = locks.lock().unwrap();
        assert!(keys.contains_key("held"));
        assert!(keys.contains_key("next"));
        assert!(
            !keys.contains_key("finished"),
            "a lock nobody holds is not kept"
        );
        assert!(std::sync::Arc::ptr_eq(&held, &keys["held"]));
    }

    #[test]
    fn no_expiry_requires_target_capability() {
        let caps = serde_json::from_value(serde_json::json!({"provides":["consent-no-expiry/v1"]}))
            .unwrap();
        assert!(super::supports_no_expiry("cingulate", Some(&caps)));
        assert!(!super::supports_no_expiry("other", Some(&caps)));
        assert!(!super::supports_no_expiry("cingulate", None));
        let empty = serde_json::from_value(serde_json::json!({"provides":[]})).unwrap();
        assert!(!super::supports_no_expiry("cingulate", Some(&empty)));
    }

    #[test]
    fn published_model_labels_never_fall_back_to_ids() {
        use crate::system_one::consent_model_labels;
        let mut row = broca_catalog::ModelBatchRow {
            model_name: Some("Jev 1.13".into()),
            provider_name: Some("TypeSafe".into()),
            kind: Some("decision".into()),
            context_tokens: None,
            attachment: false,
            input_rate_nanos: None,
            output_rate_nanos: None,
        };
        assert_eq!(consent_model_labels(&row), Some(("TypeSafe", "Jev 1.13")));
        row.provider_name = None;
        assert_eq!(consent_model_labels(&row), None);
        row.provider_name = Some(" ".into());
        assert_eq!(consent_model_labels(&row), None);
        row.provider_name = Some("TypeSafe".into());
        row.model_name = None;
        assert_eq!(consent_model_labels(&row), None);
    }
}
