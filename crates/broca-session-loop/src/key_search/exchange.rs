use super::{
    after_return, classify_limit, next, over, placing, returning, Action, AfterReturn, LimitKind,
    Round, StartAt,
};
use crate::run::LoopError;
use crate::writer::Writer;
use broca_protocol::{json::Json, ProviderError};
use broca_session_store::record::{
    KeySearch, KeySearchGrant, KeySearchLimit, KeySearchOutcome, Record, RoutingAdmission,
    StepSpendQuestion, StepSpendTerms,
};

pub enum Routed {
    Grant(Box<KeySearchGrant>, StepSpendTerms),
    NoOtherKey { keys_exhausted: bool },
    Limit(Json),
    Waiting,
    End(Box<ProviderError>),
}

pub enum Checked<A> {
    Allow(A),
    Refuse(Json),
    Waiting,
    End(Box<ProviderError>),
}

pub enum SearchEnd<A> {
    /// The runner still needs to record the new account before sending the model step.
    Allowed(Box<KeySearchGrant>, A),
    /// The caller asks the ordinary question on the present key or ends without it.
    Over(Box<KeySearch>),
    Declined(Json),
    Waiting,
    Stopped,
    Refused(Box<ProviderError>),
}

#[async_trait::async_trait]
pub trait Services: Sync {
    type Allowed: Send;

    /// Build a request without sending it. The exact body is kept before reaching Routing.
    async fn question(
        &self,
        round: &Round<'_>,
        limited: &[KeySearchLimit],
    ) -> Result<RoutingAdmission, LoopError>;

    async fn route(&self, round: &Round<'_>, question: &RoutingAdmission) -> Routed;

    async fn check(&self, grant: &KeySearchGrant, terms: &StepSpendTerms)
        -> Checked<Self::Allowed>;

    fn no_hold_needed(&self) -> Self::Allowed;

    /// Return the hold first, then the admission. False leaves the action open for replay.
    async fn return_grant(&self, grant: &KeySearchGrant) -> bool;

    /// An error or cancellation ends the run; cleanup must not start another search round.
    async fn abandon(&self, search: &KeySearch);

    fn cancelled(&self) -> &tokio_util::sync::CancellationToken;
}

pub async fn start<W: Writer, S: Services>(
    writer: &mut W,
    services: &S,
    round: Round<'_>,
    precheck: StepSpendQuestion,
    limit: Json,
) -> Result<SearchEnd<S::Allowed>, LoopError> {
    let (limited, stage) = match classify_limit(&limit, precheck.credential_id()) {
        LimitKind::OwnKey => {
            let limited = vec![KeySearchLimit {
                credential_id: precheck.credential_id().to_owned(),
                limit,
            }];
            let question = tokio::select! {
                biased;
                () = services.cancelled().cancelled() => return Ok(SearchEnd::Stopped),
                result = services.question(&round, &limited) => result?,
            };
            (limited, StartAt::Ask(Box::new(question)))
        }
        LimitKind::Wider => (
            Vec::new(),
            StartAt::Over(Box::new(KeySearchOutcome {
                limit: Some(limit),
                keys_exhausted: None,
            })),
        ),
        LimitKind::Declined => return Ok(SearchEnd::Declined(limit)),
        LimitKind::Unanswered => return Ok(SearchEnd::Waiting),
    };
    let search = round.start(precheck.terms().clone(), limited, stage);
    let already_saved = writer
        .operations()
        .run
        .as_ref()
        .and_then(|run| run.step_spend_question())
        == Some(&precheck);
    let mut records = Vec::with_capacity(2);
    if !already_saved {
        records.push(Record::StepSpendQuestion(Box::new(precheck)));
    }
    records.push(Record::KeySearch(Box::new(search.clone())));
    let written = writer
        .append_with(
            &mut |_, operations, _| {
                if operations
                    .run
                    .as_ref()
                    .is_some_and(|run| run.cancel.is_none())
                {
                    std::mem::take(&mut records)
                } else {
                    Vec::new()
                }
            },
            true,
        )
        .await?;
    if written.is_empty() {
        return Ok(SearchEnd::Stopped);
    }
    resume(writer, services, search).await
}

pub async fn resume<W: Writer, S: Services>(
    writer: &mut W,
    services: &S,
    mut search: KeySearch,
) -> Result<SearchEnd<S::Allowed>, LoopError> {
    let cancel = services.cancelled();
    loop {
        let advance = step(services, &search);
        let next = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                services.abandon(&search).await;
                return Ok(SearchEnd::Stopped);
            }
            result = advance => result,
        };
        let next = match next {
            Ok(next) => next,
            Err(error) => {
                services.abandon(&search).await;
                return Err(error);
            }
        };
        search = match next {
            Next::Record(record) => *record,
            Next::Stop(SearchEnd::Refused(error)) => {
                services.abandon(&search).await;
                return Ok(SearchEnd::Refused(error));
            }
            Next::Stop(done) => return Ok(done),
        };
        // Once an answer has produced a grant, keep its identity even if Stop arrives before
        // the next service call. The preceding record only knows the question that was sent.
        if let Err(error) = persist(writer, &search).await {
            services.abandon(&search).await;
            return Err(error);
        }
    }
}

async fn persist(writer: &mut impl Writer, search: &KeySearch) -> Result<(), LoopError> {
    writer
        .append(&[Record::KeySearch(Box::new(search.clone()))], true)
        .await?;
    Ok(())
}

enum Next<A> {
    Record(Box<KeySearch>),
    Stop(SearchEnd<A>),
}

async fn step<S: Services>(
    services: &S,
    search: &KeySearch,
) -> Result<Next<S::Allowed>, LoopError> {
    let action = next(search).ok_or(LoopError::Unsupported("incomplete saved key search"))?;
    let outcome = |limit, exhausted: bool| KeySearchOutcome {
        limit,
        keys_exhausted: exhausted.then_some(true),
    };
    let write = |search| Next::Record(Box::new(search));
    let done = Next::Stop;
    Ok(match action {
        Action::Ask(question) => {
            let round = Round {
                number: search.round,
                run_id: &search.run_id,
                step_id: search.step_id,
            };
            match services.route(&round, question).await {
                Routed::Grant(grant, terms) => write(placing(search.clone(), *grant, terms)),
                Routed::NoOtherKey { keys_exhausted } => {
                    write(over(search.clone(), outcome(None, keys_exhausted)))
                }
                Routed::Limit(limit) => write(over(search.clone(), outcome(Some(limit), false))),
                Routed::Waiting => done(SearchEnd::Waiting),
                Routed::End(error) => done(SearchEnd::Refused(error)),
            }
        }
        // A grant without a hold is approval for a key that needs no reservation.
        Action::Check(grant, _) if grant.hold_id.is_none() => done(SearchEnd::Allowed(
            Box::new(grant.clone()),
            services.no_hold_needed(),
        )),
        Action::Check(grant, terms) => match services.check(grant, terms).await {
            Checked::Allow(allowed) => done(SearchEnd::Allowed(Box::new(grant.clone()), allowed)),
            Checked::Refuse(limit) => {
                let selection = grant.auth_selection.parse();
                let credential =
                    selection["credential_id"]
                        .as_str()
                        .ok_or(LoopError::Unsupported(
                            "saved key search grant has no sign-in",
                        ))?;
                match classify_limit(&limit, credential) {
                    LimitKind::OwnKey => write(returning(
                        search.clone(),
                        Some(KeySearchLimit {
                            credential_id: credential.to_owned(),
                            limit,
                        }),
                        None,
                    )),
                    LimitKind::Wider | LimitKind::Declined => write(returning(
                        search.clone(),
                        None,
                        Some(outcome(Some(limit), false)),
                    )),
                    LimitKind::Unanswered => done(SearchEnd::Waiting),
                }
            }
            Checked::Waiting => done(SearchEnd::Waiting),
            Checked::End(error) => done(SearchEnd::Refused(error)),
        },
        Action::Return(grant) => {
            if !services.return_grant(grant).await {
                return Ok(done(SearchEnd::Waiting));
            }
            match after_return(search).ok_or(LoopError::Unsupported("key search round overflow"))? {
                AfterReturn::Ask(round) => {
                    let question = services.question(&round, &search.limited).await?;
                    write(round.start(
                        search.terms.clone(),
                        search.limited.clone(),
                        StartAt::Ask(Box::new(question)),
                    ))
                }
                AfterReturn::Over(limit) => write(over(
                    search.clone(),
                    limit.cloned().unwrap_or_else(|| outcome(None, false)),
                )),
            }
        }
        Action::Finish => done(SearchEnd::Over(Box::new(search.clone()))),
    })
}
