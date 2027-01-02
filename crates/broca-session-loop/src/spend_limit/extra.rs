//! Spending checks for calls that do not leave a waiting turn in a chat.

use super::*;
use serde_json::Value;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;

/// A local deadline, when there is one, and a stop signal that only spending waits consume.
#[derive(Clone, Default)]
pub struct CallSpendContext {
    pub deadline: Option<Instant>,
    pub cancel: CancellationToken,
}

tokio::task_local! {
    static CALL_SPENDING: CallSpendContext;
}

impl CallSpendContext {
    pub fn current() -> Self {
        CALL_SPENDING.try_with(Self::clone).unwrap_or_default()
    }

    pub async fn scope<T>(self, work: impl Future<Output = T>) -> T {
        CALL_SPENDING.scope(self, work).await
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpendUnavailable {
    pub message: String,
    pub causes: Option<Value>,
}

impl SpendUnavailable {
    pub const CODE: &'static str = "spend_check_unavailable";

    fn unanswered() -> Self {
        Self {
            message: CheckWait::unavailable().message,
            causes: None,
        }
    }

    pub fn unconfirmed_placement() -> Self {
        Self {
            message: "The Spending Tracker did not confirm the call's spending placement.".into(),
            causes: None,
        }
    }
}

pub enum CallQuestion {
    Priced(VerdictRequest),
    Unpriced(UnpricedVerdictRequest),
}

impl CallQuestion {
    fn wire(self, stamp: Option<SpendCheckStamp>) -> (Value, bool) {
        let body = match self {
            Self::Priced(mut question) => {
                if let Some(stamp) = stamp {
                    question.agent_id = stamp.agent_id;
                    question.project_id = stamp.project_id;
                }
                (serde_json::to_value(question), false)
            }
            Self::Unpriced(mut question) => {
                if let Some(stamp) = stamp {
                    question.agent_id = stamp.agent_id;
                    question.project_id = stamp.project_id;
                }
                (serde_json::to_value(question), true)
            }
        };
        (body.0.expect("spending question encodes"), body.1)
    }
}

type HoldKey = (String, String);

/// Several timed-out attempts may still return the same hold. Release it once, and only if
/// the call didn't take it from an on-time answer and become responsible for releasing it.
#[derive(Clone)]
pub struct LateCallHolds {
    accepted: watch::Receiver<Option<HoldKey>>,
    returned: Arc<Mutex<HashSet<HoldKey>>>,
    /// The call was allowed, or went ahead without an answer because no limit is known.
    went_ahead: Arc<AtomicBool>,
    waiting: Option<(CancellationToken, ModelDispatch)>,
}

impl LateCallHolds {
    pub(super) fn for_repeat(
        known: Option<HoldKey>,
        stop: CancellationToken,
        dispatch: ModelDispatch,
        returned: Arc<Mutex<HashSet<HoldKey>>>,
    ) -> Self {
        let (_, accepted) = watch::channel(known);
        Self {
            accepted,
            returned,
            went_ahead: Arc::default(),
            waiting: Some((stop, dispatch)),
        }
    }

    pub fn is_waiting_repeat(&self) -> bool {
        self.waiting.is_some()
    }

    /// What may be said about the call's request when `hold` is returned, or `None` when it must
    /// not be returned here.
    pub async fn returning(mut self, issuer: String, hold: String) -> Option<ModelDispatch> {
        let key = (issuer, hold);
        // The sender is dropped once the call concludes, including when its future is dropped.
        while self.accepted.changed().await.is_ok() {}
        if self.accepted.borrow().as_ref() == Some(&key) {
            return None;
        }
        // A timeout is not an end. The paused run can still recover a late grant by replaying.
        if self
            .waiting
            .as_ref()
            .is_some_and(|(stop, _)| !stop.is_cancelled())
        {
            return None;
        }
        if !self.returned.lock().unwrap().insert(key) {
            return None;
        }
        if let Some((_, dispatch)) = self.waiting {
            return Some(dispatch);
        }
        // The hold carries the call's request id, so a request that left counts as its use.
        Some(if self.went_ahead.load(Ordering::Acquire) {
            ModelDispatch::Unknown
        } else {
            ModelDispatch::NothingSent
        })
    }
}

/// Ask the same question until it is answered or the absolute deadline passes. A refresh
/// tries once and doesn't spend without an answer. `None` means what we know about installed
/// limits permits a regular call to proceed; a readable verdict always goes back to the caller.
pub async fn check_call(
    owner: &dyn BudgetOwner,
    session: Option<(&BindIdentity, Option<&SessionScope>)>,
    question: CallQuestion,
    context: &CallSpendContext,
    refresh: bool,
) -> Result<Option<(Box<Verdict>, String)>, SpendUnavailable> {
    let since = Instant::now();
    let deadline = context
        .deadline
        .map_or(since + Duration::from_secs(60), |end| {
            end.min(since + Duration::from_secs(60))
        });
    let (accepted, receiver) = watch::channel(None);
    let went_ahead = Arc::<AtomicBool>::default();
    let late = LateCallHolds {
        accepted: receiver,
        returned: Arc::default(),
        went_ahead: Arc::clone(&went_ahead),
        waiting: None,
    };
    let mut roster = owner.spend_roster_changes();
    let mut current = None;
    let mut question = Some(question);
    let mut params = None;
    let mut scheduled = since;
    let mut delay = Duration::from_secs(1);
    loop {
        if context.cancel.is_cancelled() || Instant::now() >= deadline {
            return Err(SpendUnavailable::unanswered());
        }
        let attempt_started = Instant::now();
        let attempt_end = (attempt_started + owner.bound()).min(deadline);
        let discovery = || async {
            tokio::select! {
                biased;
                () = context.cancel.cancelled() => None,
                () = tokio::time::sleep_until(attempt_end) => None,
                owner = owner.spend_check_owner() => owner,
            }
        };
        let mut found = match current.take() {
            Some(found) => Some(found),
            None => discovery().await,
        };
        let reply = match &found {
            Some(found) => {
                if let Some(question) = question.take() {
                    let stamp = if let Some((session, scope)) = session {
                        tokio::select! {
                            biased;
                            () = context.cancel.cancelled() => return Err(SpendUnavailable::unanswered()),
                            () = tokio::time::sleep_until(attempt_end) => Some(SpendCheckStamp::default()),
                            stamp = owner.spend_check_stamp(session, scope, attempt_end) => Some(stamp),
                        }
                    } else {
                        None
                    };
                    params = Some(question.wire(stamp));
                }
                let (params, unpriced) = params
                    .as_ref()
                    .expect("the spending question is encoded once");
                owner
                    .exact_call_verdict(
                        found,
                        params.clone(),
                        *unpriced,
                        &context.cancel,
                        attempt_end,
                        late.clone(),
                    )
                    .await
            }
            _ => {
                owner.call_verdict_missing();
                SpendCheckReply::Unanswered
            }
        };
        if let SpendCheckReply::Answer(answer) = reply {
            let issuer = found.expect("only a discovered owner answers").issuer;
            if let Verdict::Allow { hold_id, .. } = answer.as_ref() {
                went_ahead.store(true, Ordering::Release);
                if let Some(hold) = hold_id {
                    accepted.send_replace(Some((issuer.clone(), hold.clone())));
                }
            }
            return Ok(Some((answer, issuer)));
        }
        if context.cancel.is_cancelled() || Instant::now() >= deadline {
            return Err(SpendUnavailable::unanswered());
        }
        if !refresh && !owner.must_wait_for_verdict() {
            went_ahead.store(true, Ordering::Release);
            return Ok(None);
        }
        if let SpendCheckReply::Damaged(damage) = reply {
            return Err(SpendUnavailable {
                message: damage.message,
                causes: damage.causes,
            });
        }
        if refresh {
            return Err(SpendUnavailable::unanswered());
        }
        if attempt_started >= scheduled {
            scheduled = attempt_started + delay;
            delay = (delay * 2).min(Duration::from_secs(15));
        }
        loop {
            let changed = async {
                match &mut roster {
                    Some(roster) => roster.changed().await.is_ok(),
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                () = context.cancel.cancelled() => return Err(SpendUnavailable::unanswered()),
                () = tokio::time::sleep_until(scheduled.min(deadline)) => break,
                live = changed => if !live { roster = None; } else {
                    let until = (Instant::now() + owner.bound()).min(scheduled).min(deadline);
                    let next = tokio::select! {
                        biased;
                        () = context.cancel.cancelled() => return Err(SpendUnavailable::unanswered()),
                        () = tokio::time::sleep_until(until) => None,
                        next = owner.spend_check_owner() => next,
                    };
                    if next.as_ref().is_some_and(|next| {
                        next.running && found.as_ref().is_none_or(|old| {
                            !old.running || old.issuer != next.issuer || old.instance != next.instance
                        })
                    }) {
                        current = next;
                        break;
                    }
                    found = next;
                    if !owner.must_wait_for_verdict() {
                        went_ahead.store(true, Ordering::Release);
                        return Ok(None);
                    }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests;
