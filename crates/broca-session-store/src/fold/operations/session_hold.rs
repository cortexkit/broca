use super::Operations;
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::{validate_hold_reason, Record, RetentionEvent, SessionHold};

crate::message! {
    /// The last hold revision and credit accumulated during the current run pause.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct SessionHoldState {
        1 req on: bool,
        2 req rev: u64,
        3 opt reason: String,
        4 req changed_at_ms: u64,
        5 opt since_ms: u64,
        6 req credit_ms: u64,
        7 opt credit_since_ms: u64,
    } => SessionHoldState::validate
}

impl SessionHoldState {
    fn validate(&self) -> Result<(), DecodeError> {
        validate_hold_reason(self.reason.as_deref(), "SessionHoldState.reason")?;
        let invalid = |field, why| DecodeError::new(field, DecodeErrorKind::BadValue(why));
        if self.rev == 0 {
            return Err(invalid(
                "SessionHoldState.rev",
                "revision zero is not stored",
            ));
        }
        if self.on != self.since_ms.is_some() {
            return Err(invalid(
                "SessionHoldState.since_ms",
                "required exactly when on",
            ));
        }
        if !self.on && self.credit_since_ms.is_some() {
            return Err(invalid("SessionHoldState.credit_since_ms", "hold is off"));
        }
        Ok(())
    }

    fn credit_at(&self, now: u64) -> u64 {
        self.credit_ms.saturating_add(
            self.credit_since_ms
                .map_or(0, |since| now.saturating_sub(since)),
        )
    }

    fn apply(&mut self, hold: &SessionHold, paused: bool) {
        if !hold.on {
            self.credit_ms = self.credit_at(hold.at_ms);
            self.credit_since_ms = None;
            self.since_ms = None;
        } else if !self.on {
            self.since_ms = Some(hold.at_ms);
            // The fold doesn't retain the pause's timestamp. The hold's start is the only
            // timestamp available here, even if the pause was recorded without a time.
            self.credit_since_ms = paused.then_some(hold.at_ms);
        }
        self.on = hold.on;
        self.rev = hold.rev;
        self.reason.clone_from(&hold.reason);
        self.changed_at_ms = hold.at_ms;
    }
}

pub(super) fn validate_operations(state: &Operations) -> Result<(), DecodeError> {
    if state.hold.is_some() && state.released_at_ms.is_some() {
        return Err(DecodeError::new(
            "Operations.hold",
            DecodeErrorKind::BadValue("released sessions cannot retain a hold revision"),
        ));
    }
    Ok(())
}

impl Operations {
    /// The last stored hold revision. Absence means off at revision zero.
    pub fn session_hold(&self) -> Option<&SessionHoldState> {
        self.hold.as_deref()
    }

    /// Time credited to the current run pause at `now`, without changing the state.
    pub fn hold_credit_ms(&self, now: u64) -> u64 {
        self.session_hold().map_or(0, |hold| hold.credit_at(now))
    }

    pub(super) fn fold_hold(&mut self, record: &Record) {
        if matches!(record, Record::Retention(fact) if fact.event == RetentionEvent::Released) {
            self.hold = None;
            return;
        }
        if self.hold.is_none() && !matches!(record, Record::SessionHold(_)) {
            return;
        }
        // Read before apply_queue: Resumed marks the run as going without clearing paused,
        // and Pause sets run_going back to false.
        let paused_run = self
            .run
            .as_ref()
            .filter(|run| !self.run_going && run.finished.is_none() && run.paused.is_some());
        match record {
            Record::SessionHold(hold) => {
                if self.released_at_ms.is_some()
                    || hold.rev <= self.session_hold().map_or(0, |state| state.rev)
                {
                    return;
                }
                let state = self.hold.get_or_insert_with(|| {
                    Box::new(SessionHoldState {
                        on: false,
                        rev: 0,
                        reason: None,
                        changed_at_ms: 0,
                        since_ms: None,
                        credit_ms: 0,
                        credit_since_ms: None,
                    })
                });
                state.apply(hold, paused_run.is_some());
            }
            Record::Pause(pause)
                if !paused_run.is_some_and(|run| {
                    run.run_id == pause.run_id && run.paused == Some(pause.reason)
                }) =>
            {
                if let Some(state) = &mut self.hold {
                    state.credit_ms = 0;
                    state.credit_since_ms = state
                        .since_ms
                        .zip(pause.ts_ms)
                        .filter(|_| self.run.is_some())
                        .map(|(hold, pause)| hold.max(pause));
                }
            }
            Record::Resumed(_) | Record::StepStart(_) | Record::RunStart(_) | Record::RunEnd(_) => {
                if let Some(state) = &mut self.hold {
                    state.credit_ms = 0;
                    state.credit_since_ms = None;
                }
            }
            _ => {}
        }
    }
}
