use std::fmt;

use broca_protocol::PauseReason;
use serde::Serialize;

use super::Pause;
use crate::codec::{DecodeError, DecodeErrorKind};

crate::message! {
    private fields;
    @closed
    /// The original window for retrying the same spending question.
    #[derive(Clone, PartialEq, Eq, Serialize)]
    pub struct UnsettledWait {
        1 req first_wait_ms: u64,
        2 req deadline_ms: u64,
        3 req next_ms: u64,
        #[serde(skip_serializing)]
        4 opt choice: String,
    } => UnsettledWait::validate
}

impl UnsettledWait {
    pub fn new(
        first_wait_ms: u64,
        deadline_ms: u64,
        next_ms: u64,
        choice: Option<String>,
    ) -> Result<Self, DecodeError> {
        let wait = Self {
            first_wait_ms,
            deadline_ms,
            next_ms,
            choice,
        };
        wait.validate()?;
        Ok(wait)
    }

    pub fn first_wait_ms(&self) -> u64 {
        self.first_wait_ms
    }

    pub fn deadline_ms(&self) -> u64 {
        self.deadline_ms
    }

    fn validate(&self) -> Result<(), DecodeError> {
        if !(self.first_wait_ms <= self.next_ms
            && self.next_ms <= self.deadline_ms
            && self.deadline_ms <= self.first_wait_ms.saturating_add(30_000))
        {
            return Err(DecodeError::new(
                "UnsettledWait",
                DecodeErrorKind::BadValue("invalid time range"),
            ));
        }
        if self.choice.as_ref().is_some_and(|choice| {
            !(1..=256).contains(&choice.len())
                || !choice.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
        }) {
            return Err(DecodeError::new(
                "UnsettledWait.choice",
                DecodeErrorKind::BadValue("expected printable ASCII within the size limit"),
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for UnsettledWait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnsettledWait")
            .field("first_wait_ms", &self.first_wait_ms)
            .field("deadline_ms", &self.deadline_ms)
            .field("next_ms", &self.next_ms)
            .finish_non_exhaustive()
    }
}

impl Pause {
    pub(crate) fn validate_unsettled(&self) -> Result<(), DecodeError> {
        if (self.reason == PauseReason::SpendingUnsettled) != self.unsettled.is_some() {
            return Err(DecodeError::new(
                "Pause.unsettled",
                DecodeErrorKind::BadValue(
                    "evidence is required exactly for an unsettled spending pause",
                ),
            ));
        }
        if let Some(wait) = &self.unsettled {
            wait.validate()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{codec::Message as _, record::Record};

    #[test]
    fn unsettled_wait_checks_times_and_choice_on_construction_and_decode() {
        for (first, deadline, next, choice) in [
            (2, 3, 1, None),
            (1, 2, 3, None),
            (1, 30_002, 2, None),
            (1, 2, 2, Some(String::new())),
            (1, 2, 2, Some("a".repeat(257))),
            (1, 2, 2, Some("marker\nchoice".into())),
            (1, 2, 2, Some("é".into())),
            (1, 2, 2, Some("\u{7f}".into())),
        ] {
            let raw = UnsettledWait {
                first_wait_ms: first,
                deadline_ms: deadline,
                next_ms: next,
                choice,
            };
            let err = UnsettledWait::decode(&raw.encode()).unwrap_err();
            assert!(!format!("{err:?}").contains("marker"));
            assert_eq!(
                UnsettledWait::new(first, deadline, next, raw.choice).unwrap_err(),
                err
            );
        }
        for wait in [
            UnsettledWait::new(0, 0, 0, None).unwrap(),
            UnsettledWait::new(1, 30_001, 30_001, Some(" ".into())).unwrap(),
            UnsettledWait::new(u64::MAX - 1, u64::MAX, u64::MAX, Some("~".repeat(256))).unwrap(),
        ] {
            assert_eq!(UnsettledWait::decode(&wait.encode()).unwrap(), wait);
        }
    }

    #[test]
    fn unsettled_pause_golden_bytes_and_redaction() {
        const GOLDEN: &[u8] =
            b"\x12\x01r\x20\x07\x8a\x01\x0e\x10\x0b\x20\x15\x30\x0c\x42\x06route!";
        let Record::Pause(mut pause) = Record::decode(77, GOLDEN).unwrap() else {
            panic!("expected a pause")
        };
        assert_eq!(pause.reason, PauseReason::SpendingUnsettled);
        assert_eq!(pause.reason.as_str(), "spending_unsettled");
        assert_eq!(Record::Pause(pause.clone()).encode_body(), GOLDEN);
        assert_eq!(
            pause.unsettled.as_deref().unwrap(),
            &UnsettledWait::new(11, 21, 12, Some("route!".into())).unwrap()
        );
        for text in [
            format!("{pause:?}"),
            format!("{:?}", pause.unsettled),
            serde_json::to_string(&pause).unwrap(),
            serde_json::to_string(&pause.unsettled).unwrap(),
        ] {
            assert!(!text.contains("route!") && !text.contains("choice"));
        }
        pause.reason = PauseReason::SpendCheck;
        assert!(Pause::decode(&pause.encode()).is_err());
        pause.reason = PauseReason::SpendingUnsettled;
        pause.unsettled = None;
        assert!(Pause::decode(&pause.encode()).is_err());
    }
}
