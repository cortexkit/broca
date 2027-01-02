//! The model attempts whose provider reported changing the request's input, such as reasoning
//! items it removed before the model saw them.
//!
//! A run asks for them when it starts, and its session's actor serves nothing else meanwhile, so
//! the answer must not cost a walk of the whole ledger. Two facts keep it small. A report names an
//! item of an earlier message, so the reports on a message and the ones after it were recorded
//! after that message. And the open log's reports are kept in memory as its records are folded
//! (loading, appending and sealing each pass every record of the open log through
//! [`OpenLogIndex::note`]), and stay there when a seal moves their records out, for as long as the
//! window still holds a message they may name.
//!
//! [`OpenLogIndex::note`]: super::media::OpenLogIndex::note

use broca_protocol::json::Json;

use crate::backend::SessionBackend;
use crate::directory::{PageRef, Pages, FANOUT};
use crate::record::{Attempt, Record, Stream};

use super::{Session, SessionError};

/// One attempt with a report. The report itself stays in the attempt's telemetry, whose shape the
/// run loop knows.
#[derive(Debug, Clone, PartialEq)]
pub struct InputReport {
    /// The seq of the attempt's record.
    pub seq: u64,
    pub run_id: String,
    pub step_id: u64,
    pub telemetry: Json,
}

impl InputReport {
    /// The report `attempt`, recorded at `seq`, carries. A report that lists no change is none.
    ///
    /// The telemetry is canonical JSON, which writes no space around a colon and a quote inside a
    /// string only escaped, so this text is the member's name and the start of its list.
    pub(super) fn of(seq: u64, attempt: &Attempt) -> Option<Self> {
        const LIST: &str = "\"input_transformations\":[";
        let telemetry = attempt.telemetry.as_ref()?;
        let (_, list) = telemetry.text().split_once(LIST)?;
        (!list.starts_with(']')).then(|| Self {
            seq,
            run_id: attempt.run_id.clone(),
            step_id: attempt.step_id,
            telemetry: telemetry.clone(),
        })
    }
}

impl crate::held::HeldBytes for InputReport {
    fn heap_bytes(&self) -> usize {
        self.run_id.heap_bytes() + self.telemetry.held_bytes()
    }
}

/// The reports a session keeps in memory, in seq order.
#[derive(Debug, Default, Clone)]
pub(super) struct OpenReports {
    held: Vec<InputReport>,
    /// The seq from which on `held` has every report, when that lies in the sealed ledger; `None`
    /// when `held` starts with the open log.
    complete_from: Option<u64>,
}

impl OpenReports {
    pub(super) fn note(&mut self, seq: u64, attempt: &Attempt) {
        self.held.extend(InputReport::of(seq, attempt));
    }

    /// What the next open log keeps of these reports once a seal has moved their records to the
    /// sealed ledger, whose directory was `ledger` before it: those recorded from seq `window`
    /// on, where the transcript of the new open log starts. A report recorded earlier names no
    /// message of the window, so what is kept is bounded by the window, however many seals
    /// follow.
    pub(super) fn sealed(&self, ledger: Option<&PageRef>, window: u64) -> Self {
        let complete_from = self.complete_from(ledger).max(window);
        let from = self
            .held
            .partition_point(|report| report.seq < complete_from);
        Self {
            held: self.held[from..].to_vec(),
            complete_from: Some(complete_from),
        }
    }

    /// The seq from which on every report is held, with the sealed ledger's directory `ledger`.
    fn complete_from(&self, ledger: Option<&PageRef>) -> u64 {
        self.complete_from
            .unwrap_or_else(|| ledger.map_or(0, |root| root.last_seq + 1))
    }
}

impl crate::held::HeldBytes for OpenReports {
    fn heap_bytes(&self) -> usize {
        self.held.heap_bytes()
    }
}

/// Whether records of kind `kind` are model attempts.
fn is_attempt(kind: u32) -> bool {
    kind == Attempt::KIND
}

impl<B: SessionBackend> Session<B> {
    /// The reports of the attempts recorded before seq `before` that may name an item of the
    /// message with ordinal `ordinal` or of a later one, in seq order. A few earlier reports may
    /// come with them.
    ///
    /// It reads nothing for the window's messages while the session stays open. After a load it
    /// reads the sealed ledger's blocks recorded since the window's first message, and for an
    /// older message those since the segment holding it.
    pub async fn input_reports(
        &self,
        ordinal: u64,
        before: u64,
    ) -> Result<Vec<InputReport>, SessionError> {
        let first = self.reports_start(ordinal).await?;
        self.input_reports_in(first, before).await
    }

    /// A seq no report on the message with ordinal `ordinal` was recorded before.
    async fn reports_start(&self, ordinal: u64) -> Result<u64, SessionError> {
        let Some(root) = self.head.transcript_dir.as_ref() else {
            return Ok(0);
        };
        // The open log holds the records of every later message, all after the sealed ones.
        if root.last_ordinal.is_some_and(|last| ordinal > last) {
            return Ok(root.last_seq + 1);
        }
        self.storage_read()?;
        let key = self.key.frame_key();
        let segment = Pages {
            backend: &self.backend,
            addr: &self.addr,
            session: self.head.session_id,
            key: &key,
            fanout: FANOUT,
        }
        .find_ordinal(Some(root), ordinal)
        .await
        .map_err(SessionError::Directory)?;
        // A segment sealed before segments recorded their ordinals can hold any message.
        Ok(segment.map_or(0, |segment| segment.first_seq))
    }

    /// The reports of the attempts recorded from seq `first` on and before seq `before`, in seq
    /// order.
    async fn input_reports_in(
        &self,
        first: u64,
        before: u64,
    ) -> Result<Vec<InputReport>, SessionError> {
        let mut reports = Vec::new();
        let open = &self.window.reports;
        let sealed = self.head.ledger_dir.as_ref();
        let held_from = open.complete_from(sealed);
        let sealed_before = before.min(held_from);
        if sealed.is_some() && first < sealed_before {
            self.storage_read()?;
            self.visit_sealed_with(
                first,
                sealed_before - 1,
                &[Stream::Ledger],
                Some(is_attempt),
                false,
                |seq, record| {
                    if let Record::Attempt(attempt) = &record {
                        reports.extend(InputReport::of(seq, attempt));
                    }
                },
            )
            .await?;
        }
        let from = open.held.partition_point(|report| report.seq < first);
        reports.extend(
            open.held[from..]
                .iter()
                .take_while(|report| report.seq < before)
                .cloned(),
        );
        Ok(reports)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{MemoryBackend, SessionAddr};
    use crate::head::SessionTriple;
    use crate::keys::DeploymentKey;
    use crate::synthetic::{with_reasoning, write_long, Long};

    fn triple() -> SessionTriple {
        SessionTriple {
            project_root: "/synthetic".into(),
            harness: "reports".into(),
            session: "s1".into(),
        }
    }

    fn addr() -> SessionAddr {
        SessionAddr("5e55105e55105e55".into())
    }

    async fn load(backend: &MemoryBackend) -> Session<&MemoryBackend> {
        Session::load(backend, addr(), &triple(), &DeploymentKey::new(1, &[7; 32]))
            .await
            .unwrap()
    }

    async fn chat(backend: &MemoryBackend, messages: usize) -> Session<&MemoryBackend> {
        let key = DeploymentKey::new(1, &[7; 32]);
        let mut session = Session::create(backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let long = Long {
            window: 100,
            ..Long::new(messages)
        };
        write_long(&mut session, &long, with_reasoning)
            .await
            .unwrap();
        session
    }

    /// The reports recorded in a range are those a walk of the whole ledger finds in it, while the
    /// chat is open and after it was loaded again. The ones asked for by a message start late
    /// enough to leave most of a long chat out, and early enough to miss none that names it.
    #[test]
    fn reports_are_what_a_walk_of_the_ledger_finds() {
        futures::executor::block_on(async {
            let backend = MemoryBackend::default();
            let session = chat(&backend, 600).await;
            let mut walked = Vec::new();
            for (seq, record) in session.ledger_tail_until(|_| false).await.unwrap() {
                if let Record::Attempt(attempt) = &record {
                    walked.extend(InputReport::of(seq, attempt));
                }
            }
            walked.sort_by_key(|report| report.seq);
            let sealed = session.head.ledger_dir.as_ref().unwrap().last_seq;
            assert!(walked.len() > 10 && walked[0].seq < sealed);
            assert!(walked.last().unwrap().seq > sealed);
            let (window, placed) = (
                session.conversation.window_start(),
                session.conversation.placed,
            );
            let loaded = load(&backend).await;
            for session in [&session, &loaded] {
                let mid = walked[3].seq;
                let bounds = [0, 1, mid, mid + 1, sealed, sealed + 1, session.next_seq()];
                for first in bounds {
                    for before in bounds {
                        let expected: Vec<_> = walked
                            .iter()
                            .filter(|report| report.seq >= first && report.seq < before)
                            .cloned()
                            .collect();
                        assert_eq!(
                            session.input_reports_in(first, before).await.unwrap(),
                            expected,
                            "{first}..{before}"
                        );
                    }
                }
                for ordinal in [1, window / 2, window - 1, window, placed] {
                    let found = session.input_reports(ordinal, u64::MAX).await.unwrap();
                    let written = session.entries(ordinal, 1).await.unwrap().remove(0);
                    let mid = written.state.facts.as_ref().unwrap().mid.clone();
                    let seq = crate::session::read::minted_seq(&mid).unwrap();
                    let after = walked.iter().filter(|report| report.seq >= seq).count();
                    assert_eq!(found[..], walked[walked.len() - found.len()..]);
                    assert!(found.len() >= after, "message {ordinal}");
                    assert!(
                        ordinal < window || found.len() < walked.len(),
                        "message {ordinal} is in the window, so sealed reports are left out"
                    );
                }
            }
        });
    }

    /// A window's reports come from memory while the session stays open, and after a load they
    /// cost the ledger blocks recorded since its first message, however long the chat.
    #[test]
    fn a_windows_reports_cost_the_same_on_a_longer_chat() {
        futures::executor::block_on(async {
            let mut read = Vec::new();
            for messages in [600, 4_800] {
                let backend = MemoryBackend::default();
                let session = chat(&backend, messages).await;
                let window = session.conversation.window_start();
                let before = (backend.object_reads(), backend.log_reads());
                let held = session.input_reports(window, u64::MAX).await.unwrap();
                assert!(!held.is_empty());
                assert_eq!((backend.object_reads(), backend.log_reads()), before);
                assert!(session.window.reports.held.len() <= held.len());
                let session = load(&backend).await;
                let (bytes, log) = (backend.object_bytes_read(), backend.log_reads());
                assert_eq!(session.input_reports(window, u64::MAX).await.unwrap(), held);
                assert_eq!(backend.log_reads(), log);
                read.push(backend.object_bytes_read() - bytes);
            }
            assert!(
                read[0] > 0 && read[1] < read[0] * 2,
                "a chat eight times as long read {} bytes against {}",
                read[1],
                read[0]
            );
        });
    }

    #[test]
    fn only_a_list_with_a_change_is_a_report() {
        let attempt = |telemetry: serde_json::Value| {
            let mut records = Vec::new();
            futures::executor::block_on(async {
                let backend = MemoryBackend::default();
                let session = chat(&backend, 20).await;
                records = session.open_log_records().await.unwrap();
            });
            let Some(Record::Attempt(mut attempt)) = records
                .into_iter()
                .map(|(_, record)| record)
                .find(|record| matches!(record, Record::Attempt(_)))
            else {
                panic!("the chat has an attempt");
            };
            attempt.telemetry = Some(telemetry.into());
            InputReport::of(7, &attempt).is_some()
        };
        use serde_json::json;
        assert!(attempt(
            json!({"a": 1, "input_transformations": [{"id": "rs_1"}], "z": 2})
        ));
        assert!(!attempt(json!({"input_transformations": []})));
        assert!(!attempt(json!({"input_transformations": null})));
        assert!(!attempt(
            json!({"content_type": "\"input_transformations\":[{}]"})
        ));
        assert!(!attempt(json!({})));
    }
}
